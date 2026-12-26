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
import contextvars
import functools
import inspect
import json
import os
import signal
import textwrap
import threading
import time
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any
from unittest import mock
from unittest.mock import call, patch
from uuid import UUID

import attrs
import pandas as pd
import pytest
import structlog
from opentelemetry import trace
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import BaseModel
from task_sdk import FAKE_BUNDLE, model_spec
from uuid6 import uuid7

from airflow._shared.observability.traces import (
    OverrideableRandomIdGenerator,
    new_dagrun_trace_carrier,
    new_task_run_carrier,
)
from airflow.api_fastapi.execution_api.routes.task_instances import _emit_task_span
from airflow.dag_processing.bundles.local import LocalDagBundle
from airflow.listeners import hookimpl
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.triggers.temporal import DateTimeTrigger
from airflow.sdk import (
    DAG,
    BaseOperator,
    BaseOperatorLink,
    Connection,
    ExternalClearTarget,
    dag as dag_decorator,
    get_current_context,
    task as task_decorator,
    task_group,
    timezone,
)
from airflow.sdk._shared.observability.metrics.base_stats_logger import StatsLogger
from airflow.sdk._shared.secrets_masker import _secrets_masker
from airflow.sdk._shared.state import AssetScope, TaskScope
from airflow.sdk.api.datamodels._generated import (
    AssetProfile,
    AssetResponse,
    DagRun,
    DagRunState,
    ExternalClearTargetPayload,
    PreviousTIResponse,
    TaskInstance,
    TaskInstanceState,
    TIRunContext,
)
from airflow.sdk.bases.operator import ExecutorSafeguard
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.coordinators._dag_importer import CoordinatorDagImporter
from airflow.sdk.coordinators._subprocess import SubprocessCoordinator
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions._internal.types import NOTSET, SET_DURING_EXECUTION, is_arg_set
from airflow.sdk.definitions.asset import (
    Asset,
    AssetAlias,
    AssetAliasEvent,
    AssetUniqueKey,
    AssetUriRef,
    Dataset,
    Model,
)
from airflow.sdk.definitions.iterableoperator import IterationState
from airflow.sdk.definitions.param import DagParam
from airflow.sdk.definitions.retry_policy import (
    ExceptionRetryPolicy,
    RetryAction,
    RetryDecision,
    RetryPolicy,
    RetryRule,
)
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowFailException,
    AirflowRescheduleException,
    AirflowRuntimeError,
    AirflowSensorTimeout,
    AirflowSkipException,
    AirflowTaskTerminated,
    AirflowTaskTimeout,
    DownstreamTasksSkipped,
    ErrorType,
    TaskAwaitingInput,
    TaskDeferred,
)
from airflow.sdk.execution_time import context as context_module, task_runner
from airflow.sdk.execution_time.comms import (
    AssetEventResult,
    AssetEventsResult,
    AssetResult,
    AssetsByAliasResult,
    BundleInfo,
    ClearAssetStateStoreByName,
    ClearTaskStateStore,
    ConnectionResult,
    DagResult,
    DagRunStateResult,
    DeferTask,
    DeleteAssetStateStoreByName,
    DeleteTaskStateStore,
    DRCount,
    ErrorResponse,
    GetAssetByName,
    GetAssetByUri,
    GetAssetEventByAsset,
    GetAssetsByAlias,
    GetAssetStateStoreByName,
    GetAssetStateStoreByUri,
    GetConnection,
    GetDag,
    GetDagRunState,
    GetDRCount,
    GetPreviousDagRun,
    GetPreviousTI,
    GetTaskStates,
    GetTaskStateStore,
    GetTICount,
    GetVariable,
    GetXCom,
    GetXComSequenceSlice,
    InactiveAssetsResult,
    MaskSecret,
    OKResponse,
    PreviousDagRunResult,
    PreviousTIResult,
    PrevSuccessfulDagRunResult,
    RescheduleTask,
    RetryTask,
    SetAssetStateStoreByName,
    SetAssetStateStoreByUri,
    SetExecutionTimeout,
    SetRenderedFields,
    SetTaskStateStore,
    SetXCom,
    SkipDownstreamTasks,
    StartupDetails,
    SucceedTask,
    TaskRescheduleStartDate,
    TaskState,
    TaskStatesResult,
    TICount,
    TriggerDagRun,
    UpdateDagRunNote,
    ValidateInletsAndOutlets,
    VariableResult,
    XComResult,
    XComSequenceSliceResult,
)
from airflow.sdk.execution_time.context import (
    ConnectionAccessor,
    IndexedTaskStateStoreAccessor,
    InletEventsAccessors,
    MacrosAccessor,
    OutletEventAccessors,
    TaskStateStoreAccessor,
    TriggeringAssetEventsAccessor,
    VariableAccessor,
    _wrap_external_ref,
    set_current_team_name,
)
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.execution_time.task_runner import (
    IndexedTaskInstance,
    IndexedTaskRunner,
    IndexedTaskState,
    RuntimeTaskInstance,
    TaskRunnerMarker,
    _axcom_push,
    _defer_task,
    _find_native_dag_importer,
    _make_task_span,
    _push_xcom_if_needed,
    _register_deserialization_allowed_classes,
    _run_execute_callable,
    _serialize_outlet_events,
    _TaskRunner,
    _xcom_push,
    check_xcom_backend_supports_loops,
    finalize,
    get_startup_details,
    load_dag_task,
    parse,
    reinit_supervisor_comms,
    run,
    startup,
)
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.importers import DagSourceCode
from airflow.sdk.serde import deserialize
from airflow.sdk.state import BaseStoreBackend
from airflow.triggers.base import BaseEventTrigger, BaseTrigger, TriggerEvent
from airflow.triggers.callback import CallbackTrigger
from airflow.triggers.testing import SuccessTrigger

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.mock_context import mock_context
from tests_common.test_utils.mock_operators import AirflowLink
from tests_common.test_utils.xcom_backends import SerializeValueOnlyXCom

if TYPE_CHECKING:
    from kgb import SpyAgency
import time_machine

from airflow.sdk.definitions._internal.expandinput import ListOfDictsExpandInput
from airflow.sdk.definitions.iterableoperator import IterableOperator


@pytest.fixture(autouse=True)
def _clear_structlog_contextvars():
    # startup() binds TI identifiers for the life of the worker process; we need to clear them else other tests will be impacted.
    yield
    structlog.contextvars.clear_contextvars()


def get_inline_dag(dag_id: str, task: BaseOperator) -> DAG:
    """Creates an inline dag and returns it based on dag_id and task."""
    dag = DAG(dag_id=dag_id, start_date=timezone.datetime(2024, 12, 3))
    task.dag = dag

    return dag


class CustomOperator(BaseOperator):
    def execute(self, context):
        task_id = context["task_instance"].task_id
        print(f"Hello World {task_id}!")


@pytest.mark.parametrize(
    "coordinates",
    [
        {},
        {"region_id": None, "region_index": None},
        {"region_id": UUID(int=0), "region_index": -1},
        {"region_id": uuid7(), "region_index": 7},
    ],
)
@pytest.mark.parametrize("map_index", [-1, 3])
def test_parse(test_dags_dir: Path, make_ti_context, coordinates, map_index):
    """Test that checks parsing of a basic dag with an un-mocked parse."""
    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="a",
            dag_id="super_basic",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
            map_index=map_index,
            **coordinates,
        ),
        dag_rel_path="super_basic.py",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    with patch.dict(
        os.environ,
        {
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
                [
                    {
                        "name": "my-bundle",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": str(test_dags_dir), "refresh_interval": 1},
                    }
                ]
            ),
        },
    ):
        ti = parse(what, mock.Mock())

    assert ti.task
    assert ti.task.dag
    assert ti.region_id == (coordinates.get("region_id") or UUID(int=0))
    assert ti.region_index == (
        coordinates["region_index"] if coordinates.get("region_index") is not None else map_index
    )
    assert ti.map_index == map_index


@mock.patch("airflow.sdk.execution_time.task_runner.check_xcom_backend_supports_loops", autospec=True)
@mock.patch("airflow.dag_processing.dagbag.BundleDagBag")
def test_parse_dag_bag(mock_dagbag, mock_check_xcom_backend, test_dags_dir: Path, make_ti_context):
    """Test that checks that the BundleDagBag is constructed as expected during parsing"""
    mock_bag_instance = mock.Mock()
    mock_dagbag.return_value = mock_bag_instance
    mock_dag = mock.Mock(spec=DAG)
    mock_task = mock.Mock(spec=BaseOperator)
    # The worker walks dag.tasks to register declared deserialization classes;
    # give the mock an iterable tasks list and no declared values so the walk
    # is a no-op for this BundleDagBag-construction test.
    mock_task.deserialization_allowed_values.return_value = []

    mock_bag_instance.dags = {"super_basic": mock_dag}
    mock_dag.task_dict = {"a": mock_task}
    mock_dag.tasks = [mock_task]

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="a",
            dag_id="super_basic",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="super_basic.py",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    with patch.dict(
        os.environ,
        {
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
                [
                    {
                        "name": "my-bundle",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": str(test_dags_dir), "refresh_interval": 1},
                    }
                ]
            ),
        },
    ):
        parse(what, mock.Mock())

    mock_check_xcom_backend.assert_called_once_with(mock_dag)
    mock_dagbag.assert_called_once_with(
        dag_folder=mock.ANY,
        safe_mode=False,
        load_op_links=False,
        bundle_path=test_dags_dir,
        bundle_name="my-bundle",
        importer_registry=mock.ANY,
    )


@pytest.mark.parametrize("source_change", ["unavailable", "malformed", "changed-importers"])
@patch.object(LocalDagBundle, "initialize", autospec=True)
def test_parse_reuses_accepted_importers_when_bundle_source_changes(
    initialize, tmp_path, make_ti_context, source_change
):
    tmp_path.joinpath("dag.custom").write_text(
        "from airflow.sdk import DAG, BaseOperator\n"
        'with DAG("accepted_bundle") as dag:\n'
        '    BaseOperator(task_id="a")\n'
    )
    config = [
        {
            "name": "my-bundle",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(tmp_path)},
            "importers": [
                {"classpath": "airflow.sdk.importers.PythonDagImporter", "extensions": [".custom"]}
            ],
        }
    ]
    config_file = tmp_path / "bundles.json"
    config_file.write_text(json.dumps(config))

    def change_source(bundle):
        if source_change == "unavailable":
            config_file.unlink()
        elif source_change == "malformed":
            config_file.write_text("invalid JSON")
        else:
            config[0]["importers"] = [{"classpath": "nonexistent.Importer"}]
            config_file.write_text(json.dumps(config))

    initialize.side_effect = change_source
    with conf_vars(
        {
            ("core", "load_examples"): "False",
            ("dag_processor", "dag_bundle_config_list"): None,
            ("dag_processor", "dag_bundle_config_list_cmd"): f"cat {config_file}",
        }
    ):
        what = StartupDetails(
            ti=TaskInstance(
                id=uuid7(),
                task_id="a",
                dag_id="accepted_bundle",
                run_id="run",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            dag_rel_path="dag.custom",
            bundle_info=BundleInfo(name="my-bundle", version=None),
            ti_context=make_ti_context(),
            start_date=timezone.utcnow(),
            sentry_integration="",
        )
        result = parse(what, structlog.get_logger())
    assert result.task.task_id == "a"
    assert result.task.dag.dag_id == "accepted_bundle"
    initialize.assert_called_once()


class TestLoadDagTask:
    @pytest.fixture
    def bag_class(self):
        with (
            mock.patch(
                "airflow.sdk.execution_time.task_runner.initialize_ti_bundle", autospec=True
            ) as bundle,
            mock.patch("airflow.dag_processing.dagbag.BundleDagBag", autospec=True) as mock_bag,
        ):
            bundle.return_value.path = Path("/bundles/my-bundle")
            yield mock_bag

    def test_returns_the_task_of_the_dag_file_in_the_pinned_bundle(self, bag_class):
        with DAG("d") as dag:
            operator = BaseOperator(task_id="load")
        bag_class.return_value.dags = {"d": dag}

        assert load_dag_task(BundleInfo(name="my-bundle", version="v1"), "dags/d.py", "d", "load") is operator

        bag_class.assert_called_once_with(
            dag_folder="/bundles/my-bundle/dags/d.py",
            safe_mode=False,
            load_op_links=False,
            bundle_path=Path("/bundles/my-bundle"),
            bundle_name="my-bundle",
            importer_registry=mock.ANY,
        )

    @mock.patch(
        "airflow.sdk.execution_time.task_runner._register_deserialization_allowed_classes", autospec=True
    )
    def test_registers_the_xcom_classes_the_dag_declares(self, mock_register, bag_class):
        with DAG("d") as dag:
            BaseOperator(task_id="load")
        bag_class.return_value.dags = {"d": dag}

        load_dag_task(BundleInfo(name="my-bundle"), "d.py", "d", "load")

        mock_register.assert_called_once_with(dag, mock.ANY)

    def test_fails_for_a_dag_the_file_does_not_declare(self, bag_class):
        bag_class.return_value.dags = {}
        bag_class.return_value.import_errors = {}

        with pytest.raises(LookupError, match="Dag 'd' is not in 'd.py'$"):
            load_dag_task(BundleInfo(name="my-bundle"), "d.py", "d", "load")

    def test_a_missing_dag_reports_why_its_file_failed_to_import(self, bag_class):
        bag_class.return_value.dags = {}
        bag_class.return_value.import_errors = {"d.py": "SyntaxError: invalid syntax"}

        with pytest.raises(
            LookupError, match="Dag 'd' is not in 'd.py'; importing it failed: SyntaxError: invalid syntax"
        ):
            load_dag_task(BundleInfo(name="my-bundle"), "d.py", "d", "load")

    def test_fails_for_a_task_the_dag_does_not_declare(self, bag_class):
        with DAG("d") as dag:
            BaseOperator(task_id="other")
        bag_class.return_value.dags = {"d": dag}

        with pytest.raises(LookupError, match="Task 'load' is not in Dag 'd'"):
            load_dag_task(BundleInfo(name="my-bundle"), "d.py", "d", "load")


@pytest.mark.parametrize(
    ("dag_id", "task_id", "expected_error"),
    (
        pytest.param(
            "madeup_dag_id",
            "a",
            mock.call(mock.ANY, dag_id="madeup_dag_id", path="super_basic.py"),
            id="dag-not-found",
        ),
        pytest.param(
            "super_basic",
            "no-such-task",
            mock.call(mock.ANY, task_id="no-such-task", dag_id="super_basic", path="super_basic.py"),
            id="task-not-found",
        ),
    ),
)
def test_parse_not_found(test_dags_dir: Path, make_ti_context, dag_id, task_id, expected_error):
    """Check for nice error messages on dag not found."""
    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id=task_id,
            dag_id=dag_id,
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="super_basic.py",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    log = mock.Mock()

    with (
        patch.dict(
            os.environ,
            {
                "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
                    [
                        {
                            "name": "my-bundle",
                            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                            "kwargs": {"path": str(test_dags_dir), "refresh_interval": 1},
                        }
                    ]
                ),
            },
        ),
        pytest.raises(AirflowRescheduleException),
    ):
        parse(what, log)

    expected_error.kwargs["bundle"] = what.bundle_info
    log.error.assert_has_calls([expected_error])


def test_parse_not_found_does_not_reschedule_when_max_attempts_reached(test_dags_dir: Path, make_ti_context):
    """
    If the startup reschedule attempt limit is reached, parsing failures should not be rescheduled
    and should surface as a hard failure (SystemExit in the task runner process).
    """
    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="a",
            dag_id="madeup_dag_id",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="super_basic.py",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(task_reschedule_count=3),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    log = mock.Mock()

    with (
        conf_vars(
            {
                ("workers", "missing_dag_retries"): "3",
                ("workers", "missing_dag_retry_delay"): "60",
            }
        ),
        patch.dict(
            os.environ,
            {
                "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
                    [
                        {
                            "name": "my-bundle",
                            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                            "kwargs": {"path": str(test_dags_dir), "refresh_interval": 1},
                        }
                    ]
                ),
            },
        ),
        pytest.raises(SystemExit),
    ):
        parse(what, log)


@mock.patch("builtins.exit", side_effect=lambda code: (_ for _ in ()).throw(SystemExit(code)))
@mock.patch("airflow.sdk.execution_time.task_runner.startup")
@mock.patch("airflow.sdk.execution_time.task_runner.get_startup_details")
@mock.patch("airflow.sdk.execution_time.task_runner.CommsDecoder")
def test_main_sends_reschedule_task_when_startup_reschedules(
    mock_comms_decoder_cls, mock_get_startup_details, mock_startup, mock_exit, time_machine, make_ti_context
):
    """
    If startup raises AirflowRescheduleException, the task runner should report a RescheduleTask
    message to the supervisor and exit cleanly (code 0).
    """
    ts = datetime(2025, 1, 1, tzinfo=UTC)
    reschedule_date = ts + timedelta(seconds=60)

    mock_comms_instance = mock.Mock()
    mock_comms_instance.socket = None
    mock_comms_decoder_cls.__getitem__.return_value.return_value = mock_comms_instance
    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="my_task",
            dag_id="test_dag",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
            context_carrier={},
        ),
        dag_rel_path="",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )
    mock_get_startup_details.return_value = what
    mock_startup.side_effect = AirflowRescheduleException(reschedule_date=reschedule_date)

    # Move time
    time_machine.move_to(ts, tick=False)

    # Run & assert
    with pytest.raises(SystemExit) as exc:
        task_runner.main()

    assert exc.value.code == 0
    assert mock_comms_instance.mock_calls == [
        call.send(msg=RescheduleTask(reschedule_date=reschedule_date, end_date=ts))
    ]


@pytest.mark.parametrize(
    ("state", "error", "expect_error_status"),
    [
        (TaskInstanceState.FAILED, RuntimeError("boom"), True),
        (TaskInstanceState.SUCCESS, None, False),
    ],
)
@mock.patch("airflow.sdk.execution_time.task_runner.finalize")
@mock.patch("airflow.sdk.execution_time.task_runner.run")
@mock.patch("airflow.sdk.execution_time.task_runner.BundleVersionLock")
@mock.patch("airflow.sdk.execution_time.task_runner.startup")
@mock.patch("airflow.sdk.execution_time.task_runner.get_startup_details")
@mock.patch("airflow.sdk.execution_time.task_runner.CommsDecoder")
def test_main_marks_worker_span_error_on_failure(
    mock_comms_decoder_cls,
    mock_get_startup_details,
    mock_startup,
    mock_bundle_lock,
    mock_run,
    mock_finalize,
    make_ti_context,
    state,
    error,
    expect_error_status,
):
    """main() marks the worker span ERROR when run() reports a failure, and leaves it unset otherwise.

    run() funnels every failure into its returned ``error`` rather than re-raising, so the worker
    span never sees the exception via propagation; main() must set the status from that return value.
    """
    mock_comms_instance = mock.Mock()
    mock_comms_instance.socket = None
    mock_comms_decoder_cls.__getitem__.return_value.return_value = mock_comms_instance

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="my_task",
            dag_id="test_dag",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
            context_carrier={},
        ),
        dag_rel_path="",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )
    mock_get_startup_details.return_value = what

    ti = mock.Mock()
    ti.bundle_instance.name = "my-bundle"
    ti.bundle_instance.version = None
    ti._terminal_state_send_failed = False
    mock_startup.return_value = (ti, {}, mock.Mock())
    mock_run.return_value = (state, mock.Mock(), error)

    exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(exporter))
    t = provider.get_tracer("test")

    with mock.patch("airflow.sdk.execution_time.task_runner.tracer", t):
        task_runner.main()

    worker = {s.name: s for s in exporter.get_finished_spans()}["worker.my_task"]
    if expect_error_status:
        assert worker.status.status_code == trace.StatusCode.ERROR
        assert any(e.name == "exception" for e in worker.events)
    else:
        assert worker.status.status_code != trace.StatusCode.ERROR


def test_run_swallows_supervisor_terminal_send_failure(create_runtime_ti, mock_supervisor_comms):
    """
    When the supervisor rejects the terminal-state send (e.g. the server
    already moved the TI to a terminal state and returns 409), `run()` must
    not let that exception escape — the task body succeeded, so `run()` should
    still return (SUCCESS, msg, None) so `main()` can notify listeners with
    the correct local terminal state.
    """
    from airflow.sdk.execution_time.task_runner import run

    class TrivialOperator(BaseOperator):
        def execute(self, context):
            return "ok"

    task = TrivialOperator(task_id="trivial")
    runtime_ti = create_runtime_ti(task=task)
    context = runtime_ti.get_template_context()
    log = mock.MagicMock()

    # Let every send succeed except the terminal-state send — simulate the
    # server rejecting the SucceedTask with a 409-wrapped AirflowRuntimeError.
    def send_side_effect(msg=None, **kwargs):
        if isinstance(msg, SucceedTask):
            raise RuntimeError("409 invalid_state: previous_state=success")
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = send_side_effect

    # Must not raise.
    state, msg, error = run(runtime_ti, context, log)

    assert state == TaskInstanceState.SUCCESS
    assert isinstance(msg, SucceedTask)
    assert error is None


def test_run_signals_fail_closed_when_failure_terminal_send_fails(create_runtime_ti, mock_supervisor_comms):
    """
    When the task FAILS and the terminal-state send to the supervisor fails too
    (e.g. broken Unix socket / supervisor crashed / IPC channel dead), `run()`
    must signal to main() that the process should exit non-zero — otherwise
    the supervisor's `final_state` property defaults exit_code-0-with-no-
    terminal-state to SUCCESS, turning a transient IPC blip into a silent
    data-quality bug downstream.

    The signal is deferred to main() (via `_terminal_state_send_failed` on the
    ti) so finalize() still runs first — on_failure_callback / listener hooks /
    email_on_failure must observe the FAILED state before the process exits.
    """

    class FailingOperator(BaseOperator):
        def execute(self, context):
            raise RuntimeError("task body failed")

    task = FailingOperator(task_id="failing")
    runtime_ti = create_runtime_ti(task=task)
    context = runtime_ti.get_template_context()
    log = mock.MagicMock()

    # Let the terminal-state send raise an IPC-level failure.
    def send_side_effect(msg=None, **kwargs):
        if isinstance(msg, TaskState):
            raise BrokenPipeError("supervisor IPC broken")
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = send_side_effect

    # run() must not raise — fail-closed is signalled via the ti attribute
    # so main() can sys.exit(1) only after finalize() has run.
    state, _, _ = run(runtime_ti, context, log)

    assert state == TaskInstanceState.FAILED
    assert runtime_ti._terminal_state_send_failed is True


@pytest.mark.parametrize(
    ("state_when_send_fails", "should_fail_closed"),
    [
        (TaskInstanceState.SUCCESS, False),
        (TaskInstanceState.SKIPPED, False),
    ],
)
def test_run_does_not_signal_fail_closed_for_non_failed_states(
    create_runtime_ti, mock_supervisor_comms, state_when_send_fails, should_fail_closed
):
    """
    Only FAILED / UP_FOR_RETRY are fail-closed. SUCCESS is exempt (the existing
    409-rejection softening). SKIPPED is also exempt: supervisor's final_state
    misclassifies it either way, and exiting non-zero would map it to FAILED,
    which is strictly worse than the default mapping.
    """

    class Op(BaseOperator):
        def execute(self, context):
            if state_when_send_fails == TaskInstanceState.SKIPPED:
                raise AirflowSkipException("skip")
            return "ok"

    task = Op(task_id="op")
    runtime_ti = create_runtime_ti(task=task)
    context = runtime_ti.get_template_context()
    log = mock.MagicMock()

    def send_side_effect(msg=None, **kwargs):
        if isinstance(msg, (TaskState, SucceedTask)):
            raise BrokenPipeError("supervisor IPC broken")
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = send_side_effect

    state, _, _ = run(runtime_ti, context, log)

    assert state == state_when_send_fails
    assert getattr(runtime_ti, "_terminal_state_send_failed", False) is should_fail_closed


def test_task_span_is_child_of_dag_run_span(make_ti_context):
    """Full trace hierarchy: dag_run → task_run.my_task (API server) → worker.my_task (task runner)."""
    # Single provider shared by all spans so contexts are compatible.
    in_mem_exporter = InMemorySpanExporter()
    provider = TracerProvider(id_generator=OverrideableRandomIdGenerator())
    provider.add_span_processor(SimpleSpanProcessor(in_mem_exporter))

    # Step 1: create the dag run span and capture its carrier.
    dag_run_tracer = provider.get_tracer("dag_run")
    with dag_run_tracer.start_as_current_span("dag_run.test_dag") as dag_run_span:
        dag_run_carrier: dict[str, str] = {}
        TraceContextTextMapPropagator().inject(dag_run_carrier)
        dag_run_span_ctx = dag_run_span.get_span_context()

    # Step 2: derive the parent task span carrier (child of dag run), as the scheduler does.
    ti_model_tracer = provider.get_tracer("airflow.models.taskinstance")
    with mock.patch("airflow.models.taskinstance.tracer", ti_model_tracer):
        ti_carrier = new_task_run_carrier(dag_run_carrier)

    # Extract the parent task span context (the stable span ID stored in ti_carrier).
    parent_task_span_ctx = trace.get_current_span(
        context=TraceContextTextMapPropagator().extract(ti_carrier)
    ).get_span_context()

    # Step 3: build StartupDetails with ti.context_carrier = ti_carrier.
    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="my_task",
            dag_id="test_dag",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
            context_carrier=ti_carrier,
        ),
        dag_rel_path="",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    # Step 4: emit the worker span (task runner side).
    task_runner_tracer = provider.get_tracer("airflow.sdk.execution_time.task_runner")
    with mock.patch("airflow.sdk.execution_time.task_runner.tracer", task_runner_tracer):
        with _make_task_span(what):
            pass

    # Step 5: emit the parent task span (API server side, as happens on task completion).
    mock_ti = mock.MagicMock()
    mock_ti.dag_id = "test_dag"
    mock_ti.task_id = "my_task"
    mock_ti.run_id = "test_run"
    mock_ti.try_number = 1
    mock_ti.region_id = UUID(int=0)
    mock_ti.region_index = -1
    mock_ti.queued_dttm = None
    mock_ti.start_date = timezone.utcnow()
    mock_ti.dag_run.context_carrier = dag_run_carrier
    mock_ti.context_carrier = ti_carrier
    api_tracer = provider.get_tracer("airflow.api_fastapi.execution_api.routes.task_instances")
    resolver = mock.create_autospec(TaskCoordinateResolver, instance=True)
    resolver.public_map_index.return_value = -1
    with mock.patch("airflow.api_fastapi.execution_api.routes.task_instances.tracer", api_tracer):
        _emit_task_span(mock_ti, TaskInstanceState.SUCCESS, resolver=resolver)

    finished = in_mem_exporter.get_finished_spans()

    # task_run.my_task: emitted by API server, child of dag run, span_id == parent_task_span_ctx.span_id.
    task_spans = [s for s in finished if s.name == "task_run.my_task"]
    assert len(task_spans) == 1
    task_span = task_spans[0]
    assert task_span.parent is not None
    assert task_span.parent.span_id == dag_run_span_ctx.span_id
    assert task_span.context.span_id == parent_task_span_ctx.span_id

    # worker.my_task: created by task runner, child of the parent task span.
    worker_spans = [s for s in finished if s.name == "worker.my_task"]
    assert len(worker_spans) == 1
    assert worker_spans[0].parent is not None
    assert worker_spans[0].parent.span_id == parent_task_span_ctx.span_id

    # All spans share the same trace ID.
    assert {s.context.trace_id for s in finished} == {dag_run_span_ctx.trace_id}


def test_task_span_no_parent_when_no_context_carrier(make_ti_context):
    """When context_carrier is absent, the task span should be a root span (no parent)."""
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import SimpleSpanProcessor
    from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter

    in_mem_exporter = InMemorySpanExporter()
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(in_mem_exporter))

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="standalone_task",
            dag_id="test_dag",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
            context_carrier=None,
        ),
        dag_rel_path="",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    task_tracer = provider.get_tracer("airflow.sdk.execution_time.task_runner")
    with mock.patch("airflow.sdk.execution_time.task_runner.tracer", task_tracer):
        with _make_task_span(what):
            pass

    finished = in_mem_exporter.get_finished_spans()
    assert len(finished) == 1
    assert finished[0].parent is None


# The trace and parent ids from the W3C Trace Context specification's traceparent example; the trailing
# flags byte is 00, "not sampled".
UNSAMPLED_TRACE_ID = 0x4BF92F3577B34DA6A3CE929D0E0E4736
UNSAMPLED_CARRIER = {"traceparent": f"00-{UNSAMPLED_TRACE_ID:032x}-00f067aa0ba902b7-00"}


def _make_startup_with_carrier(make_ti_context, carrier: dict[str, str]) -> StartupDetails:
    return StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="my_task",
            dag_id="test_dag",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
            context_carrier=carrier,
        ),
        dag_rel_path="",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )


def test_with_no_tracer_provider_an_unsampled_parent_is_not_made_current(make_ti_context):
    """A span the task code starts under its own provider must not inherit "not sampled"."""
    task_code_exporter = InMemorySpanExporter()
    task_code_provider = TracerProvider()
    task_code_provider.add_span_processor(SimpleSpanProcessor(task_code_exporter))

    with (
        mock.patch("airflow.sdk.execution_time.task_runner.tracer", trace.NoOpTracer()),
        mock.patch.object(trace, "get_tracer_provider", return_value=trace.ProxyTracerProvider()),
        _make_task_span(_make_startup_with_carrier(make_ti_context, UNSAMPLED_CARRIER)),
    ):
        current = trace.get_current_span().get_span_context()
        with task_code_provider.get_tracer("agent_framework").start_as_current_span("agent run"):
            pass

    assert not current.is_valid
    recorded = task_code_exporter.get_finished_spans()
    assert [span.name for span in recorded] == ["agent run"]
    assert recorded[0].parent is None


def test_with_a_tracer_provider_installed_the_dag_runs_sampling_decision_holds(make_ti_context):
    """Core tracing or auto-instrumentation installed a provider: the run was sampled out, so stay out."""
    installed = TracerProvider()
    task_code_exporter = InMemorySpanExporter()
    installed.add_span_processor(SimpleSpanProcessor(task_code_exporter))

    with (
        mock.patch("airflow.sdk.execution_time.task_runner.tracer", installed.get_tracer("airflow")),
        mock.patch.object(trace, "get_tracer_provider", return_value=installed),
        _make_task_span(_make_startup_with_carrier(make_ti_context, UNSAMPLED_CARRIER)),
    ):
        with installed.get_tracer("agent_framework").start_as_current_span("agent run"):
            pass

    assert task_code_exporter.get_finished_spans() == ()


def test_parse_module_in_bundle_root(tmp_path: Path, make_ti_context):
    """Check that the bundle path is added to sys.path, so Dags can import shared modules."""
    tmp_path.joinpath("util.py").write_text("NAME = 'dag_name'")

    dag1_path = tmp_path.joinpath("path_test.py")
    dag1_code = """
    from util import NAME
    from airflow.sdk import DAG
    from airflow.sdk.bases.operator import BaseOperator
    with DAG(NAME):
        BaseOperator(task_id="a")
    """
    dag1_path.write_text(textwrap.dedent(dag1_code))

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="a",
            dag_id="dag_name",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="path_test.py",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    with patch.dict(
        os.environ,
        {
            "AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST": json.dumps(
                [
                    {
                        "name": "my-bundle",
                        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                        "kwargs": {"path": str(tmp_path), "refresh_interval": 1},
                    }
                ]
            ),
        },
    ):
        ti = parse(what, mock.Mock())

    assert ti.task.dag.dag_id == "dag_name"


@pytest.mark.parametrize(
    ("use_startup", "expected_dag_id", "expected_task_id"),
    [
        pytest.param(True, "expected_dag", "my_task", id="startup"),
        pytest.param(False, None, None, id="parse"),
    ],
)
@mock.patch("airflow.sdk.execution_time.task_runner.get_listener_manager")
@mock.patch("airflow.dag_processing.dagbag.BundleDagBag")
@mock.patch("airflow.sdk.execution_time.bundles.DagBundlesManager")
def test_bundle_initialize_parsing_context(
    mock_manager_cls,
    mock_bag_cls,
    mock_listener_manager,
    use_startup,
    expected_dag_id,
    expected_task_id,
    make_ti_context,
    tmp_path: Path,
    monkeypatch,
):
    from airflow.sdk import get_parsing_context
    from airflow.sdk.definitions.context import (
        _AIRFLOW_PARSING_CONTEXT_DAG_ID,
        _AIRFLOW_PARSING_CONTEXT_TASK_ID,
    )

    captured: dict[str, str | None] = {}
    mock_bundle = mock.Mock()
    mock_bundle.path = tmp_path

    def capture_parsing_context():
        ctx = get_parsing_context()
        captured["dag_id"] = ctx.dag_id
        captured["task_id"] = ctx.task_id

    mock_bundle.initialize.side_effect = capture_parsing_context
    mock_manager = mock_manager_cls.return_value
    mock_manager.get_bundle.return_value = mock_bundle

    with DAG("expected_dag") as dag:
        BaseOperator(task_id="my_task")
    mock_bag_cls.return_value.dags = {"expected_dag": dag}

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="my_task",
            dag_id="expected_dag",
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="dag.py",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    monkeypatch.delenv(_AIRFLOW_PARSING_CONTEXT_DAG_ID, raising=False)
    monkeypatch.delenv(_AIRFLOW_PARSING_CONTEXT_TASK_ID, raising=False)

    if use_startup:
        startup(what)
    else:
        parse(what, mock.Mock())

    assert captured == {"dag_id": expected_dag_id, "task_id": expected_task_id}
    mock_bundle.initialize.assert_called_once()


class NativeDagImporter(CoordinatorDagImporter):
    coordinator_classpath = f"{__name__}.NativeCoordinator"
    artifact_suffix = ".native"
    supported_extensions = [".native"]

    def get_source_code(self, definition):
        return DagSourceCode(source_code=definition.read_text(), language="native")


@attrs.define(kw_only=True)
class NativeCoordinator(SubprocessCoordinator):
    """A coordinator of the runtime whose Dag importer claims ``.native`` files in every bundle."""


NATIVE_COORDINATOR_SPEC = {"classpath": f"{__name__}.NativeCoordinator", "kwargs": {}}


@pytest.fixture
def native_dag_startup(tmp_path: Path, make_ti_context):
    tmp_path.joinpath("dag.native").write_text("{}")
    bundle_config = [
        {
            "name": "my-bundle",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(tmp_path), "refresh_interval": 1},
        }
    ]
    with (
        mock.patch(
            "airflow.sdk.coordinators._dag_importer.COORDINATOR_DAG_IMPORTERS",
            (f"{__name__}.NativeDagImporter",),
        ),
        conf_vars(
            {
                ("dag_processor", "dag_bundle_config_list"): json.dumps(bundle_config),
                ("sdk", "coordinators"): json.dumps({"native": NATIVE_COORDINATOR_SPEC}),
            }
        ),
    ):
        yield StartupDetails(
            ti=TaskInstance(
                id=uuid7(),
                task_id="a",
                dag_id="native_dag",
                run_id="c",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            dag_rel_path="dag.native",
            bundle_info=BundleInfo(name="my-bundle", version=None),
            ti_context=make_ti_context(),
            start_date=timezone.utcnow(),
            sentry_integration="",
        )


@patch("airflow.dag_processing.dagbag.BundleDagBag", autospec=True)
def test_parse_fails_a_task_of_a_native_dag_without_retries(
    mock_bag, native_dag_startup, mock_supervisor_comms, time_machine
):
    instant = timezone.datetime(2024, 11, 22)
    time_machine.move_to(instant, tick=False)
    log = mock.Mock()

    with pytest.raises(SystemExit) as ctx:
        parse(native_dag_startup, log)

    assert ctx.value.code == 0
    mock_bag.assert_not_called()
    mock_supervisor_comms.send.assert_called_once_with(
        TaskState(state=TaskInstanceState.FAILED, end_date=instant)
    )
    log.error.assert_called_once_with(
        "This task belongs to a native Lang-SDK Dag and cannot run in Python. Give the Dag's tasks "
        "their own queue and route it to a %s in [sdk] queue_to_coordinator",
        "NativeCoordinator",
        dag_id="native_dag",
        task_id="a",
        queue="default",
        path="dag.native",
    )


class _StoreXCom(SerializeValueOnlyXCom):
    @classmethod
    def store_value(cls, coordinate, key, value):
        return value


def _make_dag(with_loop: bool) -> DAG:
    @task_group
    def body():
        BaseOperator(task_id="work")

    with DAG("xcom_backend_check", schedule=None) as dag:
        if with_loop:
            create_loop(body, max_iterations=2)
        else:
            body()
    return dag


@pytest.mark.parametrize(
    ("backend", "with_loop"),
    [
        pytest.param(SerializeValueOnlyXCom, False, id="legacy-without-loop"),
        pytest.param(_StoreXCom, True, id="store-value-with-loop"),
    ],
)
def test_check_xcom_backend_supports_loops_accepts(backend, with_loop, monkeypatch):
    monkeypatch.setattr("airflow.sdk.execution_time.task_runner.XCom", backend)

    check_xcom_backend_supports_loops(_make_dag(with_loop))


def test_check_xcom_backend_supports_loops_rejects_legacy_backend_in_loop_dag(monkeypatch):
    monkeypatch.setattr("airflow.sdk.execution_time.task_runner.XCom", SerializeValueOnlyXCom)

    with pytest.raises(TypeError, match="uses a loop"):
        check_xcom_backend_supports_loops(_make_dag(with_loop=True))


@patch("airflow.dag_processing.dagbag.BundleDagBag", autospec=True)
def test_parse_exits_non_zero_when_the_failure_cannot_be_reported(
    mock_bag, native_dag_startup, mock_supervisor_comms
):
    mock_supervisor_comms.send.side_effect = ConnectionError("supervisor gone")

    with pytest.raises(SystemExit, match="1"):
        parse(native_dag_startup, mock.Mock())


@patch("airflow.dag_processing.dagbag.BundleDagBag", autospec=True)
def test_parse_fails_a_task_of_a_native_dag_when_several_coordinators_could_parse_it(
    mock_bag, native_dag_startup, mock_supervisor_comms
):
    coordinators = {"first": NATIVE_COORDINATOR_SPEC, "second": NATIVE_COORDINATOR_SPEC}
    log = mock.Mock()

    with conf_vars({("sdk", "coordinators"): json.dumps(coordinators)}), pytest.raises(SystemExit):
        parse(native_dag_startup, log)

    mock_bag.assert_not_called()
    assert log.error.call_args.args[1] == "NativeCoordinator"


@pytest.mark.usefixtures("native_dag_startup")
@pytest.mark.parametrize(
    ("file_name", "expected"),
    [("dag.native", True), ("dag.py", False), ("dag.pyc", False), ("dags.zip", False)],
)
def test_find_native_dag_importer(file_name, expected):
    importer = _find_native_dag_importer(f"/bundle/{file_name}", "my-bundle")

    assert isinstance(importer, NativeDagImporter) is expected


@pytest.mark.usefixtures("native_dag_startup")
@patch("airflow.sdk.coordinators._dag_importer.COORDINATOR_DAG_IMPORTERS", ("nonexistent.module.Importer",))
def test_find_native_dag_importer_when_the_importers_cannot_be_built():
    assert _find_native_dag_importer("/bundle/dag.native", "my-bundle") is None


@pytest.mark.parametrize("use_queues", [False, True])
def test_run_deferred_basic(time_machine, create_runtime_ti, mock_supervisor_comms, use_queues: bool):
    """Test that a task can transition to a deferred state."""
    from airflow.providers.standard.sensors.date_time import DateTimeSensorAsync

    task_queue = "fake_q"
    deferred_queue = task_queue if use_queues else None
    # Use the time machine to set the current time
    instant = timezone.datetime(2024, 11, 22)
    with conf_vars({("triggerer", "queues_enabled"): str(use_queues)}):
        task = DateTimeSensorAsync(
            task_id="async",
            target_time=str(instant + timedelta(seconds=3)),
            poke_interval=60,
            timeout=600,
            queue=task_queue,
        )
        time_machine.move_to(instant, tick=False)

        # Expected DeferTask, it is constructed by _defer_task from exception and is sent to supervisor
        expected_defer_task = DeferTask(
            state="deferred",
            classpath="airflow.providers.standard.triggers.temporal.DateTimeTrigger",
            trigger_kwargs={
                "moment": {
                    "__classname__": "pendulum.datetime.DateTime",
                    "__version__": 2,
                    "__data__": {
                        "timestamp": 1732233603.0,
                        "tz": {
                            "__classname__": "builtins.tuple",
                            "__version__": 1,
                            "__data__": ["UTC", "pendulum.tz.timezone.Timezone", 1, True],
                        },
                    },
                },
                "end_from_trigger": False,
            },
            trigger_timeout=None,
            queue=deferred_queue,
            next_method="execute_complete",
            next_kwargs={},
            rendered_map_index=None,
            type="DeferTask",
        )

        # Run the task
        ti = create_runtime_ti(dag_id="basic_deferred_run", task=task)
        ti.queue = task_queue
        run(ti, context=ti.get_template_context(), log=mock.MagicMock())

        assert ti.state == TaskInstanceState.DEFERRED

        # send will only be called when the TaskDeferred exception is raised
        mock_supervisor_comms.send.assert_any_call(expected_defer_task)


class FakeEventTrigger(BaseEventTrigger):
    """Fake event trigger class for testing"""

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return ("tests.task_sdk.execution_time.test_task_runner.FakeEventTrigger", {})

    async def run(self):
        yield TriggerEvent(True)


@conf_vars({("triggerer", "queues_enabled"): "True"})
@pytest.mark.parametrize(
    ("mock_trigger", "expected_trigger_queue"),
    [
        (SuccessTrigger(kwargs={}), "task_q_test"),
        (FakeEventTrigger(kwarg={}), None),
        (
            CallbackTrigger(
                callback_path="classpath.test_callback",
                callback_kwargs={"message": "test_msg", "context": {"dag_run": "test"}},
            ),
            None,
        ),
    ],
)
def test_defer_task_queue_assignment(
    create_runtime_ti, mock_trigger: BaseTrigger, expected_trigger_queue: str | None
) -> None:
    """Ensure `_defer_task` will only pass along the task instance's queue to the trigger message when expected."""
    from airflow.providers.standard.operators.empty import EmptyOperator

    task = EmptyOperator(task_id="empty_trig_queue_test", queue="dag_file_q")
    runtime_ti = create_runtime_ti(dag_id="deferred_run", task=task)
    # A cluster policy can move the task instance off the queue its Dag file sets.
    runtime_ti.queue = "task_q_test"
    actual_msg, actual_state = _defer_task(
        defer=TaskDeferred(trigger=mock_trigger, method_name="foo"), ti=runtime_ti, log=mock.MagicMock()
    )
    assert isinstance(actual_msg, DeferTask)
    assert actual_state == TaskInstanceState.DEFERRED
    actual_queue = actual_msg.queue
    assert actual_queue == expected_trigger_queue, (
        f"Expected DeferTask's queue value to be {expected_trigger_queue}, but got {actual_queue}"
    )


@pytest.mark.parametrize(
    ("should_retry", "expected_state"),
    [
        (True, TaskInstanceState.UP_FOR_RETRY),
        (False, TaskInstanceState.FAILED),
    ],
)
def test_defer_with_unserializable_kwargs_honours_retries_and_callbacks(
    should_retry, expected_state, create_runtime_ti, mock_supervisor_comms
):
    """
    A task that defers with a non-serializable ``next_kwargs`` value must fail like any
    other task, rather than taking the whole run down.

    ``_defer_task`` runs ``serde_serialize`` on the deferral kwargs, which raises
    ``TypeError`` for anything it has no serializer for (a file handle, a client object,
    a lambda). That raise happens inside ``run()``'s ``except TaskDeferred`` handler, so
    before the fix it escaped ``run()`` without evaluating retries or running callbacks,
    skipping the retry decision and callbacks even without involving the API server at
    all.
    """
    callbacks_run = []

    class _DeferWithBadKwargs(BaseOperator):
        def execute(self, context):
            raise TaskDeferred(
                trigger=DateTimeTrigger(moment=timezone.datetime(2024, 11, 22)),
                method_name="next",
                # A live handle is the realistic version of this mistake.
                kwargs={"client": object()},
            )

    task = _DeferWithBadKwargs(
        task_id="defer_bad_kwargs",
        on_failure_callback=lambda context: callbacks_run.append("failure"),
        on_retry_callback=lambda context: callbacks_run.append("retry"),
    )
    ti = create_runtime_ti(
        dag_id="test_defer_with_unserializable_kwargs",
        run_id="test_run",
        task=task,
        should_retry=should_retry,
    )

    log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
    context = ti.get_template_context()

    state, _, error = run(ti, context, log)

    assert state == expected_state
    assert isinstance(error, TypeError)

    context["exception"] = error
    finalize(ti, state, context, log, error)

    assert callbacks_run == ["retry" if should_retry else "failure"]


def test_handler_failure_keeps_non_retryable_exceptions_non_retryable(
    create_runtime_ti, mock_supervisor_comms
):
    """
    A handler that raises a non-retryable exception must still fail without retrying.

    `AirflowFailException` means "do not retry" wherever it is raised. Routing handler
    failures through `_handle_current_task_failed` would consult the retry count instead
    and hand back UP_FOR_RETRY, so `_handle_handler_failure` keeps the main chain's
    classification for these types.
    """

    class _FailingTrigger(DateTimeTrigger):
        def serialize(self):
            raise AirflowFailException("trigger cannot be serialized, do not retry")

    class _DeferWithFailingTrigger(BaseOperator):
        def execute(self, context):
            raise TaskDeferred(
                trigger=_FailingTrigger(moment=timezone.datetime(2024, 11, 22)),
                method_name="next",
            )

    task = _DeferWithFailingTrigger(task_id="defer_fail_exc")
    # Retries are available; the exception type must still win.
    ti = create_runtime_ti(
        dag_id="test_handler_failure_non_retryable",
        run_id="test_run",
        task=task,
        should_retry=True,
    )

    log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)

    state, msg, error = run(ti, ti.get_template_context(), log)

    assert state == TaskInstanceState.FAILED
    assert isinstance(msg, TaskState)
    assert isinstance(error, AirflowFailException)


def test_handler_failure_lets_keyboard_interrupt_propagate(create_runtime_ti, mock_supervisor_comms):
    """
    A ``KeyboardInterrupt`` inside a handler must reach ``main()``, not become a task failure.

    The supervisor's default termination signal is SIGINT, so swallowing it here would
    convert an operator-initiated kill into an ordinary retry.
    """

    class _InterruptingTrigger(DateTimeTrigger):
        def serialize(self):
            raise KeyboardInterrupt

    class _DeferWithInterrupt(BaseOperator):
        def execute(self, context):
            raise TaskDeferred(
                trigger=_InterruptingTrigger(moment=timezone.datetime(2024, 11, 22)),
                method_name="next",
            )

    task = _DeferWithInterrupt(task_id="defer_interrupt")
    ti = create_runtime_ti(dag_id="test_handler_interrupt", run_id="test_run", task=task)

    log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)

    with pytest.raises(KeyboardInterrupt):
        run(ti, ti.get_template_context(), log)


def test_handler_failure_fails_closed_when_failure_path_also_fails(create_runtime_ti, mock_supervisor_comms):
    """
    If the failure path itself raises, `run()` must still return a terminal state.

    A `retry_policy` is user code and `RetryDecision` is an unvalidated dataclass, so a
    policy handing back `retry_delay=30` (seconds, rather than a `timedelta`) reaches
    `_finalize_task_failure`, which calls `.total_seconds()` on it. That `AttributeError`
    is raised outside `_evaluate_retry_policy`'s own error handling, so it propagates out
    of the failure path. Re-entering that path with its own exception would fail the same
    way and escape `run()`, losing the callbacks this handling exists to preserve.
    """

    class _BadDelayPolicy(RetryPolicy):
        def evaluate(self, exception, try_number, max_tries, context=None):
            # Seconds as an int, not a timedelta.
            return RetryDecision(action=RetryAction.RETRY, retry_delay=30)

    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    task = _AlwaysFails(task_id="bad_delay_policy", retry_policy=_BadDelayPolicy())
    ti = create_runtime_ti(
        dag_id="test_handler_double_fault",
        run_id="test_run",
        task=task,
        should_retry=True,
    )

    log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)

    state, msg, error = run(ti, ti.get_template_context(), log)

    assert state == TaskInstanceState.FAILED
    assert isinstance(msg, TaskState)
    assert msg.state == TaskInstanceState.FAILED
    # The terminal state must actually reach the supervisor, not merely be returned.
    assert any(call.kwargs.get("msg") is msg for call in mock_supervisor_comms.send.call_args_list)
    # `error` is the exception that actually ended the run, so a callback sees the broken
    # policy rather than a misleadingly clean task error. The task's own failure stays
    # reachable on the implicit exception chain.
    assert isinstance(error, AttributeError)
    assert isinstance(error.__context__, RuntimeError)


def test_handler_failure_counts_the_failure_once(create_runtime_ti, mock_supervisor_comms):
    """
    One failure is one increment, even when the failure path runs twice.

    The first pass through `_finalize_task_failure` records the counters before the broken
    retry delay makes it raise, so counting again on the second pass would report two
    failures for a single task run.
    """

    class _BadDelayPolicy(RetryPolicy):
        def evaluate(self, exception, try_number, max_tries, context=None):
            return RetryDecision(action=RetryAction.RETRY, retry_delay=30)

    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    task = _AlwaysFails(task_id="count_once", retry_policy=_BadDelayPolicy())
    ti = create_runtime_ti(
        dag_id="test_handler_failure_counts_once",
        run_id="test_run",
        task=task,
        should_retry=True,
    )

    log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
    stats_backend = mock.MagicMock(spec=StatsLogger)

    with mock.patch("airflow.sdk.execution_time.task_runner.stats", stats_backend):
        run(ti, ti.get_template_context(), log)

    counted = [call.args[0] for call in stats_backend.incr.call_args_list if call.args]
    assert counted.count("ti_failures") == 1
    assert counted.count("operator_failures") == 1


def test_retry_policy_fail_persists_reason(create_runtime_ti, mock_supervisor_comms):
    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    task = _AlwaysFails(
        task_id="fail_with_reason",
        retries=2,
        retry_policy=ExceptionRetryPolicy(
            rules=[RetryRule(exception=RuntimeError, action=RetryAction.FAIL, reason="do not retry")]
        ),
    )
    ti = create_runtime_ti(task=task)

    state, msg, error = run(ti, ti.get_template_context(), mock.MagicMock())

    assert state == TaskInstanceState.FAILED
    assert isinstance(msg, TaskState)
    assert msg.retry_reason == "do not retry"


@pytest.mark.parametrize(
    ("task_id", "retries", "try_number"),
    [
        pytest.param("retry_exhausted", 2, 3, id="budget-exhausted"),
        # `retries` defaults to 0, so this branch is reached on the very first attempt.
        pytest.param("retry_no_budget", 0, 1, id="no-budget-configured"),
    ],
)
def test_retry_policy_retry_without_budget_persists_policy_reason(
    create_runtime_ti, mock_supervisor_comms, task_id, retries, try_number
):
    """A policy-chosen RETRY that cannot run fails, recording the reason with no counts appended."""

    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    task = _AlwaysFails(
        task_id=task_id,
        retries=retries,
        retry_policy=ExceptionRetryPolicy(
            rules=[RetryRule(exception=RuntimeError, action=RetryAction.RETRY, reason="rate limit")]
        ),
    )
    ti = create_runtime_ti(task=task, try_number=try_number)

    state, msg, error = run(ti, ti.get_template_context(), mock.MagicMock())

    assert state == TaskInstanceState.FAILED
    assert isinstance(msg, TaskState)
    assert msg.retry_reason == "rate limit"


def test_retry_policy_retry_exhausted_reason_is_truncated(create_runtime_ti, mock_supervisor_comms):
    """A long reason is truncated to the column width."""

    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    long_reason = "z" * 600
    task = _AlwaysFails(
        task_id="retry_exhausted_long_reason",
        retries=2,
        retry_policy=ExceptionRetryPolicy(
            rules=[RetryRule(exception=RuntimeError, action=RetryAction.RETRY, reason=long_reason)]
        ),
    )
    ti = create_runtime_ti(task=task, try_number=3)

    state, msg, error = run(ti, ti.get_template_context(), mock.MagicMock())

    assert state == TaskInstanceState.FAILED
    assert isinstance(msg, TaskState)
    assert msg.retry_reason == "z" * 500


@pytest.mark.enable_redact
def test_retry_policy_reason_is_redacted_in_the_worker(create_runtime_ti, mock_supervisor_comms):
    """The reason is masked where mask_secret() registered the value, not in the API server."""
    _secrets_masker().add_mask("hunter2", None)

    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("403 Forbidden: token hunter2 expired")

    class _EchoPolicy(RetryPolicy):
        def evaluate(self, exception, try_number, max_tries, context=None):
            return RetryDecision(action=RetryAction.FAIL, reason=f"auth: {exception}")

    task = _AlwaysFails(task_id="redacted_reason", retries=2, retry_policy=_EchoPolicy())
    ti = create_runtime_ti(task=task)

    state, msg, error = run(ti, ti.get_template_context(), mock.MagicMock())

    assert state == TaskInstanceState.FAILED
    assert isinstance(msg, TaskState)
    assert msg.retry_reason == "auth: 403 Forbidden: token *** expired"


def test_plain_retries_exhausted_has_no_reason(create_runtime_ti, mock_supervisor_comms):
    """Without a retry policy, exhausting the retry budget must not synthesize a reason."""

    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    task = _AlwaysFails(task_id="plain_exhausted", retries=2)
    ti = create_runtime_ti(task=task, try_number=3)

    state, msg, error = run(ti, ti.get_template_context(), mock.MagicMock())

    assert state == TaskInstanceState.FAILED
    assert isinstance(msg, TaskState)
    assert msg.retry_reason is None


def test_run_downstream_skipped(mocked_parse, create_runtime_ti, mock_supervisor_comms, listener_manager):
    listener = TestTaskRunnerCallsListeners.CustomListener()
    listener_manager(listener)

    class CustomOperator(BaseOperator):
        def execute(self, context):
            raise DownstreamTasksSkipped(tasks=["task1", "task2"])

    task = CustomOperator(
        task_id="test_task_runner_calls_listeners_skipped", do_xcom_push=True, multiple_outputs=True
    )
    ti = create_runtime_ti(task=task)

    context = ti.get_template_context()
    log = mock.MagicMock()
    run(ti, context=context, log=log)
    finalize(ti, context=context, log=mock.MagicMock(), state=TaskInstanceState.SUCCESS)

    assert listener.state == [TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS]
    log.info.assert_called_with("Skipping downstream tasks.")
    mock_supervisor_comms.send.assert_any_call(
        SkipDownstreamTasks(tasks=["task1", "task2"], type="SkipDownstreamTasks")
    )


def test_run_emits_endgroup_before_execute(create_runtime_ti, mock_supervisor_comms):
    """::endgroup:: is emitted to close the pre-execute log group just before execute() runs."""
    call_order: list[str] = []

    class TrackingOperator(BaseOperator):
        def execute(self, context):
            call_order.append("execute")

    task = TrackingOperator(task_id="tracking_task")
    ti = create_runtime_ti(task=task)
    log = mock.MagicMock(spec=["info", "debug", "warning", "error", "exception", "bind"])

    def tracking_info(msg, *args, **kwargs):
        if msg == "::endgroup::":
            call_order.append("::endgroup::")

    log.info.side_effect = tracking_info

    run(ti, context=ti.get_template_context(), log=log)

    assert "::endgroup::" in call_order, "::endgroup:: was never emitted"
    assert "execute" in call_order, "execute() was never called"
    assert call_order.index("::endgroup::") < call_order.index("execute")


def test_run_emits_post_execute_group_before_xcom_push(create_runtime_ti, mock_supervisor_comms):
    """::group::Post Execute is opened before 'Pushing xcom' so the push appears inside the group."""
    call_order: list[str] = []

    class ReturningOperator(BaseOperator):
        def execute(self, context):
            return "some_value"

    task = ReturningOperator(task_id="returning_task")
    ti = create_runtime_ti(task=task)
    log = mock.MagicMock(spec=["info", "debug", "warning", "error", "exception", "bind"])

    def tracking_info(msg, *args, **kwargs):
        if msg in ("::group::Post Execute", "Pushing xcom"):
            call_order.append(msg)

    log.info.side_effect = tracking_info

    run(ti, context=ti.get_template_context(), log=log)

    assert "::group::Post Execute" in call_order
    assert "Pushing xcom" in call_order
    assert call_order.index("::group::Post Execute") < call_order.index("Pushing xcom")


def test_retry_policy_decision_logged_outside_post_execute_group(create_runtime_ti, mock_supervisor_comms):
    """The retry policy decision log line closes the 'Post Execute' group instead of nesting inside it."""
    call_order: list[str] = []
    tracked = {"::group::Post Execute", "::endgroup::", "Retry policy decision"}

    class _FailPolicy(RetryPolicy):
        def evaluate(self, exception, try_number, max_tries, context=None):
            return RetryDecision(action=RetryAction.FAIL, reason="auth error, do not retry")

    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    task = _AlwaysFails(task_id="fail_policy_task", retry_policy=_FailPolicy())
    ti = create_runtime_ti(task=task, should_retry=True)
    log = mock.MagicMock(spec=["info", "debug", "warning", "error", "exception", "bind"])

    def tracking_info(msg, *args, **kwargs):
        if msg in tracked:
            call_order.append(msg)

    log.info.side_effect = tracking_info

    state, msg, error = run(ti, context=ti.get_template_context(), log=log)
    finalize(ti, state=state, context=ti.get_template_context(), log=log)

    # No reopened "Post Execute", only finalize() ::endgroup:: follows the retry policy decision.
    assert call_order == [
        "::endgroup::",
        "::group::Post Execute",
        "::endgroup::",
        "Retry policy decision",
        "::endgroup::",
    ]


def test_exhausted_logs_about_retry_policy_decision(create_runtime_ti, mock_supervisor_comms):
    class _AlwaysFails(BaseOperator):
        def execute(self, context):
            raise RuntimeError("boom")

    task = _AlwaysFails(
        task_id="retry_exhausted_logging",
        retries=2,
        retry_policy=ExceptionRetryPolicy(
            rules=[RetryRule(exception=RuntimeError, action=RetryAction.RETRY, reason="rate limit")]
        ),
    )
    ti = create_runtime_ti(task=task, try_number=3)
    log = mock.MagicMock(spec=["info", "debug", "warning", "error", "exception", "bind"])

    run(ti, context=ti.get_template_context(), log=log)

    events = [call.args[0] for call in log.info.call_args_list if call.args]
    assert events.count("Retry policy decision") == 1
    assert log.info.call_args_list[-1] == mock.call(
        "Retry policy requested a retry but no attempts remain",
        reason="rate limit",
        try_number=3,
        max_tries=2,
    )


class _CapacityError(Exception):
    """Stands in for a cluster rejecting a pod because its resource quota is full."""


class _NoCapacityTask(BaseOperator):
    def execute(self, context):
        raise _CapacityError("exceeded quota")


def _reschedule_policy(retry_delay: timedelta | None = timedelta(minutes=10), **bounds):
    return ExceptionRetryPolicy(
        rules=[
            RetryRule(
                exception=_CapacityError,
                action=RetryAction.RESCHEDULE,
                retry_delay=retry_delay,
                reason="cluster full",
                **bounds,
            )
        ]
    )


@pytest.mark.parametrize(
    ("bounds", "task_reschedule_count", "first_rescheduled_ago"),
    [
        pytest.param({"max_reschedules": 3}, 0, timedelta(0), id="first-failure"),
        pytest.param({"max_reschedules": 3}, 2, timedelta(minutes=20), id="below-max-reschedules"),
        pytest.param(
            {"reschedule_timeout": timedelta(hours=1)}, 2, timedelta(minutes=20), id="within-timeout"
        ),
    ],
)
def test_retry_policy_reschedule_does_not_use_a_retry(
    time_machine,
    create_runtime_ti,
    mock_supervisor_comms,
    bounds,
    task_reschedule_count,
    first_rescheduled_ago,
):
    """RESCHEDULE within its bounds reschedules the try, even with no retries configured."""
    now = datetime(2026, 10, 14, 9, 0, tzinfo=UTC)
    time_machine.move_to(now, tick=False)
    task = _NoCapacityTask(task_id="no_capacity", retries=0, retry_policy=_reschedule_policy(**bounds))
    ti = create_runtime_ti(task=task, task_reschedule_count=task_reschedule_count)
    ti._ti_context_from_server.first_task_reschedule_start_date = now - first_rescheduled_ago

    state, msg, error = run(ti, ti.get_template_context(), structlog.get_logger())

    assert state == TaskInstanceState.UP_FOR_RESCHEDULE
    assert msg == RescheduleTask(reschedule_date=now + timedelta(minutes=10), end_date=now)


def test_retry_policy_reschedule_without_delay_uses_the_task_retry_delay(
    time_machine, create_runtime_ti, mock_supervisor_comms
):
    now = datetime(2026, 10, 14, 9, 0, tzinfo=UTC)
    time_machine.move_to(now, tick=False)
    task = _NoCapacityTask(
        task_id="no_capacity",
        retry_delay=timedelta(minutes=7),
        retry_policy=_reschedule_policy(retry_delay=None, max_reschedules=3),
    )
    ti = create_runtime_ti(task=task)

    state, msg, error = run(ti, ti.get_template_context(), structlog.get_logger())

    assert state == TaskInstanceState.UP_FOR_RESCHEDULE
    assert msg.reschedule_date == now + timedelta(minutes=7)


@pytest.mark.parametrize(
    ("bounds", "task_reschedule_count", "first_rescheduled_ago", "limit"),
    [
        pytest.param(
            {"max_reschedules": 3}, 3, timedelta(minutes=30), "max_reschedules=3", id="max-reschedules"
        ),
        pytest.param(
            {"reschedule_timeout": timedelta(hours=1)},
            5,
            timedelta(hours=2),
            "reschedule_timeout=1:00:00",
            id="reschedule-timeout",
        ),
    ],
)
@pytest.mark.parametrize(
    ("retries", "expected_state", "expected_msg"),
    [
        pytest.param(
            1,
            TaskInstanceState.UP_FOR_RETRY,
            lambda now, reason: RetryTask(end_date=now, retry_reason=reason),
            id="retry-left",
        ),
        pytest.param(
            0,
            TaskInstanceState.FAILED,
            lambda now, reason: TaskState(state=TaskInstanceState.FAILED, end_date=now, retry_reason=reason),
            id="no-retry-left",
        ),
    ],
)
def test_retry_policy_reschedule_past_its_bound_applies_the_standard_retry_logic(
    time_machine,
    create_runtime_ti,
    mock_supervisor_comms,
    bounds,
    task_reschedule_count,
    first_rescheduled_ago,
    limit,
    retries,
    expected_state,
    expected_msg,
):
    """Past its bound the task retries on its own retry_delay, not the reschedule delay, or fails."""
    now = datetime(2026, 10, 14, 9, 0, tzinfo=UTC)
    time_machine.move_to(now, tick=False)
    task = _NoCapacityTask(task_id="no_capacity", retries=retries, retry_policy=_reschedule_policy(**bounds))
    ti = create_runtime_ti(task=task, task_reschedule_count=task_reschedule_count)
    ti._ti_context_from_server.first_task_reschedule_start_date = now - first_rescheduled_ago

    state, msg, error = run(ti, ti.get_template_context(), structlog.get_logger())

    assert state == expected_state
    assert msg == expected_msg(now, f"Reschedule limit reached ({limit}): cluster full")


def test_retry_policy_reschedule_runs_no_failure_callbacks_or_metrics(
    create_runtime_ti, mock_supervisor_comms
):
    """A reschedule is waiting, not failing: no retry or failure callback runs and no failure is counted."""
    called = []
    task = _NoCapacityTask(
        task_id="no_capacity",
        retries=1,
        retry_policy=_reschedule_policy(max_reschedules=3),
        on_retry_callback=lambda context: called.append("on_retry_callback"),
        on_failure_callback=lambda context: called.append("on_failure_callback"),
    )
    ti = create_runtime_ti(task=task)
    context = ti.get_template_context()
    log = structlog.get_logger()
    stats_backend = mock.MagicMock(spec=StatsLogger)

    with mock.patch("airflow.sdk.execution_time.task_runner.stats", stats_backend):
        state, _, error = run(ti, context, log)
        finalize(ti, state, context, log, error)

    assert state == TaskInstanceState.UP_FOR_RESCHEDULE
    assert called == []
    counted = {call.args[0] for call in stats_backend.incr.call_args_list if call.args}
    assert counted.isdisjoint({"ti_failures", "operator_failures"})


class _SensorStyleReschedule(BaseOperator):
    def execute(self, context):
        raise AirflowRescheduleException(reschedule_date=datetime(2026, 10, 14, 10, 0, tzinfo=UTC))


@pytest.mark.parametrize(
    ("task", "should_fail_closed"),
    [
        pytest.param(
            _NoCapacityTask(task_id="no_capacity", retry_policy=_reschedule_policy(max_reschedules=3)),
            True,
            id="policy-reschedule-after-an-exception",
        ),
        pytest.param(_SensorStyleReschedule(task_id="poke"), False, id="task-raised-reschedule"),
    ],
)
def test_run_fails_closed_when_a_policy_reschedule_cannot_be_reported(
    create_runtime_ti, mock_supervisor_comms, task, should_fail_closed
):
    """A task that raised must not exit 0 (and so count as SUCCESS) because its reschedule was lost."""
    runtime_ti = create_runtime_ti(task=task)

    def send_side_effect(msg=None, **kwargs):
        if isinstance(msg, RescheduleTask):
            raise BrokenPipeError("supervisor IPC broken")
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = send_side_effect

    state, _, _ = run(runtime_ti, runtime_ti.get_template_context(), structlog.get_logger())

    assert state == TaskInstanceState.UP_FOR_RESCHEDULE
    assert runtime_ti._terminal_state_send_failed is should_fail_closed


def test_finalize_emits_endgroup(create_runtime_ti, mock_supervisor_comms):
    """finalize() closes the post-execute log group but does not open it."""
    task = BaseOperator(task_id="some_task")
    ti = create_runtime_ti(task=task)
    log = mock.MagicMock()

    finalize(ti, state=TaskInstanceState.SUCCESS, context=ti.get_template_context(), log=log)

    info_calls = log.info.call_args_list
    assert call("::group::Post Execute") not in info_calls
    assert info_calls[-1] == call("::endgroup::")


def test_resume_from_deferred(time_machine, create_runtime_ti, mock_supervisor_comms, spy_agency: SpyAgency):
    from airflow.providers.standard.sensors.date_time import DateTimeSensorAsync

    instant_str = "2024-09-30T12:00:00Z"
    instant = timezone.parse(instant_str)
    task = DateTimeSensorAsync(
        task_id="async",
        target_time=instant + timedelta(seconds=3),
        poke_interval=60,
        timeout=600,
    )

    ti = create_runtime_ti(dag_id="basic_deferred_run", task=task)
    ti._ti_context_from_server.next_method = "execute_complete"
    ti._ti_context_from_server.next_kwargs = {
        "__type": "dict",
        "__var": {"event": {"__type": "datetime", "__var": 1727697600.0}},
    }

    spy = spy_agency.spy_on(task.execute_complete)
    state, msg, err = run(ti, context=ti.get_template_context(), log=mock.MagicMock())
    assert err is None
    assert state == TaskInstanceState.SUCCESS
    assert ti.state == TaskInstanceState.SUCCESS

    spy_agency.assert_spy_called_with(spy, mock.ANY, event=instant)


def test_run_basic_skipped(time_machine, create_runtime_ti, mock_supervisor_comms):
    """Test running a basic task that marks itself skipped."""

    task = PythonOperator(
        task_id="skip",
        python_callable=lambda: (_ for _ in ()).throw(
            AirflowSkipException("This task is being skipped intentionally."),
        ),
    )

    ti = create_runtime_ti(dag_id="basic_skipped", task=task)

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    assert ti.state == TaskInstanceState.SKIPPED
    assert ti.end_date == instant

    mock_supervisor_comms.send.assert_called_with(
        TaskState(state=TaskInstanceState.SKIPPED, end_date=instant)
    )


def test_run_raises_base_exception(time_machine, create_runtime_ti, mock_supervisor_comms):
    """Test running a basic task that raises a base exception which should send fail_with_retry state."""

    task = PythonOperator(
        task_id="zero_division_error",
        python_callable=lambda: 1 / 0,
    )

    ti = create_runtime_ti(dag_id="basic_dag_base_exception", task=task)

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    assert ti.state == TaskInstanceState.FAILED

    mock_supervisor_comms.send.assert_called_with(
        msg=TaskState(
            state=TaskInstanceState.FAILED,
            end_date=instant,
        ),
    )


def test_run_raises_system_exit(time_machine, create_runtime_ti, mock_supervisor_comms):
    """Test running a basic task that exits with SystemExit exception."""

    task = PythonOperator(
        task_id="system_exit_task",
        python_callable=lambda: exit(10),
    )

    ti = create_runtime_ti(task=task, dag_id="basic_dag_system_exit")

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    log = mock.MagicMock()
    run(ti, context=ti.get_template_context(), log=log)

    assert ti.state == TaskInstanceState.FAILED

    mock_supervisor_comms.send.assert_called_with(TaskState(state=TaskInstanceState.FAILED, end_date=instant))

    log.exception.assert_not_called()
    log.error.assert_called_with(mock.ANY, exit_code=10)


def test_run_raises_airflow_exception(time_machine, create_runtime_ti, mock_supervisor_comms):
    """Test running a basic task that exits with AirflowException."""

    task = PythonOperator(
        task_id="af_exception_task",
        python_callable=lambda: (_ for _ in ()).throw(
            AirflowException("Oops! I am failing with AirflowException!"),
        ),
    )

    ti = create_runtime_ti(task=task, dag_id="basic_dag_af_exception")

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    assert ti.state == TaskInstanceState.FAILED

    mock_supervisor_comms.send.assert_called_with(TaskState(state=TaskInstanceState.FAILED, end_date=instant))


def test_run_task_timeout(time_machine, create_runtime_ti, mock_supervisor_comms):
    """Test running a basic task that times out."""
    from time import sleep

    task = PythonOperator(
        task_id="sleep",
        execution_timeout=timedelta(milliseconds=10),
        python_callable=lambda: sleep(2),
    )

    ti = create_runtime_ti(task=task, dag_id="basic_dag_time_out")

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    assert ti.state == TaskInstanceState.FAILED

    # this state can only be reached if the try block passed down the exception to handler of AirflowTaskTimeout
    mock_supervisor_comms.send.assert_called_with(TaskState(state=TaskInstanceState.FAILED, end_date=instant))


def test_execution_timeout(create_runtime_ti, mock_supervisor_comms):
    def sleep_and_catch_other_exceptions():
        with contextlib.suppress(Exception):
            # Catching Exception should NOT catch AirflowTaskTimeout
            time.sleep(5)

    op = PythonOperator(
        task_id="test_timeout",
        execution_timeout=timedelta(seconds=1),
        python_callable=sleep_and_catch_other_exceptions,
    )

    ti = create_runtime_ti(task=op, dag_id="dag_execution_timeout")

    with pytest.raises(AirflowTaskTimeout):
        _TaskRunner.run(ti, ti.get_template_context(), mock.MagicMock())


def test_execution_timeout_caps_iterated_task_with_sync_indexed_tasks(
    create_runtime_ti, mock_supervisor_comms
):
    """The wrapped operator's execution_timeout is kept on the IterableOperator as the wall-clock cap on
    the whole iteration. The runner enforces it on the main thread, so it fires even though the sync
    indexed tasks run in worker threads where SIGALRM cannot reach them."""

    started: list[int] = []
    killed = threading.Event()

    class SleepyOperator(BaseOperator):
        def execute(self, context):
            started.append(1)
            # A Python thread cannot be interrupted: it blocks until the timeout's kill reaches on_kill.
            killed.wait(timeout=5)

        def on_kill(self):
            killed.set()

    # Two indexed tasks on a single worker: the timeout fires during the first, whose kill releases it,
    # and the second is never started.
    expand_input = ListOfDictsExpandInput([{}, {}])
    with DAG("dag_iterate_execution_timeout") as dag:
        mapped = SleepyOperator.partial(
            task_id="sleepy", dag=dag, iteration_concurrency=1, execution_timeout=timedelta(milliseconds=200)
        )._expand(expand_input, strict=True, register_with_dag=False)
        op = IterableOperator(operator=mapped, expand_input=expand_input, dag=dag)
    assert op.execution_timeout == timedelta(milliseconds=200)

    ti = create_runtime_ti(task=op, dag_id="dag_iterate_execution_timeout")

    with pytest.raises(AirflowTaskTimeout):
        _TaskRunner.run(
            ti, ti.get_template_context(), mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        )
    assert killed.is_set()
    assert started == [1]


@pytest.mark.parametrize(
    "map_index_template",
    [
        pytest.param("{{ task.op_kwargs['x'] }}", id="item-kwarg"),
        pytest.param("{{ item_name }}", id="value-set-by-an-item"),
    ],
)
def test_iterated_task_with_a_map_index_template_succeeds_unnamed(
    map_index_template, create_runtime_ti, mock_supervisor_comms
):
    """The template names mapped task instances after their item; the iterated task has none, so it
    is not rendered for it, and a template that reads an item's values cannot fail the task."""
    mock_supervisor_comms.asend.return_value = None

    with DAG("dag_iterate_map_index_template") as dag:

        @task_decorator(map_index_template=map_index_template, iteration_concurrency=1)
        def work(x):
            get_current_context()["item_name"] = f"item-{x}"
            return x

        op = work.iterate(x=[1, 2]).operator
    assert op.map_index_template is None

    ti = create_runtime_ti(task=op, dag_id=dag.dag_id)
    state, _, error = run(
        ti, context=ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
    )

    assert error is None
    assert state == TaskInstanceState.SUCCESS
    assert ti.rendered_map_index is None


def test_basic_templated_dag(mocked_parse, make_ti_context, mock_supervisor_comms, spy_agency):
    """Test running a Dag with templated task."""
    from airflow.providers.standard.operators.bash import BashOperator

    task = BashOperator(
        task_id="templated_task",
        bash_command="echo 'Logical date is {{ logical_date }}'",
    )

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="templated_task",
            dag_id="basic_templated_dag",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        bundle_info=FAKE_BUNDLE,
        dag_rel_path="",
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )
    ti = mocked_parse(what, "basic_templated_dag", task)

    # Ensure that task is locked for execution
    spy_agency.spy_on(task.prepare_for_execution)
    assert not task._lock_for_execution

    run(ti, context=ti.get_template_context(), log=mock.Mock())

    spy_agency.assert_spy_called(task.prepare_for_execution)
    assert ti.task._lock_for_execution
    assert ti.task is not task, "ti.task should be a copy of the original task"
    assert ti.task is ti.get_template_context()["task"], "task in context should be updated too"
    assert ti.state == TaskInstanceState.SUCCESS

    mock_supervisor_comms.send.assert_any_call(
        msg=SetRenderedFields(
            rendered_fields={
                "bash_command": "echo 'Logical date is 2024-12-01 01:00:00+00:00'",
                "cwd": None,
                "env": None,
            }
        ),
    )


@pytest.mark.parametrize(
    ("task_params", "expected_rendered_fields"),
    [
        pytest.param(
            {"op_args": [], "op_kwargs": {}, "templates_dict": None},
            {"op_args": [], "op_kwargs": {}, "templates_dict": None},
            id="no_templates",
        ),
        pytest.param(
            {
                "op_args": ["arg1", "arg2", 1, 2, 3.75, {"key": "value"}],
                "op_kwargs": {"key1": "value1", "key2": 99.0, "key3": {"nested_key": "nested_value"}},
            },
            {
                "op_args": ["arg1", "arg2", 1, 2, 3.75, {"key": "value"}],
                "op_kwargs": {"key1": "value1", "key2": 99.0, "key3": {"nested_key": "nested_value"}},
            },
            id="mixed_types",
        ),
        pytest.param(
            {"my_tup": (1, 2), "my_set": {1, 2, 3}},
            {"my_tup": [1, 2], "my_set": [1, 2, 3]},
            id="tuples_and_sets",
        ),
        pytest.param(
            {"op_args": [("a", "b", "c")], "op_kwargs": {}, "templates_dict": None},
            {"op_args": [["a", "b", "c"]], "op_kwargs": {}, "templates_dict": None},
            id="nested_tuples_within_lists",
        ),
        pytest.param(
            {
                "op_args": [
                    [
                        ("t0.task_id", "t1.task_id", "branch one"),
                        ("t0.task_id", "t2.task_id", "branch two"),
                        ("t0.task_id", "t3.task_id", "branch three"),
                    ]
                ],
                "op_kwargs": {},
                "templates_dict": None,
            },
            {
                "op_args": [
                    [
                        ["t0.task_id", "t1.task_id", "branch one"],
                        ["t0.task_id", "t2.task_id", "branch two"],
                        ["t0.task_id", "t3.task_id", "branch three"],
                    ]
                ],
                "op_kwargs": {},
                "templates_dict": None,
            },
            id="nested_tuples_within_lists_higher_nesting",
        ),
    ],
)
def test_startup_and_run_dag_with_rtif(
    mocked_parse, task_params, expected_rendered_fields, make_ti_context, time_machine, mock_supervisor_comms
):
    """Test startup of a Dag with various rendered templated fields."""

    class CustomOperator(BaseOperator):
        template_fields = tuple(task_params.keys())

        def __init__(self, *args, **kwargs):
            super().__init__(*args, **kwargs)
            for key, value in task_params.items():
                setattr(self, key, value)

        def execute(self, context):
            for key in self.template_fields:
                print(key, getattr(self, key))

    task = CustomOperator(task_id="templated_task")
    instant = timezone.datetime(2024, 12, 3, 10, 0)

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="templated_task",
            dag_id="basic_dag",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="",
        bundle_info=FAKE_BUNDLE,
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )
    mocked_parse(what, "basic_dag", task)

    time_machine.move_to(instant, tick=False)

    mock_supervisor_comms._get_response.return_value = what

    run(*startup(get_startup_details()))
    expected_calls = [
        mock.call.send(SetRenderedFields(rendered_fields=expected_rendered_fields)),
        mock.call.send(
            msg=SucceedTask(
                end_date=instant,
                state=TaskInstanceState.SUCCESS,
                task_outlets=[],
                outlet_events=[],
            ),
        ),
    ]
    mock_supervisor_comms.assert_has_calls(expected_calls)


@mock.patch("airflow.sdk.execution_time.task_runner.set_current_team_name", autospec=True)
def test_startup_sets_the_current_team(mock_set_current_team_name, mocked_parse, make_ti_context):
    ti_context = make_ti_context()
    ti_context.dag_run.team_name = "team_a"
    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="my_task",
            dag_id="basic_dag",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="",
        bundle_info=FAKE_BUNDLE,
        ti_context=ti_context,
        start_date=timezone.utcnow(),
        sentry_integration="",
    )
    mocked_parse(what, "basic_dag", CustomOperator(task_id="my_task"))

    startup(what)

    mock_set_current_team_name.assert_called_once_with("team_a")


@mock.patch.dict(os.environ)
def test_reinit_supervisor_comms_restores_the_current_team(monkeypatch, mock_supervisor_comms):
    monkeypatch.setattr(context_module, "_current_team_name", None)
    set_current_team_name("team_a")
    # A child interpreter starts with only the environment it inherited.
    monkeypatch.setattr(context_module, "_current_team_name", None)

    reinit_supervisor_comms()

    assert context_module._current_team_name == "team_a"


@patch("os.execvp")
@patch("os.set_inheritable")
def test_task_run_with_user_impersonation(
    mock_set_inheritable, mock_execvp, mocked_parse, make_ti_context, time_machine, mock_supervisor_comms
):
    class CustomOperator(BaseOperator):
        def execute(self, context):
            print("Hi from CustomOperator!")

    task = CustomOperator(task_id="impersonation_task", run_as_user="airflowuser")
    instant = timezone.datetime(2024, 12, 3, 10, 0)

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="impersonation_task",
            dag_id="basic_dag",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="",
        bundle_info=FAKE_BUNDLE,
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    mocked_parse(what, "basic_dag", task)
    time_machine.move_to(instant, tick=False)

    mock_supervisor_comms._get_response.return_value = what
    mock_supervisor_comms.socket.fileno.return_value = 42

    with mock.patch.dict(os.environ, {}, clear=True):
        startup(get_startup_details())

        assert os.environ["_AIRFLOW__REEXECUTED_PROCESS"] == "1"
        assert "_AIRFLOW__STARTUP_MSG" in os.environ

        mock_set_inheritable.assert_called_once_with(42, True)
        actual_cmd = mock_execvp.call_args.args[1]

        assert actual_cmd[:5] == ["sudo", "-E", "-H", "-u", "airflowuser"]
        assert "python" in actual_cmd[5]
        assert actual_cmd[6] == "-c"
        assert actual_cmd[7] == "from airflow.sdk.execution_time.task_runner import main; main()"


@patch("airflow.sdk.execution_time.task_runner.getuser")
def test_task_run_with_user_impersonation_default_user(
    mock_get_user, mocked_parse, make_ti_context, time_machine, mock_supervisor_comms
):
    class CustomOperator(BaseOperator):
        def execute(self, context):
            print("Hi from CustomOperator!")

    task = CustomOperator(task_id="impersonation_task", run_as_user="default_user")
    instant = timezone.datetime(2024, 12, 3, 10, 0)

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="impersonation_task",
            dag_id="basic_dag",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="",
        bundle_info=FAKE_BUNDLE,
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    mocked_parse(what, "basic_dag", task)
    time_machine.move_to(instant, tick=False)

    mock_supervisor_comms._get_response.return_value = what
    mock_supervisor_comms.socket.fileno.return_value = 42
    mock_get_user.return_value = "default_user"

    with mock.patch.dict(os.environ, {}, clear=True):
        startup(get_startup_details())

        assert "_AIRFLOW__REEXECUTED_PROCESS" not in os.environ
        assert "_AIRFLOW__STARTUP_MSG" not in os.environ


def test_task_run_with_user_impersonation_remove_krb5ccname_on_reexecuted_process(
    mocked_parse, make_ti_context, time_machine, mock_supervisor_comms
):
    class CustomOperator(BaseOperator):
        def execute(self, context):
            print("Hi from CustomOperator!")

    task = CustomOperator(task_id="impersonation_task", run_as_user="airflowuser")
    instant = timezone.datetime(2024, 12, 3, 10, 0)

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id="impersonation_task",
            dag_id="basic_dag",
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="",
        bundle_info=FAKE_BUNDLE,
        ti_context=make_ti_context(),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    mocked_parse(what, "basic_dag", task)
    time_machine.move_to(instant, tick=False)

    mock_supervisor_comms._get_response.return_value = what

    mock_os_env = {
        "KRB5CCNAME": "/tmp/airflow_krb5_ccache",
        "_AIRFLOW__REEXECUTED_PROCESS": "1",
        "_AIRFLOW__STARTUP_MSG": what.model_dump_json(),
    }
    with mock.patch.dict("os.environ", mock_os_env, clear=True):
        startup(get_startup_details())

        assert os.environ["_AIRFLOW__REEXECUTED_PROCESS"] == "1"
        assert "_AIRFLOW__STARTUP_MSG" in os.environ
        assert "KRB5CCNAME" not in os.environ


@pytest.mark.parametrize(
    ("command", "rendered_command"),
    [
        ("{{ task.task_id }}", "templated_task"),
        ("{{ run_id }}", "c"),
        ("{{ logical_date }}", "2024-12-01 01:00:00+00:00"),
    ],
)
@pytest.mark.usefixtures("mock_supervisor_comms")
def test_startup_and_run_dag_with_templated_fields(
    command, rendered_command, create_runtime_ti, time_machine
):
    """Test startup of a Dag with various templated fields."""
    from airflow.providers.standard.operators.bash import BashOperator

    task = BashOperator(task_id="templated_task", bash_command=command)

    ti = create_runtime_ti(
        task=task, dag_id="basic_dag", logical_date="2024-12-01 01:00:00+00:00", run_id="c"
    )

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)
    run(ti, context=ti.get_template_context(), log=mock.MagicMock())
    assert ti.task.bash_command == rendered_command


def test_get_context_in_task(create_runtime_ti, time_machine, mock_supervisor_comms):
    """Test that the `get_current_context` & `set_current_context` work correctly."""

    class MyContextAssertOperator(BaseOperator):
        def execute(self, context):
            # Ensure the context returned by get_current_context is the same as the
            # context passed to the operator
            assert context == get_current_context()

    task = MyContextAssertOperator(task_id="assert_context")

    ti = create_runtime_ti(task=task)

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    assert ti.state == TaskInstanceState.SUCCESS

    # Ensure the task is Successful
    mock_supervisor_comms.send.assert_called_once_with(
        msg=SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
    )


@pytest.mark.parametrize(
    ("dag_id", "task_id", "fail_with_exception"),
    [
        pytest.param(
            "basic_failed", "fail-exception", AirflowFailException("Oops. Failing by AirflowFailException!")
        ),
        pytest.param(
            "basic_failed2",
            "sensor-timeout-exception",
            AirflowSensorTimeout("Oops. Failing by AirflowSensorTimeout!"),
        ),
        pytest.param(
            "basic_failed3",
            "task-terminated-exception",
            AirflowTaskTerminated("Oops. Failing by AirflowTaskTerminated!"),
        ),
    ],
)
def test_run_basic_failed(
    time_machine, create_runtime_ti, dag_id, task_id, fail_with_exception, mock_supervisor_comms
):
    """Test running a basic task that marks itself as failed by raising exception."""

    class CustomOperator(BaseOperator):
        def __init__(self, e, *args, **kwargs):
            super().__init__(*args, **kwargs)
            self.e = e

        def execute(self, context):
            print(f"raising exception {self.e}")
            raise self.e

    task = CustomOperator(task_id=task_id, e=fail_with_exception)

    ti = create_runtime_ti(task=task, dag_id=dag_id)

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    assert ti.state == TaskInstanceState.FAILED

    mock_supervisor_comms.send.assert_called_once_with(
        msg=TaskState(state=TaskInstanceState.FAILED, end_date=instant)
    )


@pytest.mark.parametrize("retries", [0, 1])
def test_airflow_fail_exception_does_not_retry(
    time_machine, create_runtime_ti, mock_supervisor_comms, retries
):
    """Test that AirflowFailException does not cause task to retry."""

    def fail():
        raise AirflowFailException("hopeless")

    task = PythonOperator(
        task_id="test_raise_airflow_fail_exception",
        python_callable=fail,
        retries=retries,
    )

    ti = create_runtime_ti(task=task, dag_id=f"test_airflow_fail_exception_no_retry_{retries}")

    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    assert ti.state == TaskInstanceState.FAILED
    mock_supervisor_comms.send.assert_called_with(
        msg=TaskState(state=TaskInstanceState.FAILED, end_date=instant)
    )


def test_dag_parsing_context(make_ti_context, mock_supervisor_comms, monkeypatch, test_dags_dir):
    """
    Test that the Dag parsing context is correctly set during the startup process.

    This test verifies that the Dag and task IDs are correctly set in the parsing context
    when a Dag is started up.
    """
    dag_id = "dag_parsing_context_test"
    task_id = "conditional_task"

    what = StartupDetails(
        ti=TaskInstance(
            id=uuid7(),
            task_id=task_id,
            dag_id=dag_id,
            run_id="c",
            try_number=1,
            dag_version_id=uuid7(),
            queue="default",
        ),
        dag_rel_path="dag_parsing_context.py",
        bundle_info=BundleInfo(name="my-bundle", version=None),
        ti_context=make_ti_context(dag_id=dag_id, run_id="c"),
        start_date=timezone.utcnow(),
        sentry_integration="",
    )

    mock_supervisor_comms._get_response.return_value = what

    # Set the environment variable for Dag bundles
    # We use the Dag defined in `task_sdk/tests/dags/dag_parsing_context.py` for this test!
    dag_bundle_val = json.dumps(
        [
            {
                "name": "my-bundle",
                "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
                "kwargs": {"path": str(test_dags_dir), "refresh_interval": 1},
            }
        ]
    )

    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", dag_bundle_val)
    ti, _, _ = startup(get_startup_details())

    # Presence of `conditional_task` below means Dag ID is properly set in the parsing context!
    # Check the dag file for the actual logic!
    assert ti.task.dag.task_dict.keys() == {"visible_task", "conditional_task"}


@pytest.mark.parametrize(
    ("task_outlets", "expected_msg"),
    [
        pytest.param(
            [Asset(name="s3://bucket/my-task", uri="s3://bucket/my-task")],
            SucceedTask(
                state="success",
                end_date=timezone.datetime(2024, 12, 3, 10, 0),
                task_outlets=[
                    AssetProfile(name="s3://bucket/my-task", uri="s3://bucket/my-task", type="Asset")
                ],
                outlet_events=[],
            ),
            id="asset",
        ),
        pytest.param(
            [Dataset(name="s3://bucket/my-task", uri="s3://bucket/my-task")],
            SucceedTask(
                state="success",
                end_date=timezone.datetime(2024, 12, 3, 10, 0),
                task_outlets=[
                    AssetProfile(name="s3://bucket/my-task", uri="s3://bucket/my-task", type="Asset")
                ],
                outlet_events=[],
            ),
            id="dataset",
        ),
        pytest.param(
            [Model(name="s3://bucket/my-task", uri="s3://bucket/my-task")],
            SucceedTask(
                state="success",
                end_date=timezone.datetime(2024, 12, 3, 10, 0),
                task_outlets=[
                    AssetProfile(name="s3://bucket/my-task", uri="s3://bucket/my-task", type="Asset")
                ],
                outlet_events=[],
            ),
            id="model",
        ),
        pytest.param(
            [Asset.ref(name="s3://bucket/my-task")],
            SucceedTask(
                state="success",
                end_date=timezone.datetime(2024, 12, 3, 10, 0),
                task_outlets=[AssetProfile(name="s3://bucket/my-task", type="AssetNameRef")],
                outlet_events=[],
            ),
            id="name-ref",
        ),
        pytest.param(
            [Asset.ref(uri="s3://bucket/my-task")],
            SucceedTask(
                state="success",
                end_date=timezone.datetime(2024, 12, 3, 10, 0),
                task_outlets=[AssetProfile(uri="s3://bucket/my-task", type="AssetUriRef")],
                outlet_events=[],
            ),
            id="uri-ref",
        ),
        pytest.param(
            [AssetAlias(name="example-alias", group="asset")],
            SucceedTask(
                state="success",
                end_date=timezone.datetime(2024, 12, 3, 10, 0),
                task_outlets=[AssetProfile(name="example-alias", type="AssetAlias")],
                outlet_events=[],
            ),
            id="asset-alias",
        ),
    ],
)
def test_run_with_asset_outlets(
    time_machine, create_runtime_ti, mock_supervisor_comms, task_outlets, expected_msg
):
    """Test running a basic task that contains asset outlets."""
    from airflow.providers.standard.operators.bash import BashOperator

    task = BashOperator(
        outlets=task_outlets,
        task_id="asset-outlet-task",
        bash_command="echo 'hi'",
    )

    ti = create_runtime_ti(task=task, dag_id="dag_with_asset_outlet_task")
    instant = timezone.datetime(2024, 12, 3, 10, 0)
    time_machine.move_to(instant, tick=False)

    with mock.patch(
        "airflow.sdk.execution_time.task_runner._validate_task_inlets_and_outlets"
    ) as validate_mock:
        run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    validate_mock.assert_called_once()

    mock_supervisor_comms.send.assert_any_call(expected_msg)


def test_run_with_asset_inlets(create_runtime_ti, mock_supervisor_comms):
    """Test running a basic task that contains asset inlets."""
    asset_event_resp = AssetEventResult(
        id=1,
        created_dagruns=[],
        timestamp=timezone.utcnow(),
        asset=AssetResponse(name="test", uri="test", group="asset"),
    )
    events_result = AssetEventsResult(asset_events=[asset_event_resp])
    mock_supervisor_comms.send.return_value = events_result

    from airflow.providers.standard.operators.bash import BashOperator

    task = BashOperator(
        inlets=[Asset(name="test", uri="test://uri"), AssetAlias(name="alias-name")],
        task_id="asset-outlet-task",
        bash_command="echo 0",
    )

    ti = create_runtime_ti(task=task, dag_id="dag_with_asset_outlet_task")
    run(ti, context=ti.get_template_context(), log=mock.MagicMock())
    inlet_events = ti.get_template_context()["inlet_events"]

    # access the asset events of Asset(name="test", uri="test://uri")
    assert list(inlet_events[0]) == [asset_event_resp]
    assert list(inlet_events[-2]) == [asset_event_resp]
    assert list(inlet_events[Asset(name="test", uri="test://uri")]) == [asset_event_resp]

    # access the asset events of AssetAlias(name="alias-name")
    assert list(inlet_events[1]) == [asset_event_resp]
    assert list(inlet_events[-1]) == [asset_event_resp]
    assert list(inlet_events[AssetAlias(name="alias-name")]) == [asset_event_resp]

    # access with invalid index
    with pytest.raises(IndexError):
        inlet_events[2]

    with pytest.raises(IndexError):
        inlet_events[-3]

    with pytest.raises(KeyError):
        inlet_events[Asset(name="no such asset in inlets")]


def test_run_mapped_task_with_constructor_inlets(create_runtime_ti, mock_supervisor_comms):
    """Inlets added by a mapped operator's ``__init__`` are accessible in the context during execution."""
    asset_event_resp = AssetEventResult(
        id=1,
        created_dagruns=[],
        timestamp=timezone.utcnow(),
        asset=AssetResponse(name="b", uri="b", group="asset"),
    )

    def _send(msg=None, *args, **kwargs):
        if isinstance(msg, ValidateInletsAndOutlets):
            return InactiveAssetsResult(inactive_assets=[])
        if isinstance(msg, GetAssetEventByAsset):
            return AssetEventsResult(asset_events=[asset_event_resp])
        return OKResponse(ok=True)

    mock_supervisor_comms.send.side_effect = _send

    captured = {}

    class InletReaderOperator(BaseOperator):
        def __init__(self, *, inlet_name: str, **kwargs):
            super().__init__(**kwargs)
            self.inlet_name = inlet_name
            self.inlets.append(Asset(inlet_name))

        def execute(self, context):
            captured["inlets"] = context["inlets"]
            captured["events"] = list(context["inlet_events"][Asset(self.inlet_name)])

    with DAG("dag_with_mapped_inlet_task"):
        mapped = InletReaderOperator.partial(task_id="t").expand(inlet_name=["a", "b"])

    ti = create_runtime_ti(task=mapped, map_index=1)
    state, _, error = run(
        ti, context=ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
    )

    assert error is None
    assert state == TaskInstanceState.SUCCESS
    assert captured == {"inlets": [Asset("b")], "events": [asset_event_resp]}


def test_run_iterated_task_reports_the_outlets_its_operators_init_adds(
    create_runtime_ti, mock_supervisor_comms
):
    """
    Outlets an iterated operator's ``__init__`` adds are reported on success, as a mapped task instance
    reports its unmapped operator's: the API server registers asset events only for reported outlets.
    """
    mock_supervisor_comms.asend.return_value = None
    mock_supervisor_comms.send.side_effect = lambda msg=None, *args, **kwargs: (
        InactiveAssetsResult(inactive_assets=[])
        if isinstance(msg, ValidateInletsAndOutlets)
        else OKResponse(ok=True)
    )

    class OutletWriterOperator(BaseOperator):
        def __init__(self, *, name: str, **kwargs):
            super().__init__(**kwargs)
            self.name = name
            self.outlets.append(Asset(name=name, uri=f"s3://bucket/{name}"))

        def execute(self, context):
            context["outlet_events"][Asset(name=self.name, uri=f"s3://bucket/{self.name}")].extra = {"n": 1}

    with DAG("dag_with_iterated_outlet_task") as dag:
        iterated = OutletWriterOperator.partial(task_id="t").iterate(name=["a", "b"])

    ti = create_runtime_ti(task=iterated, dag_id=dag.dag_id)
    state, msg, error = run(
        ti, context=ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
    )

    assert error is None
    assert state == TaskInstanceState.SUCCESS
    # The indexed tasks run concurrently, so the order their outlets were added in is not fixed.
    assert sorted(msg.task_outlets, key=lambda profile: profile.name) == [
        AssetProfile(name="a", uri="s3://bucket/a", type="Asset"),
        AssetProfile(name="b", uri="s3://bucket/b", type="Asset"),
    ]
    assert {event["dest_asset_key"]["name"] for event in msg.outlet_events} == {"a", "b"}


def test_run_iterated_task_reports_the_assets_its_indexed_tasks_return(
    create_runtime_ti, mock_supervisor_comms
):
    """
    A ``@task`` that returns an Asset adds it to its outlets while it runs. Under ``.iterate()`` it is
    reported on success as it is for a plain or a mapped task.
    """
    mock_supervisor_comms.asend.return_value = None
    mock_supervisor_comms.send.side_effect = lambda msg=None, *args, **kwargs: (
        InactiveAssetsResult(inactive_assets=[])
        if isinstance(msg, ValidateInletsAndOutlets)
        else OKResponse(ok=True)
    )

    with DAG("dag_with_iterated_task_returning_assets") as dag:

        @task_decorator
        def produce(name: str):
            return Asset(name=name, uri=f"s3://bucket/{name}")

        produce.iterate(name=["a", "b"])

    ti = create_runtime_ti(task=dag.get_task("produce"), dag_id=dag.dag_id)
    state, msg, error = run(
        ti, context=ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
    )

    assert error is None
    assert state == TaskInstanceState.SUCCESS
    assert sorted(msg.task_outlets, key=lambda profile: profile.name) == [
        AssetProfile(name="a", uri="s3://bucket/a", type="Asset"),
        AssetProfile(name="b", uri="s3://bucket/b", type="Asset"),
    ]


def test_run_iterated_task_with_constructor_inlets(create_runtime_ti, mock_supervisor_comms):
    """Inlets added by an iterated operator's ``__init__`` are accessible in each indexed task's context."""
    mock_supervisor_comms.asend.return_value = None

    def _send(msg=None, *args, **kwargs):
        if isinstance(msg, ValidateInletsAndOutlets):
            return InactiveAssetsResult(inactive_assets=[])
        if isinstance(msg, GetAssetEventByAsset):
            return AssetEventsResult(
                asset_events=[
                    AssetEventResult(
                        id=1,
                        created_dagruns=[],
                        timestamp=timezone.utcnow(),
                        asset=AssetResponse(name=msg.name, uri=msg.name, group="asset"),
                    )
                ]
            )
        return OKResponse(ok=True)

    mock_supervisor_comms.send.side_effect = _send

    captured = {}

    class InletReaderOperator(BaseOperator):
        def __init__(self, *, inlet_name: str, **kwargs):
            super().__init__(**kwargs)
            self.inlet_name = inlet_name
            self.inlets.append(Asset(inlet_name))

        def execute(self, context):
            captured[self.inlet_name] = (
                context["inlets"],
                [event.asset.name for event in context["inlet_events"][Asset(self.inlet_name)]],
                repr(context["asset_state_store"][Asset(self.inlet_name)]),
            )

    with DAG("dag_with_iterated_inlet_task") as dag:
        iterated = InletReaderOperator.partial(task_id="t").iterate(inlet_name=["a", "b"])

    ti = create_runtime_ti(task=iterated, dag_id=dag.dag_id)
    state, _, error = run(
        ti, context=ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
    )

    assert error is None
    assert state == TaskInstanceState.SUCCESS
    assert captured == {
        "a": ([Asset("a")], ["a"], "<AssetStateStoreAccessor name='a'>"),
        "b": ([Asset("b")], ["b"], "<AssetStateStoreAccessor name='b'>"),
    }


@pytest.mark.parametrize(
    ("inlet", "expected_message"),
    [
        pytest.param(Asset.ref(name="a"), GetAssetByName(name="a"), id="inlet-events-ref"),
        pytest.param(AssetAlias(name="alias"), GetAssetsByAlias(alias_name="alias"), id="state-store-alias"),
    ],
)
def test_asset_lookups_built_before_execute(
    inlet, expected_message, create_runtime_ti, mock_supervisor_comms
):
    captured = {}

    def get_sent_messages():
        return [c.args[0] if c.args else c.kwargs["msg"] for c in mock_supervisor_comms.send.call_args_list]

    def side_effect(msg=None, *args, **kwargs):
        if isinstance(msg, ValidateInletsAndOutlets):
            return InactiveAssetsResult(inactive_assets=[])
        if isinstance(msg, GetAssetByName):
            return AssetResult(name=msg.name, uri=msg.name, group="asset")
        return OKResponse(ok=True)

    class LookupCheckOperator(BaseOperator):
        def execute(self, context):
            captured["messages"] = get_sent_messages()

    ti = create_runtime_ti(task=LookupCheckOperator(task_id="t", inlets=[inlet]))
    mock_supervisor_comms.send.side_effect = side_effect
    state, _, error = run(ti, context=ti.get_template_context(), log=mock.MagicMock())
    assert error is None
    assert state == TaskInstanceState.SUCCESS
    assert expected_message in captured["messages"]


@mock.patch.dict(os.environ, {}, clear=True)
def test_execute_task_exports_context_vars_to_environ(create_runtime_ti, mock_supervisor_comms):
    """A regular task instance exports AIRFLOW_CTX_* to os.environ before the operator runs."""
    captured_vars = {}

    def test_function():
        captured_vars["dag_id"] = os.environ.get("AIRFLOW_CTX_DAG_ID")
        captured_vars["task_id"] = os.environ.get("AIRFLOW_CTX_TASK_ID")
        return "test function"

    task = PythonOperator(task_id="test_task", python_callable=test_function)
    ti = create_runtime_ti(task=task, dag_id="dag_with_ctx_vars")

    run(ti, ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger))

    assert captured_vars == {"dag_id": "dag_with_ctx_vars", "task_id": "test_task"}


@mock.patch.dict(os.environ, {}, clear=True)
def test_execute_task_leaves_environ_alone_for_indexed_task_instance(
    create_runtime_ti, mock_supervisor_comms
):
    """Indexed tasks run concurrently in one process, so _TaskRunner.run must not touch the shared
    os.environ for them; the parent IterableOperator exported the same values before they started."""
    captured_vars = {}

    def test_function():
        captured_vars["dag_id"] = os.environ.get("AIRFLOW_CTX_DAG_ID")
        return "test function"

    task = PythonOperator(task_id="test_task", python_callable=test_function)
    ti = create_runtime_ti(task=task, dag_id="dag_with_indexed_ctx_vars")
    indexed_ti = IndexedTaskInstance.create_indexed_task(
        context={"ti": ti, "task": task, "task_state_store": ti.task_state_store}, index=0, operator=task
    )

    _TaskRunner.run(
        indexed_ti,
        indexed_ti.get_template_context(),
        mock.MagicMock(spec=structlog.typing.FilteringBoundLogger),
    )

    assert captured_vars == {"dag_id": None}
    assert "AIRFLOW_CTX_DAG_ID" not in os.environ


def test_execute_task_emits_no_endgroup_for_indexed_task_instance(create_runtime_ti, mock_supervisor_comms):
    """The iterated task closed its log group already; an indexed task must not close it again."""
    task = PythonOperator(task_id="test_task", python_callable=lambda: "test function")
    ti = create_runtime_ti(task=task, dag_id="dag_with_indexed_endgroup")
    indexed_ti = IndexedTaskInstance.create_indexed_task(
        context={"ti": ti, "task": task, "task_state_store": ti.task_state_store}, index=0, operator=task
    )
    log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)

    _TaskRunner.run(indexed_ti, indexed_ti.get_template_context(), log)

    assert mock.call("::endgroup::") not in log.info.call_args_list


def test_execute_success_task_with_rendered_map_index(create_runtime_ti, mock_supervisor_comms):
    """Test that the map index is rendered in the task context."""

    def test_function():
        return "test function"

    task = PythonOperator(
        task_id="test_task",
        python_callable=test_function,
        map_index_template="Hello! {{ run_id }}",
    )

    ti = create_runtime_ti(task=task, dag_id="dag_with_map_index_template")

    run(ti, ti.get_template_context(), log=mock.MagicMock())

    assert ti.rendered_map_index == "Hello! test_run"


@pytest.mark.parametrize(
    ("map_index_template", "expected"),
    [
        ("{{ ti.try_number }}", "1"),
        ("index-{{ ti.try_number }}", "index-1"),
        ("{{ '3.10' }}", "3.10"),
    ],
)
@pytest.mark.parametrize("render_template_as_native_obj", [False, True])
def test_execute_success_task_with_numeric_rendered_map_index(
    create_runtime_ti,
    mock_supervisor_comms,
    map_index_template,
    expected,
    render_template_as_native_obj,
):
    """Test that numeric-looking map indices remain strings in both rendering modes."""

    def test_function():
        return "test function"

    with DAG(
        dag_id="dag_with_numeric_map_index_template",
        schedule=None,
        render_template_as_native_obj=render_template_as_native_obj,
    ):
        task = PythonOperator(
            task_id="test_task",
            python_callable=test_function,
            map_index_template=map_index_template,
        )

    ti = create_runtime_ti(task)

    run(ti, ti.get_template_context(), log=mock.MagicMock())

    assert ti.rendered_map_index == expected


def test_execute_failed_task_with_rendered_map_index(create_runtime_ti, mock_supervisor_comms):
    """Test that the map index is rendered in the task context."""

    task = BaseOperator(task_id="test_task", map_index_template="Hello! {{ run_id }}")

    ti = create_runtime_ti(task=task, dag_id="dag_with_map_index_template")

    run(ti, ti.get_template_context(), log=mock.MagicMock())

    assert ti.rendered_map_index == "Hello! test_run"


def test_rendered_map_index_updates_sent_progressively(create_runtime_ti, mock_supervisor_comms):
    """Test that rendered_map_index is rendered and potentially updated after execution."""

    def test_function(ti):
        # Simulate setting a context variable during execution
        ti.xcom_push(key="execution_result", value="completed")
        return "test function"

    task = PythonOperator(
        task_id="test_task",
        python_callable=test_function,
        map_index_template="Label: {{ task.task_id }}",
    )

    ti = create_runtime_ti(task=task, dag_id="dag_with_progressive_map_index")

    run(ti, ti.get_template_context(), log=mock.MagicMock())

    # Verify that rendered_map_index is set (existing behavior)
    assert ti.rendered_map_index == "Label: test_task"


class TestIndexedTaskState:
    @pytest.mark.parametrize(
        "result",
        [
            pytest.param(('[{"@odata.context": "..."}]', "6C5EF9E6CBBE"), id="tuple"),
            pytest.param(datetime(2026, 9, 17, 21, 16, 7, tzinfo=UTC), id="datetime"),
            pytest.param([{"a": 1}, {"b": [1, 2]}], id="plain_json"),
        ],
    )
    def test_result_survives_the_state_store_message_and_round_trips(self, result):
        """The checkpoint is sent as a JsonValue, so a result that is not plain JSON has to be
        serialized on the way in and restored on the way out."""
        serialized = IndexedTaskState(status=TaskInstanceState.SUCCESS, result=result).serialize()

        msg = SetTaskStateStore(
            ti_id=uuid7(), key="_iterable_batch_0", value={"0": serialized}, expires_at=None
        )

        assert IndexedTaskState.deserialize(msg.value["0"]).result == result

    def test_extra_xcoms_survive_the_state_store_message_and_round_trip(self):
        """Values an indexed task pushed are serialized like its result, since the checkpoint travels as JSON."""
        xcoms = {
            "when": datetime(2026, 9, 30, 11, 0, tzinfo=UTC),
            "pair": ("a", 1),
            "plain": {"rows": [1, 2]},
        }
        serialized = IndexedTaskState(status=TaskInstanceState.SUCCESS, xcoms=xcoms).serialize()

        msg = SetTaskStateStore(
            ti_id=uuid7(), key="_iterable_batch_0", value={"0": serialized}, expires_at=None
        )

        assert IndexedTaskState.deserialize(msg.value["0"]).xcoms == xcoms

    def test_a_checkpoint_without_extra_xcoms_leaves_them_out(self):
        serialized = IndexedTaskState(status=TaskInstanceState.SUCCESS).serialize()

        assert "xcoms" not in serialized
        assert IndexedTaskState.deserialize(serialized).xcoms is None

    @staticmethod
    def _recorded_accessors() -> OutletEventAccessors:
        accessors = OutletEventAccessors()
        asset = accessors[Asset(name="a", uri="s3://bucket/a")]
        asset.extra = {"rows": 3}
        asset.add_partitions(["p2", "p1"])
        accessors[AssetAlias(name="alias")].asset_alias_events.append(
            AssetAliasEvent(
                source_alias_name="alias",
                dest_asset_key=AssetUniqueKey(name="b", uri="s3://bucket/b"),
                dest_asset_extra={"via": "alias"},
                extra={"n": 1},
            )
        )
        return accessors

    def test_record_outlet_events_keeps_a_json_safe_snapshot(self):
        """The snapshot travels with the checkpoint, so it holds plain JSON, partition keys sorted."""
        state = IndexedTaskState(status=TaskInstanceState.SUCCESS)

        state.record_outlet_events(self._recorded_accessors())

        assert state.outlet_events == [
            {
                "kind": "asset",
                "name": "a",
                "uri": "s3://bucket/a",
                "extra": {"rows": 3},
                "partition_keys": ["p1", "p2"],
            },
            {
                "kind": "asset_alias",
                "source_alias_name": "alias",
                "dest_asset_key": {"name": "b", "uri": "s3://bucket/b"},
                "dest_asset_extra": {"via": "alias"},
                "extra": {"n": 1},
            },
        ]
        assert IndexedTaskState.deserialize(state.serialize()).outlet_events == state.outlet_events

    def test_record_outlet_events_leaves_the_checkpoint_alone_when_nothing_was_recorded(self):
        state = IndexedTaskState(status=TaskInstanceState.SUCCESS)
        state.record_outlet_events(OutletEventAccessors())
        assert state.outlet_events is None

    def test_replay_outlet_events_lands_them_in_the_parents_accessors(self):
        """A replayed checkpoint ends up as the live merge would leave it: one event per asset."""
        state = IndexedTaskState(status=TaskInstanceState.SUCCESS)
        state.record_outlet_events(self._recorded_accessors())
        target = OutletEventAccessors()
        target[Asset(name="a", uri="s3://bucket/a")].extra = {"rows": 1, "kept": True}

        IndexedTaskState.deserialize(state.serialize()).replay_outlet_events(target)

        asset = target[Asset(name="a", uri="s3://bucket/a")]
        assert asset.extra == {"rows": 3, "kept": True}
        assert asset.partition_keys == {"p1", "p2"}
        alias_events = target[AssetAlias(name="alias")].asset_alias_events
        assert [event.dest_asset_key for event in alias_events] == [
            AssetUniqueKey(name="b", uri="s3://bucket/b")
        ]
        assert len(list(target.items())) == 2

    def test_replay_outlet_events_without_a_snapshot_does_nothing(self):
        target = OutletEventAccessors()
        IndexedTaskState(status=TaskInstanceState.SUCCESS).replay_outlet_events(target)
        assert list(target.items()) == []


class TestIndexedTaskInstance:
    @pytest.mark.parametrize(
        ("task_ids", "dag_id", "expected_key"),
        [
            (None, None, "custom_key_2"),
            ("the_task", None, "custom_key_2"),
            ("the_task", "the_dag", "custom_key_2"),
            ("upstream", None, "custom_key"),
            (["the_task", "upstream"], None, "custom_key"),
            ("the_task", "other_dag", "custom_key"),
        ],
        ids=["no_task", "own_task", "own_task_and_dag", "upstream", "several", "other_dag"],
    )
    def test_xcom_pull_adds_the_index_for_its_own_xcoms_only(
        self, make_indexed_ti, task_ids, dag_id, expected_key
    ):
        """What the iteration pushed under ``<key>_<index>`` is read back under that name; upstream keys stay."""
        ti = make_indexed_ti(index=2, task_id="the_task", dag_id="the_dag")

        with mock.patch.object(RuntimeTaskInstance, "xcom_pull", autospec=True) as pull:
            ti.xcom_pull(task_ids=task_ids, dag_id=dag_id, key="custom_key")

        assert pull.call_args.kwargs["key"] == expected_key
        assert pull.call_args.kwargs["task_ids"] == task_ids

    @pytest.mark.asyncio
    async def test_axcom_pull_adds_the_index_for_its_own_xcoms_only(self, make_indexed_ti):
        ti = make_indexed_ti(index=2, task_id="the_task", dag_id="the_dag")

        with mock.patch.object(RuntimeTaskInstance, "axcom_pull", autospec=True) as pull:
            await ti.axcom_pull(key="custom_key")
            await ti.axcom_pull(task_ids="upstream", key="custom_key")

        assert [call.kwargs["key"] for call in pull.call_args_list] == ["custom_key_2", "custom_key"]

    @pytest.mark.parametrize(
        ("index", "key", "value", "expected_key"),
        [
            (3, "result", "ok", "result_3"),
            (2, BaseXCom.XCOM_RETURN_KEY, "value1", f"{BaseXCom.XCOM_RETURN_KEY}_2"),
            (1, "custom_key", "value2", "custom_key_1"),
        ],
        ids=["delegates_with_index_suffix", "default_key", "custom_key"],
    )
    def test_xcom_push_suffix(self, make_indexed_ti, index, key, value, expected_key):
        """xcom_push appends the indexed task's index suffix to the XCom key."""
        ti = make_indexed_ti(index=index)

        with mock.patch("airflow.sdk.execution_time.task_runner._xcom_push", autospec=True) as mock_push:
            ti.xcom_push(key=key, value=value)

        mock_push.assert_called_once_with(ti, expected_key, value)

    def test_properties(self, make_indexed_ti):
        ti = make_indexed_ti(index=7, try_number=4, is_async=True, do_xcom_push=False)

        assert ti.is_async is True
        assert ti.do_xcom_push is False

    @staticmethod
    def _parent_context_and_operator():
        parent_operator = mock.create_autospec(BaseOperator, instance=True)
        # The date the task is scheduled from, which is not when this task instance started.
        parent_operator.start_date = timezone.datetime(2020, 1, 1)
        parent = RuntimeTaskInstance.model_construct(
            id=uuid7(),
            task=parent_operator,
            task_id="iterated",
            dag_id="dag",
            run_id="run_1",
            map_index=3,
            try_number=2,
            # What a manual clear leaves behind: the budget raised past the operator's retries.
            max_tries=7,
            start_date=timezone.datetime(2024, 12, 3, 9, 55, 0),
        )
        context = {"ti": parent, "task": parent_operator, "task_state_store": parent.task_state_store}
        operator = mock.create_autospec(BaseOperator, instance=True)
        operator.task_id = "iterated"
        operator.dag_id = "dag"
        operator.retries = 5
        return context, operator

    def test_create_indexed_task_shares_the_parent_identity(self):
        context, operator = self._parent_context_and_operator()

        ti = IndexedTaskInstance.create_indexed_task(context=context, index=4, operator=operator)

        parent = context["ti"]
        assert (ti.id, ti.run_id, ti.map_index, ti.try_number) == (parent.id, "run_1", 3, 2)
        # The retry budget is the parent's, not the operator's retries (5).
        assert (ti.index, ti.max_tries, ti.task) == (4, 7, operator)
        assert ti.start_date == parent.start_date
        assert ti.state == TaskInstanceState.SCHEDULED.value
        assert ti.is_mapped is True

    def test_create_indexed_task_carries_the_parents_context_from_the_server(self, create_runtime_ti):
        """
        An iteration sees the dag run the task instance runs in: its logical date, and a template
        context with ``dag_run`` and ``ds``, which ``get_previous_ti()`` and lineage macros read.
        """
        parent = create_runtime_ti(task=BaseOperator(task_id="iterated"))
        context = parent.get_template_context()

        ti = IndexedTaskInstance.create_indexed_task(context=context, index=0, operator=parent.task)

        assert ti._ti_context_from_server is parent._ti_context_from_server
        template_context = ti.get_template_context()
        assert template_context["logical_date"] is not None
        assert template_context["logical_date"] == context["logical_date"]
        assert template_context["dag_run"] == context["dag_run"]
        assert template_context["ds"] == context["ds"]

    def test_create_indexed_task_takes_the_parents_task_id(self):
        """An iteration's XComs and state belong to the task instance running it, whatever the operator says."""
        context, operator = self._parent_context_and_operator()
        operator.task_id = "group.iterated"

        ti = IndexedTaskInstance.create_indexed_task(context=context, index=4, operator=operator)

        assert ti.task_id == context["ti"].task_id == "iterated"

    def test_create_indexed_task_takes_the_parents_region(self):
        """An iteration runs in the region of the task instance running it, inside a loop too."""
        context, operator = self._parent_context_and_operator()
        parent = context["ti"]
        parent.region_id = uuid7()
        parent.region_index = 1

        ti = IndexedTaskInstance.create_indexed_task(context=context, index=4, operator=operator)

        assert (ti.region_id, ti.region_index) == (parent.region_id, 1)

    def test_create_indexed_task_takes_every_field_of_the_parent_but_its_own(self, create_runtime_ti):
        """
        The operator's ``context["ti"]`` is the indexed task, so it holds what the parent holds: the
        virtualenv operators read its bundle. Walks the model's fields, so a field added later is checked too.
        """
        parent = create_runtime_ti(task=BaseOperator(task_id="iterated"))
        parent.bundle_instance = mock.sentinel.bundle
        parent.hostname = "worker-1"
        parent.context_carrier = {"traceparent": "00-trace-span-01"}
        context = parent.get_template_context()

        ti = IndexedTaskInstance.create_indexed_task(context=context, index=0, operator=parent.task)

        own = {"dag_id", "state", "end_date", "rendered_map_index", "is_mapped", "task"}
        inherited = [name for name in RuntimeTaskInstance.model_fields if name not in own]
        assert {name: getattr(ti, name) for name in inherited} == {
            name: getattr(parent, name) for name in inherited
        }
        assert ti.bundle_instance is mock.sentinel.bundle

    def test_create_indexed_task_sees_the_parents_state_store_through_its_index(self):
        """User code in an iteration gets the parent's store with suffixed keys; the checkpoints do not."""
        context, operator = self._parent_context_and_operator()
        parent_store = context["ti"].task_state_store

        ti = IndexedTaskInstance.create_indexed_task(context=context, index=4, operator=operator)

        assert ti.parent_task_state_store is parent_store
        assert ti.task_state_store == IndexedTaskStateStoreAccessor(parent_store, index=4)
        assert ti.task_state_store is ti.task_state_store  # cached, so the context and ti agree

    @pytest.mark.asyncio
    async def test_pushes_other_than_the_return_value_are_recorded_by_their_bare_key(self):
        """Sync and async pushes are recorded in memory, unsuffixed; the return value has its own slot."""
        context, operator = self._parent_context_and_operator()
        ti = IndexedTaskInstance.create_indexed_task(context=context, index=4, operator=operator)

        with (
            mock.patch("airflow.sdk.execution_time.task_runner._xcom_push", autospec=True) as push,
            mock.patch("airflow.sdk.execution_time.task_runner._axcom_push", autospec=True) as apush,
        ):
            ti.xcom_push(key="sync_key", value=1)
            await ti.axcom_push(key="async_key", value=2)
            ti.xcom_push(key=BaseXCom.XCOM_RETURN_KEY, value="result")
            ti.xcom_push(key="sync_key", value=3)

        assert ti.pushed_xcoms == {"sync_key": 3, "async_key": 2}
        assert [call.args[1] for call in push.call_args_list] == [
            "sync_key_4",
            f"{BaseXCom.XCOM_RETURN_KEY}_4",
            "sync_key_4",
        ]
        assert [call.args[1] for call in apush.call_args_list] == ["async_key_4"]

    def test_each_indexed_task_instance_records_its_own_pushes(self):
        context, operator = self._parent_context_and_operator()
        first = IndexedTaskInstance.create_indexed_task(context=context, index=0, operator=operator)
        second = IndexedTaskInstance.create_indexed_task(context=context, index=1, operator=operator)

        with mock.patch("airflow.sdk.execution_time.task_runner._xcom_push", autospec=True):
            first.xcom_push(key="foo", value="first")

        assert first.pushed_xcoms == {"foo": "first"}
        assert second.pushed_xcoms == {}

    def test_create_indexed_task_rejects_negative_index(self):
        context, operator = self._parent_context_and_operator()

        with pytest.raises(ValueError, match="requires index >= 0, got -1"):
            IndexedTaskInstance.create_indexed_task(context=context, index=-1, operator=operator)


class TestIndexedTaskRunner:
    def test_dag_id_property(self, make_indexed_ti):
        ti = make_indexed_ti(dag_id="my_dag")
        executor = IndexedTaskRunner(task_instance=ti)
        assert executor.dag_id == "my_dag"

    def test_task_id_property(self, make_indexed_ti):
        ti = make_indexed_ti(task_id="my_task")
        executor = IndexedTaskRunner(task_instance=ti)
        assert executor.task_id == "my_task"

    def test_task_index(self, make_indexed_ti):
        ti = make_indexed_ti(index=3)
        executor = IndexedTaskRunner(task_instance=ti)
        assert executor.task_index == ti.index
        assert executor.task_index == 3

    def test_operator_property(self, make_indexed_ti):
        ti = make_indexed_ti()
        executor = IndexedTaskRunner(task_instance=ti)
        assert executor.operator is ti.task

    def test_is_async_property_sync(self, make_indexed_ti):
        ti = make_indexed_ti(is_async=False)
        executor = IndexedTaskRunner(task_instance=ti)
        assert executor.is_async is False

    def test_is_async_property_async(self, make_indexed_ti):
        ti = make_indexed_ti(is_async=True)
        executor = IndexedTaskRunner(task_instance=ti)
        assert executor.is_async is True

    def test_context_for_swaps_the_keys_the_indexed_task_owns(self, make_indexed_ti):
        """
        ``ti``, ``task_instance``, ``task`` and ``task_state_store`` become the indexed task's on a
        copy of the parent's context; the rest, outlet events included, comes over as it is.
        """
        ti = make_indexed_ti(index=3)
        ti.parent_task_state_store = mock.MagicMock(spec=TaskStateStoreAccessor, name="parent_store")
        parent_ti = mock.MagicMock(spec=model_spec(RuntimeTaskInstance), name="parent_ti")
        parent_events = mock.MagicMock(spec=OutletEventAccessors, name="parent_events")
        parent = {
            "ti": parent_ti,
            "task_instance": parent_ti,
            "task": parent_ti.task,
            "task_state_store": parent_ti.task_state_store,
            "outlet_events": parent_events,
            "params": {"p": 1},
        }

        context = ti.context_for(parent)

        assert context["ti"] is ti
        assert context["task_instance"] is ti
        assert context["task"] is ti.task
        assert context["task_state_store"] is ti.task_state_store
        assert context["outlet_events"] is parent_events
        assert context["params"] == {"p": 1}
        assert context["params"] is not parent["params"]
        assert parent["ti"] is parent_ti

    def test_context_for_swaps_the_outlet_events_when_given(self, make_indexed_ti):
        ti = make_indexed_ti(index=3)
        ti.parent_task_state_store = mock.MagicMock(spec=TaskStateStoreAccessor, name="parent_store")
        own_events = OutletEventAccessors()
        parent = {
            "ti": mock.MagicMock(spec=model_spec(RuntimeTaskInstance), name="parent_ti"),
            "outlet_events": mock.MagicMock(spec=OutletEventAccessors, name="parent_events"),
        }

        context = ti.context_for(parent, outlet_events=own_events)

        assert context["outlet_events"] is own_events

    def test_indexed_context_is_the_parents_seen_from_the_indexed_task(self, make_indexed_ti):
        """
        Inside the block the indexed task has its own ti, state store view and outlet events on a
        copy of the parent's context, and that copy is the current context.
        """
        ti = make_indexed_ti(index=3)
        ti.parent_task_state_store = mock.MagicMock(spec=TaskStateStoreAccessor, name="parent_store")
        parent_ti = mock.MagicMock(spec=model_spec(RuntimeTaskInstance), name="parent_ti")
        parent = {
            "ti": parent_ti,
            "task_instance": parent_ti,
            "task": parent_ti.task,
            "task_state_store": parent_ti.task_state_store,
            "outlet_events": mock.MagicMock(spec=OutletEventAccessors, name="parent_events"),
            "inlet_events": mock.MagicMock(spec=InletEventsAccessors, name="inlet_events"),
            "dag_run": mock.MagicMock(spec=DagRun, name="dag_run"),
            "params": {"p": 1},
        }
        runner = IndexedTaskRunner(task_instance=ti)

        with runner.indexed_context(parent) as indexed_context:
            assert get_current_context() is indexed_context
            assert indexed_context["ti"] is ti
            assert indexed_context["task_instance"] is ti
            assert indexed_context["task"] is ti.task
            assert indexed_context["task_state_store"] is ti.task_state_store
            assert indexed_context["outlet_events"] is runner.outlet_events
            assert indexed_context["params"] == {"p": 1}
            # a copy, so concurrent indexed tasks cannot leak into each other
            assert indexed_context["params"] is not parent["params"]

        assert runner._context is indexed_context  # remembered for the state-change callbacks
        assert parent["ti"] is parent_ti
        assert parent["task"] is parent_ti.task
        assert parent["outlet_events"] is not runner.outlet_events

    def test_outlet_events_can_be_handed_in(self, make_indexed_ti):
        events = mock.MagicMock(spec=OutletEventAccessors, name="events")
        executor = IndexedTaskRunner(task_instance=make_indexed_ti(), outlet_events=events)
        assert executor.outlet_events is events

    def test_merge_outlet_events_into_folds_them_into_one_event_per_asset(self, make_indexed_ti):
        """Siblings emitting to one asset share its event: the last extra wins, the rest accumulates."""
        parent = OutletEventAccessors()
        asset = Asset(name="a", uri="s3://bucket/a")
        first = IndexedTaskRunner(task_instance=make_indexed_ti(index=0))
        first.outlet_events[asset].extra = {"rows": 1, "from": "first"}
        first.outlet_events[asset].add_partitions(["p1"])
        second = IndexedTaskRunner(task_instance=make_indexed_ti(index=1))
        second.outlet_events[asset].extra = {"rows": 2}
        second.outlet_events[asset].add_partitions(["p2"])
        second.outlet_events[AssetAlias(name="alias")].asset_alias_events.append(
            AssetAliasEvent(
                source_alias_name="alias",
                dest_asset_key=AssetUniqueKey(name="b", uri="s3://bucket/b"),
                dest_asset_extra={},
                extra={},
            )
        )

        first.merge_outlet_events_into(parent)
        second.merge_outlet_events_into(parent)

        assert parent[asset].extra == {"rows": 2, "from": "first"}
        assert parent[asset].partition_keys == {"p1", "p2"}
        assert len(parent[AssetAlias(name="alias")].asset_alias_events) == 1
        assert len(list(parent.items())) == 2

    def test_enter_sets_start_time(self, make_indexed_ti):
        ti = make_indexed_ti()
        executor = IndexedTaskRunner(task_instance=ti)
        assert executor._start_time is None
        executor.__enter__()
        assert executor._start_time is not None

    def test_enter_returns_self(self, make_indexed_ti):
        ti = make_indexed_ti()
        executor = IndexedTaskRunner(task_instance=ti)
        with executor as ctx:
            assert ctx is executor

    def test_in_flight_registers_the_operator_while_its_code_runs(self, make_indexed_ti):
        """run()/arun() enter in_flight() in the thread or coroutine running the operator, not __enter__."""
        ti = make_indexed_ti()
        state = IterationState(mock.Mock(spec=structlog.typing.FilteringBoundLogger))
        runner = IndexedTaskRunner(task_instance=ti, register=state)

        with runner:
            assert ti.task not in state
            with runner.in_flight():
                assert ti.task in state
            assert ti.task not in state

    def test_in_flight_unregisters_on_failure(self, make_indexed_ti):
        """The operator leaves the register even when it raises, so on_kill() never reaches a stopped one."""
        ti = make_indexed_ti()
        state = IterationState(mock.Mock(spec=structlog.typing.FilteringBoundLogger))
        runner = IndexedTaskRunner(task_instance=ti, register=state)

        with pytest.raises(ValueError, match="boom"):
            with runner.in_flight():
                raise ValueError("boom")

        assert ti.task not in state
        ti.task.on_kill.assert_not_called()

    def test_in_flight_leaves_the_operator_the_parent_timeout_strikes_registered(self, make_indexed_ti):
        """
        The timeout lands on the loop thread; the operator's on_kill must not run there, so the
        operator stays registered for the parent's kill off the loop once the timeout has unwound.
        """
        ti = make_indexed_ti()
        state = IterationState(mock.Mock(spec=structlog.typing.FilteringBoundLogger))
        runner = IndexedTaskRunner(task_instance=ti, register=state)

        with pytest.raises(AirflowTaskTimeout):
            with runner.in_flight():
                raise AirflowTaskTimeout("the task ran out of time")

        ti.task.on_kill.assert_not_called()
        assert ti.task in state

    def test_in_flight_keeps_operators_that_compare_equal_apart(self, make_indexed_ti):
        """Indexed operators of one iterated task compare equal; each is registered on its own."""
        first, second = make_indexed_ti(index=0), make_indexed_ti(index=1)
        first.task, second.task = BaseOperator(task_id="same"), BaseOperator(task_id="same")
        assert first.task == second.task
        state = IterationState(mock.Mock(spec=structlog.typing.FilteringBoundLogger))

        with IndexedTaskRunner(task_instance=first, register=state).in_flight():
            with IndexedTaskRunner(task_instance=second, register=state).in_flight():
                assert len(state.take_in_flight()) == 2

    def test_the_register_is_optional(self, make_indexed_ti):
        """When no register is supplied (the default), in_flight() must not raise."""
        ti = make_indexed_ti()
        runner = IndexedTaskRunner(task_instance=ti)
        with runner, runner.in_flight():
            pass  # should not raise

    def test_exit_success_leaves_the_state_to_report_success(self, make_indexed_ti):
        """__exit__ without an exception changes no state; report_success() marks the task instance SUCCESS."""
        ti = make_indexed_ti()
        state_before = ti.state
        runner = IndexedTaskRunner(task_instance=ti)
        with runner:
            pass  # no exception
        assert ti.state == state_before

        runner.report_success()

        assert ti.state == TaskInstanceState.SUCCESS

    def test_exit_with_task_deferred_reraises(self, make_indexed_ti):
        """TaskDeferred must propagate unchanged through __exit__."""
        ti = make_indexed_ti()
        trigger = mock.Mock(spec=BaseTrigger)
        deferred = TaskDeferred(trigger=trigger, method_name="resume")

        with pytest.raises(TaskDeferred):
            with IndexedTaskRunner(task_instance=ti):
                raise deferred

    @staticmethod
    def _parent_context(task):
        """A parent context with what clone_context needs and a parent-side state store."""
        context = mock_context(task)
        context["inlet_events"] = mock.MagicMock(spec=InletEventsAccessors, name="inlet_events")
        context["dag_run"] = mock.MagicMock(spec=DagRun, name="dag_run")
        context["task_state_store"] = mock.MagicMock(spec=TaskStateStoreAccessor, name="parent_store")
        return context

    def test_run_delegates_to_the_task_runner(self, make_indexed_ti):
        """run() must call _TaskRunner.run with the indexed task's view of the given context."""
        ti = make_indexed_ti()
        ti.parent_task_state_store = mock.MagicMock(spec=TaskStateStoreAccessor, name="parent_store")
        task = BaseOperator(task_id="test_task")
        get_inline_dag("test_dag", task)
        context = self._parent_context(task)
        executor = IndexedTaskRunner(task_instance=ti)

        with mock.patch.object(
            _TaskRunner,
            "run",
            autospec=True,
            return_value="result",
        ) as mock_execute:
            result = executor.run(context)

        mock_execute.assert_called_once()
        passed_ti, indexed_context, log = mock_execute.call_args.args
        assert (passed_ti, log) == (ti, executor.log)
        assert indexed_context["ti"] is ti
        assert indexed_context["task_state_store"] is ti.task_state_store
        assert indexed_context["outlet_events"] is executor.outlet_events
        assert context["ti"] is not ti  # the parent's context is untouched
        assert result == "result"

    @pytest.mark.asyncio
    async def test_arun_delegates_to_execute_async_task(self, make_indexed_ti):
        """arun() must call _execute_async_task with the indexed task's view of the given context."""
        ti = make_indexed_ti(is_async=True)
        ti.parent_task_state_store = mock.MagicMock(spec=TaskStateStoreAccessor, name="parent_store")
        task = BaseOperator(task_id="test_task")
        get_inline_dag("test_dag", task)
        context = self._parent_context(task)
        executor = IndexedTaskRunner(task_instance=ti)

        with mock.patch(
            "airflow.sdk.execution_time.task_runner._execute_async_task",
            autospec=True,
            return_value="async_result",
        ) as mock_async_execute:
            result = await executor.arun(context)

        mock_async_execute.assert_called_once()
        indexed_context, passed_ti, log = mock_async_execute.call_args.args
        assert (passed_ti, log) == (ti, executor.log)
        assert indexed_context["ti"] is ti
        assert indexed_context["task_state_store"] is ti.task_state_store
        assert result == "async_result"

    def test_exit_success_reports_nothing_until_report_success(self, make_indexed_ti):
        """
        A success is reported once its checkpoint is written, by report_success(), not by the exit.

        The callback then speaks for work a retry will not run again; it gets the state and an
        ``end_date`` on the indexed task instance, as a plain task's callback does.
        """
        fired: list[str] = []
        ti = make_indexed_ti()
        task = BaseOperator(
            task_id="cb_task",
            on_success_callback=lambda ctx: fired.append(("success", ti.state, ti.end_date)),
        )
        get_inline_dag("cb_dag", task)
        ti.task = task
        state_before = ti.state
        context = mock_context(task)
        executor = IndexedTaskRunner(task_instance=ti)
        executor._context = context

        with executor:
            pass

        assert fired == []
        assert ti.state == state_before

        executor.report_success()

        assert fired == [("success", TaskInstanceState.SUCCESS, ti.end_date)]
        assert ti.end_date is not None

    @pytest.mark.parametrize(
        "exception",
        [
            RuntimeError("transient"),
            AirflowFailException("do not retry"),
            AirflowTaskTimeout("the task ran out of time"),
            SystemExit(1),
        ],
        ids=["error", "fail", "timeout", "system-exit"],
    )
    def test_exit_notes_a_failure_without_deciding_it(self, make_indexed_ti, exception):
        """Whether a failure is retried is the task's fate: __exit__ only notes it, no state, no callback."""
        fired: list[str] = []
        ti = make_indexed_ti(try_number=1, max_tries=3)
        task = BaseOperator(
            task_id="cb_task",
            on_failure_callback=lambda ctx: fired.append("failure"),
            on_retry_callback=lambda ctx: fired.append("retry"),
        )
        get_inline_dag("cb_dag", task)
        ti.task = task
        state_before = ti.state
        runner = IndexedTaskRunner(task_instance=ti)
        runner._context = mock_context(task)

        with pytest.raises(type(exception)):
            with runner:
                raise exception

        assert runner.failure is exception
        assert fired == []
        assert ti.state == state_before

    @pytest.mark.parametrize(
        ("task_will_retry", "fired_callback", "state"),
        [
            pytest.param(True, "retry", TaskInstanceState.UP_FOR_RETRY, id="retried"),
            pytest.param(False, "failure", TaskInstanceState.FAILED, id="failed"),
        ],
    )
    def test_report_failure_follows_the_tasks_fate(
        self, make_indexed_ti, task_will_retry, fired_callback, state
    ):
        """The callback gets the state and an ``end_date``, whether the task is retried or fails for good."""
        fired: list[tuple] = []
        ti = make_indexed_ti(try_number=1, max_tries=3)
        # An indexed task instance starts without one (create_indexed_task sets none); the factory
        # fills in a default.
        ti.end_date = None
        task = BaseOperator(
            task_id="cb_task",
            on_failure_callback=lambda ctx: fired.append(("failure", ti.end_date)),
            on_retry_callback=lambda ctx: fired.append(("retry", ti.end_date)),
        )
        get_inline_dag("cb_dag", task)
        ti.task = task
        runner = IndexedTaskRunner(task_instance=ti)
        runner._context = mock_context(task)
        with pytest.raises(RuntimeError):
            with runner:
                raise RuntimeError("boom")

        runner.report_failure(task_will_retry=task_will_retry)

        assert ti.end_date is not None
        assert fired == [(fired_callback, ti.end_date)]
        assert ti.state == state

    @pytest.mark.parametrize(
        ("try_number", "max_tries", "eligible"),
        [
            (1, 0, False),  # no retries: the only attempt fails
            (1, 1, True),  # one retry: the first attempt is retried
            (2, 1, False),  # one retry: the second attempt fails
            (3, 3, True),  # three retries: the third attempt is still retried
            (4, 3, False),  # three retries: the fourth attempt fails
            (2, 3, True),  # cleared after one attempt with two retries: budget raised to 3
        ],
    )
    def test_is_eligible_to_retry_follows_the_server_rule(
        self, make_indexed_ti, try_number, max_tries, eligible
    ):
        """The attempt numbers the parent really has (the first is 1) and ``try_number <= max_tries``."""
        assert make_indexed_ti(try_number=try_number, max_tries=max_tries).is_eligible_to_retry is eligible

    def test_exit_skip_reports_nothing_until_report_skip(self, make_indexed_ti):
        """
        A skipped iteration is neither a failure nor a retry, whatever budget is left.

        The exit lets the skip through untouched; report_skip(), once the SKIPPED checkpoint is
        written, sets the state and ``end_date`` and fires the skipped callback only.
        """
        fired: list[str] = []
        ti = make_indexed_ti(try_number=1, max_tries=3)
        task = BaseOperator(
            task_id="cb_task",
            on_skipped_callback=lambda ctx: fired.append("skipped"),
            on_failure_callback=lambda ctx: fired.append("failure"),
            on_retry_callback=lambda ctx: fired.append("retry"),
        )
        get_inline_dag("cb_dag", task)
        ti.task = task
        state_before = ti.state
        executor = IndexedTaskRunner(task_instance=ti)
        executor._context = mock_context(task)

        with pytest.raises(AirflowSkipException):
            with executor:
                raise AirflowSkipException("nothing to do")

        assert fired == []
        assert ti.state == state_before
        assert executor.failure is None

        executor.report_skip()

        assert fired == ["skipped"]
        assert ti.state == TaskInstanceState.SKIPPED
        assert ti.end_date is not None

    def test_exit_cancelled_iteration_gets_no_state_and_no_callback(self, make_indexed_ti):
        """Cancelled because the task is stopping: the iteration neither failed nor will be retried."""
        fired: list[str] = []
        ti = make_indexed_ti(try_number=1, max_tries=3)
        task = BaseOperator(
            task_id="cb_task",
            on_failure_callback=lambda ctx: fired.append("failure"),
            on_retry_callback=lambda ctx: fired.append("retry"),
        )
        get_inline_dag("cb_dag", task)
        ti.task = task
        state_before = ti.state
        executor = IndexedTaskRunner(task_instance=ti)
        executor._context = mock_context(task)

        with pytest.raises(asyncio.CancelledError):
            with executor:
                raise asyncio.CancelledError()

        assert fired == []
        assert ti.state == state_before

    def test_report_without_a_context_skips_callbacks(self, make_indexed_ti):
        """When _context is not set (the runner never entered its context), callbacks must not fire."""
        fired: list[str] = []
        ti = make_indexed_ti()
        task = BaseOperator(
            task_id="cb_task",
            on_success_callback=lambda ctx: fired.append("success"),
            on_skipped_callback=lambda ctx: fired.append("skipped"),
        )
        get_inline_dag("cb_dag", task)
        ti.task = task
        executor = IndexedTaskRunner(task_instance=ti)
        # _context intentionally left as None

        with executor:
            pass
        executor.report_success()
        executor.report_skip()

        assert fired == []


class TestSerializeOutletEvents:
    """Tests for the wire format produced by ``_serialize_outlet_events``."""

    def test_emits_single_event_when_no_partition_keys(self):
        accessors = OutletEventAccessors()
        accessors[Asset(name="a")].extra = {"x": 1}

        events = list(_serialize_outlet_events(accessors))

        assert events == [{"dest_asset_key": {"name": "a", "uri": "a"}, "extra": {"x": 1}}]

    def test_emits_one_event_per_partition_key(self):
        accessors = OutletEventAccessors()
        accessors[Asset(name="a")].partition_keys = {"us", "eu"}

        events = list(_serialize_outlet_events(accessors))

        assert sorted(events, key=lambda e: e["partition_key"]) == [
            {"dest_asset_key": {"name": "a", "uri": "a"}, "extra": {}, "partition_key": "eu"},
            {"dest_asset_key": {"name": "a", "uri": "a"}, "extra": {}, "partition_key": "us"},
        ]

    def test_dedupes_partition_keys_at_serialization(self):
        accessors = OutletEventAccessors()
        accessor = accessors[Asset(name="a")]
        accessor.add_partitions("us")
        accessor.add_partitions("us")
        accessor.add_partitions(["us", "eu"])

        events = list(_serialize_outlet_events(accessors))

        assert sorted(events, key=lambda e: e["partition_key"]) == [
            {"dest_asset_key": {"name": "a", "uri": "a"}, "extra": {}, "partition_key": "eu"},
            {"dest_asset_key": {"name": "a", "uri": "a"}, "extra": {}, "partition_key": "us"},
        ]


class TestRuntimeTaskInstance:
    def test_get_context_without_ti_context_from_server(self, mocked_parse, make_ti_context):
        """Test get_template_context without ti_context_from_server."""

        task = BaseOperator(task_id="hello")
        dag_id = "basic_task"

        # Assign task to Dag
        get_inline_dag(dag_id=dag_id, task=task)

        ti_id = uuid7()
        ti = TaskInstance(
            id=ti_id,
            task_id=task.task_id,
            dag_id=dag_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
        )
        start_date = timezone.datetime(2025, 1, 1)

        # Keep the context empty
        runtime_ti = RuntimeTaskInstance.model_construct(
            **ti.model_dump(exclude_unset=True),
            task=task,
            _ti_context_from_server=None,
            start_date=start_date,
        )
        context = runtime_ti.get_template_context()

        # Verify the context keys and values
        assert context == {
            "params": {},
            "var": {
                "json": VariableAccessor(deserialize_json=True),
                "value": VariableAccessor(deserialize_json=False),
            },
            "conn": ConnectionAccessor(),
            "dag": runtime_ti.task.dag,
            "inlets": task.inlets,
            "inlet_events": InletEventsAccessors(inlets=[]),
            "macros": MacrosAccessor(),
            "map_index_template": task.map_index_template,
            "outlet_events": OutletEventAccessors(),
            "outlets": task.outlets,
            "run_id": "test_run",
            "task": task,
            "task_instance": runtime_ti,
            "task_state_store": TaskStateStoreAccessor(
                ti_id=ti_id, scope=TaskScope(dag_id=dag_id, run_id="test_run", task_id="hello")
            ),
            "ti": runtime_ti,
        }

    def test_state_store_accessor_carries_stats_tags(self, create_runtime_ti):
        runtime_ti = create_runtime_ti(task=BaseOperator(task_id="hello"))

        accessor = runtime_ti.get_template_context()["task_state_store"]

        assert accessor._stats_tags == {**runtime_ti.stats_tags, "operator": "BaseOperator"}

    def test_task_state_store_scope_carries_region_coordinates(self, create_runtime_ti):
        region_id = uuid7()
        runtime_ti = create_runtime_ti(task=BaseOperator(task_id="hello"))
        runtime_ti.region_id = region_id
        runtime_ti.region_index = 4

        accessor = runtime_ti.get_template_context()["task_state_store"]

        assert accessor == TaskStateStoreAccessor(
            ti_id=runtime_ti.id,
            scope=TaskScope(
                dag_id=runtime_ti.dag_id,
                run_id=runtime_ti.run_id,
                task_id="hello",
                map_index=4,
                region_id=region_id,
            ),
        )

    def test_macros_in_context_are_scoped_to_the_tasks_team(self, create_runtime_ti, mock_supervisor_comms):
        """The accessor placed in the context must carry the team the server reported."""
        from airflow.sdk.plugins_manager import AirflowPlugin

        from tests_common.test_utils.mock_plugins import mock_plugin_manager

        def team_a_macro():
            return "team-a"

        class TeamAPlugin(AirflowPlugin):
            name = "team_a_macros"
            team_name = "team-a"
            macros = [team_a_macro]

        runtime_ti = create_runtime_ti(task=BaseOperator(task_id="hello"), dag_id="basic_task")
        # Stand in for a multi-team server handing this task to a worker as team-b's.
        runtime_ti._ti_context_from_server.multi_team = True
        runtime_ti._ti_context_from_server.dag_run.team_name = "team-b"

        dr = runtime_ti._ti_context_from_server.dag_run
        mock_supervisor_comms.send.return_value = PrevSuccessfulDagRunResult(
            data_interval_end=dr.logical_date - timedelta(hours=1),
            data_interval_start=dr.logical_date - timedelta(hours=2),
            start_date=dr.start_date - timedelta(hours=1),
            end_date=dr.start_date,
        )

        with mock_plugin_manager(plugins=[TeamAPlugin]):
            macros = runtime_ti.get_template_context()["macros"]

            with pytest.raises(AttributeError, match="belong to team 'team-a'"):
                macros.team_a_macros

    def test_get_context_with_ti_context_from_server(self, create_runtime_ti, mock_supervisor_comms):
        """Test the context keys are added when sent from API server (mocked)"""

        task = BaseOperator(task_id="hello")

        # Assume the context is sent from the API server
        # `task-sdk/tests/api/test_client.py::test_task_instance_start` checks the context is received
        # from the API server
        runtime_ti = create_runtime_ti(task=task, dag_id="basic_task")

        dr = runtime_ti._ti_context_from_server.dag_run

        mock_supervisor_comms.send.return_value = PrevSuccessfulDagRunResult(
            data_interval_end=dr.logical_date - timedelta(hours=1),
            data_interval_start=dr.logical_date - timedelta(hours=2),
            start_date=dr.start_date - timedelta(hours=1),
            end_date=dr.start_date,
        )

        context = runtime_ti.get_template_context()

        assert context == {
            "params": {},
            "var": {
                "json": VariableAccessor(deserialize_json=True),
                "value": VariableAccessor(deserialize_json=False),
            },
            "conn": ConnectionAccessor(),
            "dag": runtime_ti.task.dag,
            "inlets": task.inlets,
            "inlet_events": InletEventsAccessors(inlets=[]),
            "macros": MacrosAccessor(),
            "map_index_template": task.map_index_template,
            "outlet_events": OutletEventAccessors(),
            "outlets": task.outlets,
            "prev_data_interval_end_success": timezone.datetime(2024, 12, 1, 0, 0, 0),
            "prev_data_interval_start_success": timezone.datetime(2024, 11, 30, 23, 0, 0),
            "prev_end_date_success": timezone.datetime(2024, 12, 1, 1, 0, 0),
            "prev_start_date_success": timezone.datetime(2024, 12, 1, 0, 0, 0),
            "run_id": "test_run",
            "task": task,
            "task_instance": runtime_ti,
            "task_state_store": TaskStateStoreAccessor(
                ti_id=runtime_ti.id,
                scope=TaskScope(dag_id=runtime_ti.dag_id, run_id="test_run", task_id="hello"),
            ),
            "ti": runtime_ti,
            "dag_run": dr,
            "data_interval_end": timezone.datetime(2024, 12, 1, 1, 0, 0),
            "data_interval_start": timezone.datetime(2024, 12, 1, 1, 0, 0),
            "logical_date": timezone.datetime(2024, 12, 1, 1, 0, 0),
            "task_reschedule_count": 0,
            "triggering_asset_events": TriggeringAssetEventsAccessor.build(dr.consumed_asset_events),
            "ds": "2024-12-01",
            "ds_nodash": "20241201",
            "task_instance_key_str": "basic_task__hello__20241201",
            "ts": "2024-12-01T01:00:00+00:00",
            "ts_nodash": "20241201T010000",
            "ts_nodash_with_tz": "20241201T010000+0000",
            "partition_key": dr.partition_key,
            "partition_date": dr.partition_date,
        }

    def test_partition_key_in_context(self, create_runtime_ti, mock_supervisor_comms):
        """Test that partition_key from dag_run is exposed in the template context."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, dag_id="basic_task")

        dr = runtime_ti._ti_context_from_server.dag_run

        mock_supervisor_comms.send.return_value = PrevSuccessfulDagRunResult(
            data_interval_end=dr.logical_date - timedelta(hours=1),
            data_interval_start=dr.logical_date - timedelta(hours=2),
            start_date=dr.start_date - timedelta(hours=1),
            end_date=dr.start_date,
        )

        context = runtime_ti.get_template_context()

        # Default: partition_key is None
        assert context["partition_key"] is None

        # Set partition_key on dag_run and verify it surfaces in context
        dr.partition_key = "some-partition"
        context = runtime_ti.get_template_context()
        assert context["partition_key"] == "some-partition"

    def test_partition_date_in_context(self, create_runtime_ti, mock_supervisor_comms):
        """Test that partition_date from dag_run is exposed in the template context."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, dag_id="basic_task")

        dr = runtime_ti._ti_context_from_server.dag_run

        mock_supervisor_comms.send.return_value = PrevSuccessfulDagRunResult(
            data_interval_end=dr.logical_date - timedelta(hours=1),
            data_interval_start=dr.logical_date - timedelta(hours=2),
            start_date=dr.start_date - timedelta(hours=1),
            end_date=dr.start_date,
        )

        context = runtime_ti.get_template_context()

        # Default: partition_date is None
        assert context["partition_date"] is None

        # Set partition_date on dag_run and verify it surfaces in context
        partition_date = timezone.datetime(2026, 5, 20, 1, 0, 0)
        dr.partition_date = partition_date
        context = runtime_ti.get_template_context()
        assert context["partition_date"] == partition_date

        # Naive datetime is coerced to tz-aware so Jinja `| ds` / `| ts` filters
        # operate on a real awareness boundary.
        dr.partition_date = datetime(2026, 5, 20, 1, 0, 0)
        context = runtime_ti.get_template_context()
        assert context["partition_date"].tzinfo is not None

    def test_lazy_loading_not_triggered_until_accessed(self, create_runtime_ti, mock_supervisor_comms):
        """Ensure lazy-loaded attributes are not resolved until accessed."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, dag_id="basic_task")

        mock_supervisor_comms.send.return_value = PrevSuccessfulDagRunResult(
            data_interval_end=timezone.datetime(2025, 1, 1, 2, 0, 0),
            data_interval_start=timezone.datetime(2025, 1, 1, 1, 0, 0),
            start_date=timezone.datetime(2025, 1, 1, 1, 0, 0),
            end_date=timezone.datetime(2025, 1, 1, 2, 0, 0),
        )

        context = runtime_ti.get_template_context()

        # Assert lazy attributes are not resolved initially
        mock_supervisor_comms.send.assert_not_called()

        # Access a lazy-loaded attribute to trigger computation
        assert context["prev_data_interval_start_success"] == timezone.datetime(2025, 1, 1, 1, 0, 0)

        # Now the lazy attribute should trigger the call
        mock_supervisor_comms.send.assert_called_once()

    def test_task_state_store_is_cached(self, create_runtime_ti):
        """Repeated access must return the same instance, not rebuild a new accessor each time."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, dag_id="basic_task")

        first = runtime_ti.task_state_store
        second = runtime_ti.task_state_store

        assert first is second

    def test_task_state_store_used_by_template_context_is_the_cached_instance(self, create_runtime_ti):
        """``get_template_context()`` must wire in the same cached accessor, not a fresh one."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, dag_id="basic_task")

        context = runtime_ti.get_template_context()

        assert context["task_state_store"] is runtime_ti.task_state_store

    @pytest.mark.parametrize(
        ("map_index", "expected_scope_map_index"),
        [
            pytest.param(None, -1, id="explicit-none-map-index-falls-back-to-minus-one"),
            pytest.param(0, 0, id="mapped-task-index-zero"),
            pytest.param(3, 3, id="mapped-task-index-three"),
        ],
    )
    def test_task_state_store_scope_reflects_map_index(
        self, create_runtime_ti, map_index, expected_scope_map_index
    ):
        """The scope used to namespace task-state-store keys must match the TI's own map_index,
        falling back to -1 when map_index is None (e.g. an unmapped task)."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, dag_id="basic_task", map_index=map_index)
        assert runtime_ti.map_index == map_index

        scope = runtime_ti.task_state_store._scope

        assert scope.map_index == expected_scope_map_index
        assert scope.dag_id == runtime_ti.dag_id
        assert scope.run_id == runtime_ti.run_id
        assert scope.task_id == runtime_ti.task_id

    def test_get_connection_from_context(self, create_runtime_ti, mock_supervisor_comms):
        """Test that the connection is fetched from the API server via the Supervisor lazily when accessed"""

        task = BaseOperator(task_id="hello")

        conn = ConnectionResult(
            conn_id="test_conn",
            conn_type="mysql",
            host="mysql",
            schema="airflow",
            login="root",
            password="password",
            port=1234,
            extra='{"extra_key": "extra_value"}',
        )

        runtime_ti = create_runtime_ti(task=task, dag_id="test_get_connection_from_context")
        mock_supervisor_comms.send.return_value = conn

        context = runtime_ti.get_template_context()

        # Assert that the connection is not fetched from the API server yet!
        # The connection should be only fetched connection is accessed
        mock_supervisor_comms.send.assert_not_called()

        # Access the connection from the context
        conn_from_context = context["conn"].test_conn

        mock_supervisor_comms.send.assert_any_call(GetConnection(conn_id="test_conn"))

        assert conn_from_context == Connection(
            conn_id="test_conn",
            conn_type="mysql",
            description=None,
            host="mysql",
            schema="airflow",
            login="root",
            password="password",
            port=1234,
            extra='{"extra_key": "extra_value"}',
        )

        dejson_from_conn = conn_from_context.extra_dejson
        assert dejson_from_conn == {"extra_key": "extra_value"}

    def test_template_render(self, create_runtime_ti):
        task = BaseOperator(task_id="test_template_render_task")

        runtime_ti = create_runtime_ti(task=task, dag_id="test_template_render")
        template_context = runtime_ti.get_template_context()
        result = runtime_ti.task.render_template(
            "Task: {{ dag.dag_id }} -> {{ task.task_id }}", template_context
        )
        assert result == "Task: test_template_render -> test_template_render_task"

    @pytest.mark.parametrize(
        ("content", "expected_output"),
        [
            ('{{ conn.get("a_connection").host }}', "hostvalue"),
            ('{{ conn.get("a_connection", "unused_fallback").host }}', "hostvalue"),
            ("{{ conn.a_connection.host }}", "hostvalue"),
            ("{{ conn.a_connection.login }}", "loginvalue"),
            ("{{ conn.a_connection.schema }}", "schemavalues"),
            ("{{ conn.a_connection.password }}", "passwordvalue"),
            ('{{ conn.a_connection.extra_dejson["extra__asana__workspace"] }}', "extra1"),
            ("{{ conn.a_connection.extra_dejson.extra__asana__workspace }}", "extra1"),
        ],
    )
    def test_template_with_connection(
        self, content, expected_output, create_runtime_ti, mock_supervisor_comms
    ):
        """
        Test the availability of connections in templates
        """
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, dag_id="test_template_with_connection")

        conn = ConnectionResult(
            conn_id="a_connection",
            conn_type="a_type",
            host="hostvalue",
            login="loginvalue",
            password="passwordvalue",
            schema="schemavalues",
            extra='{"extra__asana__workspace": "extra1"}',
            port=None,
        )

        mock_supervisor_comms.send.return_value = conn

        context = runtime_ti.get_template_context()
        result = runtime_ti.task.render_template(content, context)
        assert result == expected_output

    @pytest.mark.parametrize(
        ("accessor_type", "var_value", "expected_value"),
        [
            pytest.param("value", "test_value", "test_value"),
            pytest.param(
                "json",
                '{\r\n  "key1": "value1",\r\n  "key2": "value2",\r\n  "enabled": true,\r\n  "threshold": 42\r\n}',
                {"key1": "value1", "key2": "value2", "enabled": True, "threshold": 42},
            ),
        ],
    )
    def test_get_variable_from_context(
        self, create_runtime_ti, mock_supervisor_comms, accessor_type, var_value: str, expected_value
    ):
        """Test that the variable is fetched from the API server via the Supervisor lazily when accessed"""

        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task)

        var = VariableResult(key="test_key", value=var_value)

        mock_supervisor_comms.send.return_value = var

        context = runtime_ti.get_template_context()

        # Assert that the variable is not fetched from the API server yet!
        # The variable should be only fetched connection is accessed
        mock_supervisor_comms.send.assert_not_called()

        # Access the variable from the context
        var_from_context = context["var"][accessor_type].test_key

        mock_supervisor_comms.send.assert_any_call(GetVariable(key="test_key"))

        assert var_from_context == expected_value

    @pytest.mark.parametrize(
        "map_indexes",
        [
            pytest.param(-1, id="not_mapped_index"),
            pytest.param(1, id="single_map_index"),
            pytest.param([0, 1], id="multiple_map_indexes"),
            pytest.param((0, 1), id="any_iterable_multi_indexes"),
            pytest.param(None, id="index_none"),
            pytest.param(NOTSET, id="index_not_set"),
        ],
    )
    @pytest.mark.parametrize(
        "task_ids",
        [
            pytest.param("push_task", id="single_task"),
            pytest.param(["push_task1", "push_task2"], id="tid_multiple_tasks"),
            pytest.param({"push_task1", "push_task2"}, id="tid_any_iterable"),
            pytest.param(None, id="tid_none"),
            pytest.param(NOTSET, id="tid_not_set"),
        ],
    )
    @pytest.mark.parametrize(
        "xcom_values",
        [
            pytest.param("hello", id="string_value"),
            pytest.param("'hello'", id="quoted_string_value"),
            pytest.param({"key": "value"}, id="json_value"),
            pytest.param([], id="empty_list_no_xcoms_found"),
            pytest.param((1, 2, 3), id="tuple_int_value"),
            pytest.param([1, 2, 3], id="list_int_value"),
            pytest.param(42, id="int_value"),
            pytest.param(True, id="boolean_value"),
            pytest.param(pd.DataFrame({"col1": [1, 2], "col2": [3, 4]}), id="dataframe_value"),
        ],
    )
    def test_xcom_pull(
        self,
        create_runtime_ti,
        mock_supervisor_comms,
        spy_agency,
        xcom_values,
        task_ids,
        map_indexes,
    ):
        """
        Test that a task makes an expected call to the Supervisor to pull XCom values
        based on various task_ids, map_indexes, and xcom_values configurations.
        """
        map_indexes_kwarg = {} if map_indexes is NOTSET else {"map_indexes": map_indexes}
        task_ids_kwarg = {} if task_ids is NOTSET else {"task_ids": task_ids}
        spy_agency.spy_on(deserialize)

        class CustomOperator(BaseOperator):
            def execute(self, context):
                value = context["ti"].xcom_pull(key="key", **task_ids_kwarg, **map_indexes_kwarg)
                print(f"Pulled XCom Value: {value}")

        test_task_id = "pull_task"
        task = CustomOperator(task_id=test_task_id)

        # In case of the specific map_index we should check it is passed to TI.
        # ``None`` is not a valid TaskInstance.map_index value, but xcom_pull's
        # behaviour with ``map_indexes=None`` is independent of the TI's own map_index.
        extra_for_ti = {"map_index": map_indexes} if isinstance(map_indexes, int) else {}
        runtime_ti = create_runtime_ti(task=task, **extra_for_ti)

        ser_value = BaseXCom.serialize_value(xcom_values)

        def mock_send_side_effect(*args, **kwargs):
            msg = kwargs.get("msg") or args[0]
            print(f"{args=}, {kwargs=}, {msg=}")
            if isinstance(msg, GetXComSequenceSlice):
                return XComSequenceSliceResult(root=[ser_value])
            return XComResult(key="key", value=ser_value)

        mock_supervisor_comms.send.side_effect = mock_send_side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())
        spy_agency.assert_spy_called_with(deserialize, ser_value)

        if not isinstance(task_ids, Iterable) or isinstance(task_ids, str):
            task_ids = [task_ids]

        if not isinstance(map_indexes, Iterable):
            map_indexes = [map_indexes]

        for task_id_raw in task_ids:
            # Without task_ids (or None) expected behavior is to pull with calling task_id
            task_id = task_id_raw if is_arg_set(task_id_raw) and task_id_raw is not None else test_task_id

            for map_index in map_indexes:
                if map_index == NOTSET:
                    mock_supervisor_comms.send.assert_any_call(
                        msg=GetXComSequenceSlice(
                            key="key",
                            dag_id="test_dag",
                            run_id="test_run",
                            task_id=task_id,
                            start=None,
                            stop=None,
                            step=None,
                        ),
                    )
                else:
                    expected_map_index = map_index if map_index is not None else None
                    mock_supervisor_comms.send.assert_any_call(
                        msg=GetXCom(
                            key="key",
                            dag_id="test_dag",
                            run_id="test_run",
                            task_id=task_id,
                            map_index=expected_map_index,
                        ),
                    )

    @pytest.mark.asyncio
    async def test_axcom_pull(
        self,
        create_runtime_ti,
        mock_supervisor_comms,
        spy_agency,
    ):
        """
        Test that a task makes an expected call to the Supervisor to pull an XCom value asynchronously.
        """
        spy_agency.spy_on(deserialize)

        task = BaseOperator(task_id="pull_task")
        runtime_ti = create_runtime_ti(task=task)

        xcom_value = "hello"
        ser_value = BaseXCom.serialize_value(xcom_value)
        mock_supervisor_comms.asend.return_value = XComResult(key="key", value=ser_value)

        value = await runtime_ti.axcom_pull(key="key", task_ids="push_task", map_indexes=-1)

        assert value == xcom_value
        spy_agency.assert_spy_called_with(deserialize, ser_value)
        mock_supervisor_comms.asend.assert_called_once_with(
            GetXCom(
                key="key",
                dag_id="test_dag",
                run_id="test_run",
                task_id="push_task",
                map_index=-1,
            ),
        )

    @pytest.mark.parametrize(
        ("task_ids", "map_indexes", "expected_value"),
        [
            pytest.param("task_a", 0, {"a": 1, "b": 2}, id="task_id is str, map_index is int"),
            pytest.param("task_a", [0], [{"a": 1, "b": 2}], id="task_id is str, map_index is list"),
            pytest.param("task_a", None, {"a": 1, "b": 2}, id="task_id is str, map_index is None"),
            pytest.param(["task_a"], 0, [{"a": 1, "b": 2}], id="task_id is list, map_index is int"),
            pytest.param(["task_a"], [0], [{"a": 1, "b": 2}], id="task_id is list, map_index is list"),
            pytest.param(["task_a"], None, [{"a": 1, "b": 2}], id="task_id is list, map_index is None"),
            pytest.param(
                ["task_a"], NOTSET, [{"a": 1, "b": 2}], id="task_id is list, map_index is ArgNotSet"
            ),
            pytest.param(None, 0, {"a": 1, "b": 2}, id="task_id is None, map_index is int"),
            pytest.param(None, [0], [{"a": 1, "b": 2}], id="task_id is None, map_index is list"),
            pytest.param(None, None, {"a": 1, "b": 2}, id="task_id is None, map_index is None"),
            pytest.param(
                ["task_a", "task_b"],
                NOTSET,
                [{"a": 1, "b": 2}, {"c": 3, "d": 4}],
                id="multiple task_ids, map_index is ArgNotSet",
            ),
            pytest.param("task_a", NOTSET, {"a": 1, "b": 2}, id="task_id is str, map_index is ArgNotSet"),
            pytest.param(None, NOTSET, {"a": 1, "b": 2}, id="task_id is None, map_index is ArgNotSet"),
        ],
    )
    def test_xcom_pull_return_values(
        self,
        create_runtime_ti,
        mock_supervisor_comms,
        task_ids,
        map_indexes,
        expected_value,
    ):
        """
        Tests return value of xcom_pull under various combinations of task_ids and map_indexes.
        Also verifies the correct XCom method (get_one vs get_all) is called.
        """

        class CustomOperator(BaseOperator):
            def execute(self, context):
                print("This is a custom operator")

        test_task_id = "pull_task"
        task = CustomOperator(task_id=test_task_id)
        runtime_ti = create_runtime_ti(task=task)

        with patch.object(XCom, "get_one") as mock_get_one, patch.object(XCom, "get_all") as mock_get_all:
            if map_indexes == NOTSET:
                # Use side_effect to return different values for different tasks
                def mock_get_all_side_effect(task_id, **kwargs):
                    if task_id == "task_b":
                        return [{"c": 3, "d": 4}]
                    return [{"a": 1, "b": 2}]

                mock_get_all.side_effect = mock_get_all_side_effect
                mock_get_one.return_value = None
            else:
                mock_get_one.return_value = {"a": 1, "b": 2}
                mock_get_all.return_value = None

            xcom = runtime_ti.xcom_pull(key="key", task_ids=task_ids, map_indexes=map_indexes)
            assert xcom == expected_value
            if map_indexes == NOTSET:
                assert mock_get_all.called
                assert not mock_get_one.called
            else:
                assert mock_get_one.called
                assert not mock_get_all.called

    @pytest.mark.parametrize(
        "api_return_value",
        [
            pytest.param(("data", "test_value"), id="api returns tuple"),
            pytest.param({"data": "test_value"}, id="api returns dict"),
            pytest.param(None, id="api returns None, no xcom found"),
        ],
    )
    def test_xcom_pull_with_no_map_index(
        self,
        api_return_value,
        create_runtime_ti,
        mock_supervisor_comms,
    ):
        """
        Test xcom_pull when map_indexes is not specified, so that XCom.get_all is called.
        The test also tests if the response is deserialized and returned.
        """
        test_task_id = "pull_task"
        task = BaseOperator(task_id=test_task_id)
        runtime_ti = create_runtime_ti(task=task)

        ser_value = BaseXCom.serialize_value(api_return_value)

        def mock_send_side_effect(*args, **kwargs):
            msg = kwargs.get("msg") or args[0]
            if isinstance(msg, GetXComSequenceSlice):
                return XComSequenceSliceResult(root=[ser_value])
            return XComResult(key="test_key", value=None)

        mock_supervisor_comms.send.side_effect = mock_send_side_effect
        result = runtime_ti.xcom_pull(key="test_key", task_ids="task_a")

        # if the API returns a tuple or dict, the below assertion assures that the value is deserialized correctly by XCom.get_all
        assert result == api_return_value

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetXComSequenceSlice(
                key="test_key",
                dag_id=runtime_ti.dag_id,
                run_id=runtime_ti.run_id,
                task_id="task_a",
                start=None,
                stop=None,
                step=None,
            ),
        )

    @staticmethod
    def _make_loop_dag():
        @task_group
        def body():
            BaseOperator(task_id="first") >> BaseOperator(task_id="second")

        with DAG("loop_dag", schedule=None) as dag:
            create_loop(body, max_iterations=3) >> BaseOperator(task_id="after")
        return dag

    def test_xcom_pull_of_a_loop_task_from_outside_the_loop_returns_every_iteration(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        dag = self._make_loop_dag()
        runtime_ti = create_runtime_ti(task=dag.get_task("after"))
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=[1, 2, 3])

        result = runtime_ti.xcom_pull(key="test_key", task_ids="body.first")

        assert isinstance(result, LazyXComSequence)
        mock_supervisor_comms.send.assert_not_called()
        assert result[:] == [1, 2, 3]
        sent = mock_supervisor_comms.send.call_args.args[0]
        assert (sent.task_id, sent.key, sent.previous_iteration) == ("body.first", "test_key", False)

    @pytest.mark.parametrize(
        ("task_id", "pull_kwargs"),
        [
            pytest.param("body.second", {"task_ids": "body.first"}, id="caller inside the loop"),
            pytest.param("after", {"task_ids": "body.first", "include_prior_dates": True}, id="prior dates"),
            pytest.param("after", {"task_ids": "body.first", "run_id": "other_run"}, id="other run"),
            pytest.param("after", {"task_ids": "body.first", "map_indexes": -1}, id="explicit map index"),
            pytest.param("after", {"task_ids": ["body.first"]}, id="several task ids"),
            pytest.param("after", {"task_ids": "removed"}, id="task missing from the dag"),
            pytest.param("after", {"task_ids": "after"}, id="task outside any loop"),
        ],
    )
    def test_xcom_pull_keeps_pulling_values_unless_an_outside_caller_reads_a_loop_task(
        self, create_runtime_ti, mock_supervisor_comms, task_id, pull_kwargs
    ):
        dag = self._make_loop_dag()
        runtime_ti = create_runtime_ti(task=dag.get_task(task_id))
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=[1, 2, 3])

        with patch.object(XCom, "get_one", return_value=7):
            result = runtime_ti.xcom_pull(key="test_key", **pull_kwargs)

        assert not isinstance(result, LazyXComSequence)

    @staticmethod
    def _make_mapped_dag():
        @task_decorator
        def mapped(value): ...

        with DAG("mapped_dag", schedule=None) as dag:
            mapped.expand(value=[1, 2]) >> BaseOperator(task_id="after")
        return dag

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("pull_method", "get_all_method"),
        [
            pytest.param("xcom_pull", "get_all", id="sync"),
            pytest.param("axcom_pull", "aget_all", id="async"),
        ],
    )
    async def test_xcom_pull_of_a_mapped_task_in_this_run_reads_the_slice_directly(
        self, create_runtime_ti, pull_method, get_all_method
    ):
        dag = self._make_mapped_dag()
        runtime_ti = create_runtime_ti(task=dag.get_task("after"), dag_id="mapped_dag")

        with patch.object(XCom, get_all_method, autospec=True, return_value=[1, 2]) as get_all:
            result = getattr(runtime_ti, pull_method)(key="k", task_ids="mapped", map_indexes=None)
            if inspect.isawaitable(result):
                result = await result

        assert result == [1, 2]
        get_all.assert_called_once_with(
            run_id=runtime_ti.run_id, key="k", task_id="mapped", dag_id=runtime_ti.dag_id
        )

    @pytest.mark.parametrize(
        "pull_kwargs",
        [
            pytest.param({"task_ids": "mapped", "run_id": "other_run"}, id="other run"),
            pytest.param({"task_ids": "mapped", "dag_id": "other_dag"}, id="other dag"),
            pytest.param({"task_ids": "mapped", "include_prior_dates": True}, id="prior dates"),
            pytest.param({"task_ids": "after"}, id="unmapped task"),
            pytest.param({"task_ids": "removed"}, id="task missing from the dag"),
        ],
    )
    def test_xcom_pull_leaves_other_omitted_map_indexes_to_the_server(self, create_runtime_ti, pull_kwargs):
        dag = self._make_mapped_dag()
        runtime_ti = create_runtime_ti(task=dag.get_task("after"), dag_id="mapped_dag")

        with (
            patch.object(XCom, "get_all", autospec=True) as get_all,
            patch.object(XCom, "get_one", autospec=True, return_value=7) as get_one,
        ):
            assert runtime_ti.xcom_pull(key="k", map_indexes=None, **pull_kwargs) == 7

        get_all.assert_not_called()
        assert get_one.call_args.kwargs["map_index"] is None

    @pytest.mark.asyncio
    async def test_axcom_pull_of_a_loop_task_from_outside_the_loop_returns_a_list_for_one_iteration(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        dag = self._make_loop_dag()
        runtime_ti = create_runtime_ti(task=dag.get_task("after"))
        mock_supervisor_comms.asend.return_value = XComSequenceSliceResult(root=["only"])

        result = await runtime_ti.axcom_pull(key="test_key", task_ids="body.first")

        assert result == ["only"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("pull_method", "get_all_method"),
        [
            pytest.param("xcom_pull", "get_all", id="sync"),
            pytest.param("axcom_pull", "aget_all", id="async"),
        ],
    )
    @pytest.mark.parametrize(
        ("pull_kwargs", "expected"),
        [
            pytest.param({"default": "fallback_value"}, "fallback_value", id="default passed"),
            pytest.param({}, None, id="default not passed"),
        ],
    )
    async def test_xcom_pull_uses_default_when_no_map_indexes_and_no_xcom(
        self, create_runtime_ti, mock_supervisor_comms, pull_method, get_all_method, pull_kwargs, expected
    ):
        runtime_ti = create_runtime_ti(task=BaseOperator(task_id="pull_task"))

        with patch.object(XCom, get_all_method, autospec=True, return_value=None):
            result = getattr(runtime_ti, pull_method)(key="missing_key", task_ids="task_a", **pull_kwargs)
            if inspect.isawaitable(result):
                result = await result

        assert result == expected

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("pull_method", "get_all_method"),
        [
            pytest.param("xcom_pull", "get_all", id="sync"),
            pytest.param("axcom_pull", "aget_all", id="async"),
        ],
    )
    async def test_xcom_pull_default_fills_correct_position_with_multiple_task_ids(
        self, create_runtime_ti, mock_supervisor_comms, pull_method, get_all_method
    ):
        runtime_ti = create_runtime_ti(task=BaseOperator(task_id="pull_task"))

        def get_all_side_effect(*, run_id, key, task_id, dag_id, include_prior_dates):
            if task_id == "task_with_xcom":
                return ["stored_value"]
            return None

        with patch.object(XCom, get_all_method, autospec=True, side_effect=get_all_side_effect):
            result = getattr(runtime_ti, pull_method)(
                key="my_key",
                task_ids=["task_with_xcom", "task_without_xcom"],
                default="my_default",
            )
            if inspect.isawaitable(result):
                result = await result

        assert result == ["stored_value", "my_default"]

    def test_get_param_from_context(
        self, mocked_parse, make_ti_context, mock_supervisor_comms, create_runtime_ti
    ):
        """Test that a params can be retrieved from context."""

        class CustomOperator(BaseOperator):
            def execute(self, context):
                value = context["params"]
                print("The dag params are", value)

        task = CustomOperator(task_id="print-params")
        runtime_ti = create_runtime_ti(
            dag_id="basic_param_dag",
            task=task,
            conf={
                "x": 3,
                "text": "Hello World!",
                "flag": False,
                "a_simple_list": ["one", "two", "three", "actually one value is made per line"],
            },
        )
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        assert runtime_ti.task.dag.params == {
            "x": 3,
            "text": "Hello World!",
            "flag": False,
            "a_simple_list": ["one", "two", "three", "actually one value is made per line"],
        }

    @pytest.mark.parametrize(
        ("logical_date", "check"),
        (
            pytest.param(None, pytest.raises(KeyError), id="no-logical-date"),
            pytest.param(timezone.datetime(2024, 12, 3), contextlib.nullcontext(), id="with-logical-date"),
        ),
    )
    def test_no_logical_date_key_error(
        self, mocked_parse, make_ti_context, mock_supervisor_comms, create_runtime_ti, logical_date, check
    ):
        """Test that a params can be retrieved from context."""

        class CustomOperator(BaseOperator):
            def execute(self, context):
                for key in ("ds", "ds_nodash", "ts", "ts_nodash", "ts_nodash_with_tz"):
                    with check:
                        context[key]
                # We should always be able to get this
                assert context["task_instance_key_str"]

        task = CustomOperator(task_id="print-params")
        runtime_ti = create_runtime_ti(
            dag_id="basic_param_dag",
            logical_date=logical_date,
            task=task,
            conf={
                "x": 3,
                "text": "Hello World!",
                "flag": False,
                "a_simple_list": ["one", "two", "three", "actually one value is made per line"],
            },
        )
        _, msg, _ = run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())
        assert isinstance(msg, SucceedTask)

    def test_task_run_with_operator_extra_links(self, create_runtime_ti, mock_supervisor_comms, time_machine):
        """Test that a task can run with operator extra links defined and can set an xcom."""
        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        class DummyTestOperator(BaseOperator):
            operator_extra_links = (AirflowLink(),)

            def execute(self, context):
                print("Hello from custom operator", self.operator_extra_links)

        task = DummyTestOperator(task_id="task_with_operator_extra_links")

        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        run(runtime_ti, context=context, log=mock.MagicMock())

        mock_supervisor_comms.send.assert_called_once_with(
            SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
        )

        with mock.patch.object(XCom, "_set_xcom_in_db") as mock_xcom_set:
            finalize(
                runtime_ti,
                log=mock.MagicMock(),
                state=TaskInstanceState.SUCCESS,
                context=runtime_ti.get_template_context(),
            )
            mock_xcom_set.assert_called_once_with(
                key="_link_AirflowLink",
                value="https://airflow.apache.org",
                dag_id=runtime_ti.dag_id,
                task_id=runtime_ti.task_id,
                run_id=runtime_ti.run_id,
                map_index=runtime_ti.map_index,
            )

    def test_task_failed_with_operator_extra_links(
        self, create_runtime_ti, mock_supervisor_comms, time_machine
    ):
        """Test that operator extra links are pushed to xcoms even when task fails."""
        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        class DummyTestOperator(BaseOperator):
            operator_extra_links = (AirflowLink(),)

            def execute(self, context):
                raise ValueError("Task failed intentionally")

        task = DummyTestOperator(task_id="task_with_operator_extra_links")
        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        runtime_ti.start_date = instant
        runtime_ti.end_date = instant

        state, _, error = run(runtime_ti, context=context, log=mock.MagicMock())
        assert state == TaskInstanceState.FAILED
        assert error is not None

        with mock.patch.object(XCom, "_set_xcom_in_db") as mock_xcom_set:
            finalize(
                runtime_ti,
                log=mock.MagicMock(),
                state=TaskInstanceState.FAILED,
                context=context,
                error=error,
            )
            assert mock_xcom_set.mock_calls == [
                call(
                    key="_link_AirflowLink",
                    value="https://airflow.apache.org",
                    dag_id=runtime_ti.dag_id,
                    task_id=runtime_ti.task_id,
                    run_id=runtime_ti.run_id,
                    map_index=runtime_ti.map_index,
                )
            ]

    def test_operator_extra_links_exception_handling(
        self, create_runtime_ti, mock_supervisor_comms, time_machine
    ):
        """Test that exceptions in get_link() don't prevent other links from being pushed."""
        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        class FailingLink(BaseOperatorLink):
            """A link that raises an exception when get_link is called."""

            name = "failing_link"

            def get_link(self, operator, *, ti_key):
                raise ValueError("Link generation failed")

        class DummyTestOperator(BaseOperator):
            operator_extra_links = (FailingLink(), AirflowLink())

            def execute(self, context):
                pass

        task = DummyTestOperator(task_id="task_with_multiple_links")
        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        runtime_ti.start_date = instant
        runtime_ti.end_date = instant

        with mock.patch.object(XCom, "_set_xcom_in_db") as mock_xcom_set:
            finalize(
                runtime_ti,
                log=mock.MagicMock(),
                state=TaskInstanceState.SUCCESS,
                context=context,
            )
            assert mock_xcom_set.mock_calls == [
                call(
                    key="_link_AirflowLink",
                    value="https://airflow.apache.org",
                    dag_id=runtime_ti.dag_id,
                    task_id=runtime_ti.task_id,
                    run_id=runtime_ti.run_id,
                    map_index=runtime_ti.map_index,
                )
            ]

    @pytest.mark.parametrize(
        ("cmd", "rendered_cmd"),
        [
            pytest.param("echo 'hi'", "echo 'hi'", id="no_template_fields"),
            pytest.param(SET_DURING_EXECUTION, SET_DURING_EXECUTION.serialize(), id="with_default"),
        ],
    )
    def test_overwrite_rtif_after_execution_sets_rtif(
        self, create_runtime_ti, mock_supervisor_comms, cmd, rendered_cmd
    ):
        """Test that the RTIF is overwritten after execution for certain operators."""

        class CustomOperator(BaseOperator):
            overwrite_rtif_after_execution = True
            template_fields = ["bash_command"]

            def __init__(self, bash_command, *args, **kwargs):
                self.bash_command = bash_command
                super().__init__(*args, **kwargs)

        task = CustomOperator(task_id="hello", bash_command=cmd)
        runtime_ti = create_runtime_ti(task=task)

        finalize(
            runtime_ti,
            state=TaskInstanceState.SUCCESS,
            context=runtime_ti.get_template_context(),
            log=mock.MagicMock(),
        )

        mock_supervisor_comms.send.assert_called_with(
            msg=SetRenderedFields(rendered_fields={"bash_command": rendered_cmd})
        )

    def test_overwrite_rtif_after_execution_handles_errors_gracefully(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """
        Test that errors during SetRenderedFields in finalize() don't mask the original task error.
        """

        class TaskWithRTIF(BaseOperator):
            overwrite_rtif_after_execution = True
            template_fields = ["command"]

            def __init__(self, command, *args, **kwargs):
                self.command = command
                super().__init__(*args, **kwargs)

        task = TaskWithRTIF(task_id="test_task", command="test command")
        runtime_ti = create_runtime_ti(task=task)
        mock_log = mock.MagicMock()

        # mock the SetRenderedFields call to fail with API_SERVER_ERROR
        mock_supervisor_comms.send.side_effect = AirflowRuntimeError(
            error=ErrorResponse(
                error=ErrorType.API_SERVER_ERROR,
                detail={
                    "status_code": 404,
                    "message": "Not Found",
                    "detail": {"detail": "Not Found"},
                },
            )
        )

        finalize(
            runtime_ti,
            state=TaskInstanceState.FAILED,
            context=runtime_ti.get_template_context(),
            log=mock_log,
            error=Exception("Task execution failed"),
        )

        mock_log.exception.assert_called_once_with(
            "Failed to set rendered fields during finalization",
            ti=runtime_ti,
            task=task,
        )

    @pytest.mark.parametrize(
        ("task_reschedule_count", "expected_date"),
        [
            (
                0,
                None,
            ),
            (
                1,
                timezone.datetime(2025, 1, 1),
            ),
        ],
    )
    def test_get_first_reschedule_date(
        self, create_runtime_ti, mock_supervisor_comms, task_reschedule_count, expected_date
    ):
        """Test that the first reschedule date falls back to the Supervisor."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, task_reschedule_count=task_reschedule_count)

        mock_supervisor_comms.send.return_value = TaskRescheduleStartDate(
            start_date=timezone.datetime(2025, 1, 1)
        )

        context = runtime_ti.get_template_context()
        assert runtime_ti.get_first_reschedule_date(context=context) == expected_date

    def test_get_first_reschedule_date_uses_context_from_server(
        self, create_runtime_ti, make_ti_context, mock_supervisor_comms
    ):
        """Test that first reschedule date from server context avoids a Supervisor request."""
        first_reschedule_date = timezone.datetime(2025, 1, 1)
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task, task_reschedule_count=1)
        runtime_ti._ti_context_from_server = make_ti_context(
            task_reschedule_count=1,
            first_task_reschedule_start_date=first_reschedule_date,
        )

        context = runtime_ti.get_template_context()
        assert runtime_ti.get_first_reschedule_date(context=context) == first_reschedule_date
        mock_supervisor_comms.send.assert_not_called()

    def test_get_ti_count(self, mock_supervisor_comms):
        """Test that get_ti_count sends the correct request and returns the count."""
        mock_supervisor_comms.send.return_value = TICount(count=2)

        count = RuntimeTaskInstance.get_ti_count(
            dag_id="test_dag",
            task_ids=["task1", "task2"],
            task_group_id="group1",
            logical_dates=[timezone.datetime(2024, 1, 1)],
            run_ids=["run1"],
            states=["success", "failed"],
        )

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetTICount(
                dag_id="test_dag",
                task_ids=["task1", "task2"],
                task_group_id="group1",
                logical_dates=[timezone.datetime(2024, 1, 1)],
                run_ids=["run1"],
                states=["success", "failed"],
            ),
        )
        assert count == 2

    def test_get_dr_count(self, mock_supervisor_comms):
        """Test that get_dr_count sends the correct request and returns the count."""
        mock_supervisor_comms.send.return_value = DRCount(count=2)

        count = RuntimeTaskInstance.get_dr_count(
            dag_id="test_dag",
            logical_dates=[timezone.datetime(2024, 1, 1)],
            run_ids=["run1"],
            states=["success", "failed"],
        )

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetDRCount(
                dag_id="test_dag",
                logical_dates=[timezone.datetime(2024, 1, 1)],
                run_ids=["run1"],
                states=["success", "failed"],
            ),
        )
        assert count == 2

    def test_get_dagrun_state(self, mock_supervisor_comms):
        """Test that get_dagrun_state sends the correct request and returns the state."""
        mock_supervisor_comms.send.return_value = DagRunStateResult(state="running")

        state = RuntimeTaskInstance.get_dagrun_state(
            dag_id="test_dag",
            run_id="run1",
        )

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetDagRunState(dag_id="test_dag", run_id="run1"),
        )
        assert state == "running"

    def test_get_task_states(self, mock_supervisor_comms):
        """Test that get_task_states sends the correct request and returns the states."""
        mock_supervisor_comms.send.return_value = TaskStatesResult(task_states={"run1": {"task1": "running"}})

        states = RuntimeTaskInstance.get_task_states(
            dag_id="test_dag",
            task_ids=["task1"],
            run_ids=["run1"],
        )

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetTaskStates(
                dag_id="test_dag",
                task_ids=["task1"],
                run_ids=["run1"],
            ),
        )
        assert states == {"run1": {"task1": "running"}}

    def test_get_previous_dagrun_basic(self, create_runtime_ti, mock_supervisor_comms):
        """Test that get_previous_dagrun sends the correct request without state filter."""

        task = BaseOperator(task_id="hello")
        dag_id = "test_dag"
        runtime_ti = create_runtime_ti(task=task, dag_id=dag_id, logical_date=timezone.datetime(2025, 1, 2))

        dag_run_data = DagRun(
            dag_id=dag_id,
            run_id="prev_run",
            logical_date=timezone.datetime(2025, 1, 1),
            start_date=timezone.datetime(2025, 1, 1),
            run_after=timezone.datetime(2025, 1, 1),
            run_type="scheduled",
            state="success",
            consumed_asset_events=[],
            data_interval_start=None,
            data_interval_end=None,
            end_date=None,
            partition_key=None,
        )

        mock_supervisor_comms.send.return_value = PreviousDagRunResult(dag_run=dag_run_data)

        dr = runtime_ti.get_previous_dagrun()

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetPreviousDagRun(dag_id="test_dag", logical_date=timezone.datetime(2025, 1, 2), state=None),
        )
        assert dr.dag_id == "test_dag"
        assert dr.run_id == "prev_run"
        assert dr.state == "success"

    def test_update_dagrun_note(self, create_runtime_ti, mock_supervisor_comms):
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task)

        runtime_ti.update_dagrun_note("Updated from task runtime")

        mock_supervisor_comms.send.assert_called_once_with(
            msg=UpdateDagRunNote(ti_id=runtime_ti.id, note="Updated from task runtime")
        )

    def test_update_dagrun_note_none_skips_request(self, create_runtime_ti, mock_supervisor_comms):
        """A null note is a server-side no-op, so don't spend a round-trip on it."""
        task = BaseOperator(task_id="hello")
        runtime_ti = create_runtime_ti(task=task)

        runtime_ti.update_dagrun_note(None)

        mock_supervisor_comms.send.assert_not_called()

    def test_get_previous_dagrun_with_state(self, create_runtime_ti, mock_supervisor_comms):
        """Test that get_previous_dagrun sends the correct request with state filter."""

        task = BaseOperator(task_id="hello")
        dag_id = "test_dag"
        runtime_ti = create_runtime_ti(task=task, dag_id=dag_id, logical_date=timezone.datetime(2025, 1, 2))

        dag_run_data = DagRun(
            dag_id=dag_id,
            run_id="prev_success_run",
            logical_date=timezone.datetime(2025, 1, 1),
            start_date=timezone.datetime(2025, 1, 1),
            run_after=timezone.datetime(2025, 1, 1),
            run_type="scheduled",
            state="success",
            consumed_asset_events=[],
            data_interval_start=None,
            data_interval_end=None,
            end_date=None,
            partition_key=None,
        )

        mock_supervisor_comms.send.return_value = PreviousDagRunResult(dag_run=dag_run_data)

        dr = runtime_ti.get_previous_dagrun(state="success")

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetPreviousDagRun(
                dag_id="test_dag", logical_date=timezone.datetime(2025, 1, 2), state="success"
            ),
        )
        assert dr.dag_id == "test_dag"
        assert dr.run_id == "prev_success_run"
        assert dr.state == "success"

    def test_get_previous_ti_basic(self, create_runtime_ti, mock_supervisor_comms):
        """Test that get_previous_ti sends the correct request without filters."""

        task = BaseOperator(task_id="test_task")
        dag_id = "test_dag"
        runtime_ti = create_runtime_ti(task=task, dag_id=dag_id, logical_date=timezone.datetime(2025, 1, 2))

        ti_data = PreviousTIResponse(
            task_id="test_task",
            dag_id=dag_id,
            run_id="prev_run",
            logical_date=timezone.datetime(2025, 1, 1),
            start_date=timezone.datetime(2025, 1, 1, 12, 0, 0),
            end_date=timezone.datetime(2025, 1, 1, 12, 5, 0),
            state="success",
            try_number=1,
            map_index=-1,
            duration=300.0,
        )

        mock_supervisor_comms.send.return_value = PreviousTIResult(task_instance=ti_data)

        prev_ti = runtime_ti.get_previous_ti()

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetPreviousTI(
                dag_id="test_dag",
                task_id="test_task",
                logical_date=timezone.datetime(2025, 1, 2),
                map_index=-1,
                state=None,
            ),
        )
        assert prev_ti.task_id == "test_task"
        assert prev_ti.dag_id == "test_dag"
        assert prev_ti.run_id == "prev_run"
        assert prev_ti.state == "success"

    def test_get_previous_ti_with_state(self, create_runtime_ti, mock_supervisor_comms):
        """Test get_previous_ti with state filter."""

        task = BaseOperator(task_id="test_task")
        dag_id = "test_dag"
        runtime_ti = create_runtime_ti(task=task, dag_id=dag_id, logical_date=timezone.datetime(2025, 1, 2))

        ti_data = PreviousTIResponse(
            task_id="test_task",
            dag_id=dag_id,
            run_id="prev_success_run",
            logical_date=timezone.datetime(2025, 1, 1),
            start_date=timezone.datetime(2025, 1, 1, 12, 0, 0),
            end_date=timezone.datetime(2025, 1, 1, 12, 5, 0),
            state="success",
            try_number=1,
            map_index=-1,
            duration=300.0,
        )

        mock_supervisor_comms.send.return_value = PreviousTIResult(task_instance=ti_data)

        prev_ti = runtime_ti.get_previous_ti(state=TaskInstanceState.SUCCESS)

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetPreviousTI(
                dag_id="test_dag",
                task_id="test_task",
                logical_date=timezone.datetime(2025, 1, 2),
                map_index=-1,
                state=TaskInstanceState.SUCCESS,
            ),
        )
        assert prev_ti.state == "success"
        assert prev_ti.run_id == "prev_success_run"

    def test_get_previous_ti_with_map_index(self, create_runtime_ti, mock_supervisor_comms):
        """Test get_previous_ti with explicit map_index filter."""

        task = BaseOperator(task_id="test_task")
        dag_id = "test_dag"
        runtime_ti = create_runtime_ti(
            task=task, dag_id=dag_id, logical_date=timezone.datetime(2025, 1, 2), map_index=0
        )

        ti_data = PreviousTIResponse(
            task_id="test_task",
            dag_id=dag_id,
            run_id="prev_run",
            logical_date=timezone.datetime(2025, 1, 1),
            start_date=timezone.datetime(2025, 1, 1, 12, 0, 0),
            end_date=timezone.datetime(2025, 1, 1, 12, 5, 0),
            state="success",
            try_number=1,
            map_index=1,
            duration=300.0,
        )

        mock_supervisor_comms.send.return_value = PreviousTIResult(task_instance=ti_data)

        # Query for a different map_index than current TI
        prev_ti = runtime_ti.get_previous_ti(map_index=1)

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetPreviousTI(
                dag_id="test_dag",
                task_id="test_task",
                logical_date=timezone.datetime(2025, 1, 2),
                map_index=1,
                state=None,
            ),
        )
        assert prev_ti.map_index == 1

    def test_get_previous_ti_not_found(self, create_runtime_ti, mock_supervisor_comms):
        """Test get_previous_ti when no previous TI exists."""

        task = BaseOperator(task_id="test_task")
        dag_id = "test_dag"
        runtime_ti = create_runtime_ti(task=task, dag_id=dag_id, logical_date=timezone.datetime(2025, 1, 2))

        mock_supervisor_comms.send.return_value = PreviousTIResult(task_instance=None)

        prev_ti = runtime_ti.get_previous_ti()

        assert prev_ti is None

    @pytest.mark.parametrize(
        "map_index",
        [
            pytest.param(-1, id="map_index_negative_one"),
            pytest.param(0, id="map_index_zero"),
            pytest.param(5, id="map_index_positive"),
        ],
    )
    def test_xcom_clearing_includes_map_index(self, create_runtime_ti, mock_supervisor_comms, map_index):
        """Test that XCom clearing during task execution properly passes map_index."""

        task = BaseOperator(task_id="test_task")
        runtime_ti = create_runtime_ti(task=task, map_index=map_index)

        # Mock the ti_context_from_server to include xcom_keys_to_clear
        runtime_ti._ti_context_from_server = TIRunContext(
            dag_run=runtime_ti._ti_context_from_server.dag_run,
            task_reschedule_count=0,
            max_tries=1,
            should_retry=False,
            xcom_keys_to_clear=["key1", "key2", "key3"],
        )

        with mock.patch.object(XCom, "delete") as mock_delete:
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

            # Verify that XCom.delete was called for each key with the correct map_index
            expected_calls = [
                mock.call(
                    key="key1",
                    dag_id=runtime_ti.dag_id,
                    task_id=runtime_ti.task_id,
                    run_id=runtime_ti.run_id,
                    map_index=map_index,
                ),
                mock.call(
                    key="key2",
                    dag_id=runtime_ti.dag_id,
                    task_id=runtime_ti.task_id,
                    run_id=runtime_ti.run_id,
                    map_index=map_index,
                ),
                mock.call(
                    key="key3",
                    dag_id=runtime_ti.dag_id,
                    task_id=runtime_ti.task_id,
                    run_id=runtime_ti.run_id,
                    map_index=map_index,
                ),
            ]
            mock_delete.assert_has_calls(expected_calls)

    def test_xcom_clearing_without_keys_to_clear(self, create_runtime_ti, mock_supervisor_comms):
        """Test that no XCom clearing occurs when xcom_keys_to_clear is empty."""
        task = BaseOperator(task_id="test_task")
        runtime_ti = create_runtime_ti(task=task)

        assert runtime_ti._ti_context_from_server.xcom_keys_to_clear is None

        with mock.patch.object(XCom, "delete") as mock_delete:
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

            mock_delete.assert_not_called()

    def test_xcom_push_pull_with_slash_in_key(self, create_runtime_ti, mock_supervisor_comms):
        """
        Ensure that XCom keys containing slashes are correctly quoted/unquoted
        and do not break API routes (no 400/404).
        """

        class PushOperator(BaseOperator):
            def execute(self, context):
                context["ti"].xcom_push(key="some/key/with/slash", value="slash_value")

        task = PushOperator(task_id="push_task")
        runtime_ti = create_runtime_ti(task=task, dag_id="test_dag")

        # Run the task (which should trigger xcom_push)
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        # Verify supervisor received a SetXCom with quoted key
        called_args = [
            call.kwargs.get("msg") or call.args[0] for call in mock_supervisor_comms.send.call_args_list
        ]
        assert any(getattr(arg, "key", None) == "some/key/with/slash" for arg in called_args)

        ser_value = BaseXCom.serialize_value("slash_value")
        mock_supervisor_comms.send.reset_mock()
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(
            key="some/key/with/slash",
            root=[ser_value],
        )

        pulled_value = runtime_ti.xcom_pull(key="some/key/with/slash", task_ids="push_task")
        assert pulled_value == "slash_value"

        # Key should NOT be quoted here - client API will handle encoding
        mock_supervisor_comms.send.assert_any_call(
            GetXComSequenceSlice(
                key="some/key/with/slash",
                dag_id="test_dag",
                run_id="test_run",
                task_id="push_task",
                map_index=0,
                include_prior_dates=False,
                start=None,
                stop=None,
                step=None,
                type="GetXComSequenceSlice",
            )
        )

    def test_taskflow_dict_return_with_slash_key(self, create_runtime_ti, mock_supervisor_comms):
        """
        High-level: Ensure TaskFlow returning dict with slash in key doesn't 404 during XCom push.
        """

        @dag_decorator(schedule=None, start_date=timezone.datetime(2024, 12, 3))
        def dag_with_slash_key():
            @task_decorator
            def dict_task():
                return {"key with slash /": "Some Value"}

            return dict_task()  # returns XComArg

        dag_obj = dag_with_slash_key()
        task_op = dag_obj.get_task("dict_task")
        runtime_ti = create_runtime_ti(task=task_op, dag_id=dag_obj.dag_id)

        # Run task instance → should trigger TaskFlow dict expansion + XCom push
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        # Mock supervisor response to simulate retrieval
        ser_value = BaseXCom.serialize_value("Some Value")
        mock_supervisor_comms.send.reset_mock()
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(
            key="key/slash",
            root=[ser_value],
        )

        pulled = runtime_ti.xcom_pull(key="key/slash", task_ids="dict_task")
        assert pulled == "Some Value"

    @pytest.mark.enable_redact
    def test_rendered_templates_mask_secrets_with_truncation(self, create_runtime_ti, mock_supervisor_comms):
        """Test that secrets are masked before truncation when rendered fields exceed max_templated_field_length."""
        from airflow.sdk._shared.secrets_masker import _secrets_masker

        secret_url = "postgresql+psycopg2://username:testpass123@test.domain.com/testdb"
        _secrets_masker().add_mask(secret_url, None)

        class CustomOperator(BaseOperator):
            template_fields = ("env_vars", "region")

            def __init__(self, env_vars, region, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.env_vars = env_vars
                self.region = region

            def execute(self, context):
                pass

        # generate 50 env_vars to exceed default char limit of 4096 (50 * 87 chars ≈ 4350 chars)
        env_vars = {f"TEST_URL_{i}": secret_url for i in range(50)}

        task = CustomOperator(
            task_id="test_truncation_masking",
            env_vars=env_vars,
            region="us-west-2",
        )

        runtime_ti = create_runtime_ti(task=task, dag_id="test_truncation_masking_dag")
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        msg = next(
            c.kwargs["msg"]
            for c in mock_supervisor_comms.send.mock_calls
            if c.kwargs.get("msg") and getattr(c.kwargs["msg"], "type", None) == "SetRenderedFields"
        )
        rendered_fields = msg.rendered_fields

        # region is short enough to not be truncated
        assert rendered_fields["region"] == "us-west-2"

        # env_vars exceeds max_templated_field_length and must be truncated with secrets redacted
        env_vars_value = rendered_fields["env_vars"]
        assert isinstance(env_vars_value, str)
        assert env_vars_value.startswith(
            "Truncated. You can change this behaviour in [core]max_templated_field_length. "
        )
        assert env_vars_value.endswith("...")
        assert "***" in env_vars_value  # secrets are redacted before truncation

    @pytest.mark.enable_redact
    def test_rendered_templates_mask_nested_keys_with_truncation(
        self, create_runtime_ti, mock_supervisor_comms, monkeypatch
    ):
        """Nested sensitive-key masking applies consistently across the truncation path.

        A value under a documented sensitive key (``password``, ``token``, ``secret``,
        ``api_key``) is masked recursively by ``redact()`` when the structured value
        is walked. The oversized branch must redact while still structured so that
        nested-key context is preserved before stringification — otherwise the post-
        stringify ``redact()`` call only sees the outer field name and the recursive
        walker cannot reach the inner key.
        """
        from airflow.sdk._shared.secrets_masker import _secrets_masker

        # Earlier tests in this file (e.g. test_get_connection_from_context) call
        # mask_secret(conn.password) where the fixture's password value is the literal
        # "password"; that registers "password" as a regex pattern in the singleton
        # masker. Without isolation, str(redacted) gets that regex applied and the
        # dict KEY name "password" itself becomes "***", obscuring whether the
        # structured nested-key walk fired. Reset the regex patterns for this test
        # (monkeypatch restores them on teardown) so the assertion can distinguish
        # value-masking (what we are testing) from key-token replacement.
        masker = _secrets_masker()
        monkeypatch.setattr(masker, "patterns", set())
        monkeypatch.setattr(masker, "replacer", None)
        # The SDK masker starts with an empty sensitive-fields list in the test runtime
        # (settings.py has not run); register `password` explicitly so the structured
        # walker has something to match. Production workers get this from settings.py.
        monkeypatch.setattr(
            masker,
            "sensitive_variables_fields",
            list(masker.sensitive_variables_fields) + ["password"],
        )

        nested_value = "REGRESSION-FIXTURE-NESTED-PASSWORD-VALUE"

        class CustomOperator(BaseOperator):
            template_fields = ("env_vars",)

            def __init__(self, env_vars, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.env_vars = env_vars

            def execute(self, context):
                pass

        # Nested 'password' key under enough padding to exceed default 4096-char limit.
        env_vars = {
            "DB": {"password": nested_value, "host": "db.internal", "zz_pad": "A" * 5000},
        }

        task = CustomOperator(task_id="test_nested_truncation_masking", env_vars=env_vars)

        runtime_ti = create_runtime_ti(task=task, dag_id="test_nested_truncation_masking_dag")
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        msg = next(
            c.kwargs["msg"]
            for c in mock_supervisor_comms.send.mock_calls
            if c.kwargs.get("msg") and getattr(c.kwargs["msg"], "type", None) == "SetRenderedFields"
        )
        env_vars_value = msg.rendered_fields["env_vars"]

        assert isinstance(env_vars_value, str)
        assert env_vars_value.startswith(
            "Truncated. You can change this behaviour in [core]max_templated_field_length. "
        )
        assert nested_value not in env_vars_value
        assert "'password': '***'" in env_vars_value

    @pytest.mark.enable_redact
    def test_rendered_templates_masks_secrets_in_complex_objects(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """Test that secrets in complex objects like V1EnvVar are masked well."""
        from kubernetes import client as k8s

        from airflow.sdk._shared.secrets_masker import _secrets_masker

        secret1 = "This is a longer test phrase. We are checking if this handles regular sentences."
        secret2 = "Lorem ipsum dolor sit amet, consectetur adipiscing elit. Sed do eiusmod tempor incididunt ut labore et dolore magna aliqua. Ut enim ad minim veniam, quis nostrud exercitation ullamco laboris nisi ut aliquip ex ea commodo consequat."
        _secrets_masker().add_mask(secret1, None)
        _secrets_masker().add_mask(secret2, None)

        class CustomOperator(BaseOperator):
            template_fields = ("env_vars",)

            def __init__(self, env_vars, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.env_vars = env_vars

            def execute(self, context):
                pass

        env_vars = [
            k8s.V1EnvVar(name="var1", value="This is a test phrase."),
            k8s.V1EnvVar(name="var2", value=secret1),
            k8s.V1EnvVar(name="var3", value=secret2),
        ]

        task = CustomOperator(
            task_id="test_complex_object_masking",
            env_vars=env_vars,
        )

        runtime_ti = create_runtime_ti(task=task, dag_id="test_complex_object_dag")
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        rendered_fields = mock_supervisor_comms.send.mock_calls[0].kwargs["msg"].rendered_fields
        assert rendered_fields is not None
        # K8s V1EnvVar objects expose .to_dict(); the recursive walk normalizes the list of objects
        # into a list of plain dicts so the result is directly JSON-encodable and redact can mask secrets in nested values.
        assert rendered_fields["env_vars"] == [
            {"name": "var1", "value": "This is a test phrase.", "value_from": None},
            {"name": "var2", "value": "***", "value_from": None},
            {"name": "var3", "value": "***", "value_from": None},
        ]

    def test_nested_template_field_renderer_respects_redaction(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """
        Ensure nested template_fields_renderers paths still serialize
        and redact correctly.
        """

        class CustomOperator(BaseOperator):
            template_fields = ("config",)
            template_fields_renderers = {"config.nested.secret": "json"}

            def __init__(self, config, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.config = config

            def execute(self, context):
                pass

        config = {"nested": {"secret": "top_secret"}}

        task = CustomOperator(
            task_id="nested_redact_test",
            config=config,
        )

        runtime_ti = create_runtime_ti(task=task)

        with mock.patch(
            "airflow.sdk._shared.secrets_masker.redact",
            side_effect=lambda val, _: f"MASKED:{val}",
        ):
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        assert any(
            "config.nested.secret" in call.kwargs.get("msg").rendered_fields
            for call in mock_supervisor_comms.send.mock_calls
            if hasattr(call.kwargs.get("msg"), "rendered_fields")
        )

    def test_rendered_fields_validates_json_value_types(self, create_runtime_ti, mock_supervisor_comms):
        """
        Ensure validated JSON-compatible types are preserved after redaction.
        """

        class CustomOperator(BaseOperator):
            template_fields = ("data",)

            def __init__(self, data, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.data = data

            def execute(self, context):
                pass

        complex_value = {"key": [1, 2, {"nested": "value"}]}

        task = CustomOperator(task_id="json_validation_test", data=complex_value)
        runtime_ti = create_runtime_ti(task=task)

        with mock.patch(
            "airflow.sdk._shared.secrets_masker.redact",
            side_effect=lambda val, _: val,
        ):
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        assert any(
            call.kwargs.get("msg").rendered_fields["data"] == complex_value
            for call in mock_supervisor_comms.send.mock_calls
            if hasattr(call.kwargs.get("msg"), "rendered_fields")
        )

    def test_get_dag(self, mock_supervisor_comms):
        """Test that get_dag sends the correct request and returns the dag."""
        mock_supervisor_comms.send.return_value = DagResult(
            dag_id="test_dag",
            is_paused=False,
            bundle_name="dags-folder",
            bundle_version="bundle-version",
            relative_fileloc="dags/example.py",
            owners="owner_1",
            tags=["a_tag", "z_tag"],
            next_dagrun=datetime(2026, 4, 13, tzinfo=UTC),
        )

        response = RuntimeTaskInstance.get_dag(
            dag_id="test_dag",
        )

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetDag(dag_id="test_dag"),
        )
        assert response.dag_id == "test_dag"
        assert response.is_paused is False


class TestXComAfterTaskExecution:
    @pytest.mark.parametrize(
        ("do_xcom_push", "should_push_xcom", "expected_xcom_value"),
        [
            pytest.param(False, False, None, id="do_xcom_push_false"),
            pytest.param(True, True, "Hello World!", id="do_xcom_push_true"),
        ],
    )
    def test_xcom_push_flag(
        self,
        create_runtime_ti,
        mock_supervisor_comms,
        spy_agency,
        do_xcom_push: bool,
        should_push_xcom: bool,
        expected_xcom_value,
    ):
        """Test that the do_xcom_push flag controls whether the task pushes to XCom."""

        class CustomOperator(BaseOperator):
            def execute(self, context):
                return "Hello World!"

        task = CustomOperator(task_id="hello", do_xcom_push=do_xcom_push)

        runtime_ti = create_runtime_ti(task=task)

        spy_agency.spy_on(_push_xcom_if_needed, call_original=True)
        spy_agency.spy_on(_xcom_push, call_original=False)

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        spy_agency.assert_spy_called(_push_xcom_if_needed)

        if should_push_xcom:
            spy_agency.assert_spy_called_with(
                _xcom_push, runtime_ti, BaseXCom.XCOM_RETURN_KEY, expected_xcom_value
            )
        else:
            spy_agency.assert_spy_not_called(_xcom_push)

    def test_xcom_with_multiple_outputs(self, create_runtime_ti, spy_agency):
        """Test that the task pushes to XCom when multiple outputs are returned."""
        result = {"key1": "value1", "key2": "value2"}

        class CustomOperator(BaseOperator):
            def execute(self, context):
                return result

        task = CustomOperator(
            task_id="test_xcom_push_with_multiple_outputs", do_xcom_push=True, multiple_outputs=True
        )

        runtime_ti = create_runtime_ti(task=task)

        spy_agency.spy_on(_xcom_push, call_original=False)
        _push_xcom_if_needed(result=result, ti=runtime_ti, log=mock.MagicMock())

        expected_calls = [
            ("key1", "value1"),
            ("key2", "value2"),
            (BaseXCom.XCOM_RETURN_KEY, result),
        ]
        spy_agency.assert_spy_call_count(_xcom_push, len(expected_calls))
        for key, value in expected_calls:
            spy_agency.assert_spy_called_with(_xcom_push, runtime_ti, key, value, mapped_length=None)

    def test_xcom_with_mapped_length(self, create_runtime_ti):
        """Test that the task pushes to XCom with mapped length."""
        result = {"key1": "value1", "key2": "value2"}

        class CustomOperator(BaseOperator):
            def execute(self, context):
                return result

        task = CustomOperator(
            task_id="test_xcom_push_with_mapped_length",
            do_xcom_push=True,
        )

        runtime_ti = create_runtime_ti(task=task)

        with mock.patch.object(XCom, "_push", autospec=True) as mock_xcom_push:
            _xcom_push(runtime_ti, BaseXCom.XCOM_RETURN_KEY, result, mapped_length=7)
            mock_xcom_push.assert_called_once_with(
                runtime_ti, BaseXCom.XCOM_RETURN_KEY, result, dag_result=False, mapped_length=7
            )

    @pytest.mark.asyncio
    async def test_axcom_push_passes_the_task_instance(self, create_runtime_ti):
        runtime_ti = create_runtime_ti(task=BaseOperator(task_id="push_task"))

        with mock.patch.object(XCom, "_apush", autospec=True) as mock_xcom_apush:
            await _axcom_push(runtime_ti, "key", "value")

        mock_xcom_apush.assert_awaited_once_with(
            runtime_ti, "key", "value", dag_result=False, mapped_length=None
        )

    def test_xcom_with_multiple_outputs_and_no_mapping_result(self, create_runtime_ti, spy_agency):
        """Test that error is raised when multiple outputs are returned without mapping."""
        result = "value1"

        class CustomOperator(BaseOperator):
            def execute(self, context):
                return result

        task = CustomOperator(
            task_id="test_xcom_push_with_multiple_outputs", do_xcom_push=True, multiple_outputs=True
        )

        runtime_ti = create_runtime_ti(task=task)

        spy_agency.spy_on(runtime_ti.xcom_push, call_original=False)
        with pytest.raises(
            TypeError,
            match=f"Returned output was type {type(result)} expected dictionary for multiple_outputs",
        ):
            _push_xcom_if_needed(result=result, ti=runtime_ti, log=mock.MagicMock())

    def test_xcom_with_multiple_outputs_and_key_is_not_string(self, create_runtime_ti, spy_agency):
        """Test that error is raised when multiple outputs are returned and key isn't string."""
        result = {2: "value1", "key2": "value2"}

        class CustomOperator(BaseOperator):
            def execute(self, context):
                return result

        task = CustomOperator(
            task_id="test_xcom_push_with_multiple_outputs", do_xcom_push=True, multiple_outputs=True
        )

        runtime_ti = create_runtime_ti(task=task)

        spy_agency.spy_on(runtime_ti.xcom_push, call_original=False)

        with pytest.raises(TypeError) as exc_info:
            _push_xcom_if_needed(result=result, ti=runtime_ti, log=mock.MagicMock())

        assert str(exc_info.value) == (
            f"Returned dictionary keys must be strings when using multiple_outputs, found 2 ({int}) instead"
        )

    def test_xcom_push_to_custom_xcom_backend(
        self, create_runtime_ti, mock_supervisor_comms, mock_xcom_backend
    ):
        """Test that a task pushes a xcom to the custom xcom backend."""

        class CustomOperator(BaseOperator):
            def execute(self, context):
                return "pushing to xcom backend!"

        task = CustomOperator(task_id="pull_task")
        runtime_ti = create_runtime_ti(task=task)

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_xcom_backend._push.assert_called_once_with(
            runtime_ti,
            BaseXCom.XCOM_RETURN_KEY,
            "pushing to xcom backend!",
            dag_result=False,
            mapped_length=None,
        )

        # assert that we didn't call the API when XCom backend is configured
        assert not any(
            x
            == mock.call(
                msg=SetXCom(
                    key="key",
                    value="pushing to xcom backend!",
                    dag_id="test_dag",
                    run_id="test_run",
                    task_id="pull_task",
                    map_index=-1,
                ),
            )
            for x in mock_supervisor_comms.send.call_args_list
        )

    def test_xcom_pull_from_custom_xcom_backend(
        self, create_runtime_ti, mock_supervisor_comms, mock_xcom_backend
    ):
        """Test that a task pulls the expected XCom value if it exists, but from custom xcom backend."""

        class CustomOperator(BaseOperator):
            def execute(self, context):
                context["ti"].xcom_pull(task_ids="pull_task", key="key")

        task = CustomOperator(task_id="pull_task")
        runtime_ti = create_runtime_ti(task=task)
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_xcom_backend.get_all.assert_called_once_with(
            key="key",
            dag_id="test_dag",
            task_id="pull_task",
            run_id="test_run",
            include_prior_dates=False,
        )

        assert not any(
            x
            == mock.call(
                msg=GetXCom(
                    key="key",
                    dag_id="test_dag",
                    run_id="test_run",
                    task_id="pull_task",
                    map_index=-1,
                ),
            )
            for x in mock_supervisor_comms.send.call_args_list
        )

    def test_get_all_uses_custom_deserialize_value(self, mock_supervisor_comms):
        """
        Tests that XCom.get_all() calls the custom deserialize_value method.
        """

        class CustomXCom(BaseXCom):
            @classmethod
            def deserialize_value(cls, result):
                """Custom deserialization that adds a prefix to show it was called."""
                original_value = super().deserialize_value(result)
                return f"from custom xcom deserialize:{original_value}"

        serialized_values = ["value1", "value2", "value3"]
        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=serialized_values)

        result = CustomXCom.get_all(key="test_key", dag_id="test_dag", task_id="test_task", run_id="test_run")

        expected = [
            "from custom xcom deserialize:value1",
            "from custom xcom deserialize:value2",
            "from custom xcom deserialize:value3",
        ]
        assert result == expected

    def test_xcom_pull_with_explicit_dag_id_and_run_id(self, create_runtime_ti, mock_supervisor_comms):
        task = BaseOperator(task_id="parent_task")
        runtime_ti = create_runtime_ti(task=task, dag_id="parent_dag", run_id="parent_run")
        value = {"child_result": "hello world"}
        ser_value = BaseXCom.serialize_value(value)

        mock_supervisor_comms.send.return_value = XComSequenceSliceResult(root=[ser_value])

        assert (
            runtime_ti.xcom_pull(
                task_ids="child_task",
                dag_id="child_dag",
                run_id="child_run",
            )
            == value
        )
        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetXComSequenceSlice(
                key="return_value",
                dag_id="child_dag",
                run_id="child_run",
                task_id="child_task",
                start=None,
                stop=None,
                step=None,
                include_prior_dates=False,
            ),
        )

    @pytest.mark.parametrize(
        ("include_prior_dates", "expected_value"),
        [
            pytest.param(True, True, id="include_prior_dates_true"),
            pytest.param(False, False, id="include_prior_dates_false"),
            pytest.param(None, False, id="include_prior_dates_default"),
        ],
    )
    def test_xcom_pull_with_include_prior_dates(
        self,
        create_runtime_ti,
        mock_supervisor_comms,
        include_prior_dates,
        expected_value,
    ):
        """Test that xcom_pull with include_prior_dates parameter correctly behaves as we expect."""
        task = BaseOperator(task_id="pull_task")
        runtime_ti = create_runtime_ti(task=task)

        value = {"previous_run_data": "test_value"}
        ser_value = BaseXCom.serialize_value(value)

        def mock_send_side_effect(*args, **kwargs):
            msg = kwargs.get("msg") or args[0]
            if isinstance(msg, GetXComSequenceSlice):
                assert msg.include_prior_dates is expected_value, (
                    f"include_prior_dates should be {expected_value} in GetXComSequenceSlice"
                )
                return XComSequenceSliceResult(root=[ser_value])
            return XComResult(key="test_key", value=None)

        mock_supervisor_comms.send.side_effect = mock_send_side_effect
        kwargs = {"key": "test_key", "task_ids": "previous_task"}
        if include_prior_dates is not None:
            kwargs["include_prior_dates"] = include_prior_dates
        result = runtime_ti.xcom_pull(**kwargs)
        assert result == value

        mock_supervisor_comms.send.assert_called_once_with(
            msg=GetXComSequenceSlice(
                key="test_key",
                dag_id=runtime_ti.dag_id,
                run_id=runtime_ti.run_id,
                task_id="previous_task",
                start=None,
                stop=None,
                step=None,
                include_prior_dates=expected_value,
            ),
        )


def _recording_email_backend(
    to: list[str] | Iterable[str],
    subject: str,
    html_content: str,
    files: list[str] | None = None,
    dryrun: bool = False,
    cc: str | Iterable[str] | None = None,
    bcc: str | Iterable[str] | None = None,
    mime_subtype: str = "mixed",
    mime_charset: str = "utf-8",
    conn_id: str | None = None,
    custom_headers: dict[str, Any] | None = None,
    **kwargs,
) -> None:
    """
    Legacy ``[email] email_backend`` stub, patched with an autospecced mock in tests.

    Mirrors the ``airflow.utils.email.send_email`` signature so the autospec enforces the
    calling convention ``_LegacyEmailBackendNotifier`` has to honour. Duplicated here rather
    than imported because the Task SDK must not depend on ``airflow-core``.
    """
    raise AssertionError("should be patched in the test")


class _ClearTargetOperator(BaseOperator):
    """Points a clear at ``child.wait`` on the rendered ``target_date``."""

    template_fields = ("target_date",)

    def __init__(self, *, target_date: str | None, **kwargs):
        super().__init__(**kwargs)
        self.target_date = target_date

    def execute(self, context):
        pass

    def get_external_clear_target(self, context):
        logical_date = None if self.target_date is None else datetime.fromisoformat(self.target_date)
        return ExternalClearTarget(dag_id="child", task_id="wait", logical_date=logical_date)


class TestExternalClearTarget:
    @staticmethod
    def _run(runtime_ti):
        return run(
            runtime_ti,
            context=runtime_ti.get_template_context(),
            log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger),
        )

    def test_reports_target_resolved_from_rendered_templates(self, create_runtime_ti, mock_supervisor_comms):
        task = _ClearTargetOperator(
            task_id="mark", target_date="{{ logical_date.replace(hour=0).isoformat() }}"
        )
        runtime_ti = create_runtime_ti(task=task, logical_date=timezone.datetime(2026, 10, 1, 5))

        state, msg, _ = self._run(runtime_ti)

        assert state == TaskInstanceState.SUCCESS
        assert isinstance(msg, SucceedTask)
        assert msg.external_clear_target == ExternalClearTargetPayload(
            dag_id="child", task_id="wait", logical_date=timezone.datetime(2026, 10, 1), recursion_depth=10
        )

    def test_target_without_a_date_points_at_the_run_logical_date(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        task = _ClearTargetOperator(task_id="mark", target_date=None)
        runtime_ti = create_runtime_ti(task=task, logical_date=timezone.datetime(2026, 10, 1, 5))

        _, msg, _ = self._run(runtime_ti)

        assert msg.external_clear_target.logical_date == timezone.datetime(2026, 10, 1, 5)

    def test_target_without_a_date_reports_nothing_in_a_run_without_one(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        task = _ClearTargetOperator(task_id="mark", target_date=None)
        runtime_ti = create_runtime_ti(task=task, logical_date=None)

        state, msg, _ = self._run(runtime_ti)

        assert state == TaskInstanceState.SUCCESS
        assert msg.external_clear_target is None

    @pytest.mark.parametrize("declares_target", [False, True], ids=["no-method", "returns-none"])
    def test_operator_without_target_reports_nothing(
        self, create_runtime_ti, mock_supervisor_comms, declares_target
    ):
        class PlainOperator(BaseOperator):
            def execute(self, context):
                pass

        class NoTargetThisRun(PlainOperator):
            def get_external_clear_target(self, context):
                return None

        task_class = NoTargetThisRun if declares_target else PlainOperator
        runtime_ti = create_runtime_ti(task=task_class(task_id="plain"))

        state, msg, _ = self._run(runtime_ti)

        assert state == TaskInstanceState.SUCCESS
        assert msg.external_clear_target is None

    def test_target_that_cannot_be_resolved_fails_the_task(self, create_runtime_ti, mock_supervisor_comms):
        task = _ClearTargetOperator(task_id="mark", target_date="{{ params.get('missing', '') }}")
        runtime_ti = create_runtime_ti(task=task)

        state, msg, error = self._run(runtime_ti)

        assert state == TaskInstanceState.FAILED
        assert isinstance(msg, TaskState)
        assert isinstance(error, ValueError)


class TestEmailNotifications:
    FROM = "from@airflow"

    @pytest.mark.parametrize(
        ("emails", "sent"),
        [
            pytest.param(
                "test@example.com",
                True,
                id="one-email",
            ),
            pytest.param(
                ["test@example.com"],
                True,
                id="one-email-as-list",
            ),
            pytest.param(
                ["test@example.com", "test2@example.com"],
                True,
                id="multiple-email-as-list",
            ),
            pytest.param(None, False, id="no-email"),
            pytest.param([], False, id="no-email-as-list"),
        ],
    )
    def test_email_on_retry(self, emails, sent, create_runtime_ti, mock_supervisor_comms):
        """Test email notification on task retry."""
        from airflow.sdk.execution_time.task_runner import finalize, run

        class ZeroDivsionOperator(BaseOperator):
            def execute(self, context):
                1 // 0

        task = ZeroDivsionOperator(
            task_id="divide_by_zero_task",
            email=emails,
            email_on_retry=True,
            retries=2,
        )

        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        log = mock.MagicMock()

        with conf_vars({("email", "from_email"): self.FROM}):
            with mock.patch("airflow.providers.smtp.notifications.smtp.SmtpNotifier") as mock_smtp_notifier:
                state, _, error = run(runtime_ti, context, log)
                finalize(runtime_ti, state, context, log, error)

                if not sent:
                    mock_smtp_notifier.assert_not_called()
                else:
                    mock_smtp_notifier.assert_called_once()
                    kwargs = mock_smtp_notifier.call_args.kwargs
                    assert kwargs["from_email"] == self.FROM
                    assert kwargs["to"] == emails
                    assert (
                        kwargs["html_content"]
                        == 'Try {{try_number}} out of {{max_tries + 1}}<br>Exception:<br>{{exception_html}}<br>Log: <a href="{{ti.log_url}}">Link</a><br>Host: {{ti.hostname}}<br>Mark success: <a href="{{ti.mark_success_url}}">Link</a><br>'
                    )

    @pytest.mark.parametrize(
        ("emails", "sent"),
        [
            pytest.param(
                "test@example.com",
                True,
                id="one-email",
            ),
            pytest.param(
                ["test@example.com"],
                True,
                id="one-email-as-list",
            ),
            pytest.param(
                ["test@example.com", "test2@example.com"],
                True,
                id="multiple-email-as-list",
            ),
            pytest.param(None, False, id="no-email"),
            pytest.param([], False, id="no-email-as-list"),
        ],
    )
    def test_email_on_failure(self, emails, sent, create_runtime_ti, mock_supervisor_comms):
        """Test email notification on task failure."""
        from airflow.sdk.exceptions import AirflowFailException
        from airflow.sdk.execution_time.task_runner import finalize, run

        class FailingOperator(BaseOperator):
            def execute(self, context):
                raise AirflowFailException("Task failed on purpose")

        task = FailingOperator(
            task_id="failing_task",
            email=emails,
            email_on_failure=True,
        )

        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        log = mock.MagicMock()

        with conf_vars({("email", "from_email"): self.FROM}):
            with mock.patch("airflow.providers.smtp.notifications.smtp.SmtpNotifier") as mock_smtp_notifier:
                state, _, error = run(runtime_ti, context, log)
                finalize(runtime_ti, state, context, log, error)

                if not sent:
                    mock_smtp_notifier.assert_not_called()
                else:
                    mock_smtp_notifier.assert_called_once()
                    kwargs = mock_smtp_notifier.call_args.kwargs
                    assert kwargs["from_email"] == self.FROM
                    assert kwargs["to"] == emails
                    assert (
                        kwargs["html_content"]
                        == 'Try {{try_number}} out of {{max_tries + 1}}<br>Exception:<br>{{exception_html}}<br>Log: <a href="{{ti.log_url}}">Link</a><br>Host: {{ti.hostname}}<br>Mark success: <a href="{{ti.mark_success_url}}">Link</a><br>'
                    )

    def test_email_with_custom_templates(self, create_runtime_ti, mock_supervisor_comms, tmp_path):
        """Test email notification respects custom subject and html_content templates."""
        from airflow.sdk.exceptions import AirflowFailException

        subject_template = tmp_path / "custom_subject.jinja2"
        html_template = tmp_path / "custom_html.html"

        subject_template.write_text("Custom Subject: Task {{ti.task_id}} Failed\n")
        html_template.write_text(
            "<h1>Custom Template</h1><p>Task: {{ti.task_id}}</p><p>Error: {{exception_html}}</p>"
        )

        class FailingOperator(BaseOperator):
            def execute(self, context):
                raise AirflowFailException("Task failed for template test")

        task = FailingOperator(
            task_id="template_test_task",
            email=["test@example.com"],
            email_on_failure=True,
        )

        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        log = mock.MagicMock()

        with conf_vars(
            {
                ("email", "subject_template"): str(subject_template),
                ("email", "html_content_template"): str(html_template),
                ("email", "from_email"): self.FROM,
            }
        ):
            with mock.patch("airflow.providers.smtp.notifications.smtp.SmtpNotifier") as mock_smtp_notifier:
                state, _, error = run(runtime_ti, context, log)
                finalize(runtime_ti, state, context, log, error)

                mock_smtp_notifier.assert_called_once()
                kwargs = mock_smtp_notifier.call_args.kwargs

                assert kwargs["subject"] == "Custom Subject: Task {{ti.task_id}} Failed\n"
                assert (
                    kwargs["html_content"]
                    == "<h1>Custom Template</h1><p>Task: {{ti.task_id}}</p><p>Error: {{exception_html}}</p>"
                )
                assert kwargs["from_email"] == self.FROM

    def test_custom_email_backend_is_used(self, create_runtime_ti, mock_supervisor_comms):
        """A custom ``[email] email_backend`` is wrapped and invoked with rendered fields."""
        backend = mock.create_autospec(_recording_email_backend)

        class FailingOperator(BaseOperator):
            def execute(self, context):
                raise AirflowFailException("Task failed on purpose")

        task = FailingOperator(
            task_id="legacy_backend_task",
            email=["test@example.com"],
            email_on_failure=True,
        )

        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        log = mock.MagicMock()

        with conf_vars(
            {
                ("email", "email_backend"): f"{__name__}._recording_email_backend",
                ("email", "email_conn_id"): "my_smtp",
                ("email", "from_email"): self.FROM,
            }
        ):
            with mock.patch(f"{__name__}._recording_email_backend", backend):
                with mock.patch(
                    "airflow.providers.smtp.notifications.smtp.SmtpNotifier", autospec=True
                ) as mock_smtp_notifier:
                    state, _, error = run(runtime_ti, context, log)
                    finalize(runtime_ti, state, context, log, error)

        # The default SMTP notifier must not be used when a custom backend is configured.
        mock_smtp_notifier.assert_not_called()
        backend.assert_called_once()
        args, kwargs = backend.call_args
        # send_email(to, subject, html_content, conn_id=..., from_email=...)
        assert args[0] == ["test@example.com"]
        assert kwargs["conn_id"] == "my_smtp"
        assert kwargs["from_email"] == self.FROM

    def test_unresolvable_email_backend_is_logged(self, create_runtime_ti, mock_supervisor_comms):
        """An unimportable custom backend is logged, and does not silently fall back to SMTP."""

        class FailingOperator(BaseOperator):
            def execute(self, context):
                raise AirflowFailException("Task failed on purpose")

        task = FailingOperator(
            task_id="bad_backend_task",
            email=["test@example.com"],
            email_on_failure=True,
        )

        runtime_ti = create_runtime_ti(task=task)
        context = runtime_ti.get_template_context()
        log = mock.MagicMock()

        with conf_vars({("email", "email_backend"): "airflow.does.not.Exist"}):
            # SmtpNotifier is patched to succeed, so a logged exception can only come from
            # resolving the custom backend -- without that, this would pass pre-fix too.
            with mock.patch(
                "airflow.providers.smtp.notifications.smtp.SmtpNotifier", autospec=True
            ) as mock_smtp_notifier:
                state, _, error = run(runtime_ti, context, log)
                # Must not raise even though the backend cannot be loaded.
                finalize(runtime_ti, state, context, log, error)

        mock_smtp_notifier.assert_not_called()
        log.exception.assert_called()

    @pytest.mark.enable_redact
    def test_rendered_templates_mask_secrets(self, create_runtime_ti, mock_supervisor_comms):
        """Test that secrets registered with mask_secret() are redacted in rendered template fields."""
        from unittest.mock import call

        from airflow.sdk._shared.secrets_masker import _secrets_masker
        from airflow.sdk.log import mask_secret

        _secrets_masker().add_mask("admin_user_12345", None)

        class CustomOperator(BaseOperator):
            template_fields = ("username", "region")

            def __init__(self, username, region, *args, **kwargs):
                super().__init__(*args, **kwargs)
                self.username = username
                self.region = region

            def execute(self, context):
                # Only mask username
                mask_secret(self.username)

        task = CustomOperator(
            task_id="test_masking",
            username="admin_user_12345",
            region="us-west-2",
        )

        runtime_ti = create_runtime_ti(task=task, dag_id="test_secrets_in_rtif")
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        assert (
            call(MaskSecret(value="admin_user_12345", name=None, type="MaskSecret"))
            in mock_supervisor_comms.send.mock_calls
        )
        # Region should not be masked
        assert (
            call(MaskSecret(value="us-west-2", name=None, type="MaskSecret"))
            not in mock_supervisor_comms.send.mock_calls
        )

        assert (
            call(
                msg=SetRenderedFields(
                    rendered_fields={"username": "***", "region": "us-west-2"},
                    type="SetRenderedFields",
                )
            )
            in mock_supervisor_comms.send.mock_calls
        )


class TestDagParamRuntime:
    DEFAULT_ARGS = {
        "owner": "test",
        "depends_on_past": True,
        "start_date": datetime.now(tz=timezone.utc),
        "retries": 1,
        "retry_delay": timedelta(minutes=1),
    }
    VALUE = 42

    def test_dag_param_resolves_from_task(self, create_runtime_ti, mock_supervisor_comms, time_machine):
        """Test dagparam resolves on operator execution"""
        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        dag = DAG(dag_id="dag_with_dag_params", start_date=timezone.datetime(2024, 12, 3))
        dag.param("value", default="NOTSET")

        class CustomOperator(BaseOperator):
            def execute(self, context):
                assert dag.params["value"] == "NOTSET"

        task = CustomOperator(task_id="task_with_dag_params")
        runtime_ti = create_runtime_ti(task=task, dag_id="dag_with_dag_params")

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_called_once_with(
            SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
        )

    def test_dag_param_dag_overwrite(self, create_runtime_ti, mock_supervisor_comms, time_machine):
        """Test dag param is overwritten from dagrun config"""
        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        dag = DAG(dag_id="dag_with_dag_params_overwrite", start_date=timezone.datetime(2024, 12, 3))
        dag.param("value", default="NOTSET")

        class CustomOperator(BaseOperator):
            def execute(self, context):
                # important to use self.dag here
                assert self.dag.params["value"] == "new_value"

        # asserting on the default value when not set in dag run
        assert dag.params["value"] == "NOTSET"
        task = CustomOperator(task_id="task_with_dag_params_overwrite")

        # we reparse the dag here, and if conf passed, added as params
        runtime_ti = create_runtime_ti(
            task=task, dag_id="dag_with_dag_params_overwrite", conf={"value": "new_value"}
        )
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())
        mock_supervisor_comms.send.assert_called_once_with(
            SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
        )

    def test_dag_param_dag_default(self, create_runtime_ti, mock_supervisor_comms, time_machine):
        """Test that dag param is correctly resolved by operator"""
        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        dag = DAG(
            dag_id="dag_with_dag_params_default",
            start_date=timezone.datetime(2024, 12, 3),
            params={"value": "test"},
        )

        class CustomOperator(BaseOperator):
            def execute(self, context):
                assert dag.params["value"] == "test"

        assert dag.params["value"] == "test"
        task = CustomOperator(task_id="task_with_dag_params_default")
        runtime_ti = create_runtime_ti(task=task, dag_id="dag_with_dag_params_default")

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())
        mock_supervisor_comms.send.assert_called_once_with(
            SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
        )

    def test_dag_param_resolves(
        self, create_runtime_ti, mock_supervisor_comms, time_machine, make_ti_context
    ):
        """Test that dag param is correctly resolved by operator"""

        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        @dag_decorator(schedule=None, start_date=timezone.datetime(2024, 12, 3))
        def dag_with_dag_params(value="NOTSET"):
            @task_decorator
            def dummy_task(val):
                return val

            class CustomOperator(BaseOperator):
                def execute(self, context):
                    assert self.dag.params["value"] == "NOTSET"

            _ = dummy_task(value)
            custom_task = CustomOperator(task_id="task_with_dag_params")
            self.operator = custom_task

        dag_with_dag_params()

        runtime_ti = create_runtime_ti(task=self.operator, dag_id="dag_with_dag_params")

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_called_once_with(
            SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
        )

    def test_dag_param_dagrun_parameterized(
        self, create_runtime_ti, mock_supervisor_comms, time_machine, make_ti_context
    ):
        """Test that dag param is correctly overwritten when set in dag run"""

        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        @dag_decorator(schedule=None, start_date=timezone.datetime(2024, 12, 3))
        def dag_with_dag_params(value=self.VALUE):
            @task_decorator
            def dummy_task(val):
                return val

            assert isinstance(value, DagParam)

            class CustomOperator(BaseOperator):
                def execute(self, context):
                    assert self.dag.params["value"] == "new_value"

            _ = dummy_task(value)
            custom_task = CustomOperator(task_id="task_with_dag_params")
            self.operator = custom_task

        dag_with_dag_params()

        runtime_ti = create_runtime_ti(
            task=self.operator, dag_id="dag_with_dag_params", conf={"value": "new_value"}
        )

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_called_once_with(
            SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
        )

    class ValueOperator(BaseOperator):
        template_fields = ("value",)

        def __init__(self, *, value, **kwargs):
            super().__init__(**kwargs)
            self.value = value

        def execute(self, context): ...

    @pytest.mark.parametrize(
        ("conf_overrides_params", "task_params", "dag_run_conf", "expected"),
        [
            pytest.param("False", None, {"x": "from-conf"}, "from-dag", id="params-are-constants"),
            pytest.param("True", {"x": "from-task"}, None, "from-task", id="task-params-override"),
        ],
    )
    def test_dag_argument_matches_params_in_context(
        self,
        create_runtime_ti,
        mock_supervisor_comms,
        conf_overrides_params,
        task_params,
        dag_run_conf,
        expected,
    ):
        @dag_decorator(schedule=None, start_date=timezone.datetime(2024, 12, 3))
        def dag_with_argument(x="from-dag"):
            self.ValueOperator(task_id="task_with_argument", value=x, params=task_params)

        dag = dag_with_argument()

        with conf_vars({("core", "dag_run_conf_overrides_params"): conf_overrides_params}):
            runtime_ti = create_runtime_ti(task=dag.get_task("task_with_argument"), conf=dag_run_conf)
            context = runtime_ti.get_template_context()
            run(runtime_ti, context=context, log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger))

        assert runtime_ti.task.value == context["params"]["x"] == expected

    def test_dag_argument_matches_mapped_params(self, create_runtime_ti, mock_supervisor_comms):
        @dag_decorator(schedule=None, start_date=timezone.datetime(2024, 12, 3))
        def dag_with_argument(x="from-dag"):
            self.ValueOperator.partial(task_id="task_with_argument", value=x).expand(
                params=[{"x": "first"}, {"x": "second"}]
            )

        dag = dag_with_argument()

        runtime_ti = create_runtime_ti(task=dag.get_task("task_with_argument"), map_index=1)
        context = runtime_ti.get_template_context()
        run(runtime_ti, context=context, log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger))

        assert runtime_ti.task.value == context["params"]["x"] == "second"

    @pytest.mark.parametrize("value", [VALUE, 0])
    def test_set_params_for_dag(
        self, create_runtime_ti, mock_supervisor_comms, time_machine, make_ti_context, value
    ):
        """Test that dag param is correctly set when using dag decorator"""

        instant = timezone.datetime(2024, 12, 3, 10, 0)
        time_machine.move_to(instant, tick=False)

        @dag_decorator(schedule=None, start_date=timezone.datetime(2024, 12, 3))
        def dag_with_param(value=value):
            @task_decorator
            def return_num(num):
                return num

            xcom_arg = return_num(value)
            self.operator = xcom_arg.operator

        dag_with_param()

        runtime_ti = create_runtime_ti(task=self.operator, dag_id="dag_with_param", conf={"value": value})

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SucceedTask(state=TaskInstanceState.SUCCESS, end_date=instant, task_outlets=[], outlet_events=[]),
        )


class TestTaskRunnerCallsListeners:
    class CustomListener:
        def __init__(self):
            self.state = []
            self.component = None
            self.error = None
            self.end_date = None
            self.awaiting_input_args = None

        @hookimpl
        def on_starting(self, component):
            self.component = component

        @hookimpl
        def on_task_instance_running(self, previous_state, task_instance):
            self.state.append(TaskInstanceState.RUNNING)

        @hookimpl
        def on_task_instance_success(self, previous_state, task_instance):
            self.state.append(TaskInstanceState.SUCCESS)

        @hookimpl
        def on_task_instance_failed(self, previous_state, task_instance, error):
            self.state.append(TaskInstanceState.FAILED)
            self.error = error

        @hookimpl
        def on_task_instance_skipped(self, previous_state, task_instance):
            self.state.append(TaskInstanceState.SKIPPED)
            self.end_date = task_instance.end_date

        @hookimpl
        def on_task_instance_awaiting_input(self, previous_state, task_instance):
            self.state.append(TaskInstanceState.AWAITING_INPUT)
            self.awaiting_input_args = (previous_state, task_instance)

        @hookimpl
        def before_stopping(self, component):
            self.component = component

    class CustomOutletEventsListener:
        def __init__(self):
            self.outlet_events = []
            self.error = None

        def _add_outlet_events(self, context):
            outlets = context["outlets"]
            for outlet in outlets:
                self.outlet_events.append(context["outlet_events"][outlet])

        @hookimpl
        def on_task_instance_running(self, previous_state, task_instance):
            context = task_instance.get_template_context()
            self._add_outlet_events(context)

        @hookimpl
        def on_task_instance_success(self, previous_state, task_instance):
            context = task_instance.get_template_context()
            self._add_outlet_events(context)

        @hookimpl
        def on_task_instance_failed(self, previous_state, task_instance, error):
            context = task_instance.get_template_context()
            self._add_outlet_events(context)
            self.error = error

    def test_task_runner_calls_on_startup_before_stopping(
        self, make_ti_context, mocked_parse, mock_supervisor_comms, listener_manager
    ):
        listener = self.CustomListener()
        listener_manager(listener)

        class CustomOperator(BaseOperator):
            def execute(self, context):
                self.value = "something"

        task = CustomOperator(
            task_id="test_task_runner_calls_listeners", do_xcom_push=True, multiple_outputs=True
        )
        what = StartupDetails(
            ti=TaskInstance(
                id=uuid7(),
                task_id="templated_task",
                dag_id="basic_dag",
                run_id="c",
                try_number=1,
                dag_version_id=uuid7(),
                queue="default",
            ),
            dag_rel_path="",
            bundle_info=FAKE_BUNDLE,
            ti_context=make_ti_context(),
            start_date=timezone.utcnow(),
            sentry_integration="",
        )

        mock_supervisor_comms._get_response.return_value = what
        mocked_parse(what, "basic_dag", task)

        runtime_ti, context, log = startup(get_startup_details())
        assert runtime_ti is not None
        assert isinstance(listener.component, TaskRunnerMarker)
        del listener.component

        state, _, _ = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log)
        assert isinstance(listener.component, TaskRunnerMarker)

    def test_task_runner_calls_listeners_success(self, mocked_parse, mock_supervisor_comms, listener_manager):
        listener = self.CustomListener()
        listener_manager(listener)

        class CustomOperator(BaseOperator):
            def execute(self, context):
                self.value = "something"

        task = CustomOperator(
            task_id="test_task_runner_calls_listeners", do_xcom_push=True, multiple_outputs=True
        )
        dag = get_inline_dag(dag_id="test_dag", task=task)
        ti = TaskInstance(
            id=uuid7(),
            task_id=task.task_id,
            dag_id=dag.dag_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
        )

        runtime_ti = RuntimeTaskInstance.model_construct(
            **ti.model_dump(exclude_unset=True), task=task, start_date=timezone.utcnow()
        )
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, _, _ = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log)

        assert listener.state == [TaskInstanceState.RUNNING, TaskInstanceState.SUCCESS]

    @pytest.mark.parametrize(
        "exception",
        [
            ValueError("oops"),
            SystemExit("oops"),
            AirflowException("oops"),
        ],
    )
    def test_task_runner_calls_listeners_failed(
        self, mocked_parse, mock_supervisor_comms, exception, listener_manager
    ):
        listener = self.CustomListener()
        listener_manager(listener)

        class CustomOperator(BaseOperator):
            def execute(self, context):
                raise exception

        task = CustomOperator(
            task_id="test_task_runner_calls_listeners_failed", do_xcom_push=True, multiple_outputs=True
        )
        dag = get_inline_dag(dag_id="test_dag", task=task)
        ti = TaskInstance(
            id=uuid7(),
            task_id=task.task_id,
            dag_id=dag.dag_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
        )

        runtime_ti = RuntimeTaskInstance.model_construct(
            **ti.model_dump(exclude_unset=True), task=task, start_date=timezone.utcnow()
        )
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, _, error = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log, error)

        assert listener.state == [TaskInstanceState.RUNNING, TaskInstanceState.FAILED]
        assert listener.error == error

    def test_task_runner_calls_listeners_failed_when_terminal_send_fails(
        self, mocked_parse, mock_supervisor_comms, listener_manager
    ):
        """Callbacks/listeners must still fire when the FAILED terminal-state
        IPC send to the supervisor fails. The fail-closed exit is deferred to
        main() (signalled via `_terminal_state_send_failed` on the ti) so
        finalize() runs first.
        """
        listener = self.CustomListener()
        listener_manager(listener)

        class CustomOperator(BaseOperator):
            def execute(self, context):
                raise RuntimeError("task body failed")

        task = CustomOperator(task_id="failing_with_broken_ipc")
        dag = get_inline_dag(dag_id="test_dag", task=task)
        ti = TaskInstance(
            id=uuid7(),
            task_id=task.task_id,
            dag_id=dag.dag_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
        )

        runtime_ti = RuntimeTaskInstance.model_construct(
            **ti.model_dump(exclude_unset=True), task=task, start_date=timezone.utcnow()
        )

        def send_side_effect(msg=None, **kwargs):
            if isinstance(msg, TaskState):
                raise BrokenPipeError("supervisor IPC broken")
            return mock.DEFAULT

        mock_supervisor_comms.send.side_effect = send_side_effect

        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, _, error = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log, error)

        assert state == TaskInstanceState.FAILED
        assert runtime_ti._terminal_state_send_failed is True
        assert listener.state == [TaskInstanceState.RUNNING, TaskInstanceState.FAILED]
        assert listener.error == error

    def test_task_runner_calls_listeners_skipped(self, mocked_parse, mock_supervisor_comms, listener_manager):
        listener = self.CustomListener()
        listener_manager(listener)

        class CustomOperator(BaseOperator):
            def execute(self, context):
                raise AirflowSkipException("Task intentionally skipped")

        task = CustomOperator(
            task_id="test_task_runner_calls_listeners_skipped", do_xcom_push=True, multiple_outputs=True
        )
        dag = get_inline_dag(dag_id="test_dag", task=task)
        ti = TaskInstance(
            id=uuid7(),
            task_id=task.task_id,
            dag_id=dag.dag_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
        )

        runtime_ti = RuntimeTaskInstance.model_construct(
            **ti.model_dump(exclude_unset=True), task=task, start_date=timezone.utcnow()
        )
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, msg, _ = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log)

        assert listener.state == [TaskInstanceState.RUNNING, TaskInstanceState.SKIPPED]
        assert listener.end_date is not None
        assert listener.end_date == msg.end_date

    class ParkingOperator(BaseOperator):
        def execute(self, context):
            raise TaskAwaitingInput(method_name="execute_complete", timeout=timedelta(hours=1))

    def test_task_runner_calls_listeners_awaiting_input(
        self, create_runtime_ti, mock_supervisor_comms, listener_manager
    ):
        listener = self.CustomListener()
        listener_manager(listener)
        runtime_ti = create_runtime_ti(task=self.ParkingOperator(task_id="asks_a_person"))
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()

        state, _, _ = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log)

        assert state == TaskInstanceState.AWAITING_INPUT
        assert listener.state == [TaskInstanceState.RUNNING, TaskInstanceState.AWAITING_INPUT]
        assert listener.awaiting_input_args == (TaskInstanceState.RUNNING, runtime_ti)

    def test_finalize_logs_an_awaiting_input_listener_error_and_carries_on(
        self, create_runtime_ti, mock_supervisor_comms, listener_manager
    ):
        class RaisingListener:
            @hookimpl
            def on_task_instance_awaiting_input(self, previous_state, task_instance):
                raise RuntimeError("the ticket queue is down")

        listener = self.CustomListener()
        listener_manager(RaisingListener())
        listener_manager(listener)
        runtime_ti = create_runtime_ti(task=self.ParkingOperator(task_id="asks_a_person"))
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()

        state, _, _ = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log)

        log.exception.assert_called_once_with(
            "error calling listener",
            hook="on_task_instance_awaiting_input",
            task_state=TaskInstanceState.AWAITING_INPUT,
        )
        # The rest of finalize() still ran: before_stopping is its next listener call.
        assert isinstance(listener.component, TaskRunnerMarker)

    @pytest.mark.parametrize(
        ("state", "hook"),
        [
            (TaskInstanceState.SUCCESS, "on_task_instance_success"),
            (TaskInstanceState.SKIPPED, "on_task_instance_skipped"),
            (TaskInstanceState.UP_FOR_RETRY, "on_task_instance_failed"),
            (TaskInstanceState.FAILED, "on_task_instance_failed"),
        ],
    )
    def test_finalize_logs_the_failing_listener_hook(
        self, create_runtime_ti, mock_supervisor_comms, listener_manager, state, hook
    ):
        class RaisingListener:
            @hookimpl
            def on_task_instance_success(self, previous_state, task_instance):
                raise RuntimeError("listener down")

            @hookimpl
            def on_task_instance_skipped(self, previous_state, task_instance):
                raise RuntimeError("listener down")

            @hookimpl
            def on_task_instance_failed(self, previous_state, task_instance, error):
                raise RuntimeError("listener down")

            @hookimpl
            def before_stopping(self, component):
                raise RuntimeError("listener down")

        listener_manager(RaisingListener())
        runtime_ti = create_runtime_ti(task=CustomOperator(task_id="t"))
        log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)

        finalize(runtime_ti, state, runtime_ti.get_template_context(), log)

        assert log.exception.call_args_list == [
            mock.call("error calling listener", hook=hook, task_state=state),
            mock.call("error calling listener", hook="before_stopping"),
        ]

    def test_a_deferred_task_does_not_call_the_awaiting_input_listener(
        self, create_runtime_ti, mock_supervisor_comms, listener_manager
    ):
        """A deferred task waits on a trigger, not on a person."""
        listener = self.CustomListener()
        listener_manager(listener)

        class DeferringOperator(BaseOperator):
            def execute(self, context):
                raise TaskDeferred(
                    trigger=DateTimeTrigger(moment=timezone.datetime(2024, 11, 22)), method_name="next"
                )

        runtime_ti = create_runtime_ti(task=DeferringOperator(task_id="waits_on_a_trigger"))
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()

        state, _, _ = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log)

        assert state == TaskInstanceState.DEFERRED
        assert listener.state == [TaskInstanceState.RUNNING]

    def test_listener_access_outlet_event_on_running_and_success(
        self, mocked_parse, mock_supervisor_comms, listener_manager
    ):
        """Test listener can access outlet events through invoking get_template_context() while task running and success"""
        listener = self.CustomOutletEventsListener()
        listener_manager(listener)

        test_asset = Asset("test-asset")
        test_key = AssetUniqueKey(name="test-asset", uri="test-asset")
        test_extra = {"name1": "value1", "nested_obj": {"name2": "value2"}}

        class Producer(BaseOperator):
            def execute(self, context):
                outlet_events = context["outlet_events"]
                outlet_events[test_asset].extra = test_extra

        task = Producer(
            task_id="test_listener_access_outlet_event_on_running_and_success", outlets=[test_asset]
        )
        dag = get_inline_dag(dag_id="test_dag", task=task)
        ti = TaskInstance(
            id=uuid7(),
            task_id=task.task_id,
            dag_id=dag.dag_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
        )

        runtime_ti = RuntimeTaskInstance.model_construct(
            **ti.model_dump(exclude_unset=True), task=task, start_date=timezone.utcnow()
        )

        log = mock.MagicMock()
        context = runtime_ti.get_template_context()

        with mock.patch(
            "airflow.sdk.execution_time.task_runner._validate_task_inlets_and_outlets"
        ) as validate_mock:
            state, _, _ = run(runtime_ti, context, log)

        validate_mock.assert_called_once()

        outlet_event_accessor = listener.outlet_events.pop()
        assert outlet_event_accessor.key == test_key
        assert outlet_event_accessor.extra == test_extra

        finalize(runtime_ti, state, context, log)

        outlet_event_accessor = listener.outlet_events.pop()
        assert outlet_event_accessor.key == test_key
        assert outlet_event_accessor.extra == test_extra

    @pytest.mark.parametrize(
        "exception",
        [
            ValueError("oops"),
            SystemExit("oops"),
            AirflowException("oops"),
        ],
        ids=["ValueError", "SystemExit", "AirflowException"],
    )
    def test_listener_access_outlet_event_on_failed(
        self, mocked_parse, mock_supervisor_comms, exception, listener_manager
    ):
        """Test listener can access outlet events through invoking get_template_context() while task failed"""
        listener = self.CustomOutletEventsListener()
        listener_manager(listener)

        test_asset = Asset("test-asset")
        test_key = AssetUniqueKey(name="test-asset", uri="test-asset")
        test_extra = {"name1": "value1", "nested_obj": {"name2": "value2"}}

        class Producer(BaseOperator):
            def execute(self, context):
                outlet_events = context["outlet_events"]
                outlet_events[test_asset].extra = test_extra
                raise exception

        task = Producer(task_id="test_listener_access_outlet_event_on_failed", outlets=[test_asset])
        dag = get_inline_dag(dag_id="test_dag", task=task)
        ti = TaskInstance(
            id=uuid7(),
            task_id=task.task_id,
            dag_id=dag.dag_id,
            run_id="test_run",
            try_number=1,
            dag_version_id=uuid7(),
        )

        runtime_ti = RuntimeTaskInstance.model_construct(
            **ti.model_dump(exclude_unset=True), task=task, start_date=timezone.utcnow()
        )

        log = mock.MagicMock()
        context = runtime_ti.get_template_context()

        with mock.patch(
            "airflow.sdk.execution_time.task_runner._validate_task_inlets_and_outlets"
        ) as validate_mock:
            state, _, error = run(runtime_ti, context, log)

        validate_mock.assert_called_once()

        outlet_event_accessor = listener.outlet_events.pop()
        assert outlet_event_accessor.key == test_key
        assert outlet_event_accessor.extra == test_extra

        finalize(runtime_ti, state, context, log, error)

        outlet_event_accessor = listener.outlet_events.pop()
        assert outlet_event_accessor.key == test_key
        assert outlet_event_accessor.extra == test_extra

        assert listener.error == error


@pytest.mark.usefixtures("mock_supervisor_comms")
class TestTaskRunnerCallsCallbacks:
    class _Failure(Exception):
        """Exception raised in a failed execution and received by the failure callback."""

    def _execute_success(self, context):
        self.results.append("execute success")

    def _execute_skipped(self, context):
        from airflow.sdk.exceptions import AirflowSkipException

        self.results.append("execute skipped")
        raise AirflowSkipException

    def _execute_failure(self, context):
        self.results.append("execute failure")
        raise self._Failure("sorry!")

    @pytest.mark.parametrize(
        ("execute_impl", "should_retry", "expected_state", "expected_results"),
        [
            pytest.param(
                _execute_success,
                False,
                TaskInstanceState.SUCCESS,
                ["on-execute callback", "execute success", "on-success callback"],
                id="success",
            ),
            pytest.param(
                _execute_skipped,
                False,
                TaskInstanceState.SKIPPED,
                ["on-execute callback", "execute skipped", "on-skipped callback"],
                id="skipped",
            ),
            pytest.param(
                _execute_failure,
                False,
                TaskInstanceState.FAILED,
                ["on-execute callback", "execute failure", "on-failure callback"],
                id="failure",
            ),
            pytest.param(
                _execute_failure,
                True,
                TaskInstanceState.UP_FOR_RETRY,
                ["on-execute callback", "execute failure", "on-retry callback"],
                id="retry",
            ),
        ],
    )
    def test_task_runner_calls_callback(
        self,
        create_runtime_ti,
        execute_impl,
        should_retry,
        expected_state,
        expected_results,
    ):
        collected_results = []

        def custom_callback(context, *, kind):
            collected_results.append(f"on-{kind} callback")

        def failure_callback(context):
            custom_callback(context, kind="failure")
            assert isinstance(context["exception"], self._Failure)

        class CustomOperator(BaseOperator):
            results = collected_results
            execute = execute_impl

        task = CustomOperator(
            task_id="task",
            on_execute_callback=functools.partial(custom_callback, kind="execute"),
            on_skipped_callback=functools.partial(custom_callback, kind="skipped"),
            on_success_callback=functools.partial(custom_callback, kind="success"),
            on_failure_callback=failure_callback,
            on_retry_callback=functools.partial(custom_callback, kind="retry"),
        )
        runtime_ti = create_runtime_ti(dag_id="dag", task=task, should_retry=should_retry)
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, _, error = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log, error)

        assert state == expected_state
        assert collected_results == expected_results

    @pytest.mark.parametrize(
        ("base_url", "expected_url"),
        [
            ("http://localhost:8080/", "http://localhost:8080/dags/test_dag/runs/test_run/tasks/test_task"),
            ("http://localhost:8080", "http://localhost:8080/dags/test_dag/runs/test_run/tasks/test_task"),
            (
                "https://airflow.example.com/",
                "https://airflow.example.com/dags/test_dag/runs/test_run/tasks/test_task",
            ),
            (
                "https://airflow.example.com",
                "https://airflow.example.com/dags/test_dag/runs/test_run/tasks/test_task",
            ),
        ],
        ids=["localhost_with_slash", "localhost_no_slash", "domain_with_slash", "domain_no_slash"],
    )
    def test_runtime_task_instance_log_url_property(self, create_runtime_ti, base_url, expected_url):
        """Test that RuntimeTaskInstance.log_url property correctly handles various base_url formats."""
        task = BaseOperator(task_id="test_task")
        runtime_ti = create_runtime_ti(task=task, dag_id="test_dag", run_id="test_run", try_number=0)

        with conf_vars({("api", "base_url"): base_url}):
            log_url = runtime_ti.log_url
            assert log_url == expected_url

    @pytest.mark.parametrize(("map_index", "mapped_path"), [(-1, ""), (1, "/mapped/1")])
    def test_runtime_task_instance_log_url_selects_a_task_instance_in_a_region_by_its_region(
        self, create_runtime_ti, map_index, mapped_path
    ):
        task = BaseOperator(task_id="test_task")
        runtime_ti = create_runtime_ti(
            task=task, dag_id="test_dag", run_id="test_run", try_number=2, map_index=map_index
        )
        runtime_ti.region_id, runtime_ti.region_index = uuid7(), 1

        with conf_vars({("api", "base_url"): "http://localhost:8080/"}):
            assert runtime_ti.log_url == (
                f"http://localhost:8080/dags/test_dag/runs/test_run/tasks/test_task{mapped_path}"
                f"?region_id={runtime_ti.region_id}&region_index=1&try_number=2"
            )

    def test_task_runner_on_failure_callback_context(self, create_runtime_ti):
        """Test that on_failure_callback context has end_date and duration."""

        def failure_callback(context):
            ti = context["task_instance"]
            assert isinstance(ti.end_date, datetime)
            duration = (ti.end_date - ti.start_date).total_seconds()
            assert duration is not None
            assert duration >= 0

        class FailingOperator(BaseOperator):
            def execute(self, context):
                raise AirflowException("Failing task")

        task = FailingOperator(task_id="failing_task", on_failure_callback=failure_callback)
        runtime_ti = create_runtime_ti(dag_id="dag", task=task)
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, _, error = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log, error)

        assert state == TaskInstanceState.FAILED

    def test_task_runner_on_success_callback_context(self, create_runtime_ti):
        """Test that on_success_callback context has end_date and duration."""
        callback_data = {}  # Store callback data for inspection

        def success_callback(context):
            ti = context["task_instance"]
            callback_data["end_date"] = ti.end_date
            callback_data["duration"] = (ti.end_date - ti.start_date).total_seconds() if ti.end_date else None
            callback_data["start_date"] = ti.start_date

        class SuccessOperator(BaseOperator):
            def execute(self, context):
                return "success"

        task = SuccessOperator(task_id="success_task", on_success_callback=success_callback)
        runtime_ti = create_runtime_ti(dag_id="dag", task=task)
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()

        state, _, error = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log, error)

        assert state == TaskInstanceState.SUCCESS

        # Verify callback was called and data was captured
        assert "end_date" in callback_data, "Success callback should have been called"
        assert isinstance(callback_data["end_date"], datetime), (
            f"end_date should be datetime, got {type(callback_data['end_date'])}"
        )
        assert callback_data["duration"] is not None, (
            f"duration should not be None, got {callback_data['duration']}"
        )
        assert callback_data["duration"] >= 0, f"duration should be >= 0, got {callback_data['duration']}"

    @pytest.mark.parametrize(
        ("callback_kind", "expected_state"),
        [
            pytest.param("on_success_callback", TaskInstanceState.SUCCESS, id="success"),
            pytest.param("on_failure_callback", TaskInstanceState.FAILED, id="failure"),
        ],
    )
    def test_task_callback_context_has_callback_meta(self, create_runtime_ti, callback_kind, expected_state):
        """Task-level callbacks should receive callback.source=TASK in the context."""
        from airflow.sdk.definitions.context import CallbackSource

        captured = {}

        def capture_callback(context):
            captured["callback"] = context.get("callback")

        succeeds = callback_kind == "on_success_callback"

        class CustomOperator(BaseOperator):
            def execute(self, context):
                if succeeds:
                    return "ok"
                raise RuntimeError("boom")

        task = CustomOperator(task_id="cb_task", **{callback_kind: capture_callback})
        runtime_ti = create_runtime_ti(dag_id="dag", task=task)
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, _, error = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log, error)

        assert state == expected_state
        assert captured["callback"].source is CallbackSource.TASK

    def test_task_runner_both_callbacks_have_timing_info(self, create_runtime_ti):
        """Test that both success and failure callbacks receive accurate timing information."""
        import time

        success_data = {}
        failure_data = {}

        def success_callback(context):
            ti = context["task_instance"]
            success_data["end_date"] = ti.end_date
            success_data["start_date"] = ti.start_date
            success_data["duration"] = (ti.end_date - ti.start_date).total_seconds() if ti.end_date else None

        def failure_callback(context):
            ti = context["task_instance"]
            failure_data["end_date"] = ti.end_date
            failure_data["start_date"] = ti.start_date
            failure_data["duration"] = (ti.end_date - ti.start_date).total_seconds() if ti.end_date else None

        # Test success callback
        class SuccessOperator(BaseOperator):
            def execute(self, context):
                time.sleep(0.01)  # Add small delay to ensure measurable duration
                return "success"

        success_task = SuccessOperator(task_id="success_task", on_success_callback=success_callback)
        success_runtime_ti = create_runtime_ti(dag_id="dag", task=success_task)
        success_log = mock.MagicMock()
        success_context = success_runtime_ti.get_template_context()

        success_state, _, success_error = run(success_runtime_ti, success_context, success_log)
        finalize(success_runtime_ti, success_state, success_context, success_log, success_error)

        # Test failure callback
        class FailureOperator(BaseOperator):
            def execute(self, context):
                time.sleep(0.01)  # Add small delay to ensure measurable duration
                raise AirflowException("Test failure")

        failure_task = FailureOperator(task_id="failure_task", on_failure_callback=failure_callback)
        failure_runtime_ti = create_runtime_ti(dag_id="dag", task=failure_task)
        failure_log = mock.MagicMock()
        failure_context = failure_runtime_ti.get_template_context()

        failure_state, _, failure_error = run(failure_runtime_ti, failure_context, failure_log)
        finalize(failure_runtime_ti, failure_state, failure_context, failure_log, failure_error)

        # Assertions for success callback
        assert success_state == TaskInstanceState.SUCCESS
        assert "end_date" in success_data, "Success callback should have been called"
        assert isinstance(success_data["end_date"], datetime)
        assert isinstance(success_data["start_date"], datetime)
        assert success_data["duration"] is not None
        assert success_data["duration"] >= 0.01, (
            f"Success duration should be >= 0.01, got {success_data['duration']}"
        )

        # Assertions for failure callback
        assert failure_state == TaskInstanceState.FAILED
        assert "end_date" in failure_data, "Failure callback should have been called"
        assert isinstance(failure_data["end_date"], datetime)
        assert isinstance(failure_data["start_date"], datetime)
        assert failure_data["duration"] is not None
        assert failure_data["duration"] >= 0.01, (
            f"Failure duration should be >= 0.01, got {failure_data['duration']}"
        )

    @pytest.mark.parametrize(
        (
            "callback_to_test",
            "execute_impl",
            "should_retry",
            "expected_state",
            "expected_results",
            "extra_exceptions",
        ),
        [
            pytest.param(
                "on_success_callback",
                _execute_success,
                False,
                TaskInstanceState.SUCCESS,
                ["on-execute 1", "on-execute 3", "execute success", "on-success 1", "on-success 3"],
                [],
                id="success",
            ),
            pytest.param(
                "on_skipped_callback",
                _execute_skipped,
                False,
                TaskInstanceState.SKIPPED,
                ["on-execute 1", "on-execute 3", "execute skipped", "on-skipped 1", "on-skipped 3"],
                [],
                id="skipped",
            ),
            pytest.param(
                "on_failure_callback",
                _execute_failure,
                False,
                TaskInstanceState.FAILED,
                ["on-execute 1", "on-execute 3", "execute failure", "on-failure 1", "on-failure 3"],
                [(1, mock.call("Task failed with exception"))],
                id="failure",
            ),
            pytest.param(
                "on_retry_callback",
                _execute_failure,
                True,
                TaskInstanceState.UP_FOR_RETRY,
                ["on-execute 1", "on-execute 3", "execute failure", "on-retry 1", "on-retry 3"],
                [(1, mock.call("Task failed with exception"))],
                id="retry",
            ),
        ],
    )
    def test_task_runner_not_fail_on_failed_callback(
        self,
        create_runtime_ti,
        callback_to_test,
        execute_impl,
        should_retry,
        expected_state,
        expected_results,
        extra_exceptions,
    ):
        collected_results = []

        def custom_callback_1(context, *, kind):
            collected_results.append(f"on-{kind} 1")

        def custom_callback_2(context, *, kind):
            raise Exception("sorry!")

        def custom_callback_3(context, *, kind):
            collected_results.append(f"on-{kind} 3")

        class CustomOperator(BaseOperator):
            results = collected_results
            execute = execute_impl

        task = CustomOperator(
            task_id="task",
            on_execute_callback=[
                functools.partial(custom_callback_1, kind="execute"),
                functools.partial(custom_callback_2, kind="execute"),
                functools.partial(custom_callback_3, kind="execute"),
            ],
            on_skipped_callback=[
                functools.partial(custom_callback_1, kind="skipped"),
                functools.partial(custom_callback_2, kind="skipped"),
                functools.partial(custom_callback_3, kind="skipped"),
            ],
            on_success_callback=[
                functools.partial(custom_callback_1, kind="success"),
                functools.partial(custom_callback_2, kind="success"),
                functools.partial(custom_callback_3, kind="success"),
            ],
            on_failure_callback=[
                functools.partial(custom_callback_1, kind="failure"),
                functools.partial(custom_callback_2, kind="failure"),
                functools.partial(custom_callback_3, kind="failure"),
            ],
            on_retry_callback=[
                functools.partial(custom_callback_1, kind="retry"),
                functools.partial(custom_callback_2, kind="retry"),
                functools.partial(custom_callback_3, kind="retry"),
            ],
        )
        runtime_ti = create_runtime_ti(dag_id="dag", task=task, should_retry=should_retry)
        log = mock.MagicMock()
        context = runtime_ti.get_template_context()
        state, _, error = run(runtime_ti, context, log)
        finalize(runtime_ti, state, context, log, error)

        assert state == expected_state, error
        assert collected_results == expected_results

        expected_exception_logs = [
            mock.call("Failed to run task callback", kind="on_execute_callback", index=1, callback=mock.ANY),
            mock.call("Failed to run task callback", kind=callback_to_test, index=1, callback=mock.ANY),
        ]
        for index, calls in extra_exceptions:
            expected_exception_logs.insert(index, calls)
        assert log.exception.mock_calls == expected_exception_logs


class TestTriggerDagRunOperator:
    """Tests to verify various aspects of TriggerDagRunOperator"""

    @time_machine.travel("2025-01-01 00:00:00", tick=False)
    def test_handle_trigger_dag_run(self, create_runtime_ti, mock_supervisor_comms):
        """Test that TriggerDagRunOperator (with default args) sends the correct message to the Supervisor"""
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="test_run_id",
        )
        ti = create_runtime_ti(dag_id="test_handle_trigger_dag_run", run_id="test_run", task=task)

        log = mock.MagicMock()

        state, msg, _ = run(ti, ti.get_template_context(), log)

        assert state == TaskInstanceState.SUCCESS
        assert msg.state == TaskInstanceState.SUCCESS

        expected_calls = [
            mock.call.send(
                msg=TriggerDagRun(
                    dag_id="test_dag",
                    run_id="test_run_id",
                    reset_dag_run=False,
                    logical_date=datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
                ),
            ),
            mock.call.send(
                msg=SetXCom(
                    key="trigger_run_id",
                    value="test_run_id",
                    dag_id="test_handle_trigger_dag_run",
                    task_id="test_task",
                    run_id="test_run",
                    map_index=-1,
                ),
            ),
        ]
        mock_supervisor_comms.assert_has_calls(expected_calls)

    @pytest.mark.parametrize(
        ("skip_when_already_exists", "expected_state"),
        [
            (True, TaskInstanceState.SKIPPED),
            (False, TaskInstanceState.FAILED),
        ],
    )
    @time_machine.travel("2025-01-01 00:00:00", tick=False)
    def test_handle_trigger_dag_run_conflict(
        self, skip_when_already_exists, expected_state, create_runtime_ti, mock_supervisor_comms
    ):
        """Test that TriggerDagRunOperator (when dagrun already exists) sends the correct message to the Supervisor"""
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="test_run_id",
            skip_when_already_exists=skip_when_already_exists,
            durable=False,
        )
        ti = create_runtime_ti(dag_id="test_handle_trigger_dag_run_conflict", run_id="test_run", task=task)

        log = mock.MagicMock()
        mock_supervisor_comms.send.return_value = ErrorResponse(error=ErrorType.DAGRUN_ALREADY_EXISTS)
        state, msg, _ = run(ti, ti.get_template_context(), log)

        assert state == expected_state
        assert msg.state == expected_state
        assert ti.end_date is not None
        assert ti.end_date == msg.end_date

        expected_calls = [
            mock.call.send(
                msg=TriggerDagRun(
                    dag_id="test_dag",
                    logical_date=datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
                    run_id="test_run_id",
                    reset_dag_run=False,
                ),
            ),
        ]
        mock_supervisor_comms.assert_has_calls(expected_calls)

    @time_machine.travel("2025-01-01 00:00:00", tick=False)
    def test_handle_trigger_dag_run_surfaces_original_error(self, create_runtime_ti, mock_supervisor_comms):
        """
        When an ``except`` handler in ``run()`` raises, the original exception must be
        surfaced as the task failure, not an ``UnboundLocalError`` on ``state``.
        """
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

        class _TriggerSendError(Exception):
            pass

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="missing_dag",
            trigger_run_id="test_run_id",
        )
        ti = create_runtime_ti(
            dag_id="test_handle_trigger_dag_run_surfaces_original_error",
            run_id="test_run",
            task=task,
        )

        def _send(msg=None, **kwargs):
            # Fail only the TriggerDagRun comms (the call that would 404 for a
            # missing DAG); let every earlier send behave as the default mock.
            if isinstance(msg, TriggerDagRun):
                raise _TriggerSendError("simulated 404 for missing target DAG")
            return mock.DEFAULT

        mock_supervisor_comms.send.side_effect = _send

        log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)

        state, _, error = run(ti, ti.get_template_context(), log)

        assert state == TaskInstanceState.FAILED
        assert isinstance(error, _TriggerSendError)

    @pytest.mark.parametrize(
        ("should_retry", "expected_state"),
        [
            (True, TaskInstanceState.UP_FOR_RETRY),
            (False, TaskInstanceState.FAILED),
        ],
    )
    @time_machine.travel("2025-01-01 00:00:00", tick=False)
    def test_handle_trigger_dag_run_missing_dag_honours_retries_and_callbacks(
        self, should_retry, expected_state, create_runtime_ti, mock_supervisor_comms
    ):
        """
        A 404 from the API server for a missing target Dag must be handled like any other
        task failure: the retry decision is made and ``finalize()`` fires the callbacks.

        Regression test for https://github.com/apache/airflow/issues/70683 -- the
        ``AirflowRuntimeError`` was raised from inside ``run()``'s
        ``except DagRunTriggerException`` handler, so it escaped ``run()`` without
        evaluating retries or running ``on_failure_callback`` / ``on_retry_callback``.
        """
        callbacks_run = []

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="this_dag_does_not_exist",
            trigger_run_id="test_run_id",
            on_failure_callback=lambda context: callbacks_run.append("failure"),
            on_retry_callback=lambda context: callbacks_run.append("retry"),
        )
        ti = create_runtime_ti(
            dag_id="test_handle_trigger_dag_run_missing_dag",
            run_id="test_run",
            task=task,
            should_retry=should_retry,
        )

        not_found = AirflowRuntimeError(
            error=ErrorResponse(
                error=ErrorType.API_SERVER_ERROR,
                detail={
                    "status_code": 404,
                    "message": "Client error message: Dag with dag_id: 'this_dag_does_not_exist' not found",
                },
            )
        )

        def _send(msg=None, **kwargs):
            if isinstance(msg, TriggerDagRun):
                raise not_found
            return mock.DEFAULT

        mock_supervisor_comms.send.side_effect = _send

        log = mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        context = ti.get_template_context()

        state, msg, error = run(ti, context, log)

        assert state == expected_state
        assert error is not_found
        # The terminal message is what the server acts on, so assert the shape too:
        # RetryTask drives UP_FOR_RETRY, TaskState(FAILED) ends the try.
        if should_retry:
            assert isinstance(msg, RetryTask)
        else:
            assert isinstance(msg, TaskState)
            assert msg.state == TaskInstanceState.FAILED

        context["exception"] = error
        finalize(ti, state, context, log, error)

        assert callbacks_run == ["retry" if should_retry else "failure"]

    @pytest.mark.parametrize(
        ("allowed_states", "failed_states", "target_dr_state", "expected_task_state"),
        [
            (None, None, DagRunState.FAILED, TaskInstanceState.FAILED),
            (None, None, DagRunState.SUCCESS, TaskInstanceState.SUCCESS),
            ([DagRunState.FAILED], [], DagRunState.FAILED, DagRunState.SUCCESS),
            ([DagRunState.FAILED], None, DagRunState.FAILED, DagRunState.FAILED),
            ([DagRunState.SUCCESS], None, DagRunState.FAILED, DagRunState.FAILED),
        ],
    )
    @time_machine.travel("2025-01-01 00:00:00", tick=False)
    def test_handle_trigger_dag_run_wait_for_completion(
        self,
        allowed_states,
        failed_states,
        target_dr_state,
        expected_task_state,
        create_runtime_ti,
        mock_supervisor_comms,
    ):
        """
        Test that TriggerDagRunOperator (with wait_for_completion) sends the correct message to the Supervisor

        It also polls the Supervisor for the DagRun state until it completes execution.
        """
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="test_run_id",
            poke_interval=5,
            wait_for_completion=True,
            allowed_states=allowed_states,
            failed_states=failed_states,
            durable=False,
        )
        ti = create_runtime_ti(
            dag_id="test_handle_trigger_dag_run_wait_for_completion", run_id="test_run", task=task
        )

        log = mock.MagicMock()
        mock_supervisor_comms.send.side_effect = [
            # Set RTIF
            None,
            # Account for the extra link XCom message sent by TriggerDagRunLink
            None,
            # Successful Dag Run trigger
            OKResponse(ok=True),
            # Set XCOM,
            None,
            # Dag Run is still running
            DagRunStateResult(state=DagRunState.RUNNING),
            # Dag Run completes execution on the next poll
            DagRunStateResult(state=target_dr_state),
            # Succeed/Fail task
            None,
        ]
        with mock.patch("time.sleep", return_value=None):
            state, msg, _ = run(ti, ti.get_template_context(), log)

        assert state == expected_task_state
        assert msg.state == expected_task_state

        expected_calls = [
            mock.call.send(
                msg=SetXCom(
                    key="_link_TriggerDagRunLink",
                    value="/dags/test_dag/runs/test_run_id",
                    dag_id="test_handle_trigger_dag_run_wait_for_completion",
                    task_id="test_task",
                    run_id="test_run",
                    map_index=-1,
                ),
            ),
            mock.call.send(
                msg=TriggerDagRun(
                    dag_id="test_dag",
                    run_id="test_run_id",
                    logical_date=datetime(2025, 1, 1, 0, 0, 0, tzinfo=timezone.utc),
                ),
            ),
            mock.call.send(
                msg=SetXCom(
                    key="trigger_run_id",
                    value="test_run_id",
                    dag_id="test_handle_trigger_dag_run_wait_for_completion",
                    task_id="test_task",
                    run_id="test_run",
                    map_index=-1,
                ),
            ),
            mock.call.send(
                msg=GetDagRunState(
                    dag_id="test_dag",
                    run_id="test_run_id",
                ),
            ),
            mock.call.send(
                msg=GetDagRunState(
                    dag_id="test_dag",
                    run_id="test_run_id",
                ),
            ),
        ]
        mock_supervisor_comms.assert_has_calls(expected_calls)

    def test_handle_trigger_dag_run_wait_for_completion_failed_state_retries(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """When triggered DAG reaches a failed state, task should honor retry eligibility."""
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="test_run_id",
            poke_interval=5,
            wait_for_completion=True,
            allowed_states=[DagRunState.SUCCESS],
            failed_states=[DagRunState.FAILED],
            deferrable=False,
        )
        ti = create_runtime_ti(
            dag_id="test_handle_trigger_dag_run_wait_for_completion_failed_state_retries",
            run_id="test_run",
            task=task,
            should_retry=True,
        )

        def _send_side_effect(*args, **kwargs):
            msg = kwargs.get("msg")
            if msg is None and args:
                msg = args[0]
            if isinstance(msg, TriggerDagRun):
                return OKResponse(ok=True)
            if isinstance(msg, GetDagRunState):
                return DagRunStateResult(state=DagRunState.FAILED)
            return None

        mock_supervisor_comms.send.side_effect = _send_side_effect

        log = mock.MagicMock()
        with mock.patch("time.sleep", return_value=None):
            state, _, _ = run(ti, ti.get_template_context(), log)

        assert state == TaskInstanceState.UP_FOR_RETRY

    def test_handle_trigger_dag_run_wait_for_completion_failed_state_retry_policy_fail(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """A retry_policy returning FAIL fails the task even when retries are still available.

        This mirrors the deferrable path, where DagStateTrigger -> execute_complete raises
        AirflowException and the configured retry_policy is consulted via run()'s handler.
        """
        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="test_run_id",
            poke_interval=5,
            wait_for_completion=True,
            allowed_states=[DagRunState.SUCCESS],
            failed_states=[DagRunState.FAILED],
            deferrable=False,
            durable=False,
            retry_policy=ExceptionRetryPolicy(
                rules=[
                    RetryRule(exception=AirflowException, action=RetryAction.FAIL, reason="not retryable")
                ],
            ),
        )
        ti = create_runtime_ti(
            dag_id="test_handle_trigger_dag_run_wait_for_completion_failed_state_retry_policy_fail",
            run_id="test_run",
            task=task,
            should_retry=True,
        )

        def _send_side_effect(*args, **kwargs):
            msg = kwargs.get("msg")
            if msg is None and args:
                msg = args[0]
            if isinstance(msg, TriggerDagRun):
                return OKResponse(ok=True)
            if isinstance(msg, GetDagRunState):
                return DagRunStateResult(state=DagRunState.FAILED)
            return None

        mock_supervisor_comms.send.side_effect = _send_side_effect

        log = mock.MagicMock()
        with mock.patch("time.sleep", return_value=None):
            state, _, _ = run(ti, ti.get_template_context(), log)

        assert state == TaskInstanceState.FAILED

    def test_handle_trigger_dag_run_wait_for_completion_failed_state_retry_policy_delay(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """A retry_policy returning RETRY forwards its custom delay and reason on the RetryTask."""
        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="test_run_id",
            poke_interval=5,
            wait_for_completion=True,
            allowed_states=[DagRunState.SUCCESS],
            failed_states=[DagRunState.FAILED],
            deferrable=False,
            durable=False,
            retry_policy=ExceptionRetryPolicy(
                rules=[
                    RetryRule(
                        exception=AirflowException,
                        action=RetryAction.RETRY,
                        retry_delay=timedelta(minutes=7),
                        reason="backing off",
                    ),
                ],
            ),
        )
        ti = create_runtime_ti(
            dag_id="test_handle_trigger_dag_run_wait_for_completion_failed_state_retry_policy_delay",
            run_id="test_run",
            task=task,
            should_retry=True,
        )

        def _send_side_effect(*args, **kwargs):
            msg = kwargs.get("msg")
            if msg is None and args:
                msg = args[0]
            if isinstance(msg, TriggerDagRun):
                return OKResponse(ok=True)
            if isinstance(msg, GetDagRunState):
                return DagRunStateResult(state=DagRunState.FAILED)
            return None

        mock_supervisor_comms.send.side_effect = _send_side_effect

        log = mock.MagicMock()
        with mock.patch("time.sleep", return_value=None):
            state, msg, _ = run(ti, ti.get_template_context(), log)

        assert state == TaskInstanceState.UP_FOR_RETRY
        assert msg.retry_delay_seconds == timedelta(minutes=7).total_seconds()
        assert msg.retry_reason == "backing off"

    @pytest.mark.parametrize(
        ("allowed_states", "failed_states", "intermediate_state"),
        [
            ([DagRunState.SUCCESS], None, TaskInstanceState.SUCCESS),
        ],
    )
    def test_handle_trigger_dag_run_deferred(
        self,
        allowed_states,
        failed_states,
        intermediate_state,
        create_runtime_ti,
        mock_supervisor_comms,
    ):
        """
        Test that TriggerDagRunOperator does not defer when wait_for_completion=False
        """
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="test_run_id",
            poke_interval=5,
            wait_for_completion=False,
            allowed_states=allowed_states,
            failed_states=failed_states,
            deferrable=True,
        )
        ti = create_runtime_ti(dag_id="test_handle_trigger_dag_run_deferred", run_id="test_run", task=task)

        log = mock.MagicMock()
        with mock.patch("time.sleep", return_value=None):
            state, msg, _ = run(ti, ti.get_template_context(), log)

        assert state == intermediate_state

    @time_machine.travel("2025-01-01 00:00:00", tick=False)
    def test_handle_trigger_dag_run_deferred_with_reset_uses_run_id_only(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """
        Test that TriggerDagRunOperator with deferrable=True and reset_dag_run=True
        creates a DagStateTrigger with execution_dates=None.

        This prevents the bug where reset_dag_run preserves the original logical_date
        in the database but the trigger queries with a newly calculated logical_date,
        causing a mismatch that makes the trigger never find the dag run.
        """
        from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator

        task = TriggerDagRunOperator(
            task_id="test_task",
            trigger_dag_id="test_dag",
            trigger_run_id="fixed_run_id",
            wait_for_completion=True,
            deferrable=True,
            reset_dag_run=True,
            poke_interval=5,
        )
        ti = create_runtime_ti(
            dag_id="test_handle_trigger_dag_run_deferred_reset", run_id="test_run", task=task
        )

        log = mock.MagicMock()
        state, msg, _ = run(ti, ti.get_template_context(), log)

        # Task should be deferred
        assert state == TaskInstanceState.DEFERRED
        assert isinstance(msg, DeferTask)

        # Verify the DeferTask message structure
        assert msg.classpath == "airflow.providers.standard.triggers.external_task.DagStateTrigger"
        assert msg.next_method == "execute_complete"

        # Critical assertion: execution_dates should be None to avoid logical_date mismatch
        # when reset_dag_run=True. The run_id alone is sufficient and unique.
        trigger_kwargs = msg.trigger_kwargs
        assert trigger_kwargs["execution_dates"] is None, (
            "execution_dates should be None when using run_ids. "
            "When reset_dag_run=True, the logical_date in the database may differ from "
            "the newly calculated logical_date, causing the trigger to never find the run."
        )
        assert trigger_kwargs["run_ids"] == ["fixed_run_id"]
        assert trigger_kwargs["dag_id"] == "test_dag"
        assert trigger_kwargs["poll_interval"] == 5

        # Also verify it was sent to supervisor
        mock_supervisor_comms.send.assert_any_call(msg)


TERMINAL_STATE_CASES = [
    pytest.param(lambda: "success", "success", id="success"),
    pytest.param(lambda: (_ for _ in ()).throw(AirflowSkipException()), "skipped", id="skipped"),
    pytest.param(lambda: (_ for _ in ()).throw(AirflowFailException("fail")), "failed", id="failed"),
    pytest.param(lambda: 1 / 0, "failed", id="zero_division"),
]


class TestTaskInstanceMetrics:
    def test_ti_start_metric_emitted(self, create_runtime_ti, mock_supervisor_comms):
        """Test that ti.start metric is emitted at the beginning of task."""
        task = PythonOperator(task_id="test", python_callable=lambda: "success")
        ti = create_runtime_ti(task=task)

        with mock.patch("airflow.sdk._shared.observability.metrics.stats._get_backend") as mock_get_backend:
            backend = mock.MagicMock(spec=StatsLogger)
            mock_get_backend.return_value = backend
            run(ti, context=ti.get_template_context(), log=mock.MagicMock())

            # verify ti.start was called in legacy format
            backend.incr.assert_any_call(f"ti.start.{ti.dag_id}.{ti.task_id}", tags={"run_type": "manual"})
            # verify ti.start was called in tagged format
            backend.incr.assert_any_call(
                "ti.start",
                tags={"dag_id": ti.dag_id, "task_id": ti.task_id, "run_type": "manual"},
            )

    @pytest.mark.parametrize(("task_callable", "expected_state"), TERMINAL_STATE_CASES)
    def test_ti_finish_metric_emitted_for_terminal_states(
        self, task_callable, expected_state, create_runtime_ti, mock_supervisor_comms
    ):
        """Test that ti.finish metric is emitted for all terminal states."""
        task = PythonOperator(task_id="test", python_callable=task_callable)
        ti = create_runtime_ti(task=task)

        with mock.patch("airflow.sdk._shared.observability.metrics.stats._get_backend") as mock_get_backend:
            backend = mock.MagicMock(spec=StatsLogger)
            mock_get_backend.return_value = backend
            run(ti, context=ti.get_template_context(), log=mock.MagicMock())

            # verify ti.finish was called in legacy format
            backend.incr.assert_any_call(
                f"ti.finish.{ti.dag_id}.{ti.task_id}.{expected_state}", tags={"run_type": "manual"}
            )
            # verify ti.finish was called in tagged format
            backend.incr.assert_any_call(
                "ti.finish",
                tags={
                    "dag_id": ti.dag_id,
                    "task_id": ti.task_id,
                    "run_type": "manual",
                    "state": expected_state,
                },
            )

    @pytest.mark.parametrize(("task_callable", "expected_state"), TERMINAL_STATE_CASES)
    def test_task_duration_metric_emitted_for_terminal_states(
        self, task_callable, expected_state, create_runtime_ti, mock_supervisor_comms, time_machine
    ):
        """task.duration is emitted for every terminal state — success, skipped, failed."""
        task = PythonOperator(task_id="test", python_callable=task_callable)
        ti = create_runtime_ti(task=task)
        time_machine.move_to(ti.start_date + timedelta(seconds=5), tick=False)

        context = ti.get_template_context()
        with mock.patch("airflow.sdk._shared.observability.metrics.stats._get_backend") as mock_get_backend:
            backend = mock.MagicMock(spec=StatsLogger)
            mock_get_backend.return_value = backend
            state, _, error = run(ti, context=context, log=mock.MagicMock())
            assert state == expected_state
            finalize(ti, state=state, context=context, log=mock.MagicMock(), error=error)

            # verify task.duration was emitted in tagged format
            task_duration_calls = [
                c for c in backend.timing.call_args_list if c.args and c.args[0] == "task.duration"
            ]
            assert len(task_duration_calls) == 1, (
                f"Expected exactly 1 task.duration emit for state={expected_state}, "
                f"got {len(task_duration_calls)}"
            )
            assert task_duration_calls[0].args[1] == 5000.0
            assert task_duration_calls[0].kwargs.get("tags") == {
                "dag_id": ti.dag_id,
                "task_id": ti.task_id,
                "run_type": "manual",
            }
            # verify task.duration was also emitted in legacy dotted format via the
            # registry's legacy_name derivation in metrics_template.yaml. dag_id and
            # task_id are consumed by the legacy name, leaving run_type as a tag.
            backend.timing.assert_any_call(
                f"dag.{ti.dag_id}.{ti.task_id}.duration", 5000.0, tags={"run_type": "manual"}
            )

    def test_operator_successes_metrics_emitted(self, create_runtime_ti, mock_supervisor_comms):
        """Test that operator_successes and ti_successes metrics are emitted on task success."""
        task = PythonOperator(task_id="test", python_callable=lambda: "success")
        ti = create_runtime_ti(task=task)

        with mock.patch("airflow.sdk._shared.observability.metrics.stats._get_backend") as mock_get_backend:
            backend = mock.MagicMock(spec=StatsLogger)
            mock_get_backend.return_value = backend
            run(ti, context=ti.get_template_context(), log=mock.MagicMock())

            stats_tags = {"dag_id": ti.dag_id, "task_id": ti.task_id, "run_type": "manual"}

            # verify operator_successes in legacy format
            backend.incr.assert_any_call("operator_successes_PythonOperator", tags=stats_tags)
            # verify operator_successes in tagged format
            backend.incr.assert_any_call(
                "operator_successes",
                tags={**stats_tags, "operator_name": "PythonOperator"},
            )
            backend.incr.assert_any_call("ti_successes", tags=stats_tags)

    def test_operator_failures_metrics_emitted(self, create_runtime_ti, mock_supervisor_comms):
        """Test that operator_failures and ti_failures metrics are emitted on task failure."""
        task = PythonOperator(task_id="test", python_callable=lambda: 1 / 0)
        ti = create_runtime_ti(task=task)

        with mock.patch("airflow.sdk._shared.observability.metrics.stats._get_backend") as mock_get_backend:
            backend = mock.MagicMock(spec=StatsLogger)
            mock_get_backend.return_value = backend
            run(ti, context=ti.get_template_context(), log=mock.MagicMock())

            stats_tags = {"dag_id": ti.dag_id, "task_id": ti.task_id, "run_type": "manual"}

            # verify operator_failures in legacy format
            backend.incr.assert_any_call("operator_failures_PythonOperator", tags=stats_tags)
            # verify operator_failures in tagged format
            backend.incr.assert_any_call(
                "operator_failures",
                tags={**stats_tags, "operator_name": "PythonOperator"},
            )
            backend.incr.assert_any_call("ti_failures", tags=stats_tags)

    @pytest.mark.parametrize(
        ("team_name", "expected_tags_extra"),
        [
            pytest.param("my_team", {"team_name": "my_team"}, id="with_team"),
            pytest.param(None, {}, id="without_team"),
        ],
    )
    def test_ti_start_metric_respects_team_name(
        self, team_name, expected_tags_extra, create_runtime_ti, mock_supervisor_comms
    ):
        task = PythonOperator(task_id="test", python_callable=lambda: "success")
        ti = create_runtime_ti(task=task)
        if team_name:
            ti._ti_context_from_server.dag_run.team_name = team_name

        with mock.patch("airflow.sdk._shared.observability.metrics.stats._get_backend") as mock_get_backend:
            backend = mock.MagicMock(spec=StatsLogger)
            mock_get_backend.return_value = backend
            run(ti, context=ti.get_template_context(), log=mock.MagicMock())

            expected = {
                "dag_id": ti.dag_id,
                "task_id": ti.task_id,
                "run_type": "manual",
                **expected_tags_extra,
            }
            backend.incr.assert_any_call("ti.start", tags=expected)

    @pytest.mark.parametrize(
        ("task_callable", "operator_metric", "ti_metric"),
        [
            pytest.param(lambda: "success", "operator_successes", "ti_successes", id="success"),
            pytest.param(lambda: 1 / 0, "operator_failures", "ti_failures", id="failure"),
        ],
    )
    def test_operator_metrics_respect_team_name(
        self, task_callable, operator_metric, ti_metric, create_runtime_ti, mock_supervisor_comms
    ):
        task = PythonOperator(task_id="test", python_callable=task_callable)
        ti = create_runtime_ti(task=task)
        ti._ti_context_from_server.dag_run.team_name = "team_a"

        with mock.patch("airflow.sdk._shared.observability.metrics.stats._get_backend") as mock_get_backend:
            backend = mock.MagicMock(spec=StatsLogger)
            mock_get_backend.return_value = backend
            run(ti, context=ti.get_template_context(), log=mock.MagicMock())

            stats_tags = {
                "dag_id": ti.dag_id,
                "task_id": ti.task_id,
                "run_type": "manual",
                "team_name": "team_a",
            }
            backend.incr.assert_any_call(
                operator_metric,
                tags={**stats_tags, "operator_name": "PythonOperator"},
            )
            backend.incr.assert_any_call(ti_metric, tags=stats_tags)


class TestRunExecuteCallable:
    """Tests for ``_run_execute_callable``.

    It runs the task's execute callable inside an isolated contextvars copy (with
    the ExecutorSafeguard tracker set), applies the execution timeout when one is
    configured, and wraps the call in a ``task.execute`` detail span.
    """

    @pytest.fixture(autouse=True)
    def _sampled_carrier_provider(self):
        """Make new_dagrun_trace_carrier produce a SAMPLED carrier (see TestDetailSpan)."""
        provider = TracerProvider()
        with mock.patch(
            "airflow._shared.observability.traces.trace.get_tracer_provider",
            return_value=provider,
        ):
            yield

    @staticmethod
    def _make_task(execution_timeout=None):
        task = mock.MagicMock(spec=BaseOperator)
        task.execution_timeout = execution_timeout
        return task

    def test_runs_in_isolated_context_with_safeguard_tracker_set(self, mock_supervisor_comms):
        """The callable runs in an internal context copy that has the safeguard tracker set and does not leak."""
        var = contextvars.ContextVar("marker")
        var.set("outer")
        task = self._make_task()
        seen = {}

        def execute(context):
            var.set("inner")
            seen["tracker"] = ExecutorSafeguard.tracker.get(None)
            return context["value"] * 2

        result = _run_execute_callable(context={"value": 21}, execute=execute, task=task)

        assert result == 42
        # The safeguard tracker is set to the task inside the copy used to run execute.
        assert seen["tracker"] is task
        # The mutation happened inside the copy, so it does not leak to the caller's context.
        assert var.get() == "outer"
        # The .set was confined to the copy, so the tracker never leaked to the caller's context.
        assert ExecutorSafeguard.tracker.get(None) is not task
        task.on_kill.assert_not_called()
        mock_supervisor_comms.send.assert_not_called()

    def test_applies_execution_timeout(self, mock_supervisor_comms):
        """When a timeout is set and the callable overruns, AirflowTaskTimeout is raised and on_kill is called."""
        task = self._make_task(execution_timeout=timedelta(milliseconds=10))

        def execute(context):
            time.sleep(0.2)

        with pytest.raises(AirflowTaskTimeout):
            _run_execute_callable(context={}, execute=execute, task=task)

        task.on_kill.assert_called_once()
        mock_supervisor_comms.send.assert_called_once_with(SetExecutionTimeout(timeout_seconds=0.01))

    def test_fast_fails_when_timeout_already_elapsed(self, mock_supervisor_comms):
        """A non-positive timeout fast-fails before running the callable and still calls on_kill."""
        task = self._make_task(execution_timeout=timedelta(seconds=-1))
        execute = mock.MagicMock()

        with pytest.raises(AirflowTaskTimeout):
            _run_execute_callable(context={}, execute=execute, task=task)

        execute.assert_not_called()
        task.on_kill.assert_called_once()
        mock_supervisor_comms.send.assert_not_called()

    def test_emits_task_execute_span_at_detail_level_2(self):
        """At detail level 2, running the callable produces a recorded ``task.execute`` span."""
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        t = provider.get_tracer("test")
        carrier = new_dagrun_trace_carrier(task_span_detail_level=2)
        parent_ctx = TraceContextTextMapPropagator().extract(carrier)

        task = self._make_task()

        with mock.patch("airflow.sdk.execution_time.tracing.tracer", t):
            with t.start_as_current_span("parent", context=parent_ctx):
                result = _run_execute_callable(context={}, execute=lambda context: "ok", task=task)

        assert result == "ok"
        names = [s.name for s in exporter.get_finished_spans()]
        assert "task.execute" in names

    def test_operator_child_spans_nest_under_task_execute(self):
        """Spans the operator emits during execute nest under ``task.execute``, not its caller.

        The contextvars snapshot is taken inside ``_run_execute_callable`` after the
        ``task.execute`` span is current, so a span started during execute parents to
        ``task.execute`` rather than to the surrounding span.
        """
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        t = provider.get_tracer("test")
        carrier = new_dagrun_trace_carrier(task_span_detail_level=2)
        parent_ctx = TraceContextTextMapPropagator().extract(carrier)

        task = self._make_task()

        def execute(context):
            with t.start_as_current_span("operator_child"):
                return "ok"

        with mock.patch("airflow.sdk.execution_time.tracing.tracer", t):
            with t.start_as_current_span("parent", context=parent_ctx):
                result = _run_execute_callable(context={}, execute=execute, task=task)

        assert result == "ok"
        spans = {s.name: s for s in exporter.get_finished_spans()}
        assert spans["operator_child"].parent.span_id == spans["task.execute"].context.span_id

    def test_no_task_execute_span_at_detail_level_1(self):
        """At detail level 1, no ``task.execute`` span is recorded but the callable still runs."""
        exporter = InMemorySpanExporter()
        provider = TracerProvider()
        provider.add_span_processor(SimpleSpanProcessor(exporter))
        t = provider.get_tracer("test")
        carrier = new_dagrun_trace_carrier(task_span_detail_level=1)
        parent_ctx = TraceContextTextMapPropagator().extract(carrier)

        task = self._make_task()

        with mock.patch("airflow.sdk.execution_time.tracing.tracer", t):
            with t.start_as_current_span("parent", context=parent_ctx):
                result = _run_execute_callable(context={}, execute=lambda context: "ok", task=task)

        assert result == "ok"
        names = [s.name for s in exporter.get_finished_spans()]
        assert "task.execute" not in names


def test_dag_add_result(create_runtime_ti, mock_supervisor_comms):
    with DAG(dag_id="test_dag_add_result") as dag:
        task = PythonOperator(task_id="t", python_callable=lambda: 123)
        dag.add_result(task.output)

    ti = create_runtime_ti(task=task)
    run(ti, context=ti.get_template_context(), log=mock.MagicMock())

    mock_supervisor_comms.send.assert_any_call(
        SetXCom(
            key="return_value",
            value=123,
            dag_id="test_dag_add_result",
            run_id="test_run",
            task_id="t",
            map_index=-1,
            dag_result=True,
        )
    )


class TestTaskInstanceStateOperations:
    """Tests to verify that tasks can perform state operations (task / asset) via the supervisor."""

    def test_task_can_set_and_get_state(self, create_runtime_ti, mock_supervisor_comms, time_machine):
        class MyOperator(BaseOperator):
            def execute(self, context):
                ts = context["task_state_store"]
                ts.set("job_id", "spark_app_001")
                return ts.get("job_id")

        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)
        frozen_dt = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
        time_machine.move_to(frozen_dt, tick=False)

        with conf_vars({("state_store", "default_retention_days"): "30"}):
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SetTaskStateStore(
                ti_id=runtime_ti.id,
                key="job_id",
                value="spark_app_001",
                expires_at=frozen_dt + timedelta(days=30),
            )
        )
        mock_supervisor_comms.send.assert_any_call(GetTaskStateStore(ti_id=runtime_ti.id, key="job_id"))

    def test_task_state_get_returns_default_when_key_missing(self, create_runtime_ti, mock_supervisor_comms):
        captured = {}

        class MyOperator(BaseOperator):
            def execute(self, context):
                captured["result"] = context["task_state_store"].get(
                    "watermark", default="2026-01-01T00:00:00+00:00"
                )

        mock_supervisor_comms.send.return_value = ErrorResponse(
            error=ErrorType.TASK_STORE_NOT_FOUND, detail={"key": "watermark"}
        )
        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        assert captured["result"] == "2026-01-01T00:00:00+00:00"

    def test_task_state_set_sends_typed_values(self, create_runtime_ti, mock_supervisor_comms, time_machine):
        """set() accepts any JsonValue — dict, int, list — not just strings."""

        class MyOperator(BaseOperator):
            def execute(self, context):
                ts = context["task_state_store"]
                ts.set("retry_count", 3)
                ts.set("poll_result", {"status": "succeeded", "rows": 1234})
                ts.set("checkpoints", [1, 2, 3])

        frozen_dt = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
        time_machine.move_to(frozen_dt, tick=False)
        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)

        with conf_vars({("state_store", "default_retention_days"): "30"}):
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        expires_at = frozen_dt + timedelta(days=30)
        mock_supervisor_comms.send.assert_any_call(
            SetTaskStateStore(ti_id=runtime_ti.id, key="retry_count", value=3, expires_at=expires_at)
        )
        mock_supervisor_comms.send.assert_any_call(
            SetTaskStateStore(
                ti_id=runtime_ti.id,
                key="poll_result",
                value={"status": "succeeded", "rows": 1234},
                expires_at=expires_at,
            )
        )
        mock_supervisor_comms.send.assert_any_call(
            SetTaskStateStore(ti_id=runtime_ti.id, key="checkpoints", value=[1, 2, 3], expires_at=expires_at)
        )

    def test_task_can_set_state_with_retention(self, create_runtime_ti, mock_supervisor_comms, time_machine):
        class MyOperator(BaseOperator):
            def execute(self, context):
                context["task_state_store"].set("job_id", "spark_app_001", retention=timedelta(days=7))

        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)
        frozen_dt = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
        time_machine.move_to(frozen_dt, tick=False)

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SetTaskStateStore(
                ti_id=runtime_ti.id,
                key="job_id",
                value="spark_app_001",
                expires_at=frozen_dt + timedelta(days=7),
            )
        )

    def test_task_can_delete_state(self, create_runtime_ti, mock_supervisor_comms):
        class MyOperator(BaseOperator):
            def execute(self, context):
                context["task_state_store"].delete("job_id")

        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(DeleteTaskStateStore(ti_id=runtime_ti.id, key="job_id"))

    def test_task_can_clear_state(self, create_runtime_ti, mock_supervisor_comms):
        class MyOperator(BaseOperator):
            def execute(self, context):
                context["task_state_store"].clear()

        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())
        mock_supervisor_comms.send.assert_any_call(ClearTaskStateStore(ti_id=runtime_ti.id))

    @staticmethod
    def _watcher_side_effect(msg=None, *args, **kwargs):
        actual = msg or (args[0] if args else None)
        if isinstance(actual, ValidateInletsAndOutlets):
            return InactiveAssetsResult(inactive_assets=[])
        if isinstance(actual, GetAssetByUri):
            # GetAssetByUri has no .name field. Mirroring AssetModel behaviour:
            # when only uri is provided, name defaults to uri.
            return AssetResult(name=actual.uri, uri=actual.uri, group="asset")
        return OKResponse(ok=True)

    def test_asset_state_store_get_and_set(self, create_runtime_ti, mock_supervisor_comms):
        watched = Asset(name="my_asset", uri="s3://bucket/data")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                context["asset_state_store"].set("watermark", "2026-04-30")
                context["asset_state_store"].get("watermark")

        task = WatcherOperator(task_id="t", inlets=[watched])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SetAssetStateStoreByName(name="my_asset", key="watermark", value="2026-04-30")
        )
        mock_supervisor_comms.send.assert_any_call(GetAssetStateStoreByName(name="my_asset", key="watermark"))

    def test_asset_state_store_get_returns_default_when_key_missing(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        watched = Asset(name="my_asset", uri="s3://bucket/data")
        captured = {}

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                captured["result"] = context["asset_state_store"].get(
                    "watermark", default="2026-01-01T00:00:00+00:00"
                )

        task = WatcherOperator(task_id="t", inlets=[watched])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = lambda msg: (
            ErrorResponse(error=ErrorType.ASSET_STORE_NOT_FOUND, detail={"key": "watermark"})
            if isinstance(msg, GetAssetStateStoreByName)
            else TestTaskInstanceStateOperations._watcher_side_effect(msg)
        )
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        assert captured["result"] == "2026-01-01T00:00:00+00:00"

    def test_asset_state_store_delete(self, create_runtime_ti, mock_supervisor_comms):
        watched = Asset(name="my_asset", uri="s3://bucket/data")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                context["asset_state_store"].delete("watermark")

        task = WatcherOperator(task_id="t", inlets=[watched])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            DeleteAssetStateStoreByName(name="my_asset", key="watermark")
        )

    def test_asset_state_store_clear(self, create_runtime_ti, mock_supervisor_comms):
        watched = Asset(name="my_asset", uri="s3://bucket/data")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                context["asset_state_store"].clear()

        task = WatcherOperator(task_id="t", inlets=[watched])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(ClearAssetStateStoreByName(name="my_asset"))

    def test_asset_state_store_uri_ref_inlet(self, create_runtime_ti, mock_supervisor_comms):
        watched = AssetUriRef(uri="s3://bucket/data")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                context["asset_state_store"].set("watermark", "2026-04-30")
                context["asset_state_store"].get("watermark")

        task = WatcherOperator(task_id="t", inlets=[watched])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SetAssetStateStoreByUri(uri="s3://bucket/data", key="watermark", value="2026-04-30")
        )
        mock_supervisor_comms.send.assert_any_call(
            GetAssetStateStoreByUri(uri="s3://bucket/data", key="watermark")
        )

    def test_asset_state_store_alias_as_inlet(self, create_runtime_ti, mock_supervisor_comms):
        alias = AssetAlias(name="my_alias")
        resolved = Asset(name="resolved_asset", uri="s3://bucket/resolved")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                context["asset_state_store"][resolved].set("watermark", "2026-05-01")

        def side_effect(msg):
            if isinstance(msg, GetAssetsByAlias):
                return AssetsByAliasResult(
                    assets=[AssetResult(name=resolved.name, uri=resolved.uri, group="asset")]
                )
            return TestTaskInstanceStateOperations._watcher_side_effect(msg)

        task = WatcherOperator(task_id="t", inlets=[alias])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SetAssetStateStoreByName(name="resolved_asset", key="watermark", value="2026-05-01")
        )

    def test_asset_state_store_alias_inlet_no_resolved_assets(self, create_runtime_ti, mock_supervisor_comms):
        alias = AssetAlias(name="empty_alias")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                # asset_state is in context but it is empty because alias resolved to nothing
                assert "asset_state_store" in context

        def side_effect(msg):
            if isinstance(msg, GetAssetsByAlias):
                return AssetsByAliasResult(assets=[])
            return TestTaskInstanceStateOperations._watcher_side_effect(msg)

        task = WatcherOperator(task_id="t", inlets=[alias])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

    def test_asset_state_store_keyed_access_single_inlet(self, create_runtime_ti, mock_supervisor_comms):
        watched = Asset(name="my_asset", uri="s3://bucket/data")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                # accessing via asset name key
                context["asset_state_store"][watched].set("watermark", "2026-05-01")

        task = WatcherOperator(task_id="t", inlets=[watched])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SetAssetStateStoreByName(name="my_asset", key="watermark", value="2026-05-01")
        )

    def test_asset_state_store_multi_inlet(self, create_runtime_ti, mock_supervisor_comms):
        asset_a = Asset(name="asset_a", uri="s3://bucket/a")
        asset_b = Asset(name="asset_b", uri="s3://bucket/b")

        class MultiInletOperator(BaseOperator):
            def execute(self, context):
                context["asset_state_store"][asset_a].set("watermark_a", "2026-05-01")
                context["asset_state_store"][asset_b].set("watermark_b", "2026-05-02")

        task = MultiInletOperator(task_id="t", inlets=[asset_a, asset_b])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_supervisor_comms.send.assert_any_call(
            SetAssetStateStoreByName(name="asset_a", key="watermark_a", value="2026-05-01")
        )
        mock_supervisor_comms.send.assert_any_call(
            SetAssetStateStoreByName(name="asset_b", key="watermark_b", value="2026-05-02")
        )

    def test_asset_state_store_set_sends_reference_via_custom_backend(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """When a worker backend is configured, asset state set() sends a reference, not the actual value."""
        watched = Asset(name="my_asset", uri="s3://bucket/data")

        class WatcherOperator(BaseOperator):
            def execute(self, context):
                context["asset_state_store"].set("watermark", "2026-05-01")

        task = WatcherOperator(task_id="t", inlets=[watched])
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        mock_backend = mock.MagicMock()
        mock_backend.serialize_asset_state_store_to_ref.return_value = "mem://my_asset/watermark"

        with mock.patch(
            "airflow.sdk.execution_time.context._get_worker_state_store_backend", return_value=mock_backend
        ):
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_backend.serialize_asset_state_store_to_ref.assert_called_once_with(
            value="2026-05-01", key="watermark", scope=AssetScope(name="my_asset", uri=None)
        )
        mock_supervisor_comms.send.assert_any_call(
            SetAssetStateStoreByName(
                name="my_asset",
                key="watermark",
                value=_wrap_external_ref("mem://my_asset/watermark"),
            )
        )

    def test_task_state_set_sends_reference_via_custom_backend(
        self, create_runtime_ti, mock_supervisor_comms, time_machine
    ):
        """When a worker backend is configured, task state set() sends a reference, not the actual value."""

        class MyOperator(BaseOperator):
            def execute(self, context):
                context["task_state_store"].set("job_id", "app_001")

        frozen_dt = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
        time_machine.move_to(frozen_dt, tick=False)
        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)
        mock_supervisor_comms.send.side_effect = TestTaskInstanceStateOperations._watcher_side_effect

        mock_backend = mock.MagicMock()
        scope = TaskScope(
            dag_id=runtime_ti.dag_id,
            run_id=runtime_ti.run_id,
            task_id=runtime_ti.task_id,
            map_index=runtime_ti.map_index,
        )
        ref = f"mem://{scope.dag_id}/{scope.run_id}/{scope.task_id}/{scope.map_index}/job_id"
        mock_backend.serialize_task_state_store_to_ref.return_value = ref

        with mock.patch(
            "airflow.sdk.execution_time.context._get_worker_state_store_backend", return_value=mock_backend
        ):
            run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        mock_backend.serialize_task_state_store_to_ref.assert_called_once_with(
            value="app_001", key="job_id", scope=scope
        )
        mock_supervisor_comms.send.assert_any_call(
            SetTaskStateStore(
                ti_id=runtime_ti.id,
                key="job_id",
                value=_wrap_external_ref(ref),
                expires_at=frozen_dt + timedelta(days=30),
            )
        )

    @conf_vars({("state_store", "clear_on_success"): "True"})
    def test_clear_on_success_skips_backend_clear_when_no_custom_backend(
        self, create_runtime_ti, mock_supervisor_comms
    ):
        """clear_on_success does not call backend.clear() when no custom backend is configured."""

        class MyOperator(BaseOperator):
            def execute(self, context):
                pass

        task = MyOperator(task_id="t")
        runtime_ti = create_runtime_ti(task=task)

        # no need to patch because default of _get_worker_state_store_backend() is None
        run(runtime_ti, context=runtime_ti.get_template_context(), log=mock.MagicMock())

        sent_types = [
            type(call.kwargs.get("msg") or (call.args[0] if call.args else None))
            for call in mock_supervisor_comms.send.call_args_list
        ]
        assert ClearTaskStateStore not in sent_types

    @staticmethod
    @contextlib.contextmanager
    def _patch_state_backend(backend):
        # Both modules resolve the backend independently, so both lookups need patching.
        with (
            mock.patch(
                "airflow.sdk.execution_time.context._get_worker_state_store_backend",
                return_value=backend,
            ),
            mock.patch(
                "airflow.sdk.execution_time.task_runner._get_worker_state_store_backend",
                return_value=backend,
            ),
        ):
            yield backend

    @staticmethod
    def _run_and_finalize(runtime_ti, log):
        # The clear lives at the tail of finalize(), so run() alone would not reach it.
        context = runtime_ti.get_template_context()
        state, msg, error = run(runtime_ti, context=context, log=log)
        finalize(runtime_ti, state, context, log, error)
        return state, msg, error

    @conf_vars({("state_store", "clear_on_success"): "True"})
    def test_clear_on_success_clears_db_refs_before_backend(self, create_runtime_ti, mock_supervisor_comms):
        """clear_on_success sends ClearTaskStateStore before deleting from the backend."""
        backend = mock.create_autospec(BaseStoreBackend, instance=True)
        order = []
        mock_supervisor_comms.send.side_effect = lambda msg, **kwargs: order.append(type(msg).__name__)
        backend.clear.side_effect = lambda *a, **kw: order.append("clear")

        class MyOperator(BaseOperator):
            def execute(self, context):
                pass

        runtime_ti = create_runtime_ti(task=MyOperator(task_id="t"))

        with self._patch_state_backend(backend):
            self._run_and_finalize(runtime_ti, mock.MagicMock())

        backend.clear.assert_called_once()
        assert order.index("ClearTaskStateStore") < order.index("clear")

    @conf_vars({("state_store", "clear_on_success"): "True"})
    def test_clear_on_success_runs_after_success_is_reported(self, create_runtime_ti, mock_supervisor_comms):
        """The backend is cleared only after SucceedTask is reported and the success callbacks have run."""
        backend = mock.create_autospec(BaseStoreBackend, instance=True)
        order = []
        mock_supervisor_comms.send.side_effect = lambda msg, **kwargs: order.append(type(msg).__name__)
        backend.clear.side_effect = lambda *a, **kw: order.append("clear")

        class MyOperator(BaseOperator):
            def execute(self, context):
                pass

        task = MyOperator(task_id="t", on_success_callback=lambda context: order.append("callback"))
        runtime_ti = create_runtime_ti(task=task)

        with self._patch_state_backend(backend):
            state, _, _ = self._run_and_finalize(runtime_ti, mock.MagicMock())

        assert state == TaskInstanceState.SUCCESS
        assert order.index("SucceedTask") < order.index("callback") < order.index("clear")

    @conf_vars({("state_store", "clear_on_success"): "True"})
    def test_clear_on_success_failure_does_not_fail_the_task(self, create_runtime_ti, mock_supervisor_comms):
        """A backend that cannot be cleared leaves the task successful and logs where the orphans are."""
        backend = mock.create_autospec(BaseStoreBackend, instance=True)
        backend.clear.side_effect = ConnectionError("object storage is down")

        class MyOperator(BaseOperator):
            def execute(self, context):
                pass

        runtime_ti = create_runtime_ti(task=MyOperator(task_id="t"))
        log = mock.MagicMock()

        with self._patch_state_backend(backend):
            state, msg, error = self._run_and_finalize(runtime_ti, log)

        backend.clear.assert_called_once()
        assert state == TaskInstanceState.SUCCESS
        assert error is None
        assert isinstance(msg, SucceedTask)
        assert runtime_ti._terminal_state_send_failed is False
        log.exception.assert_called_once()
        scope = runtime_ti.get_template_context()["task_state_store"]._scope
        log.info.assert_any_call(
            "Clearing task state as clear_on_success is enabled.",
            dag_id=scope.dag_id,
            run_id=scope.run_id,
            task_id=scope.task_id,
            region_id=str(scope.region_id),
            region_index=scope.region_index,
        )

    @conf_vars({("state_store", "clear_on_success"): "True"})
    @pytest.mark.parametrize("outcome", ["task_raised", "success_send_raised"])
    def test_clear_on_success_skipped_when_success_was_not_delivered(
        self, outcome, create_runtime_ti, mock_supervisor_comms
    ):
        """A task that did not report success keeps its state, so its retry can resume from it."""
        backend = mock.create_autospec(BaseStoreBackend, instance=True)

        class MyOperator(BaseOperator):
            def execute(self, context):
                if outcome == "task_raised":
                    raise RuntimeError("training blew up")

        if outcome == "success_send_raised":

            def send(msg, **kwargs):
                if isinstance(msg, SucceedTask):
                    raise ConnectionError("supervisor socket gone")
                return None

            mock_supervisor_comms.send.side_effect = send

        runtime_ti = create_runtime_ti(task=MyOperator(task_id="t"))

        with self._patch_state_backend(backend):
            state, _, _ = self._run_and_finalize(runtime_ti, mock.MagicMock())

        assert state == (
            TaskInstanceState.SUCCESS if outcome == "success_send_raised" else TaskInstanceState.FAILED
        )
        assert runtime_ti._state_store_clear_owed is False
        backend.clear.assert_not_called()


class _WalkerModelA(BaseModel):
    a: int


class _WalkerModelB(BaseModel):
    b: int


class _WalkerOperator(BaseOperator):
    """Operator that declares a Pydantic ``output_type`` for deserialization."""

    deserialization_allowed_class_fields = ("output_type",)

    def __init__(self, *, output_type=str, value=None, **kwargs):
        super().__init__(**kwargs)
        self.output_type = output_type
        self.value = value

    def execute(self, context):
        return None


class TestRegisterDeserializationAllowedClasses:
    """The worker-side walk registers operator-declared XCom classes for the whole DAG.

    ``allow_class`` is patched to a spy so these assert the walk *extracts* the right
    classes from both real and mapped operators; ``allow_class``'s own import
    validation is covered by the serde tests.
    """

    def test_registers_real_and_mapped_operators(self):
        with DAG("walker_dag") as dag:
            # Non-mapped producer: output_type is a plain attribute.
            _WalkerOperator(task_id="real", output_type=_WalkerModelA)
            # Mapped producer: output_type lives in partial_kwargs and __init__ never
            # runs at parse -- the case the old __init__ registration could not reach.
            _WalkerOperator.partial(task_id="mapped", output_type=_WalkerModelB).expand(value=[1, 2])

        registered: list[type] = []
        with patch("airflow.sdk.execution_time.task_runner.allow_class", side_effect=registered.append):
            _register_deserialization_allowed_classes(dag, structlog.get_logger())

        assert _WalkerModelA in registered, "real operator output_type not registered"
        assert _WalkerModelB in registered, "mapped operator output_type not registered"

    def test_registers_an_iterated_operator_through_the_operator_it_wraps(self):
        """An iterated producer declares output_type in partial_kwargs of the operator it iterates."""
        with DAG("walker_dag_iterated") as dag:
            _WalkerOperator.partial(task_id="iterated", output_type=_WalkerModelB).iterate(value=[1, 2])

        registered: list[type] = []
        with patch("airflow.sdk.execution_time.task_runner.allow_class", side_effect=registered.append):
            _register_deserialization_allowed_classes(dag, structlog.get_logger())

        assert registered == [_WalkerModelB]

    def test_default_operator_registers_nothing(self):
        with DAG("walker_dag_plain") as dag:
            BaseOperator(task_id="plain")

        registered: list[type] = []
        with patch("airflow.sdk.execution_time.task_runner.allow_class", side_effect=registered.append):
            _register_deserialization_allowed_classes(dag, structlog.get_logger())
        assert registered == []

    def test_bad_declaration_is_skipped_not_fatal(self):
        """A class that fails ``allow_class`` validation is logged and skipped, not raised."""

        with DAG("walker_dag_bad") as dag:
            _WalkerOperator(task_id="real", output_type=_WalkerModelA)

        with patch("airflow.sdk.execution_time.task_runner.allow_class", side_effect=ValueError("nope")):
            # Must not raise -- the walk swallows per-class registration errors.
            _register_deserialization_allowed_classes(dag, structlog.get_logger())


def _make_dag_tagged_ti(create_runtime_ti, tags):
    """Build a RuntimeTaskInstance whose in-memory Dag carries the given tags."""
    from airflow.sdk import DAG
    from airflow.sdk.bases.operator import BaseOperator

    with DAG("tagged_dag", tags=tags):
        task = BaseOperator(task_id="t")
    return create_runtime_ti(task=task)


def test_stats_tags_dag_tags_disabled_by_default(create_runtime_ti):
    """With the flag off (the default), dag tags must not leak into metrics."""
    ti = _make_dag_tagged_ti(create_runtime_ti, ["env:prod", "validation"])
    assert ti.stats_tags == {"dag_id": "tagged_dag", "task_id": "t", "run_type": "manual"}


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_stats_tags_without_dag_tags(create_runtime_ti):
    tags = _make_dag_tagged_ti(create_runtime_ti, []).stats_tags
    assert tags == {"dag_id": "tagged_dag", "task_id": "t", "run_type": "manual"}
    # run_type must be a plain str, not a DagRunType enum member: DagRunType is a str-enum, so the
    # dict equality above passes either way, but the enum serializes as "dagruntype.manual" on the wire.
    assert type(tags["run_type"]) is str


@conf_vars({("metrics", "dag_tags_in_metrics"): "True"})
def test_stats_tags_with_standalone_and_key_value_tags(create_runtime_ti):
    ti = _make_dag_tagged_ti(create_runtime_ti, ["env:prod", "validation"])
    assert ti.stats_tags == {
        "env": "prod",
        "validation": "",
        "dag_id": "tagged_dag",
        "task_id": "t",
        "run_type": "manual",
    }


class TestSigtermTerminatesTask:
    """
    A SIGTERM must not leave a task that was killed mid-execute committed as successful.

    Regression tests for #73006. `_on_term` calls `on_kill()` and, before this was
    fixed, returned, so `execute()` resumed from where the signal interrupted it and ran
    to completion. Any operator whose `on_kill` destroys the work it is waiting on --
    `KubernetesPodOperator` deletes its pod -- then returned normally and the task
    instance was committed `success`.

    `run()` works on its own copy of the task, so the assertions read `ti.task` rather
    than the object each test builds.
    """

    @pytest.fixture(autouse=True)
    def _restore_sigterm_handler(self):
        """`run()` installs its own handler in this process, so put the old one back."""
        previous = signal.getsignal(signal.SIGTERM)
        yield
        signal.signal(signal.SIGTERM, previous)

    def test_sigterm_during_execute_fails_the_task(self, create_runtime_ti, mock_supervisor_comms):
        """The task fails with `AirflowTaskTerminated` and `execute` does not reach its end."""

        class KilledOperator(BaseOperator):
            def __init__(self, **kwargs):
                super().__init__(**kwargs)
                self.killed = False
                self.reached_end_of_execute = False

            def execute(self, context):
                os.kill(os.getpid(), signal.SIGTERM)
                # Python runs the handler at the next bytecode boundary. Before the fix
                # the handler returned and this line ran, which is what committed the
                # task successful after its work had already been destroyed.
                self.reached_end_of_execute = True

            def on_kill(self):
                self.killed = True

        ti = create_runtime_ti(task=KilledOperator(task_id="killed"))

        state, _, error = run(
            ti, ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        )

        assert ti.task.killed is True
        assert ti.task.reached_end_of_execute is False
        assert state == TaskInstanceState.FAILED
        assert isinstance(error, AirflowTaskTerminated)

    def test_pod_operator_shape_is_not_committed_successful(self, create_runtime_ti, mock_supervisor_comms):
        """
        The `KubernetesPodOperator` shape from the issue.

        `on_kill` tears the pod down and sets a flag, and the operator's own cleanup then
        declines to raise because that flag is set (the `_killed` guard from #36749).
        Nothing in the operator fails the task, so the interrupt has to come from the
        runner.
        """

        class PodOperatorShape(BaseOperator):
            def __init__(self, **kwargs):
                super().__init__(**kwargs)
                self._killed = False
                self.pod_deleted = False

            def execute(self, context):
                os.kill(os.getpid(), signal.SIGTERM)
                self.cleanup()
                return "xcom-value"

            def cleanup(self):
                if self._killed:
                    return
                # The operator's own failure raise, which the guard above skips.
                raise RuntimeError("pod did not reach Succeeded")

            def on_kill(self):
                self._killed = True
                self.pod_deleted = True

        ti = create_runtime_ti(task=PodOperatorShape(task_id="pod"))

        state, _, error = run(
            ti, ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        )

        assert ti.task.pod_deleted is True
        assert state == TaskInstanceState.FAILED
        assert isinstance(error, AirflowTaskTerminated)

    def test_on_kill_runs_once_when_a_second_sigterm_arrives(self, create_runtime_ti, mock_supervisor_comms):
        """
        A SIGTERM that lands while the first one is still unwinding is ignored.

        Without the guard an `on_kill` that is itself interrupted re-enters the handler,
        so `on_kill` runs hundreds of times before the stack unwinds.
        """

        class ResignallingOperator(BaseOperator):
            def __init__(self, **kwargs):
                super().__init__(**kwargs)
                self.on_kill_calls = 0

            def execute(self, context):
                os.kill(os.getpid(), signal.SIGTERM)

            def on_kill(self):
                self.on_kill_calls += 1
                # A supervisor escalating its kill sends another SIGTERM while `on_kill`
                # is still running.
                os.kill(os.getpid(), signal.SIGTERM)

        ti = create_runtime_ti(task=ResignallingOperator(task_id="resignalled"))

        state, _, error = run(
            ti, ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        )

        assert ti.task.on_kill_calls == 1
        assert state == TaskInstanceState.FAILED
        assert isinstance(error, AirflowTaskTerminated)

    def test_failing_on_kill_still_terminates_the_task(self, create_runtime_ti, mock_supervisor_comms):
        """An `on_kill` that raises must not mask the termination."""

        class BrokenOnKillOperator(BaseOperator):
            def __init__(self, **kwargs):
                super().__init__(**kwargs)
                self.reached_end_of_execute = False

            def execute(self, context):
                os.kill(os.getpid(), signal.SIGTERM)
                self.reached_end_of_execute = True

            def on_kill(self):
                raise RuntimeError("could not reach the cluster to delete the pod")

        ti = create_runtime_ti(task=BrokenOnKillOperator(task_id="broken_on_kill"))

        state, _, error = run(
            ti, ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        )

        assert ti.task.reached_end_of_execute is False
        assert state == TaskInstanceState.FAILED
        assert isinstance(error, AirflowTaskTerminated)

    def test_sigterm_after_execute_returns_keeps_the_task_successful(
        self, create_runtime_ti, mock_supervisor_comms, monkeypatch
    ):
        """
        The supervisor's `task_success_overtime` kill arrives after the task has finished.

        The result is already there, so `on_kill` still runs but the task stays
        successful rather than being turned into a failure.
        """
        real_push = task_runner._push_xcom_if_needed
        killed = {}

        def push_then_signal(result, ti, log):
            os.kill(os.getpid(), signal.SIGTERM)
            return real_push(result, ti, log)

        monkeypatch.setattr(task_runner, "_push_xcom_if_needed", push_then_signal)

        class FinishedOperator(BaseOperator):
            def execute(self, context):
                return "done"

            def on_kill(self):
                killed["called"] = True

        ti = create_runtime_ti(task=FinishedOperator(task_id="finished"))

        state, _, error = run(
            ti, ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        )

        assert killed.get("called") is True
        assert error is None
        assert state == TaskInstanceState.SUCCESS

    def test_task_without_sigterm_is_unaffected(self, create_runtime_ti, mock_supervisor_comms):
        """The control: no signal, so nothing changes."""

        class QuietOperator(BaseOperator):
            def __init__(self, **kwargs):
                super().__init__(**kwargs)
                self.killed = False

            def execute(self, context):
                return "done"

            def on_kill(self):
                self.killed = True

        ti = create_runtime_ti(task=QuietOperator(task_id="quiet"))

        state, _, error = run(
            ti, ti.get_template_context(), log=mock.MagicMock(spec=structlog.typing.FilteringBoundLogger)
        )

        assert ti.task.killed is False
        assert error is None
        assert state == TaskInstanceState.SUCCESS
