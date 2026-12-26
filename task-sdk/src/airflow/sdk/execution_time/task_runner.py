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
"""The entrypoint for the actual task execution process."""

from __future__ import annotations

import contextvars
import copy
import functools
import inspect
import logging
import os
import sys
import threading
import time
from asyncio import CancelledError, create_task
from collections.abc import Callable, Coroutine, Generator, Iterable, Iterator, Mapping
from contextlib import ExitStack, contextmanager, suppress
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from functools import cached_property
from itertools import product
from pathlib import Path
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Literal, NoReturn, Protocol, cast
from urllib.parse import quote, urlencode
from uuid import UUID

import attrs
import lazy_object_proxy
import structlog
from opentelemetry import trace
from opentelemetry.trace import INVALID_SPAN, Status, StatusCode
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator
from pydantic import AwareDatetime, ConfigDict, Field, JsonValue, TypeAdapter
from structlog.contextvars import bind_contextvars

from airflow.dag_processing.bundles.base import BaseDagBundle, BundleVersionLock
from airflow.sdk._shared.observability.metrics import stats
from airflow.sdk._shared.observability.metrics.stats import build_dag_metric_tags
from airflow.sdk._shared.template_rendering import truncate_rendered_value
from airflow.sdk.api.client import get_hostname, getuser
from airflow.sdk.api.datamodels._generated import (
    AssetProfile,
    DagRun,
    ExternalClearTargetPayload,
    LoopDecisionPayload,
    PreviousTIResponse,
    TaskInstance,
    TaskInstanceState,
    TIRunContext,
)
from airflow.sdk.bases.operator import BaseAsyncOperator, BaseOperator, ExecutorSafeguard
from airflow.sdk.bases.xcom import (
    BaseXCom,
    XComIterable,
    build_loop_error,
    is_legacy_xcom_backend,
    is_stored_through_backend,
)
from airflow.sdk.configuration import conf
from airflow.sdk.coordinators._dag_importer import find_claiming_importer
from airflow.sdk.definitions._internal.dag_parsing_context import _airflow_parsing_context_manager
from airflow.sdk.definitions._internal.logging_mixin import LoggingMixin
from airflow.sdk.definitions._internal.loop import LoopTaskGroup, is_loop_task_read_from_outside
from airflow.sdk.definitions._internal.types import NOTSET, ArgNotSet, is_arg_set
from airflow.sdk.definitions.asset import (
    Asset,
    AssetAlias,
    AssetAliasEvent,
    AssetNameRef,
    AssetUniqueKey,
    AssetUriRef,
)
from airflow.sdk.definitions.context import clone_context, render_template_to_string
from airflow.sdk.definitions.external_clear import SupportsExternalClearTarget
from airflow.sdk.definitions.loop import LoopDecision
from airflow.sdk.definitions.mappedoperator import MappedOperator
from airflow.sdk.definitions.param import process_params
from airflow.sdk.definitions.xcom_arg import PlainXComArg
from airflow.sdk.exceptions import (
    AirflowException,
    AirflowFailException,
    AirflowInactiveAssetInInletOrOutletException,
    AirflowRescheduleException,
    AirflowRuntimeError,
    AirflowSensorTimeout,
    AirflowSkipException,
    AirflowTaskTerminated,
    AirflowTaskTimeout,
    ErrorType,
    TaskAwaitingInput,
    TaskDeferred,
    TaskNotFound,
)
from airflow.sdk.execution_time.bundles import get_bundle_importer_registry, initialize_ti_bundle
from airflow.sdk.execution_time.callback_runner import create_executable_runner
from airflow.sdk.execution_time.comms import (
    AwaitInputTask,
    CommsDecoder,
    DagResult,
    DagRunStateResult,
    DeferTask,
    DRCount,
    ErrorResponse,
    GetDag,
    GetDagRunState,
    GetDRCount,
    GetPreviousDagRun,
    GetPreviousTI,
    GetTaskBreadcrumbs,
    GetTaskRescheduleStartDate,
    GetTaskStates,
    GetTICount,
    InactiveAssetsResult,
    PreviousDagRunResult,
    PreviousTIResult,
    RescheduleTask,
    ResendLoggingFD,
    RetryTask,
    SentFDs,
    SetExecutionTimeout,
    SetRenderedFields,
    SetRenderedMapIndex,
    SkipDownstreamTasks,
    StartupDetails,
    SucceedTask,
    TaskBreadcrumbsResult,
    TaskRescheduleStartDate,
    TaskState,
    TaskStatesResult,
    TICount,
    ToSupervisor,
    ToTask,
    TriggerDagRun,
    UpdateDagRunNote,
    ValidateInletsAndOutlets,
)
from airflow.sdk.execution_time.context import (
    _CURRENT_TEAM_NAME_ENV_VAR,
    ConnectionAccessor,
    IndexedTaskStateStoreAccessor,
    InletEventsAccessors,
    MacrosAccessor,
    OutletEventAccessors,
    TaskStateStoreAccessor,
    VariableAccessor,
    _get_worker_state_store_backend,
    build_dag_run_context,
    build_state_store_stats_tags,
    context_get_outlet_events,
    context_to_airflow_vars,
    create_asset_state_store,
    get_previous_dagrun_success,
    set_current_context,
    set_current_team_name,
    set_indexed_context,
)
from airflow.sdk.execution_time.email_backend import (
    _DEFAULT_EMAIL_BACKEND,
    _ErrorEmailNotifier,
    _LegacyEmailBackendNotifier,
)
from airflow.sdk.execution_time.lazy_sequence import LazyXComSequence
from airflow.sdk.execution_time.loop import LoopContextAccessor
from airflow.sdk.execution_time.sentry import Sentry
from airflow.sdk.execution_time.tracing import detail_span
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.listener import get_listener_manager
from airflow.sdk.observability.metrics import stats_utils
from airflow.sdk.serde import (
    allow_class,
    deserialize as serde_deserialize,
    iter_pydantic_models,
    serialize as serde_serialize,
)
from airflow.sdk.state import TaskScope
from airflow.sdk.timezone import coerce_datetime

if TYPE_CHECKING:
    import jinja2
    from structlog.typing import FilteringBoundLogger as Logger

    from airflow.dag_processing.dagbag import BundleDagBag
    from airflow.sdk.api.datamodels._generated import BundleInfo
    from airflow.sdk.coordinators._dag_importer import CoordinatorDagImporter
    from airflow.sdk.definitions._internal.abstractoperator import AbstractOperator
    from airflow.sdk.definitions.context import Context
    from airflow.sdk.definitions.retry_policy import RetryDecision
    from airflow.sdk.exceptions import DagRunTriggerException
    from airflow.sdk.importers import DagImporterRegistry
    from airflow.sdk.types import OutletEventAccessorsProtocol

log = structlog.get_logger("task")

tracer = trace.get_tracer(__name__)


@contextmanager
def _make_task_span(msg: StartupDetails):
    parent_context = (
        TraceContextTextMapPropagator().extract(msg.ti.context_carrier) if msg.ti.context_carrier else None
    )
    if (
        parent_context is not None
        and not trace.get_current_span(parent_context).get_span_context().trace_flags.sampled
        and isinstance(trace.get_tracer_provider(), (trace.ProxyTracerProvider, trace.NoOpTracerProvider))
    ):
        # With no tracer provider installed, the no-op tracer of opentelemetry-api 1.40 and later
        # still makes the propagated context current. When that context is unsampled, every span
        # the task's own code starts under a tracer provider it installs (an agent framework's,
        # for example) inherits the "not sampled" flag and a parent-based sampler, the
        # OpenTelemetry default, drops it. Leave such spans as roots. A provider installed before
        # the task started, by core tracing or by auto-instrumentation, samples as it was set up.
        parent_context = None
    ti = msg.ti
    span_name = f"worker.{ti.task_id}"
    if ti.map_index is not None and ti.map_index >= 0:
        span_name += f"[{ti.map_index}]"
    with tracer.start_as_current_span(span_name, context=parent_context) as span:
        span.set_attributes(
            {
                "airflow.dag_id": ti.dag_id,
                "airflow.task_id": ti.task_id,
                "airflow.dag_run.run_id": ti.run_id,
                "airflow.task_instance.try_number": ti.try_number,
                "airflow.task_instance.map_index": ti.map_index if ti.map_index is not None else -1,
            }
        )
        yield span


class TaskRunnerMarker:
    """Marker for listener hooks, to properly detect from which component they are called."""


# TODO: Move this entire class into a separate file:
#  `airflow/sdk/execution_time/task_instance.py`
#   or `airflow/sdk/execution_time/runtime_ti.py`
class RuntimeTaskInstance(TaskInstance):
    model_config = ConfigDict(arbitrary_types_allowed=True)

    task: BaseOperator
    bundle_instance: BaseDagBundle
    _cached_template_context: Context | None = None
    """The Task Instance context. This is used to cache get_template_context."""

    _terminal_state_send_failed: bool = False
    """True when the supervisor IPC send for a non-success terminal state raised; signals main() to sys.exit(1) after finalize() so the supervisor doesn't misclassify the run as SUCCESS via exit code 0."""

    _state_store_clear_owed: bool = False
    """True once a successful task has been reported to the supervisor and ``clear_on_success`` still owes the custom backend a delete; finalize() does it last, after every callback and listener, so a slow remote delete cannot eat the task_success_overtime budget ahead of them. finalize() is the seam both the subprocess and the in-process (dag.test()) paths cross."""

    _failure_metrics_emitted: bool = False
    """True once the failure counters have been recorded, so a second pass through the failure path (one attempt raised part-way through) does not count the same failure twice."""

    _ti_context_from_server: Annotated[TIRunContext | None, Field(repr=False)] = None
    """The Task Instance context from the API server, if any."""

    _loop_decision: LoopDecisionPayload | None = None
    """A loop gate's evaluation of ``until``, reported with its terminal state."""

    _external_clear_target: ExternalClearTargetPayload | None = None
    """The cross-Dag clear target resolved after a successful run, reported with its success."""

    max_tries: int = 0
    """The maximum number of retries for the task."""

    start_date: AwareDatetime
    """Start date of the task instance."""

    end_date: AwareDatetime | None = None

    state: TaskInstanceState | None = None

    is_mapped: bool | None = None
    """True if the original task was mapped."""

    rendered_map_index: str | None = None

    sentry_integration: str = ""

    def model_post_init(self, context: Any) -> None:
        if self.region_id is None:
            self.region_id = UUID(int=0)
        if self.region_index is None:
            self.region_index = self.map_index

    @property
    def loop(self) -> LoopContextAccessor | None:
        """The iteration of the innermost loop this task instance runs in, ``None`` outside a loop."""
        if self._ti_context_from_server is None or self._ti_context_from_server.loop is None:
            return None
        return LoopContextAccessor(self._ti_context_from_server.loop, self)

    @property
    def loop_decision(self) -> LoopDecision | None:
        """A loop gate's decision, set once the gate has evaluated whether the loop stops."""
        if self._loop_decision is None:
            return None
        return LoopDecision(stop=self._loop_decision.stop, reason=self._loop_decision.reason)

    @property
    def expanded_ti_count(self) -> int | None:
        """Number of instances in this mapped task's expansion in its loop iteration, None if not mapped."""
        if self._ti_context_from_server is None:
            return None
        return self._ti_context_from_server.expanded_ti_count

    @property
    def stats_tags(self) -> dict[str, str]:
        """Metric tags for this task instance, including dag tags and team_name when available."""
        tags: dict[str, str] = {}
        if conf.getboolean("metrics", "dag_tags_in_metrics", fallback=False):
            tags.update(build_dag_metric_tags(self.task.dag.tags))
        # Built-in keys always win on collision.
        tags.update(dag_id=self.dag_id, task_id=self.task_id)
        if self._ti_context_from_server:
            # run_type keeps the tag set consistent with the scheduler-side TaskInstance.stats_tags.
            # Coerce the DagRunType enum to its bare value so it serializes as e.g. "scheduled" rather
            # than "dagruntype.scheduled" (matching the scheduler, which emits the plain string).
            run_type = self._ti_context_from_server.dag_run.run_type
            tags["run_type"] = getattr(run_type, "value", run_type)
            if self._ti_context_from_server.dag_run.team_name:
                tags["team_name"] = self._ti_context_from_server.dag_run.team_name
        return tags

    def __rich_repr__(self):
        yield "id", self.id
        yield "task_id", self.task_id
        yield "dag_id", self.dag_id
        yield "run_id", self.run_id
        yield "max_tries", self.max_tries
        yield "task", type(self.task)
        yield "start_date", self.start_date

    __rich_repr__.angular = True  # type: ignore[attr-defined]

    @cached_property
    def task_state_store(self) -> TaskStateStoreAccessor:
        return TaskStateStoreAccessor(
            ti_id=self.id,
            stats_tags=build_state_store_stats_tags(self),
            scope=TaskScope(
                dag_id=self.dag_id,
                run_id=self.run_id,
                task_id=self.task_id,
                map_index=self.region_index if self.region_index is not None else -1,
                region_id=self.region_id or UUID(int=0),
            ),
        )

    def export_context_to_env(self, context: Context) -> None:
        """Export ``context`` to ``os.environ`` as ``AIRFLOW_CTX_*``, for operators that read it there."""
        os.environ.update(context_to_airflow_vars(context, in_env_var_format=True))

    def enforces_execution_timeout(self) -> bool:
        """Whether running this task instance applies its operator's ``execution_timeout``."""
        return True

    @detail_span("get_template_context")
    def get_template_context(self) -> Context:
        from airflow.sdk.plugins_manager import integrate_macros_plugins

        integrate_macros_plugins()

        dag_run_conf: dict[str, Any] | None = None
        if from_server := self._ti_context_from_server:
            dag_run_conf = from_server.dag_run.conf or dag_run_conf

        validated_params = process_params(self.task.dag, self.task, dag_run_conf, suppress_exception=False)

        # Cache the context object, which ensures that all calls to get_template_context
        # are operating on the same context object.
        if self._cached_template_context is None:
            self._cached_template_context = {
                # From the Task Execution interface
                "dag": self.task.dag,
                "inlets": self.task.inlets,
                "map_index_template": self.task.map_index_template,
                "outlets": self.task.outlets,
                "run_id": self.run_id,
                "task": self.task,
                "task_instance": self,
                "ti": self,
                "outlet_events": OutletEventAccessors(),
                "inlet_events": InletEventsAccessors(self.task.inlets),
                "macros": MacrosAccessor(),
                "params": validated_params,
                # TODO: Make this go through Public API longer term.
                # "test_mode": task_instance.test_mode,
                "var": {
                    "json": VariableAccessor(deserialize_json=True),
                    "value": VariableAccessor(deserialize_json=False),
                },
                "conn": ConnectionAccessor(),
                "task_state_store": self.task_state_store,
            }
            if (asset_state_store := create_asset_state_store(self)) is not None:
                self._cached_template_context["asset_state_store"] = asset_state_store
        if TYPE_CHECKING:
            assert self._cached_template_context is not None
        if from_server:
            if (loop := self.loop) is not None:
                self._cached_template_context["loop"] = loop
            dag_run = from_server.dag_run
            # Without the Dag, so the task's own params set above are kept.
            dag_run_context = build_dag_run_context(dag_run, multi_team=bool(from_server.multi_team))
            self._cached_template_context.update(dag_run_context)
            context_from_server: Context = {
                "task_instance_key_str": f"{self.task.dag_id}__{self.task.task_id}__{dag_run.run_id}",
                "task_reschedule_count": from_server.task_reschedule_count or 0,
                "prev_start_date_success": lazy_object_proxy.Proxy(
                    lambda: coerce_datetime(get_previous_dagrun_success(self.id).start_date)
                ),
                "prev_end_date_success": lazy_object_proxy.Proxy(
                    lambda: coerce_datetime(get_previous_dagrun_success(self.id).end_date)
                ),
            }
            self._cached_template_context.update(context_from_server)

            if ds_nodash := dag_run_context.get("ds_nodash"):
                self._cached_template_context.update(
                    {
                        # keys that depend on logical_date
                        "task_instance_key_str": f"{self.task.dag_id}__{self.task.task_id}__{ds_nodash}",
                        # keys that depend on data_interval
                        "prev_data_interval_start_success": lazy_object_proxy.Proxy(
                            lambda: coerce_datetime(get_previous_dagrun_success(self.id).data_interval_start)
                        ),
                        "prev_data_interval_end_success": lazy_object_proxy.Proxy(
                            lambda: coerce_datetime(get_previous_dagrun_success(self.id).data_interval_end)
                        ),
                    }
                )

        return self._cached_template_context

    @detail_span("render_templates")
    def render_templates(
        self, context: Context | None = None, jinja_env: jinja2.Environment | None = None
    ) -> BaseOperator:
        """
        Render templates in the operator fields.

        If the task was originally mapped, this may replace ``self.task`` with
        the unmapped, fully rendered BaseOperator. The original ``self.task``
        before replacement is returned.
        """
        if not context:
            context = self.get_template_context()
        original_task = self.task

        if TYPE_CHECKING:
            assert context

        ti = context["ti"]

        if TYPE_CHECKING:
            assert original_task
            assert self.task
            assert ti.task

        # If self.task is mapped, this call replaces self.task to point to the
        # unmapped BaseOperator created by this function! This is because the
        # MappedOperator is useless for template rendering, and we need to be
        # able to access the unmapped task instead.
        self.task.render_template_fields(context, jinja_env)
        self.is_mapped = original_task.is_mapped
        return original_task

    def _normalize_xcom_pull_params(
        self,
        task_ids: str | Iterable[str] | None,
        dag_id: str | None,
        map_indexes: int | Iterable[int] | None | ArgNotSet,
        run_id: str | None,
    ) -> tuple[str, str, list[str], bool, bool, Iterable[int | None] | ArgNotSet]:
        """
        Normalize and validate the parameters shared by ``xcom_pull`` and ``axcom_pull``.

        :returns: A tuple of ``(dag_id, run_id, task_ids, single_task_requested,
            single_map_index_requested, map_indexes_iterable)``.  When
            ``map_indexes_iterable`` is ``NOTSET`` the caller should fetch *all*
            map-indexes (i.e. use ``get_all`` / ``aget_all``); otherwise it is an
            iterable of explicit map indexes to fetch one-by-one.
        """
        if dag_id is None:
            dag_id = self.dag_id
        if run_id is None:
            run_id = self.run_id

        single_task_requested = isinstance(task_ids, (str, type(None)))
        single_map_index_requested = isinstance(map_indexes, (int, type(None)))

        if task_ids is None:
            task_ids = [self.task_id]
        elif isinstance(task_ids, str):
            task_ids = [task_ids]
        else:
            task_ids = list(task_ids)

        if not is_arg_set(map_indexes):
            map_indexes_iterable: Iterable[int | None] | ArgNotSet = NOTSET
        elif isinstance(map_indexes, int) or map_indexes is None:
            map_indexes_iterable = [map_indexes]
        elif isinstance(map_indexes, Iterable):
            map_indexes_iterable = map_indexes
        else:
            raise TypeError(
                f"Invalid type for map_indexes: expected int, iterable of ints, or None, got {type(map_indexes)}"
            )

        return (
            dag_id,
            run_id,
            task_ids,
            single_task_requested,
            single_map_index_requested,
            map_indexes_iterable,
        )

    def _get_loop_task_sequence(
        self, task_id: str, *, key: str, dag_id: str, run_id: str, include_prior_dates: bool
    ) -> LazyXComSequence | None:
        """Return every iteration of a loop task as a sequence when this task instance is outside that loop."""
        if include_prior_dates or (dag_id, run_id) != (self.dag_id, self.run_id):
            return None
        try:
            producer = self.task.dag.get_task(task_id)
        except TaskNotFound:
            return None
        if not is_loop_task_read_from_outside(producer, self.task):
            return None
        return LazyXComSequence(xcom_arg=PlainXComArg(producer, key), ti=self)

    def _is_task_mapped(self, dag_id: str, run_id: str, task_id: str) -> bool:
        """
        Whether a task of this Dag run is mapped, by this task's Dag.

        A task of another run or Dag reads False, since its Dag version may
        differ; the server decides for those.
        """
        if not (dag_id == self.dag_id and run_id == self.run_id):
            return False
        try:
            return self.task.dag.get_task(task_id).get_needs_expansion()
        except TaskNotFound:
            return False

    def xcom_pull(
        self,
        task_ids: str | Iterable[str] | None = None,
        dag_id: str | None = None,
        key: str = BaseXCom.XCOM_RETURN_KEY,
        include_prior_dates: bool = False,
        *,
        map_indexes: int | Iterable[int] | None | ArgNotSet = NOTSET,
        default: Any = None,
        run_id: str | None = None,
    ) -> Any:
        """
        Pull XComs either from the API server (BaseXCom) or from the custom XCOM backend if configured.

        The pull can be filtered optionally by certain criterion.

        :param key: A key for the XCom. If provided, only XComs with matching
            keys will be returned. The default key is ``'return_value'``, also
            available as constant ``XCOM_RETURN_KEY``. This key is automatically
            given to XComs returned by tasks (as opposed to being pushed
            manually).
        :param task_ids: Only XComs from tasks with matching ids will be
            pulled. If *None* (default), the task_id of the calling task is used.
        :param dag_id: If provided, only pulls XComs from this Dag. If *None*
            (default), the Dag of the calling task is used.
        :param map_indexes: If provided, only pull XComs with matching indexes.
            If not provided (default), every instance of the task(s) being pulled
            is pulled (see below for details).
        :param include_prior_dates: If False, only XComs from the current
            logical_date are returned. If *True*, XComs from previous dates
            are returned as well.
        :param run_id: If provided, only pulls XComs from a DagRun w/a matching run_id.
            If *None* (default), the run_id of the calling task is used.

        When pulling one single task (``task_id`` is *None* or a str) without
        specifying ``map_indexes``, the XComs of all its instances are pulled. If
        exactly one is found, it is returned on its own; otherwise they are
        returned as a list.

        Setting ``map_indexes`` to *None* pulls the task's result: the XCom of a
        non-mapped task, or for a mapped task the XComs of all its instances as a
        list. A mapped task with no XComs, or one pulled with
        ``include_prior_dates``, matches no XCom. A map index the task has no
        instance at matches no XCom either.

        In either case, ``default`` (*None* if not specified) is returned if no
        matching XComs are found.

        When pulling multiple tasks (i.e. either ``task_id`` or ``map_index`` is
        a non-str iterable), a list of matching XComs is returned. Elements in
        the list is ordered by item ordering in ``task_id`` and ``map_index``.
        """
        dag_id, run_id, task_ids, single_task_requested, single_map_index_requested, map_indexes_iterable = (
            self._normalize_xcom_pull_params(task_ids, dag_id, map_indexes, run_id)
        )

        xcoms: list[Any] = []

        if not is_arg_set(map_indexes_iterable):
            if single_task_requested:
                sequence = self._get_loop_task_sequence(
                    task_ids[0],
                    key=key,
                    dag_id=dag_id,
                    run_id=run_id,
                    include_prior_dates=include_prior_dates,
                )
                if sequence is not None:
                    return sequence
            # map_indexes was not specified — fetch all map indexes for each task
            for t_id in task_ids:
                values = XCom.get_all(
                    run_id=run_id,
                    key=key,
                    task_id=t_id,
                    dag_id=dag_id,
                    include_prior_dates=include_prior_dates,
                )
                if values is None:
                    xcoms.append(default)
                else:
                    xcoms.extend(values)
            # For a single task pulling from an unmapped task, return a single value
            if single_task_requested and len(xcoms) == 1:
                return xcoms[0]
            return xcoms

        for t_id, m_idx in product(task_ids, map_indexes_iterable):
            if m_idx is None and not include_prior_dates and self._is_task_mapped(dag_id, run_id, t_id):
                value = XCom.get_all(run_id=run_id, key=key, task_id=t_id, dag_id=dag_id)
            else:
                value = XCom.get_one(
                    run_id=run_id,
                    key=key,
                    task_id=t_id,
                    dag_id=dag_id,
                    map_index=m_idx,
                    include_prior_dates=include_prior_dates,
                )
            xcoms.append(default if value is None else value)

        if single_task_requested and single_map_index_requested:
            return xcoms[0]
        return xcoms

    async def axcom_pull(
        self,
        task_ids: str | Iterable[str] | None = None,
        dag_id: str | None = None,
        key: str = BaseXCom.XCOM_RETURN_KEY,
        include_prior_dates: bool = False,
        *,
        map_indexes: int | Iterable[int] | None | ArgNotSet = NOTSET,
        default: Any = None,
        run_id: str | None = None,
    ) -> Any:
        """Async version of :meth:`xcom_pull`; see that method for full documentation."""
        dag_id, run_id, task_ids, single_task_requested, single_map_index_requested, map_indexes_iterable = (
            self._normalize_xcom_pull_params(task_ids, dag_id, map_indexes, run_id)
        )

        xcoms: list[Any] = []

        if not is_arg_set(map_indexes_iterable):
            if single_task_requested and (
                self._get_loop_task_sequence(
                    task_ids[0],
                    key=key,
                    dag_id=dag_id,
                    run_id=run_id,
                    include_prior_dates=include_prior_dates,
                )
                is not None
            ):
                return await XCom.aget_all(run_id=run_id, key=key, task_id=task_ids[0], dag_id=dag_id) or []
            # map_indexes was not specified — fetch all map indexes for each task
            for t_id in task_ids:
                values = await XCom.aget_all(
                    run_id=run_id,
                    key=key,
                    task_id=t_id,
                    dag_id=dag_id,
                    include_prior_dates=include_prior_dates,
                )
                if values is None:
                    xcoms.append(default)
                else:
                    xcoms.extend(values)
            # For a single task pulling from an unmapped task, return a single value
            if single_task_requested and len(xcoms) == 1:
                return xcoms[0]
            return xcoms

        for t_id, m_idx in product(task_ids, map_indexes_iterable):
            if m_idx is None and not include_prior_dates and self._is_task_mapped(dag_id, run_id, t_id):
                value = await XCom.aget_all(run_id=run_id, key=key, task_id=t_id, dag_id=dag_id)
            else:
                value = await XCom.aget_one(
                    run_id=run_id,
                    key=key,
                    task_id=t_id,
                    dag_id=dag_id,
                    map_index=m_idx,
                    include_prior_dates=include_prior_dates,
                )
            xcoms.append(default if value is None else value)

        if single_task_requested and single_map_index_requested:
            return xcoms[0]

        return xcoms

    def xcom_push(self, key: str, value: Any):
        """
        Make an XCom available for tasks to pull.

        :param key: Key to store the value under.
        :param value: Value to store. Only be JSON-serializable values may be used.
        """
        _xcom_push(self, key, value)

    async def axcom_push(self, key: str, value: Any):
        """
        Make an XCom available for tasks to pull asynchronously.

        :param key: Key to store the value under.
        :param value: Value to store. Only be JSON-serializable values may be used.
        """
        await _axcom_push(self, key, value)

    def get_relevant_upstream_map_indexes(
        self, upstream: BaseOperator, ti_count: int | None, session: Any
    ) -> int | range | None:
        """
        Compute the relevant upstream map indexes for XCom resolution.

        :param upstream: The upstream operator
        :param ti_count: The total count of task instances for this task's expansion
        :param session: Not used (kept for API compatibility)
        :return: None (use entire value), int (single index), or range (subset of indexes)
        """
        from airflow.sdk.execution_time.task_mapping import get_relevant_map_indexes, get_ti_count_for_task

        map_index = self.map_index
        if map_index is None or map_index < 0:
            return None

        # If ti_count not provided, we need to query it
        if ti_count is None:
            ti_count = get_ti_count_for_task(self.task_id, self.dag_id, self.run_id)

        if not ti_count:
            return None

        return get_relevant_map_indexes(
            task=self.task,
            run_id=self.run_id,
            map_index=map_index,
            ti_count=ti_count,
            relative=upstream,
            dag_id=self.dag_id,
        )

    def get_first_reschedule_date(self, context: Context) -> AwareDatetime | None:
        """Get the first reschedule date for the task instance if found, none otherwise."""
        if context.get("task_reschedule_count", 0) == 0:
            # If the task has not been rescheduled, there is no need to ask the supervisor
            return None

        if from_server := self._ti_context_from_server:
            # Older servers don't send this field, so fall through to asking the supervisor below.
            if (first_reschedule_date := from_server.first_task_reschedule_start_date) is not None:
                return first_reschedule_date

        max_tries: int = self.max_tries
        retries: int = self.task.retries or 0
        first_try_number = max_tries - retries + 1

        log.debug("Requesting first reschedule date from supervisor")

        response = SUPERVISOR_COMMS.send(
            msg=GetTaskRescheduleStartDate(ti_id=self.id, try_number=first_try_number)
        )

        if TYPE_CHECKING:
            assert isinstance(response, TaskRescheduleStartDate)

        return response.start_date

    def get_previous_dagrun(self, state: str | None = None) -> DagRun | None:
        """Return the previous Dag run before the given logical date, optionally filtered by state."""
        context = self.get_template_context()
        dag_run = context.get("dag_run")

        log.debug("Getting previous Dag run", dag_run=dag_run)

        if dag_run is None:
            return None

        if dag_run.logical_date is None:
            return None

        response = SUPERVISOR_COMMS.send(
            msg=GetPreviousDagRun(dag_id=self.dag_id, logical_date=dag_run.logical_date, state=state)
        )

        if TYPE_CHECKING:
            assert isinstance(response, PreviousDagRunResult)

        return response.dag_run

    def update_dagrun_note(self, note: str | None) -> None:
        """
        Update the note for this task instance's DagRun.

        A string sets or replaces the note and an empty string removes it. ``None`` is a
        no-op, so an existing user-authored note is left untouched.
        """
        if note is None:
            return
        SUPERVISOR_COMMS.send(msg=UpdateDagRunNote(ti_id=self.id, note=note))

    def get_previous_ti(
        self,
        state: TaskInstanceState | None = None,
        logical_date: AwareDatetime | None = None,
        map_index: int = -1,
    ) -> PreviousTIResponse | None:
        """
        Return the previous task instance matching the given criteria.

        Inside a loop, this is the task instance at the same iteration in the closest earlier Dag run
        that reached that iteration, not that run's last iteration.

        :param state: Filter by TaskInstance state
        :param logical_date: Filter by logical date (returns TI before this date)
        :param map_index: Filter by map_index (defaults to -1 for non-mapped tasks)
        :return: Previous task instance or None if not found
        """
        context = self.get_template_context()
        dag_run = context.get("dag_run")

        log.debug("Getting previous task instance", task_id=self.task_id, state=state)

        # Use current dag run's logical_date if not provided
        effective_logical_date = logical_date
        if effective_logical_date is None and dag_run and dag_run.logical_date:
            effective_logical_date = dag_run.logical_date

        response = SUPERVISOR_COMMS.send(
            msg=GetPreviousTI(
                dag_id=self.dag_id,
                task_id=self.task_id,
                logical_date=effective_logical_date,
                map_index=map_index,
                state=state,
            )
        )

        if TYPE_CHECKING:
            assert isinstance(response, PreviousTIResult)

        return response.task_instance

    @staticmethod
    def get_ti_count(
        dag_id: str,
        map_index: int | None = None,
        task_ids: list[str] | None = None,
        task_group_id: str | None = None,
        logical_dates: list[datetime] | None = None,
        run_ids: list[str] | None = None,
        states: list[str] | None = None,
    ) -> int:
        """Return the number of task instances matching the given criteria."""
        response = SUPERVISOR_COMMS.send(
            GetTICount(
                dag_id=dag_id,
                map_index=map_index,
                task_ids=task_ids,
                task_group_id=task_group_id,
                logical_dates=logical_dates,
                run_ids=run_ids,
                states=states,
            ),
        )

        if TYPE_CHECKING:
            assert isinstance(response, TICount)

        return response.count

    @staticmethod
    def get_task_states(
        dag_id: str,
        map_index: int | None = None,
        task_ids: list[str] | None = None,
        task_group_id: str | None = None,
        logical_dates: list[datetime] | None = None,
        run_ids: list[str] | None = None,
    ) -> dict[str, Any]:
        """Return the task states matching the given criteria."""
        response = SUPERVISOR_COMMS.send(
            GetTaskStates(
                dag_id=dag_id,
                map_index=map_index,
                task_ids=task_ids,
                task_group_id=task_group_id,
                logical_dates=logical_dates,
                run_ids=run_ids,
            ),
        )

        if TYPE_CHECKING:
            assert isinstance(response, TaskStatesResult)

        return response.task_states

    @staticmethod
    def get_task_breadcrumbs(dag_id: str, run_id: str) -> Iterable[dict[str, Any]]:
        """Return task breadcrumbs for the given dag run."""
        response = SUPERVISOR_COMMS.send(GetTaskBreadcrumbs(dag_id=dag_id, run_id=run_id))
        if TYPE_CHECKING:
            assert isinstance(response, TaskBreadcrumbsResult)
        return response.breadcrumbs

    @staticmethod
    def get_dr_count(
        dag_id: str,
        logical_dates: list[datetime] | None = None,
        run_ids: list[str] | None = None,
        states: list[str] | None = None,
    ) -> int:
        """Return the number of Dag runs matching the given criteria."""
        response = SUPERVISOR_COMMS.send(
            GetDRCount(
                dag_id=dag_id,
                logical_dates=logical_dates,
                run_ids=run_ids,
                states=states,
            ),
        )

        if TYPE_CHECKING:
            assert isinstance(response, DRCount)

        return response.count

    @staticmethod
    def get_dagrun_state(dag_id: str, run_id: str) -> str:
        """Return the state of the Dag run with the given Run ID."""
        response = SUPERVISOR_COMMS.send(msg=GetDagRunState(dag_id=dag_id, run_id=run_id))

        if TYPE_CHECKING:
            assert isinstance(response, DagRunStateResult)

        return response.state

    @staticmethod
    def get_dag(dag_id: str) -> DagResult:
        """Return the DAG with the given dag_id."""
        response = SUPERVISOR_COMMS.send(msg=GetDag(dag_id=dag_id))

        if TYPE_CHECKING:
            assert isinstance(response, DagResult)

        return response

    @property
    def log_url(self) -> str:
        run_id = quote(self.run_id)
        base_url = conf.get("api", "base_url", fallback="http://localhost:8080/")
        map_index_value = self.map_index
        map_index = (
            f"/mapped/{map_index_value}" if map_index_value is not None and map_index_value >= 0 else ""
        )
        query: dict[str, Any] = {}
        # The UI selects a task instance in a region by its region, which tells loop iterations apart
        if self.region_id is not None and self.region_id.int != 0:
            query.update(region_id=self.region_id, region_index=self.region_index)
        if self.try_number is not None and self.try_number > 0:
            query["try_number"] = self.try_number
        _log_uri = f"{base_url.rstrip('/')}/dags/{self.dag_id}/runs/{run_id}/tasks/{self.task_id}{map_index}"
        return f"{_log_uri}?{urlencode(query)}" if query else _log_uri

    @property
    def mark_success_url(self) -> str:
        """URL to mark TI success."""
        return self.log_url


class CheckpointDeserializationError(Exception):
    """An indexed task's checkpoint holds a value serde refuses to restore, such as a class off the allow-list."""


class CheckpointSerializationError(Exception):
    """An indexed task's result or pushed XCom is a value serde has no way to put in a checkpoint."""


@dataclass
class IndexedTaskState:
    status: TaskInstanceState
    result: Any | None = None
    # Outlet asset events the indexed task recorded on a previous successful attempt. Outlet events
    # only reach the server on the parent's success payload (_handle_current_task_success), so an
    # attempt that fails never registers what its succeeded indexed tasks emitted. An indexed task skipped
    # on retry (because it already succeeded) never re-executes, so it never re-emits into the
    # fresh OutletEventAccessors created for the new attempt; persisting a snapshot here lets
    # IndexedTaskLifecycle replay it, which is the only way those events survive, and it
    # cannot double-emit because the failed attempt sent nothing.
    outlet_events: list[dict[str, Any]] | None = None
    # Digest of the input the indexed task ran with. An index only means the same work while its input
    # is the same, so a checkpoint is honoured on a later attempt only when this still matches:
    # after the upstream was cleared and produced other values, the indexed task runs again.
    fingerprint: str | None = None
    # The attempt that wrote the checkpoint. After a manual clear only the checkpoints written since
    # are resumed from (see Checkpoints), which this tells apart from those left by the run before.
    try_number: int = 0
    # The other XComs the indexed task pushed, by their key before the index suffix. The runner deletes
    # every XCom before an attempt, so an indexed task skipped on retry has them pushed again from here,
    # next to its result, as a mapped task instance that succeeded keeps its own.
    xcoms: dict[str, Any] | None = None
    # The outlets the indexed operator has that the iterated task does not declare, as the profiles
    # the runner reports: an operator may add them in ``__init__`` or while it runs, as a ``@task``
    # returning an Asset does. The runner reports a task's outlets on success only, so an indexed task
    # replayed on the attempt that succeeds must bring them along, or its Asset gets no event.
    outlets: list[dict[str, str]] | None = None
    # Whether the indexed task's success or skip callback has still to run. The outcome is recorded
    # before the callback, so that finished work is never run again; an attempt that ends between
    # the two (a failed result push, a cancellation, a kill) leaves it set, and the retry that
    # replays the indexed task runs the callback then. Only ever set for an operator that has such a
    # callback, so the checkpoint of any other is as it would be without this.
    unreported: bool = False

    #: The asset-like outlets the runner reports, by the type name their profile carries.
    _OUTLET_TYPES: ClassVar[dict[str, Callable[..., Any]]] = {
        cls.__name__: cls for cls in (Asset, AssetNameRef, AssetUriRef, AssetAlias)
    }

    def record_outlets(self, outlets: Iterable[Any]) -> None:
        """Keep the profiles of the asset-like ``outlets``; other lineage objects are not reported either."""
        profiles = [profile.model_dump(exclude_none=True) for profile in _build_asset_profiles(list(outlets))]
        if profiles:
            self.outlets = profiles

    def rebuild_outlets(self) -> list[Any]:
        """Return the outlets recorded, built again from their profiles: what the runner reports of them."""
        return [
            self._OUTLET_TYPES[profile["type"]](
                **{name: value for name, value in profile.items() if name != "type"}
            )
            for profile in self.outlets or ()
        ]

    def record_outlet_events(self, accessors: OutletEventAccessors) -> None:
        """
        Keep a JSON-safe snapshot of the outlet asset events the indexed task recorded.

        Persisted with the checkpoint so a later attempt can :meth:`replay_outlet_events` when
        the indexed task is skipped because it already succeeded.
        """
        events: list[dict[str, Any]] = []
        for _asset_or_alias, accessor in accessors.items():
            if isinstance(accessor.key, AssetUniqueKey):
                events.append(
                    {
                        "kind": "asset",
                        "name": accessor.key.name,
                        "uri": accessor.key.uri,
                        "extra": accessor.extra,
                        "partition_keys": sorted(accessor.partition_keys),
                    }
                )
            for alias_event in accessor.asset_alias_events:
                events.append(
                    {
                        "kind": "asset_alias",
                        "source_alias_name": alias_event.source_alias_name,
                        "dest_asset_key": {
                            "name": alias_event.dest_asset_key.name,
                            "uri": alias_event.dest_asset_key.uri,
                        },
                        "dest_asset_extra": alias_event.dest_asset_extra,
                        "extra": alias_event.extra,
                    }
                )
        if events:
            self.outlet_events = events

    def add_outlet_events(self, accessors: OutletEventAccessors) -> None:
        """
        Add the events ``accessors`` hold to the ones recorded, for what a callback emitted.

        The callback of an indexed task that just ran writes to the accessors its run wrote to, so
        they hold everything; on a replay they hold what the callback emitted alone. Either way
        nothing recorded is dropped: an asset recorded before keeps its ``extra`` and partitions
        with the new ones merged in, the callback's values winning, and anything else is appended.
        """
        emitted = IndexedTaskState(status=self.status)
        emitted.record_outlet_events(accessors)
        merged = list(self.outlet_events or ())
        for event in emitted.outlet_events or ():
            earlier = next(
                (
                    recorded
                    for recorded in merged
                    if event["kind"] == recorded["kind"] == "asset"
                    and (event["name"], event["uri"]) == (recorded["name"], recorded["uri"])
                ),
                None,
            )
            if earlier is not None:
                merged[merged.index(earlier)] = {
                    **event,
                    "extra": {**earlier["extra"], **event["extra"]},
                    "partition_keys": sorted({*earlier["partition_keys"], *event["partition_keys"]}),
                }
            elif event not in merged:
                merged.append(event)
        if merged:
            self.outlet_events = merged

    def replay_outlet_events(self, target: OutletEventAccessorsProtocol) -> None:
        """
        Re-emit into ``target`` the events the indexed task recorded on a previous attempt.

        An indexed task skipped on retry (because it already succeeded) never re-executes, so it
        never re-emits into the fresh ``OutletEventAccessors`` created for the new attempt. The
        failed attempt sent nothing to the server either (outlet events travel only on the success
        payload), so replaying cannot emit an event twice; without it the events would be lost.
        They land in the parent's accessors as :meth:`IndexedTaskRunner.merge_outlet_events_into`
        lands the live ones: one event per asset per task instance.
        """
        for event in self.outlet_events or ():
            if event["kind"] == "asset":
                accessor = target[Asset(name=event["name"], uri=event["uri"])]
                accessor.extra.update(event["extra"])
                if event["partition_keys"]:
                    accessor.add_partitions(event["partition_keys"])
            else:
                target[AssetAlias(name=event["source_alias_name"])].asset_alias_events.append(
                    AssetAliasEvent(
                        source_alias_name=event["source_alias_name"],
                        dest_asset_key=AssetUniqueKey(**event["dest_asset_key"]),
                        dest_asset_extra=event["dest_asset_extra"],
                        extra=event["extra"],
                    )
                )

    def serialize(self) -> dict[str, Any]:
        # The checkpoint travels to the supervisor as a JsonValue, which rejects anything that is not
        # plain JSON (tuples, datetimes, models, ...). Serde turns those into JSON-compatible
        # structures and restores them on read, exactly as XCom does with the same result.
        #
        # Raises CheckpointSerializationError for a value serde refuses, which a custom XCom backend
        # may still take: whatever serde raises is taken as a refusal, as in deserialize().
        data: dict[str, Any] = {"status": self.status.value}
        try:
            values = self._serialize_values()
        except Exception as e:
            raise CheckpointSerializationError(str(e)) from e
        data.update(values)
        if self.outlet_events:
            data["outlet_events"] = self.outlet_events
        if self.fingerprint:
            data["fingerprint"] = self.fingerprint
        if self.try_number:
            data["try_number"] = self.try_number
        if self.outlets:
            data["outlets"] = self.outlets
        if self.unreported:
            data["unreported"] = True
        return data

    @staticmethod
    def build_reported_marker(try_number: int) -> dict[str, Any]:
        """
        Return the entry that says an indexed task's callback has run since its outcome was written.

        Written when the outcome is already in a batch: an entry of its own, with no status, which a
        read applies to the outcome of that attempt instead of taking it for a later outcome.
        """
        return {"reported": True, "try_number": try_number}

    @staticmethod
    def marks_reported(raw: Any) -> bool:
        """Whether the stored entry ``raw`` is a :meth:`build_reported_marker`, not an outcome."""
        return isinstance(raw, Mapping) and "status" not in raw and raw.get("reported") is True

    def _serialize_values(self) -> dict[str, Any]:
        values: dict[str, Any] = {}
        if self.result is not None:
            values["result"] = serde_serialize(self.result)
        if self.xcoms:
            values["xcoms"] = {key: serde_serialize(value) for key, value in self.xcoms.items()}
        return values

    @staticmethod
    def holds_values(raw: Any) -> bool:
        """Whether the stored checkpoint ``raw`` carries pushed values: a result or other XComs."""
        return isinstance(raw, Mapping) and ("result" in raw or "xcoms" in raw)

    @staticmethod
    def read_try_number(raw: Any) -> int:
        """Return the attempt that wrote the stored checkpoint ``raw``, 0 when it does not say."""
        try_number = raw.get("try_number", 0) if isinstance(raw, Mapping) else 0
        return try_number if isinstance(try_number, int) else 0

    @classmethod
    def deserialize(cls, raw: Any) -> IndexedTaskState | None:
        """
        Restore a checkpoint, or None when there is none.

        A status missing or unknown, or a result or XCom value serde fails to restore, raises
        :class:`CheckpointDeserializationError`: a class off the allow-list (``ImportError``), one it
        has no deserializer for or whose constructor refuses the data (``TypeError``), a pydantic
        model that changed since the checkpoint was written (``ValidationError``, a ``ValueError``),
        or whatever else a class raises. Refused once, it is refused on every retry. ``raw`` is
        already read, so nothing transient can fail here, and every failure is taken as a refusal.
        """
        if not isinstance(raw, Mapping):
            return None
        try:
            status = TaskInstanceState(raw["status"])
            result = serde_deserialize(raw.get("result"))
            xcoms = (
                {key: serde_deserialize(value) for key, value in raw["xcoms"].items()}
                if raw.get("xcoms")
                else None
            )
        except Exception as e:
            raise CheckpointDeserializationError(str(e)) from e
        return cls(
            status=status,
            result=result,
            outlet_events=raw.get("outlet_events"),
            fingerprint=raw.get("fingerprint"),
            try_number=raw.get("try_number", 0),
            xcoms=xcoms,
            outlets=raw.get("outlets"),
            unreported=raw.get("unreported") is True,
        )


class IndexedTaskInstance(RuntimeTaskInstance):
    """
    Indexed task instance to run a mapped operator.

    It shares the parent task instance's identity, so what an iteration pushes or stores lands in
    the parent's scope, suffixed with the index so that iterations never overwrite each other:
    XComs through :meth:`xcom_push`, task state through :attr:`task_state_store`. Reading back
    follows the same rule: :meth:`xcom_pull` of the iteration's own XComs adds the index, a pull
    from another task does not, as the store's accessor adds it to every key of its own. The
    operator's own checkpoints go to the parent's store unsuffixed, a round at a time (see
    ``CheckpointBatches`` in ``airflow.sdk.definitions.iterableoperator``).
    """

    index: int
    parent_task_state_store: TaskStateStoreAccessor
    input_fingerprint: str | None = None
    # The XComs the indexed task pushed other than its return value, by their key before the index
    # suffix: kept in memory while it runs and written once, with its SUCCESS checkpoint.
    pushed_xcoms: dict[str, Any] = Field(default_factory=dict)
    # The return value the indexed task pushed itself (``ti.xcom_push("return_value", ...)``): the
    # checkpoint keeps it when execute returns None, as nothing else would push it again on a retry.
    pushed_return_value: Any = None
    # The params processed for this index's operator when they differ from the iterated task's:
    # the index iterates ``params``, or the operator set its own. None when the parent's apply.
    own_params: dict[str, Any] | None = None
    # The asset keys of the context (inlets, outlets and their accessors, built) for this index's
    # operator when its ``__init__`` changed the iterated task's inlets or outlets. None when the
    # parent's apply.
    own_assets: dict[str, Any] | None = None

    @classmethod
    def create_indexed_task(
        cls, *, context: Context, index: int, operator: BaseOperator, input_fingerprint: str | None = None
    ) -> IndexedTaskInstance:
        """
        Create the runtime instance for one index of an iterated task from the parent's context.

        The instance shares the parent task instance's identity (id, run, map index, try number and
        retry budget), so XComs and task state land in the parent's scope, and carries the unmapped
        operator for that index. The budget is the parent's ``max_tries`` rather than the operator's
        ``retries``: a manual clear raises it, and it is the parent Airflow retries. The parent's
        state store comes from the context, the same accessor the operator's
        checkpoints use. ``model_construct`` skips Pydantic validation on purpose: one instance is built per
        indexed task, and the parent was validated already, so only the index needs checking here.
        """
        if index < 0:
            raise ValueError(f"IndexedTaskInstance requires index >= 0, got {index}")
        parent = context["ti"]
        # Every field the parent holds: its identity (an iteration's XComs and state belong to the task
        # instance that runs it), and whatever a field added to the task instance later carries, such as
        # the bundle the virtualenv operators put on the path. Only what an iteration has of its own
        # is set here.
        inherited: dict[str, Any] = {
            name: value
            for name in RuntimeTaskInstance.model_fields
            if (value := getattr(parent, name, NOTSET)) is not NOTSET
        }
        own: dict[str, Any] = {
            "parent_task_state_store": context["task_state_store"],
            "dag_id": operator.dag_id,
            "index": index,
            "input_fingerprint": input_fingerprint,
            "state": TaskInstanceState.SCHEDULED.value,
            "end_date": None,
            "rendered_map_index": None,
            # Its task comes from a MappedOperator, as a mapped task instance's does. ``map_index`` is
            # not set: it stays the parent's, the task instance the server knows, under which the
            # iteration's XComs and state are kept; ``index`` tells the iterations apart.
            "is_mapped": True,
            "task": operator,
        }
        return cls.model_construct(
            **(inherited | own),
            # The dag run, logical date and the rest the server sent for the task instance that
            # runs this iteration: its template context, get_previous_ti() and the like read them.
            _ti_context_from_server=getattr(parent, "_ti_context_from_server", None),
        )

    def xcom_push(
        self,
        key: str,
        value: Any,
    ):
        super().xcom_push(key=f"{key}_{self.index}", value=value)
        self._record_push(key, value)

    async def axcom_push(
        self,
        key: str,
        value: Any,
    ):
        await super().axcom_push(key=f"{key}_{self.index}", value=value)
        self._record_push(key, value)

    def _record_push(self, key: str, value: Any) -> None:
        # The return value has its own slot on the checkpoint and is published by the operator.
        if key == BaseXCom.XCOM_RETURN_KEY:
            self.pushed_return_value = value
        else:
            self.pushed_xcoms[key] = value

    def _own_key(self, task_ids: str | Iterable[str] | None, dag_id: str | None, key: str) -> str:
        """
        Suffix ``key`` with the index for a pull of this iteration's own XComs.

        What :meth:`xcom_push` wrote under ``<key>_<index>`` is read back under the same name when
        the pull names no task or this task instance's own (in its own DAG); a pull from another
        task, or from several, keeps its key, since those XComs carry no index.
        """
        own_task = task_ids is None or task_ids == self.task_id
        own_dag = dag_id is None or dag_id == self.dag_id
        return f"{key}_{self.index}" if own_task and own_dag else key

    def xcom_pull(
        self,
        task_ids: str | Iterable[str] | None = None,
        dag_id: str | None = None,
        key: str = BaseXCom.XCOM_RETURN_KEY,
        include_prior_dates: bool = False,
        *,
        map_indexes: int | Iterable[int] | None | ArgNotSet = NOTSET,
        default: Any = None,
        run_id: str | None = None,
    ) -> Any:
        return super().xcom_pull(
            task_ids=task_ids,
            dag_id=dag_id,
            key=self._own_key(task_ids, dag_id, key),
            include_prior_dates=include_prior_dates,
            map_indexes=map_indexes,
            default=default,
            run_id=run_id,
        )

    async def axcom_pull(
        self,
        task_ids: str | Iterable[str] | None = None,
        dag_id: str | None = None,
        key: str = BaseXCom.XCOM_RETURN_KEY,
        include_prior_dates: bool = False,
        *,
        map_indexes: int | Iterable[int] | None | ArgNotSet = NOTSET,
        default: Any = None,
        run_id: str | None = None,
    ) -> Any:
        return await super().axcom_pull(
            task_ids=task_ids,
            dag_id=dag_id,
            key=self._own_key(task_ids, dag_id, key),
            include_prior_dates=include_prior_dates,
            map_indexes=map_indexes,
            default=default,
            run_id=run_id,
        )

    @cached_property
    def task_state_store(self) -> TaskStateStoreAccessor:  # type: ignore[override]
        """The parent's store seen from this iteration: keys are suffixed with the index."""
        return IndexedTaskStateStoreAccessor(self.parent_task_state_store, self.index)

    def context_for(self, context: Context, *, outlet_events: OutletEventAccessors | None = None) -> Context:
        """
        Return the parent's context as this indexed task sees it.

        A clone of ``context`` with this task instance under ``ti`` and ``task_instance``, its
        unmapped operator under ``task``, its :attr:`own_params` under ``params`` and its
        :attr:`own_assets` under the asset keys when it has them, and its indexed view of the store
        under ``task_state_store``: the keys ``context_update_for_unmapped`` sets for a mapped task
        instance, and the store next to them, so that a template and ``execute`` read the same
        values. Without params or assets of its own, the parent's, copied by ``clone_context``,
        are this task's. The one
        place these keys are listed: :meth:`IndexedTaskRunner.indexed_context` builds the context
        the task runs in from it, and ``IndexedTaskUnmapper.unmap`` the one its
        templates are rendered against. ``outlet_events`` is swapped when given, for the run;
        before it, nothing is emitted and the parent's accessor stays.
        """
        if self.own_params is not None:
            # Its own params replace the parent's, so clone_context need not deep-copy those first.
            context = cast("Context", {**context, "params": {}})
        indexed: Context = {
            **clone_context(context),
            "ti": self,
            "task_instance": self,
            "task": self.task,
            "task_state_store": self.task_state_store,
        }
        if self.own_params is not None:
            indexed["params"] = copy.deepcopy(self.own_params)
        if self.own_assets is not None:
            indexed.pop("asset_state_store", None)
            indexed.update(cast("Context", self.own_assets))
        if outlet_events is not None:
            indexed["outlet_events"] = outlet_events
        return indexed

    @property
    def is_async(self) -> bool:
        return self.task.is_async

    @property
    def is_eligible_to_retry(self) -> bool:
        """
        Whether Airflow runs the parent again after this attempt fails.

        The API server's own answer for the parent when it sent one (``should_retry``), which is what
        the runner goes by, so the callbacks of an iteration agree with what happens to the task
        instance. Without it, the rule the server applies in the common case: attempts left.
        """
        if (from_server := self._ti_context_from_server) is not None:
            return bool(from_server.should_retry)
        return self.max_tries != 0 and self.try_number <= self.max_tries

    @property
    def do_xcom_push(self) -> bool:
        return self.task.do_xcom_push

    def export_context_to_env(self, context: Context) -> None:
        """
        Leave ``os.environ`` alone.

        The indexed tasks of an iterated task run concurrently in one process, so their updates
        would race, and the iterated task exported the same values before they started.
        """

    def enforces_execution_timeout(self) -> bool:
        """
        Do not: the iterated task's own ``execution_timeout`` caps every indexed task.

        An indexed task runs in a worker thread, where ``TimeoutPosix`` cannot fire, and the
        iterated task already set the supervisor's timeout; sending ``SetExecutionTimeout``
        again per indexed task would restart the supervisor's deadline at the last one started.
        """
        return False


class IndexedOperatorRegister(Protocol):
    """Where an indexed task's operator is noted while its code runs, so that a kill reaches it."""

    def register(self, operator: BaseOperator) -> None: ...

    def unregister(self, operator: BaseOperator) -> None: ...


class IndexedTaskRunner(LoggingMixin):
    """
    Run one indexed task of an iterated task: its operator, against its own view of the context.

    Named apart from Airflow's executors, which schedule task instances, and from the task runner
    process, which runs the parent: this runs one index inside that process, sync or async.
    """

    def __init__(
        self,
        task_instance: IndexedTaskInstance,
        register: IndexedOperatorRegister | None = None,
        outlet_events: OutletEventAccessors | None = None,
    ):
        """
        Run the operator of one indexed task.

        :param outlet_events: The accessor the indexed task's asset events are collected in, its own
            so they can be checkpointed and merged apart from its siblings'. Created here when not
            given; the caller reads it back through :attr:`outlet_events` after the run.
        :param register: Optional register the operator is entered in while its code runs (see
            :meth:`in_flight`), so that IterableOperator.on_kill() can reach whichever indexed
            tasks are in flight; the iterated task's ``IterationState``.
        """
        super().__init__()
        self.task_instance = task_instance
        self.outlet_events = outlet_events if outlet_events is not None else OutletEventAccessors()
        self._result: Any | None = None
        self._start_time: float | None = None
        self._context: Context | None = None
        self._register = register
        #: The exception this indexed task failed with, noted by __exit__ and reported by
        #: :meth:`report_failure` once the whole task's fate is known.
        self.failure: BaseException | None = None
        #: Whether the ``AirflowTaskTimeout`` this indexed task ended with was raised by its operator
        #: off the main thread, where the parent's limit never strikes; see :meth:`in_flight`.
        self.timed_out_on_its_own = False
        self._cancelled = False

    def merge_outlet_events_into(self, target: OutletEventAccessorsProtocol) -> None:
        """
        Fold the outlet asset events this indexed task recorded into the parent's ``target``.

        Called right after the indexed task succeeds, on the IterableOperator's shared
        ``context["outlet_events"]``. A task instance sends one event per asset, so indexed tasks
        that emit to the same asset end up in that one event: ``extra`` keeps what the last one to
        finish wrote, while partition keys and alias events accumulate. ``.expand()`` sends one
        event per mapped task instance instead; the docs page says so in its comparison table.
        """
        for asset_or_alias, accessor in self.outlet_events.items():
            target_accessor = target[asset_or_alias]
            target_accessor.extra.update(accessor.extra)
            target_accessor.asset_alias_events.extend(accessor.asset_alias_events)
            target_accessor.partition_keys.update(accessor.partition_keys)

    def cancel(self) -> None:
        """
        Note that the coroutine waiting for this sync indexed task was cancelled.

        Its thread may go on, but the task gets no checkpoint from here on, and no report either:
        the next attempt runs it again and reports it then. Best effort: a thread already past the
        check in its exit still notes a failure.
        """
        self._cancelled = True

    @property
    def cancelled(self) -> bool:
        """Whether :meth:`cancel` was called: the indexed task's exit then notes nothing."""
        return self._cancelled

    @property
    def dag_id(self) -> str:
        return self.task_instance.dag_id

    @property
    def task_id(self) -> str:
        return self.task_instance.task_id

    @property
    def task_index(self) -> int:
        return self.task_instance.index

    @property
    def operator(self) -> BaseOperator:
        return self.task_instance.task

    @property
    def is_async(self) -> bool:
        return self.task_instance.is_async

    @contextmanager
    def indexed_context(self, context: Context) -> Generator[Context, None, None]:
        """
        Enter the parent's context as this indexed task sees it.

        Yields the task instance's :meth:`IndexedTaskInstance.context_for` view of the parent's
        context with this runner's own outlet events, remembered on the runner and made the
        current context for the duration of the block, so user code reads the indexed task's
        unmapped operator under ``context["task"]``, not the IterableOperator. The parent's
        context is left untouched: every indexed task shares it, so each one reads and changes a
        copy of its own.
        """
        indexed_context = self.task_instance.context_for(context, outlet_events=self.outlet_events)
        self._context = indexed_context
        with set_indexed_context(indexed_context):
            yield indexed_context

    @contextmanager
    def in_flight(self) -> Generator[None, None, None]:
        """
        Register the operator as running for exactly as long as its code runs.

        Entered by :meth:`run` and :meth:`arun`, so in the worker thread or coroutine that executes
        the operator: a sync operator stays registered while its thread is still inside ``execute``,
        even after the coroutine waiting for it was cancelled, and ``IterableOperator.on_kill`` can
        reach it. The operator the parent's execution timeout strikes stays registered as well:
        the timeout lands on the main thread, where the loop runs async operators, and its
        ``on_kill`` must not run there, where a synchronous SDK call would hold up the loop, and every
        indexed task on it, for its round trip, so ``IterationRun.run`` kills it off the loop
        thread with the others once the timeout has unwound. ``TimeoutPosix`` raises on the main
        thread only, so an ``AirflowTaskTimeout`` on a worker thread was raised by the operator
        itself (a hook that gave up waiting): that is this indexed task's own failure, noted as
        :attr:`timed_out_on_its_own`, and the operator is unregistered like any other. An async
        operator runs on the main thread, so one that raises ``AirflowTaskTimeout`` itself cannot be
        told apart from the parent's timeout and is taken for it, a limitation the docs name.
        """
        if self._register is not None:
            self._register.register(self.operator)
        struck_by_the_parent = False
        try:
            yield
        except AirflowTaskTimeout:
            self.timed_out_on_its_own = threading.current_thread() is not threading.main_thread()
            struck_by_the_parent = not self.timed_out_on_its_own
            raise
        finally:
            if self._register is not None and not struck_by_the_parent:
                self._register.unregister(self.operator)

    def run(self, context: Context):
        """Run the operator synchronously against this indexed task's own view of ``context``."""
        with self.in_flight(), self.indexed_context(context) as indexed_context:
            return _TaskRunner.run(self.task_instance, indexed_context, self.log)

    async def arun(self, context: Context):
        """Run the async operator against this indexed task's own view of ``context``."""
        with self.in_flight(), self.indexed_context(context) as indexed_context:
            return await _execute_async_task(indexed_context, self.task_instance, self.log)

    @property
    def elapsed(self) -> float:
        """Seconds since this indexed task started running, 0.0 before it has."""
        if self._start_time is None:
            return 0.0
        return time.monotonic() - self._start_time

    def __enter__(self):
        self._start_time = time.monotonic()

        if self.log.isEnabledFor(logging.INFO):
            self.log.info(
                "Running attempt %s of %s for %s with index %s in %s mode.",
                self.task_instance.try_number,
                self.task_instance.max_tries + 1,
                self.task_instance.task_id,
                self.task_index,
                "async" if self.is_async else "sync",
            )
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        if self._cancelled:
            return None
        if exc_value:
            # Cancelled because the task is stopping, for a reason another iteration raised: this
            # iteration neither failed nor will be retried on its own account, so it gets no state
            # and no callback. The iteration that stopped the task reports its own outcome.
            if isinstance(exc_value, CancelledError):
                raise exc_value
            # A skip is reported by report_skip() once its checkpoint is written, like a success.
            if isinstance(exc_value, AirflowSkipException):
                raise exc_value
            # A failure is only noted here. Whether it is retried is the whole task's fate, which
            # the other iterations decide too (a sibling's AirflowFailException fails it without a
            # retry), so IterableOperator reports it through report_failure() once all have run.
            self.log.error(
                "Task instance %s for %s failed on attempt %s in %.2f seconds due to: %s",
                self.task_index,
                self.task_instance.task_id,
                self.task_instance.try_number,
                self.elapsed,
                exc_value,
            )
            self.failure = exc_value
            raise exc_value

        # The state and the success callback follow once the checkpoint is written: report_success().
        if self.log.isEnabledFor(logging.INFO):
            self.log.info(
                "Task instance %s for %s finished successfully on attempt %s in %.2f seconds",
                self.task_index,
                self.task_instance.task_id,
                self.task_instance.try_number,
                self.elapsed,
            )

    def fail_after_its_run(self, exception: BaseException) -> None:
        """
        Note a failure that came after the operator returned, such as a result that cannot be pushed.

        ``__exit__`` saw no exception then, so nothing was noted for :meth:`report_failure`, and the
        indexed task would get neither a retry nor a failure callback.
        """
        self.failure = exception

    def adopt_context(self, context: Context) -> None:
        """
        Give a replayed indexed task the context its callbacks run against.

        A retry replays an indexed task from its checkpoint without running it, so the runner never
        entered :meth:`indexed_context`. When its callback has still to run, it gets the same view
        of the parent's context the run would have given it.
        """
        self._context = self.task_instance.context_for(context, outlet_events=self.outlet_events)

    def report_success(self) -> None:
        """
        Report this indexed task as succeeded: its state, ``end_date`` and ``on_success_callback``.

        Called by ``IndexedTaskLifecycle`` once the SUCCESS outcome is recorded and the result is
        pushed, where the indexed task's code ran: the callback speaks for work a retry will not
        run again, and can read the result. An attempt that ends before the callback ran leaves the
        outcome marked as not reported (see ``IndexedTaskState.unreported``), and the retry that
        replays the indexed task reports it.
        """
        self.task_instance.end_date = datetime.now(tz=UTC)
        self.task_instance.state = TaskInstanceState.SUCCESS
        self._run_callbacks("on_success_callback")

    def report_skip(self) -> None:
        """Report this indexed task as skipped: its state, ``end_date`` and ``on_skipped_callback``, once its SKIPPED checkpoint is written."""
        self.task_instance.end_date = datetime.now(tz=UTC)
        self.task_instance.state = TaskInstanceState.SKIPPED
        self._run_callbacks("on_skipped_callback")

    def report_failure(self, task_will_retry: bool) -> None:
        """
        Report this indexed task's failure as what happens to the whole task.

        Called once every iteration has run, so the state and the callback agree with the task:
        ``UP_FOR_RETRY`` and ``on_retry_callback`` when it is retried, ``FAILED`` and
        ``on_failure_callback`` otherwise.
        """
        self.task_instance.end_date = datetime.now(tz=UTC)
        if task_will_retry:
            self.task_instance.state = TaskInstanceState.UP_FOR_RETRY
        else:
            self.task_instance.state = TaskInstanceState.FAILED
        if self._context is not None:
            # The indexed context was cloned before the runner set the task's own "exception", so it
            # is set here: each callback gets its indexed task's error, as each mapped task
            # instance's does under .expand().
            self._context["exception"] = self.failure
        self._run_callbacks("on_retry_callback" if task_will_retry else "on_failure_callback")

    def report_reschedule(self) -> None:
        """
        Report this indexed task's failure as a reschedule of the whole task, by its retry policy.

        ``UP_FOR_RESCHEDULE`` and no callback: the runner fires none for a task it reschedules, and
        the task runs again under the same try number.
        """
        self.task_instance.end_date = datetime.now(tz=UTC)
        self.task_instance.state = TaskInstanceState.UP_FOR_RESCHEDULE

    def _run_callbacks(
        self,
        kind: Literal[
            "on_failure_callback", "on_success_callback", "on_retry_callback", "on_skipped_callback"
        ],
    ) -> None:
        """
        Run the indexed task's ``kind`` callbacks against its own context, made the current one.

        The reports run after :meth:`indexed_context` was left, so without this ``get_current_context()``
        inside a callback would give the parent's context, not the one the callback is handed. Nothing
        runs for an indexed task that never entered its context, and nothing is set up for an operator
        without a callback of that ``kind``, which is every indexed task of most runs.
        """
        if self._context is None or not getattr(self.task_instance.task, kind):
            return
        with set_indexed_context(self._context):
            _run_task_state_change_callbacks(self.task_instance.task, kind, self._context, self.log)


def _xcom_push(
    ti: RuntimeTaskInstance,
    key: str,
    value: Any,
    *,
    mapped_length: int | None = None,
) -> None:
    """Push a XCom for ``ti`` through the configured XCom backend."""
    # Private function, as we don't want to expose the ability to manually set `mapped_length` to SDK
    # consumers

    if isinstance(value, XComIterable) and not value.is_produced_by(ti):
        # Passed on by a task that received it: see XComIterable.is_produced_by.
        value = list(value)

    if not is_stored_through_backend(key):
        _xcom_push_to_db(ti, key, value)
        return

    XCom._push(ti, key, value, dag_result=ti.task.returns_dag_result, mapped_length=mapped_length)


async def _axcom_push(
    ti: RuntimeTaskInstance,
    key: str,
    value: Any,
    *,
    mapped_length: int | None = None,
) -> None:
    """Push a XCom for ``ti`` through the configured XCom backend."""
    # Private function, as we don't want to expose the ability to manually set `mapped_length` to SDK
    # consumers

    if isinstance(value, XComIterable) and not value.is_produced_by(ti):
        # Passed on by a task that received it: see XComIterable.is_produced_by.
        value = [item async for item in value]

    await XCom._apush(ti, key, value, dag_result=ti.task.returns_dag_result, mapped_length=mapped_length)


def _xcom_push_to_db(ti: RuntimeTaskInstance, key: str, value: Any) -> None:
    """Push a XCom directly to metadata DB, bypassing custom xcom_backend."""
    XCom._set_xcom_in_db(
        key=key,
        value=value,
        dag_id=ti.dag_id,
        task_id=ti.task_id,
        run_id=ti.run_id,
        map_index=ti.map_index,
    )


def _maybe_reschedule_startup_failure(
    *,
    ti_context: TIRunContext,
    log: Logger,
) -> None:
    """
    Attempt to reschedule the task when a startup failure occurs.

    This does not count as a retry. If the reschedule limit is exceeded, this function
    returns and the caller should fail the task.
    """
    missing_dag_retries = conf.getint("workers", "missing_dag_retries", fallback=3)
    missing_dag_retry_delay = conf.getint("workers", "missing_dag_retry_delay", fallback=60)

    reschedule_count = int(getattr(ti_context, "task_reschedule_count", 0) or 0)
    if missing_dag_retries > 0 and reschedule_count < missing_dag_retries:
        raise AirflowRescheduleException(
            reschedule_date=datetime.now(tz=UTC) + timedelta(seconds=missing_dag_retry_delay)
        )

    log.error(
        "Startup reschedule limit exceeded",
        reschedule_count=reschedule_count,
        max_reschedules=missing_dag_retries,
    )


def _register_deserialization_allowed_classes(dag, log: Logger) -> None:
    """
    Register every operator-declared XCom model class in the deserialization allow-list.

    Runs once per task-run startup, walking the whole DAG, so a consumer task can
    deserialize a producer's structured output even though only the producer
    constructs the value. Each operator returns the values of the fields it declares
    (``deserialization_allowed_values``): a plain operator reads its attributes, a
    mapped one its partial kwargs, an iterated one asks the operator it iterates.
    That works regardless of how the Dag was loaded -- a fresh parse, or a cache that
    reconstructs operators without running ``__init__``.

    Failures to register a single class are logged and skipped rather than failing
    task startup; a genuinely undeserializable declaration surfaces later as the
    normal allow-list ImportError at consume time.
    """
    for op in dag.tasks:
        for value in op.deserialization_allowed_values():
            if value is None:
                continue
            for model_cls in iter_pydantic_models(value):
                try:
                    allow_class(model_cls)
                except ValueError as exc:
                    log.warning(
                        "Skipping XCom deserialization registration for a model class",
                        task_id=op.task_id,
                        error=str(exc),
                    )


def _find_native_dag_importer(
    path: str, bundle_name: str, *, registry: DagImporterRegistry | None = None
) -> CoordinatorDagImporter | None:
    """Return the coordinator Dag importer that claims *path*, so that a Lang-SDK runtime parses it."""
    try:
        return find_claiming_importer(path, bundle_name, registry=registry)
    except Exception:
        # Building the Dag bag reports a broken importer configuration.
        return None


def _fail_lang_sdk_task(what: StartupDetails, coordinator_classpath: str, log: Logger) -> NoReturn:
    """Fail a task of a native Lang-SDK Dag without retries: running it again cannot help."""
    log.error(
        "This task belongs to a native Lang-SDK Dag and cannot run in Python. Give the Dag's tasks "
        "their own queue and route it to a %s in [sdk] queue_to_coordinator",
        coordinator_classpath.rsplit(".", 1)[-1],
        dag_id=what.ti.dag_id,
        task_id=what.ti.task_id,
        queue=what.ti.queue,
        path=what.dag_rel_path,
    )
    try:
        SUPERVISOR_COMMS.send(TaskState(state=TaskInstanceState.FAILED, end_date=datetime.now(tz=UTC)))
    except Exception:
        log.exception("Failed to report terminal task state to supervisor", state=TaskInstanceState.FAILED)
        sys.exit(1)
    sys.exit(0)


def check_xcom_backend_supports_loops(dag) -> None:
    if not is_legacy_xcom_backend(XCom):
        return
    if not any(isinstance(group, LoopTaskGroup) for group in dag.task_group.get_task_group_dict().values()):
        return
    raise build_loop_error(XCom, f"Dag {dag.dag_id!r}")


def parse_bundle_dag_file(
    dag_absolute_path: str,
    bundle_path: Path,
    bundle_name: str | None,
    *,
    importer_registry: DagImporterRegistry | None = None,
) -> BundleDagBag:
    """Parse a Dag file of a bundle, for a task or a callback to find its Dag in."""
    # TODO: Task-SDK:
    # Using BundleDagBag here is about 98% wrong, but it'll do for now
    from airflow.dag_processing.dagbag import BundleDagBag

    if importer_registry is None and bundle_name is not None:
        importer_registry = get_bundle_importer_registry(bundle_name)

    return BundleDagBag(
        dag_folder=dag_absolute_path,
        safe_mode=False,
        load_op_links=False,
        bundle_path=bundle_path,
        bundle_name=bundle_name,
        importer_registry=importer_registry,
    )


def load_dag_task(
    bundle_info: BundleInfo, dag_rel_path: str, dag_id: str, task_id: str
) -> BaseOperator | MappedOperator:
    """
    Import the Dag file at *dag_rel_path* from its pinned bundle, and return task *task_id* of Dag *dag_id*.

    The Python sidecar uses this to resolve the arguments of a Python Dag's mapped stub task. It registers
    the Dag's XCom model classes as :func:`parse` does, so the sidecar reads a structured upstream output.

    :raises LookupError: if the file declares no such Dag or task.
    """
    bundle_instance = initialize_ti_bundle(bundle_info)
    bag = parse_bundle_dag_file(
        os.fspath(Path(bundle_instance.path, dag_rel_path)), bundle_instance.path, bundle_info.name
    )
    if (dag := bag.dags.get(dag_id)) is None:
        message = f"Dag {dag_id!r} is not in {dag_rel_path!r}"
        if bag.import_errors:
            message += "; importing it failed: " + "\n".join(bag.import_errors.values())
        raise LookupError(message)
    task = dag.task_dict.get(task_id)
    if not isinstance(task, (BaseOperator, MappedOperator)):
        raise LookupError(f"Task {task_id!r} is not in Dag {dag_id!r}")
    _register_deserialization_allowed_classes(dag, log)
    return task


@detail_span("parse")
def parse(what: StartupDetails, log: Logger) -> RuntimeTaskInstance:
    bundle_info = what.bundle_info
    bundle_prepare_start = time.monotonic()
    bundle_instance = initialize_ti_bundle(bundle_info)
    bundle_prepare_ms = int((time.monotonic() - bundle_prepare_start) * 1000)

    dag_absolute_path = os.fspath(Path(bundle_instance.path, what.dag_rel_path))
    importer_registry = get_bundle_importer_registry(bundle_info.name)
    if (
        importer := _find_native_dag_importer(dag_absolute_path, bundle_info.name, registry=importer_registry)
    ) is not None:
        _fail_lang_sdk_task(what, importer.coordinator_classpath, log)

    dag_file_parse_start = time.monotonic()
    bag = parse_bundle_dag_file(
        dag_absolute_path, bundle_instance.path, bundle_info.name, importer_registry=importer_registry
    )
    dag_file_parse_ms = int((time.monotonic() - dag_file_parse_start) * 1000)
    if TYPE_CHECKING:
        assert what.ti.dag_id

    try:
        dag = bag.dags[what.ti.dag_id]
    except KeyError:
        log.error(
            "Dag not found during start up", dag_id=what.ti.dag_id, bundle=bundle_info, path=what.dag_rel_path
        )
        _maybe_reschedule_startup_failure(ti_context=what.ti_context, log=log)
        sys.exit(1)

    # install_loader()

    try:
        task = dag.task_dict[what.ti.task_id]
    except KeyError:
        log.error(
            "Task not found in Dag during start up",
            dag_id=dag.dag_id,
            task_id=what.ti.task_id,
            bundle=bundle_info,
            path=what.dag_rel_path,
        )
        _maybe_reschedule_startup_failure(ti_context=what.ti_context, log=log)
        sys.exit(1)

    if not isinstance(task, (BaseOperator, MappedOperator)):
        raise TypeError(
            f"task is of the wrong type, got {type(task)}, wanted {BaseOperator} or {MappedOperator}"
        )

    check_xcom_backend_supports_loops(dag)

    # Register operator-declared XCom model classes (e.g. ``output_type``) for
    # the whole DAG so this task can deserialize structured output produced by
    # any other task -- including mapped producers and DAGs loaded from a cache
    # that bypasses operator ``__init__``.
    _register_deserialization_allowed_classes(dag, log)

    # Surface the post-RUNNING startup breakdown so support engineers and DAG authors can
    # attribute apparent slow startup to bundle prep (Airflow-side, e.g. git fetch) vs.
    # DAG file parse (user code). Emitted before return so it lands in the task log.
    # Under `run_as_user` impersonation, parse() runs once pre-sudo and again post-sudo,
    # so this event fires twice for those tasks -- the two entries show impersonation overhead.
    log.info(
        "Worker startup parse complete",
        bundle_name=bundle_info.name,
        bundle_version=bundle_info.version,
        dag_file=what.dag_rel_path,
        dag_id=what.ti.dag_id,
        bundle_prepare_ms=bundle_prepare_ms,
        dag_file_parse_ms=dag_file_parse_ms,
    )
    return RuntimeTaskInstance.model_construct(
        **what.ti.model_dump(exclude_unset=True),
        task=task,
        bundle_instance=bundle_instance,
        _ti_context_from_server=what.ti_context,
        max_tries=what.ti_context.max_tries,
        start_date=what.start_date,
        state=TaskInstanceState.RUNNING,
        sentry_integration=what.sentry_integration,
    )


# This global variable will be used by Connection/Variable/XCom classes, or other parts of the task's execution,
# to send requests back to the supervisor process.
#
# Why it needs to be a global:
# - Many parts of Airflow's codebase (e.g., connections, variables, and XComs) may rely on making dynamic requests
#   to the parent process during task execution.
# - These calls occur in various locations and cannot easily pass the `CommsDecoder` instance through the
#   deeply nested execution stack.
# - By defining `SUPERVISOR_COMMS` as a global, it ensures that this communication mechanism is readily
#   accessible wherever needed during task execution without modifying every layer of the call stack.
SUPERVISOR_COMMS: CommsDecoder[ToTask, ToSupervisor]

# True while code serves an in-process supervisor request (dag.test()). That code acts as
# the server side, so get_supervisor_comms() returns None there. Other task threads are unaffected.
_supervisor_comms_hidden: contextvars.ContextVar[bool] = contextvars.ContextVar(
    "_supervisor_comms_hidden", default=False
)


def get_supervisor_comms() -> CommsDecoder[ToTask, ToSupervisor] | None:
    """
    Return the comms to the supervisor, or ``None``.

    ``None`` outside a task execution context and inside :func:`hide_supervisor_comms`. Code that
    decides whether it runs inside a task should ask this instead of checking for ``SUPERVISOR_COMMS``.
    """
    if _supervisor_comms_hidden.get():
        return None
    return globals().get("SUPERVISOR_COMMS")


@contextmanager
def hide_supervisor_comms() -> Iterator[None]:
    """Hide the comms from the code run inside this block, and only from it."""
    token = _supervisor_comms_hidden.set(True)
    try:
        yield
    finally:
        _supervisor_comms_hidden.reset(token)


# State machine!
# 1. Start up (receive details from supervisor)
# 2. Execution (run task code, possibly send requests)
# 3. Shutdown and report status


def get_startup_details() -> StartupDetails:
    # The parent sends us a StartupDetails message un-prompted. After this, every single message is only sent
    # in response to us sending a request.

    if os.environ.get("_AIRFLOW__REEXECUTED_PROCESS") == "1" and (
        msgjson := os.environ.get("_AIRFLOW__STARTUP_MSG")
    ):
        # Clear any Kerberos replace cache if there is one, so new process can't reuse it.
        os.environ.pop("KRB5CCNAME", None)
        # entrypoint of re-exec process

        msg: StartupDetails = TypeAdapter(StartupDetails).validate_json(msgjson)
        reinit_supervisor_comms()

        # We delay this message until _after_ we've got the logging re-configured, otherwise it will show up
        # on stdout
        log.debug("Using serialized startup message from environment", msg=msg)
    else:
        # normal entry point
        msg = SUPERVISOR_COMMS._get_response()  # type: ignore[assignment]

        if not isinstance(msg, StartupDetails):
            raise RuntimeError(f"Unhandled startup message {type(msg)} {msg}")
    return msg


@detail_span("startup")
def startup(msg: StartupDetails) -> tuple[RuntimeTaskInstance, Context, Logger]:
    # setproctitle causes issue on Mac OS: https://github.com/benoitc/gunicorn/issues/3021
    os_type = sys.platform
    if os_type == "darwin":
        log.debug("Mac OS detected, skipping setproctitle")
    else:
        from setproctitle import setproctitle

        setproctitle(f"airflow worker -- {msg.ti.id}")

    # Bind TI identifiers so every subsequent log line from this worker process
    # carries ti_id, enabling single-grep lifecycle reconstruction across components.
    bind_contextvars(
        ti_id=str(msg.ti.id),
        dag_id=msg.ti.dag_id,
        task_id=msg.ti.task_id,
        run_id=msg.ti.run_id,
        try_number=msg.ti.try_number,
        map_index=msg.ti.map_index,
    )

    try:
        get_listener_manager().hook.on_starting(component=TaskRunnerMarker())
    except Exception:
        log.exception("error calling listener", hook="on_starting")

    set_current_team_name(msg.ti_context.dag_run.team_name)

    with _airflow_parsing_context_manager(dag_id=msg.ti.dag_id, task_id=msg.ti.task_id):
        ti = parse(msg, log)
    log.debug("Dag file parsed", file=msg.dag_rel_path)

    run_as_user = getattr(ti.task, "run_as_user", None) or conf.get(
        "core", "default_impersonation", fallback=None
    )

    if os.environ.get("_AIRFLOW__REEXECUTED_PROCESS") != "1" and run_as_user and run_as_user != getuser():
        # enters here for re-exec process
        os.environ["_AIRFLOW__REEXECUTED_PROCESS"] = "1"
        # store startup message in environment for re-exec process
        os.environ["_AIRFLOW__STARTUP_MSG"] = msg.model_dump_json()
        os.set_inheritable(SUPERVISOR_COMMS.socket.fileno(), True)

        # Import main directly from the module instead of re-executing the file.
        # This ensures that when other parts modules import
        # airflow.sdk.execution_time.task_runner, they get the same module instance
        # with the properly initialized SUPERVISOR_COMMS global variable.
        # If we re-executed the module with `python -m`, it would load as __main__ and future
        # imports would get a fresh copy without the initialized globals.
        rexec_python_code = "from airflow.sdk.execution_time.task_runner import main; main()"
        cmd = ["sudo", "-E", "-H", "-u", run_as_user, sys.executable, "-c", rexec_python_code]
        log.info(
            "Running command",
            command=cmd,
        )
        os.execvp("sudo", cmd)

        # ideally, we should never reach here, but if we do, we should return None, None, None
        return None, None, None

    return ti, ti.get_template_context(), log


def _serialize_template_field(
    template_field: Any, name: str
) -> str | dict | list | int | float | bool | None:
    """
    Return a serializable representation of the templated field.

    The walk has two responsibilities:

    1. **Make the template_field JSON-encodable** — every container is rebuilt
       with primitive leaves (str/int/float/bool/None), tuples and sets are
       flattened to lists, and unsupported objects fall through to ``str()``
       so ``json.dumps`` never raises on the result.
    2. **Keep the output deterministic across parses** — callables are replaced
       with their qualified name (never the default ``<function ... at 0x...>``
       repr), dicts are key-sorted, and (frozen)sets are sorted by element so
       the same input always produces the same string.

    Uses the SDK secrets masker to redact secrets in the serialized output.
    """
    from airflow.sdk._shared.module_loading import qualname
    from airflow.sdk._shared.secrets_masker import redact

    def normalize_dict_key(key) -> str:
        """Normalize a dict key to a serialized string type."""
        # Serialized template_field keys must all be strings, not a mix of types, so that
        # downstream json.dumps(..., sort_keys=True) does not raise on mixed-type keys.
        return str(serialize_object(key))

    def serialize_object(obj):
        """Recursively rewrite ``obj`` into a JSON-encodable, hash-stable structure."""
        if obj is None or isinstance(obj, (str, int, float, bool)):
            return obj

        if isinstance(obj, dict):
            # Serialize keys/values first so each key is a string and the output is hash-stable,
            # then sort by the serialized key to prevent hash inconsistencies when dict ordering varies.
            serialized_pairs = [(normalize_dict_key(k), serialize_object(v)) for k, v in obj.items()]
            return dict(sorted(serialized_pairs, key=lambda kv: kv[0]))

        if isinstance(obj, (list, tuple)):
            return [serialize_object(item) for item in obj]

        if isinstance(obj, (set, frozenset)):
            # JSON has no set type → flatten to a list with deterministic ordering
            # so hash randomization on element types cannot shift cross-process iteration order.
            serialized_set = [serialize_object(e) for e in obj]
            return sorted(serialized_set, key=lambda x: (type(x).__name__, str(x)))

        # Use inspect.getattr_static to bypass any custom __getattr__ / metaclass magic
        if callable(inspect.getattr_static(obj, "serialize", None)):
            return serialize_object(obj.serialize())

        # Kubernetes client objects (V1Pod, V1Container, ...) expose their content via to_dict().
        # Scope the branch to the kubernetes namespace so unrelated user classes that happen to
        # define a to_dict() method fall through to str() instead of being treated as K8s payloads.
        if getattr(type(obj), "__module__", "").startswith(
            ("kubernetes.", "kubernetes_asyncio.")
        ) and callable(inspect.getattr_static(obj, "to_dict", None)):
            return serialize_object(obj.to_dict())

        if callable(obj):
            # Use qualified name; default repr embeds memory addresses, which would change the DAG hash on every parse
            return f"<callable {qualname(obj, True)}>"

        # A custom __str__ or __repr__ is treated as an intentional textual representation
        # supplied by the author and used as-is.
        if type(obj).__str__ is not object.__str__ or type(obj).__repr__ is not object.__repr__:
            return str(obj)

        # Otherwise fall back to a qualname marker. The default object repr is
        # `<ClassName object at 0x...>`, which embeds a memory address that flips per process
        # and would break DAG hash stability — use the class qualname instead.
        return f"<{qualname(type(obj), True)} object>"

    max_length = conf.getint("core", "max_templated_field_length")

    serialized = serialize_object(template_field)

    if len(str(serialized)) > max_length:
        # Redact while still structured to preserve nested-key context (so values under
        # documented sensitive keys such as `password`, `token`, `secret`, `api_key`
        # are masked recursively); only stringify the redacted result for truncation.
        rendered = redact(serialized, name)
        return truncate_rendered_value(str(rendered), max_length)

    return serialized


@detail_span("_serialize_rendered_fields")
def _serialize_rendered_fields(task: AbstractOperator) -> dict[str, JsonValue]:
    from airflow.sdk._shared.secrets_masker import redact

    rendered_fields: dict[str, JsonValue] = {}
    for field in task.template_fields:
        value = getattr(task, field)
        serialized = _serialize_template_field(value, field)
        # Redact secrets in the task process itself before sending to API server
        # This ensures that the secrets those are registered via mask_secret() on workers / dag processor are properly masked
        # on the UI.
        redacted = redact(serialized, field)
        rendered_fields[field] = TypeAdapter(JsonValue).validate_python(redacted)

    renderers = getattr(task, "template_fields_renderers", {})
    for renderer_path in renderers:
        if "." not in renderer_path:
            continue

        base_field, _, remainder = renderer_path.partition(".")
        if base_field not in task.template_fields:
            continue

        base_value = getattr(task, base_field, None)
        if base_value is None:
            continue

        current = base_value
        for key in remainder.split("."):
            if isinstance(current, dict):
                current = current.get(key)
            else:
                current = getattr(current, key, None)
            if current is None:
                break

        if current is not None:
            serialized = _serialize_template_field(current, renderer_path)
            redacted = redact(serialized, renderer_path)
            rendered_fields[renderer_path] = TypeAdapter(JsonValue).validate_python(redacted)

    return rendered_fields


def _build_asset_profiles(lineage_objects: list) -> Iterator[AssetProfile]:
    # Lineage can have other types of objects besides assets, so we need to process them a bit.
    for obj in lineage_objects or ():
        if isinstance(obj, Asset):
            yield AssetProfile(name=obj.name, uri=obj.uri, type=Asset.__name__)
        elif isinstance(obj, AssetNameRef):
            yield AssetProfile(name=obj.name, type=AssetNameRef.__name__)
        elif isinstance(obj, AssetUriRef):
            yield AssetProfile(uri=obj.uri, type=AssetUriRef.__name__)
        elif isinstance(obj, AssetAlias):
            yield AssetProfile(name=obj.name, type=AssetAlias.__name__)


def _serialize_outlet_events(events: OutletEventAccessorsProtocol) -> Iterator[dict[str, JsonValue]]:
    if TYPE_CHECKING:
        assert isinstance(events, OutletEventAccessors)
    # We just collect everything the user recorded in the accessors.
    # Further filtering will be done in the API server.
    for key, accessor in events._dict.items():
        if isinstance(key, AssetUniqueKey):
            if accessor.partition_keys:
                for partition_key in accessor.partition_keys:
                    yield {
                        "dest_asset_key": attrs.asdict(key),
                        "extra": accessor.extra,
                        "partition_key": partition_key,
                    }
            else:
                yield {"dest_asset_key": attrs.asdict(key), "extra": accessor.extra}
        for alias_event in accessor.asset_alias_events:
            yield attrs.asdict(alias_event)


@detail_span("_prepare")
def _prepare(ti: RuntimeTaskInstance, log: Logger, context: Context) -> ToSupervisor | None:
    ti.hostname = get_hostname()
    ti.task = ti.task.prepare_for_execution()
    # Since context is now cached, and calling `ti.get_template_context` will return the same dict, we want to
    # update the value of the task that is sent from there
    context["task"] = ti.task

    jinja_env = ti.task.dag.get_template_env()
    ti.render_templates(context=context, jinja_env=jinja_env)

    # Build the asset lookups now. This makes sync supervisor calls, which may
    # deadlock if they are first made from async task code instead.
    context["inlet_events"].build_lookups()
    if (asset_state_store := context.get("asset_state_store")) is not None:
        asset_state_store.build_lookups()

    if rendered_fields := _serialize_rendered_fields(ti.task):
        # so that we do not call the API unnecessarily
        SUPERVISOR_COMMS.send(msg=SetRenderedFields(rendered_fields=rendered_fields))

    # Try to render map_index_template early with available context (will be re-rendered after execution)
    # This provides a partial label during task execution for templates using pre-execution context
    # If rendering fails here, we suppress the error since it will be re-rendered after execution
    try:
        if rendered_map_index := _render_map_index(context, ti=ti, log=log):
            ti.rendered_map_index = rendered_map_index
            log.debug("Sending early rendered map index", length=len(rendered_map_index))
            SUPERVISOR_COMMS.send(msg=SetRenderedMapIndex(rendered_map_index=rendered_map_index))
    except Exception:
        log.debug(
            "Early rendering of map_index_template failed, will retry after task execution", exc_info=True
        )

    _validate_task_inlets_and_outlets(ti=ti, log=log)

    try:
        # TODO: Call pre execute etc.
        get_listener_manager().hook.on_task_instance_running(
            previous_state=TaskInstanceState.QUEUED, task_instance=ti
        )
    except Exception:
        log.exception("error calling listener", hook="on_task_instance_running")

    # No error, carry on and execute the task
    return None


@detail_span("_validate_task_inlets_and_outlets")
def _validate_task_inlets_and_outlets(*, ti: RuntimeTaskInstance, log: Logger) -> None:
    if not ti.task.inlets and not ti.task.outlets:
        return

    inactive_assets_resp = SUPERVISOR_COMMS.send(msg=ValidateInletsAndOutlets(ti_id=ti.id))
    if TYPE_CHECKING:
        assert isinstance(inactive_assets_resp, InactiveAssetsResult)
    if inactive_assets := inactive_assets_resp.inactive_assets:
        raise AirflowInactiveAssetInInletOrOutletException(
            inactive_asset_keys=[
                AssetUniqueKey.from_profile(asset_profile) for asset_profile in inactive_assets
            ]
        )


def _defer_task(
    defer: TaskDeferred, ti: RuntimeTaskInstance, log: Logger
) -> tuple[ToSupervisor, TaskInstanceState]:
    log.info("Pausing task as DEFERRED. ", dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id)
    classpath, trigger_kwargs = defer.trigger.serialize()
    queue: str | None = None
    # Only inherit the deferring task's queue when triggerer.queues_enabled conf is True
    # and the trigger doesn't already manage its own queue (e.g. BaseEventTrigger, CallbackTrigger).
    # ti.queue, not ti.task.queue: a cluster policy may have moved the task off its Dag file's queue.
    if conf.getboolean("triggerer", "queues_enabled", fallback=False) and getattr(
        defer.trigger, "trigger_queue_inherited_from_task", True
    ):
        queue = ti.queue

    from airflow.sdk.serde import serialize as serde_serialize

    trigger_kwargs = serde_serialize(trigger_kwargs)
    next_kwargs = serde_serialize(defer.kwargs or {})

    if TYPE_CHECKING:
        assert isinstance(next_kwargs, dict)
        assert isinstance(trigger_kwargs, dict)

    msg = DeferTask(
        classpath=classpath,
        trigger_kwargs=trigger_kwargs,
        trigger_timeout=defer.timeout,
        queue=queue,
        next_method=defer.method_name,
        next_kwargs=next_kwargs,
    )
    state = TaskInstanceState.DEFERRED

    return msg, state


def _await_input_task(
    awaiting: TaskAwaitingInput, ti: RuntimeTaskInstance, log: Logger
) -> tuple[ToSupervisor, TaskInstanceState]:
    """Build the message that parks a task in AWAITING_INPUT (HITL), with no trigger."""
    log.info("Pausing task as AWAITING_INPUT.", dag_id=ti.dag_id, task_id=ti.task_id, run_id=ti.run_id)

    from airflow.sdk.serde import serialize as serde_serialize

    next_kwargs = serde_serialize(awaiting.kwargs or {})

    if TYPE_CHECKING:
        assert isinstance(next_kwargs, dict)

    msg = AwaitInputTask(
        timeout=awaiting.timeout,
        next_method=awaiting.method_name,
        next_kwargs=next_kwargs,
    )
    state = TaskInstanceState.AWAITING_INPUT

    return msg, state


def _run_task_and_map_outcome(
    ti: RuntimeTaskInstance,
    context: Context,
    log: Logger,
) -> tuple[TaskInstanceState, ToSupervisor | None, BaseException | None]:
    """Execute the task and map its outcome -- success or a handled exception -- to a message and state."""
    import signal

    from airflow.sdk.exceptions import (
        AirflowRescheduleException,
        AirflowSkipException,
        DagRunTriggerException,
        DownstreamTasksSkipped,
        TaskAwaitingInput,
        TaskDeferred,
    )

    if TYPE_CHECKING:
        assert ti.task is not None
        assert isinstance(ti.task, BaseOperator)

    parent_pid = os.getpid()

    def _on_term(signum, frame):
        pid = os.getpid()
        if pid != parent_pid:
            return

        ti.task.on_kill()

    signal.signal(signal.SIGTERM, _on_term)

    msg: ToSupervisor | None = None
    state: TaskInstanceState | None = None
    error: BaseException | None = None

    try:
        # First, clear the xcom data sent from server
        if ti._ti_context_from_server and (keys_to_delete := ti._ti_context_from_server.xcom_keys_to_clear):
            for x in keys_to_delete:
                log.debug("Clearing XCom with key", key=x)
                XCom.delete(
                    key=x,
                    dag_id=ti.dag_id,
                    task_id=ti.task_id,
                    run_id=ti.run_id,
                    map_index=ti.map_index,
                )

        with set_current_context(context):
            # This is the earliest that we can render templates -- as if it excepts for any reason we need to
            # catch it and handle it like a normal task failure
            if early_exit := _prepare(ti, log, context):
                msg = early_exit
                ti.state = state = TaskInstanceState.FAILED
                return state, msg, error

            try:
                result = _TaskRunner.run(ti, context, log)
                log.info("::group::Post Execute")
            except Exception:
                import jinja2

                # If the task failed, swallow rendering error so it doesn't mask the main error.
                with suppress(jinja2.TemplateSyntaxError, jinja2.UndefinedError):
                    previous_rendered_map_index = ti.rendered_map_index
                    ti.rendered_map_index = _render_map_index(context, ti=ti, log=log)
                    # Send update only if value changed (e.g., user set context variables during execution)
                    if ti.rendered_map_index and ti.rendered_map_index != previous_rendered_map_index:
                        SUPERVISOR_COMMS.send(
                            msg=SetRenderedMapIndex(rendered_map_index=ti.rendered_map_index)
                        )
                raise
            else:  # If the task succeeded, render normally to let rendering error bubble up.
                previous_rendered_map_index = ti.rendered_map_index
                ti.rendered_map_index = _render_map_index(context, ti=ti, log=log)
                # Send update only if value changed (e.g., user set context variables during execution)
                if ti.rendered_map_index and ti.rendered_map_index != previous_rendered_map_index:
                    SUPERVISOR_COMMS.send(msg=SetRenderedMapIndex(rendered_map_index=ti.rendered_map_index))

        _push_xcom_if_needed(result, ti, log)
        _resolve_external_clear_target(context, ti, log)

        msg, state = _handle_current_task_success(context, ti)
    except DownstreamTasksSkipped as skip:
        log.info("::group::Post Execute")
        log.info("Skipping downstream tasks.")
        tasks_to_skip = skip.tasks if isinstance(skip.tasks, list) else [skip.tasks]
        SUPERVISOR_COMMS.send(msg=SkipDownstreamTasks(tasks=tasks_to_skip))
        msg, state = _handle_current_task_success(context, ti)
    except DagRunTriggerException as drte:
        log.info("::group::Post Execute")
        msg, state = _handle_trigger_dag_run(drte, context, ti, log)
    except TaskDeferred as defer:
        log.info("::group::Post Execute")
        msg, state = _defer_task(defer, ti, log)
    except TaskAwaitingInput as awaiting:
        log.info("::group::Post Execute")
        msg, state = _await_input_task(awaiting, ti, log)
    except AirflowSkipException as e:
        log.info("::group::Post Execute")
        if e.args:
            log.info("Skipping task.", reason=e.args[0])
        ti.end_date = datetime.now(tz=UTC)
        msg = TaskState(
            state=TaskInstanceState.SKIPPED,
            end_date=ti.end_date,
            rendered_map_index=ti.rendered_map_index,
        )
        state = TaskInstanceState.SKIPPED
    except AirflowRescheduleException as reschedule:
        log.info("::group::Post Execute")
        log.info("Rescheduling task, marking task as UP_FOR_RESCHEDULE")
        msg = RescheduleTask(reschedule_date=reschedule.reschedule_date, end_date=datetime.now(tz=UTC))
        state = TaskInstanceState.UP_FOR_RESCHEDULE
    except (AirflowFailException, AirflowSensorTimeout) as e:
        # If AirflowFailException is raised, task should not retry.
        # If a sensor in reschedule mode reaches timeout, task should not retry.
        log.exception("Task failed with exception")
        log.info("::group::Post Execute")
        ti.end_date = datetime.now(tz=UTC)
        msg = TaskState(
            state=TaskInstanceState.FAILED,
            end_date=ti.end_date,
            rendered_map_index=ti.rendered_map_index,
            loop_decision=ti._loop_decision,
        )
        state = TaskInstanceState.FAILED
        error = e
    except (AirflowTaskTimeout, AirflowException, AirflowRuntimeError) as e:
        # We should allow retries if the task has defined it.
        if _will_be_retried(ti, e, context):
            log.warning("Task failed with exception, will retry", exc_info=True)
        else:
            log.exception("Task failed with exception")
        log.info("::group::Post Execute")
        msg, state = _handle_current_task_failed(ti, e, log, context)
        error = e
    except AirflowTaskTerminated as e:
        # External state updates are already handled with `ti_heartbeat` and will be
        # updated already be another UI API. So, these exceptions should ideally never be thrown.
        # If these are thrown, we should mark the TI state as failed.
        log.exception("Task failed with exception")
        log.info("::group::Post Execute")
        ti.end_date = datetime.now(tz=UTC)
        msg = TaskState(
            state=TaskInstanceState.FAILED,
            end_date=ti.end_date,
            rendered_map_index=ti.rendered_map_index,
        )
        state = TaskInstanceState.FAILED
        error = e
    except SystemExit as e:
        # SystemExit needs to be retried if they are eligible.
        if _will_be_retried(ti, e, context):
            log.warning("Task exited, will retry", exit_code=e.code)
        else:
            log.error("Task exited", exit_code=e.code)
        log.info("::group::Post Execute")
        msg, state = _handle_current_task_failed(ti, e, log, context)
        error = e
    except BaseException as e:
        if _will_be_retried(ti, e, context):
            log.warning("Task failed with exception, will retry", exc_info=True)
        else:
            log.exception("Task failed with exception")
        log.info("::group::Post Execute")
        msg, state = _handle_current_task_failed(ti, e, log, context)
        error = e

    return state, msg, error


@Sentry.enrich_errors
@detail_span("run")
def run(
    ti: RuntimeTaskInstance,
    context: Context,
    log: Logger,
) -> tuple[TaskInstanceState, ToSupervisor | None, BaseException | None]:
    """Run the task in this process."""
    msg: ToSupervisor | None = None
    state: TaskInstanceState | None = None
    error: BaseException | None = None

    stats_tags = ti.stats_tags
    stats.incr("ti.start", tags=stats_tags)

    try:
        state, msg, error = _run_task_and_map_outcome(ti, context, log)
    except Exception as e:
        # Python does not offer an exception raised inside an ``except`` clause to that
        # clause's siblings, so a handler that fails would otherwise escape entirely --
        # skipping the retry decision and every callback in ``finalize()``.
        msg, state, error = _handle_handler_failure(ti, e, log, context)
    finally:
        # `state` may still be unset if an exception handler above raised before
        # binding it
        if state is not None:
            stats.incr("ti.finish", tags={**stats_tags, "state": state.value})

        if msg:
            # If the supervisor rejects the terminal-state report
            # (e.g. the server already moved the TI to a terminal state and
            # returns 409 - for example due to issue fixed by #65594),
            # we still want to run finalize() so listeners observe the task state.
            try:
                SUPERVISOR_COMMS.send(msg=msg)
            except Exception:
                log.exception(
                    "Failed to report terminal task state to supervisor",
                    state=state.value if state is not None else None,
                )
                # Fail closed for FAILED / UP_FOR_RETRY: when the supervisor
                # never receives the terminal-state message, exiting 0 would
                # let the supervisor's final_state property default to
                # SUCCESS (exit_code == 0 with no _terminal_state set),
                # turning a real failure into a silent data-quality bug for
                # every downstream task. We signal main() to sys.exit(1)
                # AFTER finalize() runs, so on_failure_callback /
                # on_retry_callback / listener hooks / email_on_failure /
                # email_on_retry still fire. sys.exit(1) directly here would
                # raise SystemExit, which is BaseException, not Exception —
                # main()'s `except Exception:` would not catch it and
                # finalize() at the call site would be skipped.
                #
                # SKIPPED / UP_FOR_RESCHEDULE / DEFERRED are intentionally
                # not fail-closed: without the report, supervisor's final_state
                # would misclassify them too, but exiting non-zero would map
                # them to FAILED, which is strictly worse than the default.
                # Whenever the task raised, though, FAILED beats a silent
                # SUCCESS, including when a retry policy turned the exception
                # into a reschedule.
                if error is not None or state in (TaskInstanceState.FAILED, TaskInstanceState.UP_FOR_RETRY):
                    ti._terminal_state_send_failed = True
            else:
                if state == TaskInstanceState.SUCCESS:
                    ti._state_store_clear_owed = True

    # Return the message to make unit tests easier too
    ti.state = state
    return state, msg, error


def _clear_task_state_store_on_success(context: Context, log: Logger) -> None:
    """
    Clear the custom state store backend once the task is recorded as successful.

    Called at the end of finalize(), never before the terminal state is reported: the
    backend is remote storage, so a failure deleting from it must not turn a task that
    succeeded into a failed one, and a slow delete must not spend the task_success_overtime
    budget that the success callbacks and listeners need.
    """
    if not conf.getboolean("state_store", "clear_on_success"):
        return
    try:
        # Inside the try: the backend is built on first use, so a bad [workers]
        # state_store_backend class path raises here for a task that never touched
        # task_state_store, and @cache does not cache the raise.
        if _get_worker_state_store_backend() is None:
            return
        scope = context["task_state_store"]._scope
        # Logged before the delete: if it hangs past task_success_overtime, the supervisor
        # kills the task and this line is the only record of which entries were left.
        log.info(
            "Clearing task state as clear_on_success is enabled.",
            dag_id=scope.dag_id,
            run_id=scope.run_id,
            task_id=scope.task_id,
            region_id=str(scope.region_id),
            region_index=scope.region_index,
        )
        # clear() rather than a backend-only delete: success callbacks and listeners run
        # before this and can set() new keys, whose DB refs must go before the objects do.
        context["task_state_store"].clear()
    except Exception:
        log.exception(
            "Failed to clear task state from custom backend; the task stays successful. Nothing in Airflow "
            "reclaims these entries -- the database references are already gone and the next run uses a "
            "different run_id -- so only the storage's own lifecycle or TTL policy will remove them."
        )


def _handle_current_task_success(
    context: Context,
    ti: RuntimeTaskInstance,
) -> tuple[SucceedTask, TaskInstanceState]:
    end_date = datetime.now(tz=UTC)
    ti.end_date = end_date

    # Record operator and task instance success metrics
    operator = ti.task.__class__.__name__
    stats_tags = ti.stats_tags

    stats.incr("operator_successes", tags={**stats_tags, "operator_name": operator})
    stats.incr("ti_successes", tags=stats_tags)

    task_outlets = list(_build_asset_profiles(ti.task.outlets))
    outlet_events = list(_serialize_outlet_events(context["outlet_events"]))

    msg = SucceedTask(
        end_date=end_date,
        task_outlets=task_outlets,
        outlet_events=outlet_events,
        rendered_map_index=ti.rendered_map_index,
        loop_decision=ti._loop_decision,
        external_clear_target=ti._external_clear_target,
    )
    return msg, TaskInstanceState.SUCCESS


def _evaluate_retry_policy(
    ti: RuntimeTaskInstance,
    exception: BaseException,
    log: Logger,
    context: Context | None = None,
) -> RetryDecision | None:
    """
    Evaluate the task's retry policy if one is configured.

    Returns ``None`` when no policy is configured so the caller falls through
    to the standard retry logic.
    """
    from airflow.sdk._shared.secrets_masker import redact

    policy = getattr(ti.task, "retry_policy", None)
    if policy is None:
        return None
    try:
        max_tries = ti._ti_context_from_server.max_tries if ti._ti_context_from_server else 0
        decision = policy.evaluate(
            exception=exception,
            try_number=ti.try_number,
            max_tries=max_tries,
            context=context,
        )
        if decision.reason:
            # Mask here, where mask_secret() registered the value: the API server rendering this
            # later has its own masker and does not know the worker's secrets.
            decision = replace(decision, reason=cast("str", redact(decision.reason)))
            # Close the group so the retry policy decision is not hidden inside "Post Execute".
            log.info("::endgroup::")
            log.info("Retry policy decision", action=decision.action.value, reason=decision.reason)
        return decision
    except Exception:
        log.exception("Retry policy evaluation failed, falling back to default behaviour")
        return None


def _will_be_retried(
    ti: RuntimeTaskInstance, exception: BaseException, context: Context | None = None
) -> bool:
    """
    Whether the standard failure handling will follow this try with another attempt.

    Mirrors the decision ``_handle_current_task_failed`` will make, without its logging
    side effects, so failure logging can pick the matching severity up front: failures
    on a non-final try are logged as warnings, and only the final attempt logs as an
    error.
    """
    from airflow.sdk.definitions.retry_policy import RetryAction

    policy = getattr(ti.task, "retry_policy", None)
    if policy is not None:
        try:
            max_tries = ti._ti_context_from_server.max_tries if ti._ti_context_from_server else 0
            decision = policy.evaluate(
                exception=exception, try_number=ti.try_number, max_tries=max_tries, context=context
            )
            if decision.action == RetryAction.FAIL:
                return False
            if (
                decision.action == RetryAction.RESCHEDULE
                and _reschedule_limit_reached(ti, decision, context) is None
            ):
                return True
        except Exception:
            # A policy that raises falls back to the standard retry-count logic below,
            # exactly like ``_evaluate_retry_policy`` does for the real decision.
            pass
    return bool(ti._ti_context_from_server and ti._ti_context_from_server.should_retry)


def _handle_handler_failure(
    ti: RuntimeTaskInstance, exception: Exception, log: Logger, context: Context
) -> tuple[RetryTask | RescheduleTask | TaskState, TaskInstanceState, Exception]:
    """
    Decide the outcome for an exception raised by one of the outcome handlers themselves.

    Handlers reach this by talking to the API server -- a missing Dag makes
    ``_handle_trigger_dag_run`` raise ``AirflowRuntimeError`` -- or by serializing
    user-supplied values, since ``_defer_task`` and ``_await_input_task`` run
    ``serde_serialize`` over kwargs and it raises ``TypeError`` for anything it has no
    serializer for.

    The handler chain's own classifications are preserved rather than routing everything
    through the retry-count check, so an exception that means "do not retry" still means
    that when it surfaces from a handler.

    Like the main failure paths, a handler failure is logged as a warning while a retry
    remains and as an error on the final attempt. The terminal classifications take
    precedence over the retry decision, so they always log as errors.
    """
    if isinstance(exception, (AirflowFailException, AirflowSensorTimeout, AirflowTaskTerminated)):
        log.exception("Task failed with exception")
        return _terminal_failure(ti), TaskInstanceState.FAILED, exception
    if _will_be_retried(ti, exception, context):
        # Not lexically inside an except block here, so pass the in-flight exception
        # explicitly: at runtime this only runs while run() is handling the handler
        # exception, which is what the warning must show.
        log.warning("Task failed with exception, will retry", exc_info=sys.exc_info())
    else:
        log.exception("Task failed with exception")
    try:
        msg, state = _handle_current_task_failed(ti, exception, log, context)
    except Exception:
        # The failure path itself failed. Re-entering it would just fail again and
        # escape, losing the callbacks this whole function exists to preserve, so fail
        # closed on a plain FAILED state instead.
        log.exception("Could not determine terminal state, failing closed")
        return _terminal_failure(ti), TaskInstanceState.FAILED, exception
    return msg, state, exception


def _terminal_failure(ti: RuntimeTaskInstance) -> TaskState:
    """Build a plain FAILED terminal message, bypassing any retry decision."""
    ti.end_date = datetime.now(tz=UTC)
    return TaskState(
        state=TaskInstanceState.FAILED,
        end_date=ti.end_date,
        rendered_map_index=ti.rendered_map_index,
    )


def _handle_current_task_failed(
    ti: RuntimeTaskInstance,
    exception: BaseException,
    log: Logger,
    context: Context,
) -> tuple[RetryTask | RescheduleTask | TaskState, TaskInstanceState]:
    """
    Handle a failed task: evaluate the retry policy (if any) and decide the next state.

    This is the entry point every failure path routes through. When the policy
    returns FAIL the task is marked as failed immediately, bypassing the normal
    retry-count check.  When it returns RETRY with a custom delay, that delay is
    forwarded in the ``RetryTask`` message.  When it returns RESCHEDULE within its
    bounds, the task goes to ``up_for_reschedule`` without using a retry; past its
    bounds, the standard logic runs with the reason saying why.  For DEFAULT (or when
    no policy is configured), the standard ``_finalize_task_failure`` logic runs.
    """
    from airflow.sdk.definitions.retry_policy import RetryAction

    decision = _evaluate_retry_policy(ti, exception, log, context)
    if decision is not None and decision.action == RetryAction.FAIL:
        ti.end_date = datetime.now(tz=UTC)
        return (
            TaskState(
                state=TaskInstanceState.FAILED,
                end_date=ti.end_date,
                rendered_map_index=ti.rendered_map_index,
                retry_reason=decision.reason[:500] if decision.reason is not None else None,
            ),
            TaskInstanceState.FAILED,
        )
    if decision is not None and decision.action == RetryAction.RETRY:
        return _finalize_task_failure(
            ti, log, retry_delay_override=decision.retry_delay, retry_reason=decision.reason
        )
    if decision is not None and decision.action == RetryAction.RESCHEDULE:
        if (limit := _reschedule_limit_reached(ti, decision, context)) is None:
            ti.end_date = datetime.now(tz=UTC)
            delay = decision.retry_delay if decision.retry_delay is not None else ti.task.retry_delay
            reschedule_date = ti.end_date + delay
            log.info(
                "Retry policy rescheduled the task, marking task as UP_FOR_RESCHEDULE",
                reschedule_date=reschedule_date,
                reschedule_count=_reschedule_count(ti),
                max_reschedules=decision.max_reschedules,
                reschedule_timeout=decision.reschedule_timeout,
            )
            return (
                RescheduleTask(reschedule_date=reschedule_date, end_date=ti.end_date),
                TaskInstanceState.UP_FOR_RESCHEDULE,
            )
        log.info("Reschedule limit reached, applying the standard retry logic", limit=limit)
        reason = f"Reschedule limit reached ({limit})"
        if decision.reason:
            reason = f"{reason}: {decision.reason}"
        return _finalize_task_failure(ti, log, retry_reason=reason)
    return _finalize_task_failure(ti, log)


def _reschedule_count(ti: RuntimeTaskInstance) -> int:
    """Return how many times this try has been rescheduled so far."""
    from_server = ti._ti_context_from_server
    return (from_server.task_reschedule_count or 0) if from_server else 0


def _reschedule_limit_reached(
    ti: RuntimeTaskInstance, decision: RetryDecision, context: Context
) -> str | None:
    """
    Say which bound stops a RESCHEDULE decision, or return None when the task may reschedule.

    Both bounds count every reschedule of this try, whatever caused it (a sensor's pokes and a
    startup reschedule included), so a retry starts them afresh.
    """
    if decision.max_reschedules is not None and _reschedule_count(ti) >= decision.max_reschedules:
        return f"max_reschedules={decision.max_reschedules}"
    if decision.reschedule_timeout is not None:
        first = ti.get_first_reschedule_date(context)
        if first is not None and datetime.now(tz=UTC) - first >= decision.reschedule_timeout:
            return f"reschedule_timeout={decision.reschedule_timeout}"
    return None


def _finalize_task_failure(
    ti: RuntimeTaskInstance,
    log: Logger,
    retry_delay_override: timedelta | None = None,
    retry_reason: str | None = None,
) -> tuple[RetryTask, TaskInstanceState] | tuple[TaskState, TaskInstanceState]:
    """
    Record failure metrics and build the standard retry-or-fail outcome.

    Returns an ``UP_FOR_RETRY`` ``RetryTask`` when the server marked the task
    retry-eligible (optionally carrying a policy-supplied delay/reason), else a
    ``FAILED`` ``TaskState``. This is the default path; retry-policy overrides
    are decided in :func:`_handle_current_task_failed` before this is called.
    """
    end_date = datetime.now(tz=UTC)
    ti.end_date = end_date

    # Record operator and task instance failed metrics. One failure is one increment even
    # if this runs twice, which happens when a first pass raised after counting -- see
    # `_handle_handler_failure`.
    if not ti._failure_metrics_emitted:
        operator = ti.task.__class__.__name__
        stats_tags = ti.stats_tags

        stats.incr("operator_failures", tags={**stats_tags, "operator_name": operator})
        stats.incr("ti_failures", tags=stats_tags)
        ti._failure_metrics_emitted = True

    if ti._ti_context_from_server and ti._ti_context_from_server.should_retry:
        retry_kwargs: dict[str, Any] = {"end_date": end_date}
        if retry_delay_override is not None:
            retry_kwargs["retry_delay_seconds"] = retry_delay_override.total_seconds()
        if retry_reason is not None:
            retry_kwargs["retry_reason"] = retry_reason[:500]
        return RetryTask(**retry_kwargs), TaskInstanceState.UP_FOR_RETRY
    if retry_reason is not None:
        # Policy's own words only: attempt counts belong to whoever renders this, which has
        # try_number and max_tries alongside and need not guess when retries was never set.
        retry_reason = retry_reason[:500]
        log.info(
            "Retry policy requested a retry but no attempts remain",
            reason=retry_reason,
            try_number=ti.try_number,
            max_tries=ti._ti_context_from_server.max_tries if ti._ti_context_from_server else None,
        )
    return (
        TaskState(
            state=TaskInstanceState.FAILED,
            end_date=end_date,
            rendered_map_index=ti.rendered_map_index,
            retry_reason=retry_reason,
        ),
        TaskInstanceState.FAILED,
    )


def _handle_trigger_dag_run(
    drte: DagRunTriggerException, context: Context, ti: RuntimeTaskInstance, log: Logger
) -> tuple[ToSupervisor, TaskInstanceState]:
    """Handle exception from TriggerDagRunOperator."""
    log.info("Triggering Dag Run.", trigger_dag_id=drte.trigger_dag_id)
    comms_msg = SUPERVISOR_COMMS.send(
        TriggerDagRun(
            dag_id=drte.trigger_dag_id,
            run_id=drte.dag_run_id,
            logical_date=drte.logical_date,
            run_after=drte.run_after,
            conf=drte.conf,
            reset_dag_run=drte.reset_dag_run,
            note=drte.note,
        ),
    )

    if isinstance(comms_msg, ErrorResponse) and comms_msg.error == ErrorType.DAGRUN_ALREADY_EXISTS:
        ti.end_date = datetime.now(tz=UTC)
        if drte.skip_when_already_exists:
            log.info(
                "Dag Run already exists, skipping task as skip_when_already_exists is set to True.",
                dag_id=drte.trigger_dag_id,
            )
            msg = TaskState(
                state=TaskInstanceState.SKIPPED,
                end_date=ti.end_date,
                rendered_map_index=ti.rendered_map_index,
            )
            state = TaskInstanceState.SKIPPED
        else:
            log.error("Dag Run already exists, marking task as failed.", dag_id=drte.trigger_dag_id)
            msg = TaskState(
                state=TaskInstanceState.FAILED,
                end_date=ti.end_date,
                rendered_map_index=ti.rendered_map_index,
            )
            state = TaskInstanceState.FAILED

        return msg, state

    log.info("Dag Run triggered successfully.", trigger_dag_id=drte.trigger_dag_id)

    # Store the run id from the dag run (either created or found above) to
    # be used when creating the extra link on the webserver.
    ti.xcom_push(key="trigger_run_id", value=drte.dag_run_id)

    if drte.wait_for_completion:
        if drte.deferrable:
            from airflow.providers.standard.triggers.external_task import DagStateTrigger

            defer = TaskDeferred(
                trigger=DagStateTrigger(
                    dag_id=drte.trigger_dag_id,
                    states=drte.allowed_states + drte.failed_states,  # type: ignore[arg-type]
                    # Don't filter by execution_dates when run_ids is provided.
                    # run_id uniquely identifies a DAG run, and when reset_dag_run=True,
                    # drte.logical_date might be a newly calculated value that doesn't match
                    # the persisted logical_date in the database, causing the trigger to never find the run.
                    execution_dates=None,
                    run_ids=[drte.dag_run_id],
                    poll_interval=drte.poke_interval,
                ),
                method_name="execute_complete",
            )
            return _defer_task(defer, ti, log)
        while True:
            log.info(
                "Waiting for dag run to complete execution in allowed state.",
                dag_id=drte.trigger_dag_id,
                run_id=drte.dag_run_id,
                allowed_state=drte.allowed_states,
            )
            time.sleep(drte.poke_interval)

            comms_msg = SUPERVISOR_COMMS.send(
                GetDagRunState(dag_id=drte.trigger_dag_id, run_id=drte.dag_run_id)
            )
            if TYPE_CHECKING:
                assert isinstance(comms_msg, DagRunStateResult)
            if comms_msg.state in drte.failed_states:
                log.error(
                    "DagRun finished with failed state.", dag_id=drte.trigger_dag_id, state=comms_msg.state
                )
                # Mirror the deferrable path (DagStateTrigger -> execute_complete raises
                # AirflowException), which flows through run()'s exception handler and
                # therefore honours a configured retry_policy. Synthesize the same
                # exception here so non-deferrable waits evaluate the policy too,
                # falling back to the standard retry-count check when none is set.
                return _handle_current_task_failed(
                    ti,
                    AirflowException(f"{drte.trigger_dag_id} failed with failed state {comms_msg.state}"),
                    log,
                    context,
                )
            if comms_msg.state in drte.allowed_states:
                log.info(
                    "DagRun finished with allowed state.", dag_id=drte.trigger_dag_id, state=comms_msg.state
                )
                break
            log.debug(
                "DagRun not yet in allowed or failed state.",
                dag_id=drte.trigger_dag_id,
                state=comms_msg.state,
            )
    else:
        # Fire-and-forget mode: wait_for_completion=False
        if drte.deferrable:
            log.info(
                "Ignoring deferrable=True because wait_for_completion=False. "
                "Task will complete immediately without waiting for the triggered DAG run.",
                trigger_dag_id=drte.trigger_dag_id,
            )

    return _handle_current_task_success(context, ti)


def _run_task_state_change_callbacks(
    task: BaseOperator,
    kind: Literal[
        "on_execute_callback",
        "on_failure_callback",
        "on_success_callback",
        "on_retry_callback",
        "on_skipped_callback",
    ],
    context: Context,
    log: Logger,
) -> None:
    from airflow.sdk.definitions.context import CallbackMeta, CallbackSource

    context["callback"] = CallbackMeta(source=CallbackSource.TASK)
    callback: Callable[[Context], None]
    for i, callback in enumerate(getattr(task, kind)):
        try:
            create_executable_runner(callback, context_get_outlet_events(context), logger=log).run(context)
        except Exception:
            log.exception("Failed to run task callback", kind=kind, index=i, callback=callback)


def _send_error_email_notification(
    task: BaseOperator | MappedOperator,
    ti: RuntimeTaskInstance,
    context: Context,
    error: BaseException | str | None,
    log: Logger,
) -> None:
    """
    Send email notification for task errors through the configured email backend.

    A non-default ``[email] email_backend`` (an SES, SendGrid or org-internal callable with the
    ``airflow.utils.email.send_email`` signature) is wrapped in
    :class:`~airflow.sdk.execution_time.email_backend._LegacyEmailBackendNotifier`; otherwise the
    default :class:`~airflow.providers.smtp.notifications.smtp.SmtpNotifier` is used.

    Both the worker task-runner path (:func:`finalize`) and the DAG-processor callback path
    (``_execute_email_callbacks``) funnel through this function, so the resolved backend is used
    consistently regardless of how the task failed.
    """
    if not task.email:
        return

    email_backend = conf.get("email", "email_backend", fallback=_DEFAULT_EMAIL_BACKEND)
    notifier_description = "SmtpNotifier"

    if email_backend and email_backend != _DEFAULT_EMAIL_BACKEND:
        notifier_class: _ErrorEmailNotifier = _LegacyEmailBackendNotifier
        notifier_description = f"configured email_backend {email_backend!r}"
    else:
        try:
            from airflow.providers.smtp.notifications.smtp import SmtpNotifier
        except ImportError:
            log.error(
                "Failed to send task failure or retry email notification: "
                "`apache-airflow-providers-smtp` is not installed. "
                "Install this provider to enable email notifications."
            )
            return
        notifier_class = SmtpNotifier

    subject_template_file = conf.get("email", "subject_template", fallback=None)

    # Read the template file if configured
    if subject_template_file and Path(subject_template_file).exists():
        subject = Path(subject_template_file).read_text()
    else:
        # Fallback to default
        subject = "Airflow alert: {{ti}}"

    html_content_template_file = conf.get("email", "html_content_template", fallback=None)

    # Read the template file if configured
    if html_content_template_file and Path(html_content_template_file).exists():
        html_content = Path(html_content_template_file).read_text()
    else:
        # Fallback to default
        # For reporting purposes, we report based on 1-indexed,
        # not 0-indexed lists (i.e. Try 1 instead of Try 0 for the first attempt).
        html_content = (
            "Try {{try_number}} out of {{max_tries + 1}}<br>"
            "Exception:<br>{{exception_html}}<br>"
            'Log: <a href="{{ti.log_url}}">Link</a><br>'
            "Host: {{ti.hostname}}<br>"
            'Mark success: <a href="{{ti.mark_success_url}}">Link</a><br>'
        )

    # Add exception_html to context for template rendering
    import html

    exception_html = html.escape(str(error)).replace("\n", "<br>")
    additional_context = {
        "exception": error,
        "exception_html": exception_html,
        "try_number": ti.try_number,
        "max_tries": ti.max_tries,
    }
    email_context = {**context, **additional_context}
    to_emails = task.email
    if not to_emails:
        return

    try:
        notifier = notifier_class(
            to=to_emails,
            subject=subject,
            html_content=html_content,
            from_email=conf.get("email", "from_email", fallback="airflow@airflow"),
        )
        notifier(email_context)
    except Exception:
        log.exception("Failed to send email notification via %s", notifier_description)


@detail_span("task.execute")
def _run_execute_callable(
    context: Context,
    execute: Callable[..., Any] | functools.partial[Any],
    task: BaseOperator,
    *,
    enforce_timeout: bool = True,
) -> Any:
    """
    Run the task's execute callable, applying the execution timeout if one is set.

    The contextvars snapshot is taken here, after the ``task.execute`` span is
    current, so spans the operator emits during ``execute`` nest under it rather
    than under the caller. ``ExecutorSafeguard``'s tracker is set into that copy
    so the operator's ``execute`` passes the safeguard check, while the copy keeps
    the change from leaking into the surrounding context.

    ``enforce_timeout`` is what the task instance answers to ``enforces_execution_timeout()``:
    False for the indexed tasks of an iterated task (see ``IndexedTaskInstance``).
    """
    ctx = contextvars.copy_context()
    ctx.run(ExecutorSafeguard.tracker.set, task)
    if task.execution_timeout and enforce_timeout:
        from airflow.sdk.execution_time.timeout import timeout

        # TODO: handle timeout in case of deferral
        timeout_seconds = task.execution_timeout.total_seconds()
        try:
            # It's possible we're already timed out, so fast-fail if true
            if timeout_seconds <= 0:
                raise AirflowTaskTimeout()
            SUPERVISOR_COMMS.send(SetExecutionTimeout(timeout_seconds=timeout_seconds))
            # Run task in timeout wrapper
            with timeout(timeout_seconds):
                result = ctx.run(execute, context=context)
        except AirflowTaskTimeout:
            task.on_kill()
            raise
    else:
        result = ctx.run(execute, context=context)
    return result


class _TaskRunner:
    """
    Run a task instance and return its result.

    Only :meth:`run` is meant to be called from outside. It selects how the task
    runs and delegates. A stub task goes to its registered handler; a concrete
    operator to its ``execute`` lifecycle (:meth:`_run_operator`).

    .. note::

        Ideally, the stub-or-not dispatching should live with the coordinator
        dispatch. A coordinator is picked by queue, then either runs the handler
        (if stub) or the (non-stub) task. This requires a larger refactor and is
        deferred to a future PR.

    .. seealso:: Language SDK ADR-0002.
    """

    @classmethod
    @detail_span("_execute_task")
    def run(cls, ti: RuntimeTaskInstance, context: Context, log: Logger):
        """Run the task specified by *ti* with *context*."""
        if ti.task.is_stub:
            return cls._run_handler(ti, context, log)
        return cls._run_operator(ti, context, log)

    @classmethod
    def _run_operator(cls, ti: RuntimeTaskInstance, context: Context, log: Logger):
        """Execute a concrete operator."""
        task = ti.task
        execute = task.execute

        if ti._ti_context_from_server and (next_method := ti._ti_context_from_server.next_method):
            from airflow.sdk.serde import deserialize

            next_kwargs_data = ti._ti_context_from_server.next_kwargs or {}
            try:
                if TYPE_CHECKING:
                    assert isinstance(next_kwargs_data, dict)
                kwargs = deserialize(next_kwargs_data)
            except (ImportError, KeyError, AttributeError, TypeError):
                from airflow.serialization.serialized_objects import BaseSerialization

                kwargs = BaseSerialization.deserialize(next_kwargs_data)

            if TYPE_CHECKING:
                assert isinstance(kwargs, dict)
            execute = functools.partial(task.resume_execution, next_method=next_method, next_kwargs=kwargs)

        ti.export_context_to_env(context)

        outlet_events = _run_pre_execute(task, context, log)

        if ti.enforces_execution_timeout():
            # An indexed task logs from a worker thread, after the iterated task closed its group.
            log.info("::endgroup::")

        result = _run_execute_callable(
            context, execute, task, enforce_timeout=ti.enforces_execution_timeout()
        )

        _run_post_execute(task, context, outlet_events, result, log)
        return result

    @classmethod
    def _run_handler(cls, ti: RuntimeTaskInstance, context: Context, log: Logger):
        """Run a stub task's registered Python task handler."""
        from airflow.sdk.coordinators.python import PythonCoordinator
        from airflow.sdk.definitions._internal.abstractoperator import DEFAULT_QUEUE
        from airflow.sdk.definitions.task_handlers import call_handler
        from airflow.sdk.execution_time.coordinator import get_coordinator_manager

        coordinator = get_coordinator_manager().for_queue(ti.queue or DEFAULT_QUEUE)
        if not isinstance(coordinator, PythonCoordinator):
            raise RuntimeError(
                f"No task handler for ({ti.dag_id!r}, {ti.task_id!r}); "
                f"{type(coordinator).__name__} does not run Python task handlers."
            )
        if (handler := coordinator.resolve_handler(ti.dag_id, ti.task_id, bundle=ti.bundle_instance)) is None:
            raise RuntimeError(
                f"No task handler for ({ti.dag_id!r}, {ti.task_id!r}); check the "
                "coordinator's task_handler_bundle_name bundle."
            )

        def _invoke(context: Context) -> Any:
            return call_handler(
                handler,
                ctx.arg_bindings if (ctx := ti._ti_context_from_server) else None,
                lambda task_id, key: ti.xcom_pull(task_ids=task_id, key=key),
            )

        log.info("Running Python task handler", dag_id=ti.dag_id, task_id=ti.task_id)
        return _run_execute_callable(context, _invoke, ti.task)


async def _execute_async_task(context: Context, ti: RuntimeTaskInstance, log: Logger):
    """Async counterpart of :meth:`_TaskRunner.run` for :class:`BaseAsyncOperator` indexed tasks."""
    task = cast("BaseAsyncOperator", ti.task)
    # Async tasks cannot be resuming a deferral, so next_method never applies here.
    outlet_events = _run_pre_execute(task, context, log)

    ctx = contextvars.copy_context()
    ctx.run(ExecutorSafeguard.tracker.set, task)
    # Under the parent's execution_timeout only, as a sync indexed task is: the operator's own limit
    # is the same value, started later, so enforcing it here too would never fire first and would
    # race the parent's kill when the two coincide. A task of its own, so that the body runs in
    # ctx: ctx.run() around the call would only create the coroutine there, and the body would run
    # in the awaiting task's context, without the tracker.
    result, exit_ = await create_task(_contain_exit(task.aexecute(context=context)), context=ctx)
    if exit_ is not None:
        raise exit_

    _run_post_execute(task, context, outlet_events, result, log)
    return result


async def _contain_exit(execution: Coroutine[Any, Any, Any]) -> tuple[Any, BaseException | None]:
    """
    Await ``execution`` and return its result, or the exit it raised, without raising it.

    asyncio re-raises a ``SystemExit`` or ``KeyboardInterrupt`` that leaves a task straight out of
    the running loop, past everything that awaits the task. Returned instead, the caller raises it
    where it is awaited, so an async indexed task that exits is judged like a sync one, whose
    exception arrives that way.
    """
    try:
        return await execution, None
    except (SystemExit, KeyboardInterrupt) as exit_:
        return None, exit_


def _run_pre_execute(task: BaseOperator, context: Context, log: Logger) -> OutletEventAccessorsProtocol:
    """Run the pre-execute hooks and the on_execute callback; shared by the sync and async paths."""
    outlet_events = context_get_outlet_events(context)

    if (pre_execute_hook := task._pre_execute_hook) is not None:
        create_executable_runner(pre_execute_hook, outlet_events, logger=log).run(context)
    if getattr(pre_execute_hook := task.pre_execute, "__func__", None) is not BaseOperator.pre_execute:
        create_executable_runner(pre_execute_hook, outlet_events, logger=log).run(context)

    _run_task_state_change_callbacks(task, "on_execute_callback", context, log)
    return outlet_events


def _run_post_execute(
    task: BaseOperator,
    context: Context,
    outlet_events: OutletEventAccessorsProtocol,
    result: Any,
    log: Logger,
) -> None:
    """Run the post-execute hooks; shared by the sync and async paths."""
    if (post_execute_hook := task._post_execute_hook) is not None:
        create_executable_runner(post_execute_hook, outlet_events, logger=log).run(context, result)
    if getattr(post_execute_hook := task.post_execute, "__func__", None) is not BaseOperator.post_execute:
        create_executable_runner(post_execute_hook, outlet_events, logger=log).run(context)


def _render_map_index(context: Context, ti: RuntimeTaskInstance, log: Logger) -> str | None:
    """Render named map index if the Dag author defined map_index_template at the task level."""
    if (template := context.get("map_index_template")) is None:
        return None
    log.debug("Rendering map_index_template", template_length=len(template))
    jinja_env = ti.task.dag.get_template_env(force_sandboxed=True)
    rendered_map_index = render_template_to_string(jinja_env.from_string(template), context)
    log.debug("Map index rendered", length=len(rendered_map_index))
    return rendered_map_index


def _resolve_external_clear_target(context: Context, ti: RuntimeTaskInstance, log: Logger) -> None:
    """Resolve the task's cross-Dag clear target for this run, to report with its success."""
    if not isinstance(ti.task, SupportsExternalClearTarget):
        return
    if (target := ti.task.get_external_clear_target(context)) is None:
        return
    if (logical_date := target.logical_date or context.get("logical_date")) is None:
        log.debug("Not recording an external clear target in a run without a logical date")
        return
    ti._external_clear_target = ExternalClearTargetPayload(
        dag_id=target.dag_id,
        task_id=target.task_id,
        logical_date=logical_date,
        recursion_depth=target.recursion_depth,
    )


def _push_xcom_if_needed(result: Any, ti: RuntimeTaskInstance, log: Logger):
    """Push XCom values when task has ``do_xcom_push`` set to ``True`` and the task returns a result."""
    if ti.task.do_xcom_push:
        xcom_value = result
    else:
        xcom_value = None

    has_mapped_dep = next(ti.task.iter_mapped_dependants(), None) is not None
    if xcom_value is None:
        if not ti.is_mapped and has_mapped_dep:
            # Uhoh, a downstream mapped task depends on us to push something to map over
            from airflow.sdk.exceptions import XComForMappingNotPushed

            raise XComForMappingNotPushed()
        return

    mapped_length: int | None = None
    if not ti.is_mapped and has_mapped_dep:
        from airflow.sdk.definitions.mappedoperator import is_mappable_value
        from airflow.sdk.exceptions import UnmappableXComTypePushed

        if not is_mappable_value(xcom_value):
            raise UnmappableXComTypePushed(xcom_value)
        mapped_length = len(xcom_value)

    log.info("Pushing xcom", ti=ti)

    # If the task has multiple outputs, push each output as a separate XCom.
    if ti.task.multiple_outputs:
        if not isinstance(xcom_value, Mapping):
            raise TypeError(
                f"Returned output was type {type(xcom_value)} expected dictionary for multiple_outputs"
            )
        for key in xcom_value.keys():
            if not isinstance(key, str):
                raise TypeError(
                    "Returned dictionary keys must be strings when using "
                    f"multiple_outputs, found {key} ({type(key)}) instead"
                )
        for k, v in result.items():
            ti.xcom_push(k, v)

    _xcom_push(ti, BaseXCom.XCOM_RETURN_KEY, result, mapped_length=mapped_length)


@detail_span("finalize")
def finalize(
    ti: RuntimeTaskInstance,
    state: TaskInstanceState,
    context: Context,
    log: Logger,
    error: BaseException | None = None,
):
    # Record task duration metrics for all terminal states
    if ti.start_date and ti.end_date:
        duration_ms = (ti.end_date - ti.start_date).total_seconds() * 1000
        stats.timing("task.duration", duration_ms, tags=ti.stats_tags)

    task = ti.task
    # Pushing xcom for each operator extra links defined on the operator only.
    for oe in task.operator_extra_links:
        try:
            link, xcom_key = oe.get_link(operator=task, ti_key=ti), oe.xcom_key  # type: ignore[arg-type]
            log.debug("Setting xcom for operator extra link", link=link, xcom_key=xcom_key)
            _xcom_push_to_db(ti, key=xcom_key, value=link)
        except Exception:
            log.exception(
                "Failed to push an xcom for task operator extra link",
                link_name=oe.name,
                xcom_key=oe.xcom_key,
                ti=ti,
            )

    if getattr(ti.task, "overwrite_rtif_after_execution", False):
        log.debug("Overwriting Rendered template fields.")
        if ti.task.template_fields:
            try:
                SUPERVISOR_COMMS.send(SetRenderedFields(rendered_fields=_serialize_rendered_fields(ti.task)))
            except Exception:
                log.exception("Failed to set rendered fields during finalization", ti=ti, task=ti.task)

    log.debug("Running finalizers", ti=ti)
    if state == TaskInstanceState.SUCCESS:
        _run_task_state_change_callbacks(task, "on_success_callback", context, log)
        try:
            get_listener_manager().hook.on_task_instance_success(
                previous_state=TaskInstanceState.RUNNING, task_instance=ti
            )
        except Exception:
            log.exception("error calling listener", hook="on_task_instance_success", task_state=state)
    elif state == TaskInstanceState.SKIPPED:
        _run_task_state_change_callbacks(task, "on_skipped_callback", context, log)
        try:
            get_listener_manager().hook.on_task_instance_skipped(
                previous_state=TaskInstanceState.RUNNING, task_instance=ti
            )
        except Exception:
            log.exception("error calling listener", hook="on_task_instance_skipped", task_state=state)
    elif state == TaskInstanceState.UP_FOR_RETRY:
        _run_task_state_change_callbacks(task, "on_retry_callback", context, log)
        try:
            get_listener_manager().hook.on_task_instance_failed(
                previous_state=TaskInstanceState.RUNNING, task_instance=ti, error=error
            )
        except Exception:
            log.exception("error calling listener", hook="on_task_instance_failed", task_state=state)
        if error and task.email_on_retry and task.email:
            _send_error_email_notification(task, ti, context, error, log)
    elif state == TaskInstanceState.FAILED:
        _run_task_state_change_callbacks(task, "on_failure_callback", context, log)
        try:
            get_listener_manager().hook.on_task_instance_failed(
                previous_state=TaskInstanceState.RUNNING, task_instance=ti, error=error
            )
        except Exception:
            log.exception("error calling listener", hook="on_task_instance_failed", task_state=state)
        if error and task.email_on_failure and task.email:
            _send_error_email_notification(task, ti, context, error, log)
    elif state == TaskInstanceState.AWAITING_INPUT:
        try:
            get_listener_manager().hook.on_task_instance_awaiting_input(
                previous_state=TaskInstanceState.RUNNING, task_instance=ti
            )
        except Exception:
            log.exception("error calling listener", hook="on_task_instance_awaiting_input", task_state=state)

    try:
        get_listener_manager().hook.before_stopping(component=TaskRunnerMarker())
    except Exception:
        log.exception("error calling listener", hook="before_stopping")

    if ti._state_store_clear_owed:
        _clear_task_state_store_on_success(context, log)

    log.info("::endgroup::")


@contextmanager
def flush_spans():
    try:
        yield
    finally:
        provider = trace.get_tracer_provider()
        if hasattr(provider, "force_flush"):
            from airflow.sdk.configuration import conf

            timeout_millis = conf.getint("traces", "task_runner_flush_timeout_milliseconds", fallback=30000)
            provider.force_flush(timeout_millis=timeout_millis)


@flush_spans()
def main():
    log = structlog.get_logger(logger_name="task")

    global SUPERVISOR_COMMS
    SUPERVISOR_COMMS = CommsDecoder[ToTask, ToSupervisor](log=log)

    stats.initialize(
        factory=stats_utils.get_stats_factory(),
        export_legacy_names=conf.getboolean("metrics", "legacy_names_on"),
    )

    stack = ExitStack()
    span = INVALID_SPAN
    with stack:
        try:
            try:
                log.info("::group::Pre Execute")
                startup_details = get_startup_details()

                span_ctx_mgr = _make_task_span(msg=startup_details)
                span = stack.enter_context(span_ctx_mgr)
                ti, context, log = startup(msg=startup_details)
            except AirflowRescheduleException as reschedule:
                log.warning("Rescheduling task during startup, marking task as UP_FOR_RESCHEDULE")
                SUPERVISOR_COMMS.send(
                    msg=RescheduleTask(
                        reschedule_date=reschedule.reschedule_date,
                        end_date=datetime.now(tz=UTC),
                    )
                )
                span.record_exception(reschedule)
                span.set_status(
                    Status(StatusCode.ERROR, description=f"Exception: {type(reschedule).__name__}")
                )
                sys.exit(0)
            with BundleVersionLock(
                bundle_name=ti.bundle_instance.name,
                bundle_version=ti.bundle_instance.version,
            ):
                state, _, error = run(ti, context, log)
                context["exception"] = error
                # run() funnels every failure path into `error` rather than
                # re-raising, so the worker span never sees the exception via
                # propagation. Mark it here, where the worker span is in scope
                # regardless of trace detail level.
                if error is not None:
                    span.record_exception(error)
                    span.set_status(
                        Status(StatusCode.ERROR, description=f"Exception: {type(error).__name__}")
                    )
                finalize(ti, state, context, log, error)
                # If run() couldn't deliver a FAILED / UP_FOR_RETRY terminal
                # state to the supervisor, fail closed now — finalize() has
                # already run, so callbacks and listeners observed the state.
                if getattr(ti, "_terminal_state_send_failed", False):
                    sys.exit(1)
        except KeyboardInterrupt as e:
            log.exception("Ctrl-c hit")
            span.record_exception(e)
            span.set_status(Status(StatusCode.ERROR, description=f"Exception: {type(e).__name__}"))
            sys.exit(2)
        except Exception as e:
            log.exception("Top level error")
            span.record_exception(e)
            span.set_status(Status(StatusCode.ERROR, description=f"Exception: {type(e).__name__}"))
            sys.exit(1)
        finally:
            # Ensure the request socket is closed on the child side in all circumstances
            # before the process fully terminates.
            if SUPERVISOR_COMMS and SUPERVISOR_COMMS.socket:
                with suppress(Exception):
                    SUPERVISOR_COMMS.socket.close()


def reinit_supervisor_comms() -> None:
    """
    Re-initialize supervisor comms and logging channel in subprocess.

    This is not needed for most cases, but is used when either we re-launch the process via sudo for
    run_as_user, or from inside the python code in a virtualenv (et al.) operator to re-connect so those tasks
    can continue to access variables etc.
    """
    import socket

    set_current_team_name(os.environ.get(_CURRENT_TEAM_NAME_ENV_VAR))

    if "SUPERVISOR_COMMS" not in globals():
        global SUPERVISOR_COMMS

        fd = int(os.environ.get("__AIRFLOW_SUPERVISOR_FD", "0"))

        SUPERVISOR_COMMS = CommsDecoder[ToTask, ToSupervisor](log=log, socket=socket.socket(fileno=fd))

    logs = SUPERVISOR_COMMS.send(ResendLoggingFD())
    if isinstance(logs, SentFDs):
        from airflow.sdk.log import configure_logging

        log_io = os.fdopen(logs.fds[0], "wb", buffering=0)
        configure_logging(json_output=True, output=log_io, sending_to_supervisor=True)
    else:
        print("Unable to re-configure logging after sudo, we didn't get an FD", file=sys.stderr)


if __name__ == "__main__":
    main()
