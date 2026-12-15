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

import uuid
from collections.abc import Iterable
from datetime import timedelta
from enum import Enum
from typing import TYPE_CHECKING, Annotated, Any, Literal, TypeVar

from pydantic import (
    AwareDatetime,
    Discriminator,
    Field,
    JsonValue,
    PositiveInt,
    Tag,
    TypeAdapter,
    WithJsonSchema,
    field_validator,
    model_validator,
)
from pydantic.json_schema import SkipJsonSchema

from airflow.api_fastapi.common.region import OmitsMissingRegion, RegionId, RegionIndex, _drop_null_default
from airflow.api_fastapi.common.types import UtcDateTime
from airflow.api_fastapi.core_api.base import BaseModel, StrictBaseModel
from airflow.api_fastapi.execution_api.datamodels.asset import AssetProfile
from airflow.api_fastapi.execution_api.datamodels.connection import ConnectionResponse
from airflow.api_fastapi.execution_api.datamodels.task_arg_binding import TaskArgBinding
from airflow.api_fastapi.execution_api.datamodels.variable import VariableResponse
from airflow.models.dynamic_region import LOOP_DECISION_REASON_MAX_BYTES
from airflow.utils.state import (
    DagRunState,
    IntermediateTIState,
    TaskInstanceState as TIState,
    TerminalTIState,
)
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    from airflow.models.taskinstance import TaskInstance as TaskInstanceModel

AwareDatetimeAdapter = TypeAdapter(AwareDatetime)


class TIEnterRunningPayload(StrictBaseModel):
    """Schema for updating TaskInstance to 'RUNNING' state with minimal required fields."""

    state: Annotated[
        Literal[TIState.RUNNING],
        # Specify a default in the schema, but not in code.
        WithJsonSchema({"type": "string", "enum": [TIState.RUNNING], "default": TIState.RUNNING}),
    ]
    hostname: str
    """Hostname where this task has started"""
    unixname: str
    """Local username of the process where this task has started"""
    pid: int
    """Process Identifier on `hostname`"""
    start_date: UtcDateTime
    """When the task started executing"""


class DagRunNoteUpdatePayload(StrictBaseModel):
    """Schema for updating the DagRun note associated with a task instance."""

    note: str | None = Field(None, max_length=1000)


# Create an enum to give a nice name in the generated datamodels
class TerminalStateNonSuccess(str, Enum):
    """TaskInstance states that can be reported without extra information."""

    FAILED = TerminalTIState.FAILED
    SKIPPED = TerminalTIState.SKIPPED
    REMOVED = TerminalTIState.REMOVED
    UPSTREAM_FAILED = TerminalTIState.UPSTREAM_FAILED
    SERVER_TERMINATED = "server_terminated"


class LoopDecisionPayload(StrictBaseModel):
    """A loop gate's evaluation of its ``until`` callable."""

    stop: bool
    reason: str | None = None

    @field_validator("reason")
    @classmethod
    def _check_reason(cls, reason: str | None) -> str | None:
        if reason is not None:
            if len(reason.encode()) > LOOP_DECISION_REASON_MAX_BYTES:
                raise ValueError(f"must be at most {LOOP_DECISION_REASON_MAX_BYTES} bytes of UTF-8")
            if "\x00" in reason:
                raise ValueError("cannot contain NUL bytes")
        return reason


class TITerminalStatePayload(StrictBaseModel):
    """Report a terminal outcome other than SUCCESS, or acknowledge server-requested termination."""

    state: TerminalStateNonSuccess

    end_date: UtcDateTime
    """When the task completed executing"""
    rendered_map_index: str | None = None
    retry_reason: str | None = None
    hostname: str | None = None
    pid: int | None = None
    loop_decision: LoopDecisionPayload | None = None


class ExternalClearTargetPayload(StrictBaseModel):
    """A task in another Dag that clearing the reporting task also clears, as resolved when it ran."""

    dag_id: Annotated[str, Field(min_length=1)]
    task_id: Annotated[str, Field(min_length=1)]
    logical_date: UtcDateTime
    recursion_depth: PositiveInt


class TISuccessStatePayload(StrictBaseModel):
    """Schema for updating TaskInstance to success state."""

    state: Annotated[
        Literal[TerminalTIState.SUCCESS],
        # Specify a default in the schema, but not in code, so Pydantic marks it as required.
        WithJsonSchema(
            {
                "type": "string",
                "enum": [TerminalTIState.SUCCESS],
                "default": TerminalTIState.SUCCESS,
            }
        ),
    ]

    end_date: UtcDateTime
    """When the task completed executing"""

    task_outlets: Annotated[list[AssetProfile], Field(default_factory=list)]
    outlet_events: Annotated[list[dict[str, Any]], Field(default_factory=list)]
    rendered_map_index: str | None = None
    loop_decision: LoopDecisionPayload | None = None
    external_clear_target: ExternalClearTargetPayload | None = None
    """A task in another Dag to clear whenever this attempt is cleared with its downstream tasks."""


class TIDeferredStatePayload(StrictBaseModel):
    """Schema for updating TaskInstance to a deferred state."""

    state: Annotated[
        Literal[IntermediateTIState.DEFERRED],
        # Specify a default in the schema, but not in code, so Pydantic marks it as required.
        WithJsonSchema(
            {
                "type": "string",
                "enum": [IntermediateTIState.DEFERRED],
                "default": IntermediateTIState.DEFERRED,
            }
        ),
    ]
    classpath: str
    trigger_kwargs: Annotated[dict[str, JsonValue], Field(default_factory=dict)]
    """Serde-encoded kwargs to pass to the trigger constructor. The server encrypts them before storing."""

    trigger_timeout: timedelta | None = None
    queue: str | None = None
    next_method: str
    """The name of the method on the operator to call in the worker after the trigger has fired."""
    next_kwargs: Annotated[dict[str, JsonValue], Field(default_factory=dict)]
    """Serde-encoded kwargs to pass to the above method; returned on resume with the event added under `event`."""
    rendered_map_index: str | None = None


class TIRescheduleStatePayload(StrictBaseModel):
    """Schema for updating TaskInstance to a up_for_reschedule state."""

    state: Annotated[
        Literal[IntermediateTIState.UP_FOR_RESCHEDULE],
        # Specify a default in the schema, but not in code, so Pydantic marks it as required.
        WithJsonSchema(
            {
                "type": "string",
                "enum": [IntermediateTIState.UP_FOR_RESCHEDULE],
                "default": IntermediateTIState.UP_FOR_RESCHEDULE,
            }
        ),
    ]
    reschedule_date: UtcDateTime
    end_date: UtcDateTime


class TIAwaitingInputStatePayload(StrictBaseModel):
    """Schema for parking a TaskInstance in an awaiting_input state (Human-in-the-loop, no trigger)."""

    state: Annotated[
        Literal[IntermediateTIState.AWAITING_INPUT],
        # Specify a default in the schema, but not in code, so Pydantic marks it as required.
        WithJsonSchema(
            {
                "type": "string",
                "enum": [IntermediateTIState.AWAITING_INPUT],
                "default": IntermediateTIState.AWAITING_INPUT,
            }
        ),
    ]
    timeout: timedelta | None = None
    """Optional response deadline (relative); converted to an absolute datetime server-side."""
    next_method: str
    """The name of the method on the operator to call in the worker after input is received."""
    next_kwargs: Annotated[dict[str, JsonValue], Field(default_factory=dict)]
    """Serde-encoded kwargs to pass to the above method; returned on resume with the event added under `event`."""
    rendered_map_index: str | None = None


class TIRetryStatePayload(StrictBaseModel):
    """Schema for updating TaskInstance to up_for_retry."""

    state: Annotated[
        Literal[IntermediateTIState.UP_FOR_RETRY],
        # Specify a default in the schema, but not in code, so Pydantic marks it as required.
        WithJsonSchema(
            {
                "type": "string",
                "enum": [IntermediateTIState.UP_FOR_RETRY],
                "default": IntermediateTIState.UP_FOR_RETRY,
            }
        ),
    ]
    end_date: UtcDateTime
    rendered_map_index: str | None = None
    retry_delay_seconds: float | None = None
    retry_reason: str | None = None


class TISkippedDownstreamTasksStatePayload(StrictBaseModel):
    """Schema for updating downstream tasks to a skipped state."""

    tasks: list[str | tuple[str, int]]


def ti_state_discriminator(v: dict[str, str] | StrictBaseModel) -> str:
    """
    Determine the discriminator key for TaskInstance state transitions.

    This function serves as a discriminator for the TIStateUpdate union schema,
    categorizing the payload based on the ``state`` attribute in the input data.
    It returns a key that directs FastAPI to the appropriate subclass (schema)
    based on the requested state.
    """
    if isinstance(v, dict):
        state = v.get("state")
    else:
        state = getattr(v, "state", None)

    if state == TIState.SUCCESS:
        return "success"
    if state in set(TerminalTIState) or state == TerminalStateNonSuccess.SERVER_TERMINATED:
        return "_terminal_"
    if state == TIState.DEFERRED:
        return "deferred"
    if state == TIState.UP_FOR_RESCHEDULE:
        return "up_for_reschedule"
    if state == TIState.AWAITING_INPUT:
        return "awaiting_input"
    if state == TIState.UP_FOR_RETRY:
        return "up_for_retry"
    return "__unsupported__"


# It is called "_terminal_" to avoid future conflicts if we added an actual state named "terminal"
TIStateUpdate = Annotated[
    Annotated[TITerminalStatePayload, Tag("_terminal_")]
    | Annotated[TISuccessStatePayload, Tag("success")]
    | Annotated[TIDeferredStatePayload, Tag("deferred")]
    | Annotated[TIRescheduleStatePayload, Tag("up_for_reschedule")]
    | Annotated[TIAwaitingInputStatePayload, Tag("awaiting_input")]
    | Annotated[TIRetryStatePayload, Tag("up_for_retry")],
    Discriminator(ti_state_discriminator),
]


class TIHeartbeatInfo(StrictBaseModel):
    """Schema for TaskInstance heartbeat endpoint."""

    hostname: str
    pid: int


# This model is not used in the API, but it is included in generated OpenAPI schema
# for use in the client SDKs.
class TaskInstance(OmitsMissingRegion, BaseModel):
    """Schema for TaskInstance model with minimal required fields needed for Runtime."""

    id: uuid.UUID

    task_id: str
    dag_id: str
    run_id: str
    try_number: int
    dag_version_id: uuid.UUID
    map_index: int = -1
    region_id: RegionId = None
    region_index: RegionIndex = None
    hostname: str | None = None
    context_carrier: dict | None = None
    # The supervisor routes tasks to a coordinator by queue. The default keeps
    # hand-built instances (tests, dry runs) valid; the executor workload
    # always sends the real value.
    queue: str = "default"


_RuntimeTI = TypeVar("_RuntimeTI", bound=TaskInstance)


def task_instance_to_runtime(ti: TaskInstanceModel, *, model: type[_RuntimeTI], map_index: int) -> _RuntimeTI:
    """Build a runtime identity with a prepared public map index and the region a client sees."""
    from airflow.models.task_coordinates import get_public_region

    region_id, region_index = get_public_region(ti.region_id, ti.region_index)
    return model.model_validate(ti, from_attributes=True).model_copy(
        update={"map_index": map_index, "region_id": region_id, "region_index": region_index}
    )


class AssetReferenceAssetEventDagRun(StrictBaseModel):
    """Schema for AssetModel used in AssetEventDagRunReference."""

    name: str
    uri: str
    extra: dict[str, JsonValue]


class AssetAliasReferenceAssetEventDagRun(StrictBaseModel):
    """Schema for AssetAliasModel used in AssetEventDagRunReference."""

    name: str


class AssetEventDagRunReference(StrictBaseModel):
    """Schema for AssetEvent model used in DagRun."""

    asset: AssetReferenceAssetEventDagRun
    extra: dict[str, JsonValue]
    source_task_id: str | None
    source_dag_id: str | None
    source_run_id: str | None
    source_map_index: int | None
    source_aliases: list[AssetAliasReferenceAssetEventDagRun]
    timestamp: UtcDateTime
    partition_key: str | None = None


class DagRun(StrictBaseModel):
    """Schema for DagRun model with minimal required fields needed for Runtime."""

    # TODO: `dag_id` and `run_id` are duplicated from TaskInstance
    #   See if we can avoid sending these fields from API server and instead
    #   use the TaskInstance data to get the DAG run information in the client (Task Execution Interface).
    dag_id: str
    run_id: str

    logical_date: UtcDateTime | None
    data_interval_start: UtcDateTime | None
    data_interval_end: UtcDateTime | None
    run_after: UtcDateTime
    start_date: UtcDateTime | None
    end_date: UtcDateTime | None
    clear_number: int = 0
    run_type: DagRunType
    state: DagRunState
    conf: dict[str, Any] | None = None
    triggering_user_name: str | None = None
    consumed_asset_events: list[AssetEventDagRunReference]
    partition_key: str | None
    partition_date: UtcDateTime | None = None
    note: str | None = None
    team_name: str | None = None

    @model_validator(mode="before")
    @classmethod
    def safe_extract_from_orm(cls, data: Any) -> Any:
        """
        Safely extract data from SQLAlchemy DagRun instances.

        Handles the 'note' association proxy and provides defaults for unloaded relationships
        to prevent DetachedInstanceError when the instance is not bound to a session.
        """
        from sqlalchemy import inspect as sa_inspect
        from sqlalchemy.exc import NoInspectionAvailable
        from sqlalchemy.orm.state import InstanceState

        if isinstance(data, dict):
            return data

        # Check if this is a SQLAlchemy model by looking for the inspection interface
        try:
            insp: InstanceState = sa_inspect(data)
        except NoInspectionAvailable:
            # Not a SQLAlchemy object, return as-is for Pydantic to handle
            return data

        values = {}

        for field_name in cls.model_fields:
            if field_name in insp.dict:
                values[field_name] = insp.dict[field_name]
            elif field_name == "state":
                if "_state" in insp.dict:
                    values["state"] = insp.dict["_state"]
                elif not insp.detached and (state_val := data._state) is not None:
                    values["state"] = state_val

        if "consumed_asset_events" not in values:
            values["consumed_asset_events"] = []

        # Check if dag_run_note is already loaded (avoid lazy load on detached instance)
        if "note" not in values:
            if "dag_run_note" in insp.dict:
                values["note"] = data.note
            else:
                values["note"] = None

        # A property rather than a column, so the loop above never picks it up.
        if not insp.detached:
            values["team_name"] = data.team_name

        return values


class LoopContext(BaseModel):
    """Pinned loop definition and enclosing iteration for a task execution."""

    node_id: str
    index: int = Field(ge=1)
    max_iterations: int = Field(gt=0)
    terminal_task_id: str
    terminal_is_mapped: bool

    region_id: uuid.UUID
    """
    The loop region holding this iteration, which identifies the trajectory it runs in.

    A mapped task's own ``region_id`` is its expansion's, so this is how its instances are tied to the
    unmapped tasks of the same iteration.
    """

    trajectory: int = Field(ge=1)
    """
    The number of ``region_id`` in the loop's chain of regions: 1 for the original, n + 1 for its n-th fork.

    Clearing a loop gate with the later iterations forks the newest loop region, and the iterations from
    ``resumes_from_index`` on run again in the fork.
    """

    forked_from_region_id: Annotated[
        SkipJsonSchema[None] | uuid.UUID, Field(json_schema_extra=_drop_null_default)
    ] = None
    """
    The region ``region_id`` was forked from, the previous one in the chain. Absent for the original region.

    The fork replaces the iterations from ``resumes_from_index`` on, which can be held by earlier regions of
    the chain too.
    """

    resumes_from_index: Annotated[
        SkipJsonSchema[None] | int,
        Field(json_schema_extra=_drop_null_default),
    ] = None
    """The first iteration ``region_id`` holds. Absent for the original region, which holds them from 1."""


class TaskParamSource(str, Enum):
    """Who declared a param of a stub task."""

    DAG = "dag"
    TASK = "task"


class TaskParam(BaseModel):
    """One param of a stub task, as its serialized Dag stores it."""

    value: JsonValue = None
    """
    The param's default. Absent when ``required`` is true.

    A null default is a value, so it is sent as ``null`` with ``required`` false.
    """

    required: bool = False
    """True when the param has no default and a value must come from the Dag run conf."""

    description: str | None = None

    json_schema: dict[str, JsonValue] = Field(default_factory=dict)
    """The JSON schema the value is validated against."""

    source: TaskParamSource | None = None


class TaskAssets(BaseModel):
    """The assets a task of a Lang SDK Dag declares, and the assets its Dag is scheduled on."""

    inlets: list[AssetProfile] = Field(default_factory=list)
    """The inlets the task declares, as stored in the Dag: assets, references and aliases."""

    outlets: list[AssetProfile] = Field(default_factory=list)
    """The outlets the task declares, as stored in the Dag: assets, references and aliases."""

    schedule_assets: list[AssetProfile] = Field(default_factory=list)
    """
    The assets in the schedule of the Dag, with their conditions flattened.

    References and aliases are left out. An asset the task also declares appears in each list.
    """


class TIRunContext(BaseModel):
    """Response schema for TaskInstance run context."""

    dag_run: DagRun
    """DAG run information for the task instance."""

    loop: LoopContext | None = None

    expanded_ti_count: Annotated[
        SkipJsonSchema[None] | int,
        Field(json_schema_extra=_drop_null_default),
    ] = None
    """
    Number of live, non-removed instances in the mapped task's expansion this instance belongs to.

    ``None`` for a task that isn't mapped. Inside a loop, it counts the instances of this iteration only.
    """

    task_reschedule_count: int = 0
    """How many times the task has been rescheduled."""

    first_task_reschedule_start_date: UtcDateTime | None = None
    """The first reschedule start date for the task instance, if it has been rescheduled."""

    max_tries: int
    """Maximum number of tries for the task instance (from DB)."""

    variables: Annotated[list[VariableResponse], Field(default_factory=list)]
    """Variables that can be accessed by the task instance."""

    connections: Annotated[list[ConnectionResponse], Field(default_factory=list)]
    """Connections that can be accessed by the task instance."""

    next_method: str | None = None
    """Method to call. Set when task resumes from a trigger."""
    next_kwargs: dict[str, Any] | str | None = None
    """
    Args to pass to ``next_method``.

    Can either be a "decorated" dict, or a string encrypted with the shared Fernet key.
    """

    xcom_keys_to_clear: Annotated[list[str], Field(default_factory=list)]
    """List of Xcom keys that need to be cleared and purged on by the worker."""

    should_retry: bool = False
    """If the ti encounters an error, whether it should enter retry or failed state."""

    start_date: UtcDateTime | None = None
    """
    The original start date of the task instance.

    When resuming from deferral, this is set to the task's original ``start_date`` so the
    supervisor uses it instead of ``datetime.now()``.  This ensures ``context["ti"].start_date``
    always reflects when the task *first* started, not when it was rescheduled/resumed.
    """

    arg_bindings: list[TaskArgBinding] | None = None
    """
    Ordered argument binding spec for stub (foreign-runtime) tasks.

    ``None`` for regular tasks and for stub tasks that declare no parameters.

    For a mapped instance of a Python Dag with stub TaskHandler, the supervisor replaces them with
    the sidecar's ``LiteralArgBinding`` and ``XComSequenceArgBinding`` results before ``StartupDetails``.
    """

    needs_mapped_length: bool | None = None
    """
    Whether the supervisor has to measure this task's return value.

    Set only for a Lang-SDK task: True when its return value is expanded over downstream.
    None for a Python task, which measures its own.
    """

    execution_timeout: float | None = Field(
        default=None,
        description=(
            "The execution_timeout in seconds set on a task a language SDK runs, from its serialized Dag. "
            "Unset when the task sets none. Zero means no timeout and a negative value has already "
            "elapsed, as for a Python task. A Python task runs its own timer in the task runner instead, "
            "and gets no value here."
        ),
    )

    task_assets: TaskAssets | None = None
    """
    The inlets, outlets and schedule assets of a stub task, from its serialized Dag.

    ``None`` for a regular task, whose own runner reads them from the Dag file.
    """

    # The title keeps the generated Go model from reusing another field's untyped ``Params`` type.
    params: Annotated[dict[str, TaskParam] | None, Field(title="TaskParams")] = None
    """
    The params of a stub (foreign-runtime) task, in order: the Dag's params with the task's own on top.

    From the API server, they are as the serialized Dag stores them. The supervisor replaces each value with
    the resolved one before the runtime sees them. ``None`` for a regular task, and empty for a stub with no
    params.
    """
    returns_dag_result: bool = Field(
        default=False,
        description=(
            "Whether the task's return value is part of the Dag run's result. Set only for a task a language "
            "SDK runs, from its serialized Dag. The runtime sends dag_result on the XComs it pushes when it is true."
        ),
    )

    multi_team: bool = False
    """
    Whether the deployment runs in multi-team mode.

    Sent explicitly because a worker cannot read ``core.multi_team`` itself: its config is
    not guaranteed to match the scheduler's, and reading it as disabled while it is in fact
    enabled would drop team scoping and apply a team's plugins to every task. ``team_name``
    cannot stand in for this, being ``None`` both for a teamless task and for every task
    when multi-team is off.
    """


class PrevSuccessfulDagRunResponse(BaseModel):
    """Schema for response with previous successful DagRun information for Task Template Context."""

    data_interval_start: UtcDateTime | None = None
    data_interval_end: UtcDateTime | None = None
    start_date: UtcDateTime | None = None
    end_date: UtcDateTime | None = None


class PreviousTIResponse(OmitsMissingRegion, BaseModel):
    """Schema for response with previous TaskInstance information."""

    task_id: str
    dag_id: str
    run_id: str
    logical_date: UtcDateTime | None = None
    start_date: UtcDateTime | None = None
    end_date: UtcDateTime | None = None
    state: str | None = None
    try_number: int
    map_index: int | None = -1
    region_id: RegionId = None
    region_index: RegionIndex = None
    duration: float | None = None


class TaskStatesResponse(BaseModel):
    """Response for task states with run_id, task and state."""

    task_states: dict[str, Any]


class TaskBreadcrumbsResponse(BaseModel):
    """Response for task breadcrumbs."""

    breadcrumbs: Iterable[dict[str, Any]]


class InactiveAssetsResponse(BaseModel):
    """Response for inactive assets."""

    inactive_assets: Annotated[list[AssetProfile], Field(default_factory=list)]
