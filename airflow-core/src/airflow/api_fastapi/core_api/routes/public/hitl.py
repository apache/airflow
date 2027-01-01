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

from dataclasses import dataclass
from typing import TYPE_CHECKING, Annotated, Any
from uuid import UUID

import structlog
from fastapi import Depends, HTTPException, Query, status
from sqlalchemy import select
from sqlalchemy.orm import joinedload

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.common.dagbag import DagBagDep
from airflow.api_fastapi.common.db.common import SessionDep, paginated_select
from airflow.api_fastapi.common.parameters import (
    QueryHITLDetailBodySearch,
    QueryHITLDetailDagIdPatternSearch,
    QueryHITLDetailDagIdPrefixPatternSearch,
    QueryHITLDetailMapIndexFilter,
    QueryHITLDetailRespondedUserIdFilter,
    QueryHITLDetailRespondedUserNameFilter,
    QueryHITLDetailResponseReceivedFilter,
    QueryHITLDetailSubjectSearch,
    QueryHITLDetailTaskIdFilter,
    QueryHITLDetailTaskIdPatternSearch,
    QueryHITLDetailTaskIdPrefixPatternSearch,
    QueryLimit,
    QueryOffset,
    QueryTIStateFilter,
    RangeFilter,
    SortParam,
    _DagIdTeamsFilter,
    datetime_range_filter_factory,
    teams_filter_factory,
)
from airflow.api_fastapi.common.router import AirflowRouter
from airflow.api_fastapi.core_api.datamodels.hitl import (
    HITLDetail,
    HITLDetailCollection,
    HITLDetailHistory,
    HITLDetailResponse,
    UpdateHITLDetailPayload,
    restore_masked_params_input,
)
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.core_api.security import (
    GetUserDep,
    ReadableTIFilterDep,
    get_auth_manager,
    requires_access_dag,
)
from airflow.api_fastapi.core_api.services.public.task_coordinates import (
    TaskCoordinateView,
    resolve_task_scope,
)
from airflow.api_fastapi.logging.decorators import action_logging
from airflow.exceptions import ParamValidationError
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun
from airflow.models.hitl import HITLDetail as HITLDetailModel, HITLUser
from airflow.models.renderedtifields import load_legacy_rendered_fields
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.models.taskinstance import TaskInstance as TI
from airflow.models.trigger import handle_event_submit
from airflow.serialization.definitions.param import SerializedParam, SerializedParamsDict
from airflow.triggers.base import TriggerEvent
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from collections.abc import Mapping

task_instances_hitl_router = AirflowRouter(
    tags=["Task Instance"],
    prefix="/dags/{dag_id}/dagRuns/{dag_run_id}",
)
task_instance_hitl_path = "/taskInstances/{task_id}/{map_index}/hitlDetails"

log = structlog.get_logger(__name__)


@dataclass
class HITLDetailView:
    """Expose the selected execution with its public mapping coordinates."""

    value: HITLDetailModel
    task_instance: TaskCoordinateView

    def __getattr__(self, name: str) -> Any:
        return getattr(self.value, name)


def _validate_params_input(params: Mapping[str, Any], params_input: Mapping[str, Any]) -> None:
    """
    Raise ``ParamValidationError`` if ``params_input`` is not a valid answer to the request's ``params``.

    Mirrors ``HITLOperator.validate_params_input``: when both are given, the answer must name exactly
    the declared params, and each value must pass its param's JSON Schema. A param stored without a
    schema, as older providers store it, accepts any value.
    """
    if not params or not params_input:
        return
    if set(params) != set(params_input):
        raise ParamValidationError(
            f"params_input {sorted(params_input)} does not match params {sorted(params)}."
        )
    SerializedParamsDict(
        {key: _build_answer_param(value, params[key]) for key, value in params_input.items()}
    ).validate()


def _build_answer_param(value: Any, spec: Any) -> SerializedParam:
    """
    Build a param holding the submitted ``value``, with the JSON Schema from the field's ``spec``.

    A ``spec`` without a schema, such as a plain value older providers store, attaches none, so any
    value passes.
    """
    param = SerializedParam(value)
    if isinstance(spec, dict) and isinstance(spec.get("schema"), dict):
        # Set rather than passed as keywords: a schema's own "default" or "description" would
        # collide with SerializedParam's arguments.
        param.schema = spec["schema"]
    return param


def _get_task_instance_with_hitl_detail(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
    dag_bag: DagBagDep,
    map_index: int,
    try_number: int | None = None,
    region_id: UUID | None = None,
    region_index: int | None = None,
) -> TI:
    scope = resolve_task_scope(
        dag_id=dag_id,
        run_id=dag_run_id,
        task_id=task_id,
        resolver=TaskCoordinateResolver(dag_bag, session),
        map_index=map_index,
        region_id=region_id,
        region_index=region_index,
    )
    query = (
        select(TI)
        .where(
            TI.dag_id == dag_id,
            TI.run_id == dag_run_id,
            TI.task_id == task_id,
            TI.region_id == scope.region_id,
            TI.region_index == scope.region_index,
        )
        .options(joinedload(TI.hitl_detail), joinedload(TI.rendered_task_instance_fields))
    )
    if try_number is not None:
        query = query.where(TI.try_number == try_number).execution_options(include_all_attempts=True)
    ti = session.scalar(query)

    if ti is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=(
                f"The Task Instance with dag_id: `{dag_id}`, run_id: `{dag_run_id}`, "
                f"task_id: `{task_id}` and map_index: `{map_index}` was not found"
            ),
        )

    if not ti.hitl_detail:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Human-in-the-loop detail does not exist for Task Instance with id {ti.id}",
        )

    load_legacy_rendered_fields([ti], session=session)
    return ti


@task_instances_hitl_router.patch(
    task_instance_hitl_path,
    responses=create_openapi_http_exception_doc(
        [
            status.HTTP_400_BAD_REQUEST,
            status.HTTP_403_FORBIDDEN,
            status.HTTP_404_NOT_FOUND,
            status.HTTP_409_CONFLICT,
        ]
    ),
    dependencies=[
        Depends(requires_access_dag(method="PUT", access_entity=DagAccessEntity.HITL_DETAIL)),
        Depends(action_logging()),
    ],
)
def update_hitl_detail(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    update_hitl_detail_payload: UpdateHITLDetailPayload,
    user: GetUserDep,
    session: SessionDep,
    dag_bag: DagBagDep,
    map_index: int = -1,
    region_id: UUID | None = None,
    region_index: int | None = None,
) -> HITLDetailResponse:
    """Update a Human-in-the-loop detail."""
    task_instance = _get_task_instance_with_hitl_detail(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        session=session,
        dag_bag=dag_bag,
        map_index=map_index,
        region_id=region_id,
        region_index=region_index,
    )

    # Acquire row locks in a fixed order -- TaskInstance first, then the HITL row -- matching the
    # Execution API park transition, so a human response racing the worker's park cannot deadlock.
    # Locking the TI also serializes respond-vs-clear (the clear path locks the TI, not the HITL row).
    locked_ti = (
        session.get(TI, task_instance.id, with_for_update={"of": TI}, populate_existing=True)
        if isinstance(task_instance, TI)
        else None
    )
    if locked_ti is None or locked_ti.working_set is not True:
        raise HTTPException(status.HTTP_409_CONFLICT, "The Task Instance is no longer current")
    # Lock the hitl_detail row (FOR UPDATE OF hitl_detail). of= scopes the lock to hitl_detail, which
    # eager-joins task_instance (lazy="joined"); a bare with_for_update() would emit FOR UPDATE against
    # the nullable side of that outer join, which Postgres rejects. populate_existing re-reads the
    # joinedloaded row under the lock, so assignees and options are validated against the request committed
    # by a concurrent upsert from the re-run, not the snapshot taken before locking.
    hitl_detail_model = session.scalar(
        select(HITLDetailModel)
        .where(HITLDetailModel.ti_id == task_instance.id)
        .with_for_update(of=HITLDetailModel)
        .execution_options(populate_existing=True)
    )
    if hitl_detail_model is None:
        raise HTTPException(status.HTTP_404_NOT_FOUND, "Human-in-the-loop detail does not exist")
    if hitl_detail_model.response_received:
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail=(
                f"Human-in-the-loop detail has already been updated for Task Instance with id {task_instance.id} "
                "and is not allowed to write again."
            ),
        )
    if (
        update_hitl_detail_payload.request_created_at is not None
        and update_hitl_detail_payload.request_created_at != hitl_detail_model.created_at
    ):
        # The task asked again since the client loaded the request, so this answer was given
        # while reading other content (an operator that pauses more than once in one run).
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            "The Human-in-the-loop request was replaced after it was loaded. Reload it and answer "
            "the request that is waiting now.",
        )

    user_id = user.get_id()
    user_name = user.get_name()
    if isinstance(user_id, int):
        # FabAuthManager (ab_user) store user id as integer, but common interface is string type
        user_id = str(user_id)
    hitl_user = HITLUser(id=user_id, name=user.get_display_name())
    if hitl_detail_model.assigned_users:
        # Convert assigned_users list to set of user IDs for authorization check
        assigned_user_ids = {assigned_user["id"] for assigned_user in hitl_detail_model.assigned_users}
        if not get_auth_manager().is_authorized_hitl_task(assigned_users=assigned_user_ids, user=user):
            log.error("User=%s (id=%s) is not a respondent for the task", user_name, user_id)
            raise HTTPException(
                status.HTTP_403_FORBIDDEN,
                f"User={user_name} (id={user_id}) is not a respondent for the task.",
            )

    # Write-side validation: reject an invalid response here (400) instead of accepting it and
    # failing the task later on resume. Mirrors HITLOperator.validate_chosen_options + cardinality.
    allowed_options = set(hitl_detail_model.options or [])
    invalid_options = set(update_hitl_detail_payload.chosen_options) - allowed_options
    if invalid_options:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            f"Invalid options {sorted(invalid_options)}; allowed options are {sorted(allowed_options)}.",
        )
    if not hitl_detail_model.multiple and len(update_hitl_detail_payload.chosen_options) > 1:
        raise HTTPException(
            status.HTTP_400_BAD_REQUEST,
            "Multiple options chosen but this Human-in-the-loop task accepts only a single option.",
        )
    params_input = restore_masked_params_input(
        hitl_detail_model.params or {}, update_hitl_detail_payload.params_input
    )
    try:
        _validate_params_input(hitl_detail_model.params or {}, params_input)
    except ParamValidationError as e:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(e)) from e

    if not hitl_detail_model.is_awaited_by(locked_ti):
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            "The Task Instance is no longer waiting for a response, so this Human-in-the-loop response "
            "was not recorded.",
        )

    hitl_detail_model.responded_by = dict(hitl_user)
    hitl_detail_model.responded_at = timezone.utcnow()
    hitl_detail_model.chosen_options = update_hitl_detail_payload.chosen_options
    hitl_detail_model.params_input = params_input
    session.add(hitl_detail_model)

    if locked_ti.state == TaskInstanceState.RUNNING:
        # The running task reads the answer itself; if it parks first, the park transition resumes it.
        return HITLDetailResponse.model_validate(hitl_detail_model)

    # Event-driven resume: transition the parked task directly, without a trigger.
    # handle_event_submit packs the response into next_kwargs["event"], sets state=SCHEDULED +
    # scheduled_dttm; the scheduler then re-queues execute_complete. `locked_ti` was locked at the top
    # (TI-before-HITLDetail order), so a concurrent clear cannot interleave between the state check
    # above and the resume and have its reset silently overwritten.
    handle_event_submit(
        TriggerEvent(hitl_detail_model.as_resume_event_payload()),
        task_instance=locked_ti,
        session=session,
    )
    return HITLDetailResponse.model_validate(hitl_detail_model)


@task_instances_hitl_router.get(
    task_instance_hitl_path,
    status_code=status.HTTP_200_OK,
    responses=create_openapi_http_exception_doc(
        [status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]
    ),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.HITL_DETAIL)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
)
def get_hitl_detail(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
    dag_bag: DagBagDep,
    map_index: int = -1,
    region_id: UUID | None = None,
    region_index: int | None = None,
) -> HITLDetail:
    """Get a Human-in-the-loop detail of a specific task instance."""
    task_instance = _get_task_instance_with_hitl_detail(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        session=session,
        dag_bag=dag_bag,
        map_index=map_index,
        region_id=region_id,
        region_index=region_index,
        try_number=None,
    )
    return HITLDetail.model_validate(
        HITLDetailView(
            task_instance.hitl_detail,
            TaskCoordinateView(task_instance, TaskCoordinateResolver(dag_bag, session)),
        )
    )


@task_instances_hitl_router.get(
    task_instance_hitl_path + "/tries/{try_number}",
    status_code=status.HTTP_200_OK,
    responses=create_openapi_http_exception_doc(
        [status.HTTP_400_BAD_REQUEST, status.HTTP_404_NOT_FOUND, status.HTTP_409_CONFLICT]
    ),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.HITL_DETAIL)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
)
def get_hitl_detail_try_detail(
    dag_id: str,
    dag_run_id: str,
    task_id: str,
    session: SessionDep,
    dag_bag: DagBagDep,
    map_index: int = -1,
    try_number: int | None = None,
    region_id: UUID | None = None,
    region_index: int | None = None,
) -> HITLDetailHistory:
    """Get a Human-in-the-loop detail of a specific task instance."""
    task_instance_history = _get_task_instance_with_hitl_detail(
        dag_id=dag_id,
        dag_run_id=dag_run_id,
        task_id=task_id,
        session=session,
        dag_bag=dag_bag,
        map_index=map_index,
        try_number=try_number,
        region_id=region_id,
        region_index=region_index,
    )
    return HITLDetailHistory.model_validate(
        HITLDetailView(
            task_instance_history.hitl_detail,
            TaskCoordinateView(task_instance_history, TaskCoordinateResolver(dag_bag, session)),
        )
    )


@task_instances_hitl_router.get(
    "/hitlDetails",
    status_code=status.HTTP_200_OK,
    responses=create_openapi_http_exception_doc([status.HTTP_400_BAD_REQUEST]),
    dependencies=[
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.HITL_DETAIL)),
        Depends(requires_access_dag(method="GET", access_entity=DagAccessEntity.TASK_INSTANCE)),
    ],
)
def get_hitl_details(
    dag_id: str,
    dag_run_id: str,
    limit: QueryLimit,
    offset: QueryOffset,
    order_by: Annotated[
        SortParam,
        Depends(
            SortParam(
                allowed_attrs=[
                    "ti_id",
                    "subject",
                    "responded_at",
                    "created_at",
                    "responded_by_user_id",
                    "responded_by_user_name",
                ],
                model=HITLDetailModel,
                to_replace={
                    "dag_id": TI.dag_id,
                    "run_id": TI.run_id,
                    "task_display_name": TI.task_display_name,
                    "run_after": DagRun.run_after,
                    "rendered_map_index": TI.rendered_map_index,
                    "task_instance_operator": TI.operator,
                    "task_instance_state": TI.state,
                },
            ).dynamic_depends(),
        ),
    ],
    session: SessionDep,
    dag_bag: DagBagDep,
    # permission filter
    readable_ti_filter: ReadableTIFilterDep,
    # ti related filter
    dag_id_pattern: QueryHITLDetailDagIdPatternSearch,
    dag_id_prefix_pattern: QueryHITLDetailDagIdPrefixPatternSearch,
    task_id: QueryHITLDetailTaskIdFilter,
    task_id_pattern: QueryHITLDetailTaskIdPatternSearch,
    task_id_prefix_pattern: QueryHITLDetailTaskIdPrefixPatternSearch,
    map_index: QueryHITLDetailMapIndexFilter,
    ti_state: QueryTIStateFilter,
    teams: Annotated[_DagIdTeamsFilter, Depends(teams_filter_factory(TI.dag_id))],
    # hitl detail related filter
    response_received: QueryHITLDetailResponseReceivedFilter,
    responded_by_user_id: QueryHITLDetailRespondedUserIdFilter,
    responded_by_user_name: QueryHITLDetailRespondedUserNameFilter,
    subject_patten: QueryHITLDetailSubjectSearch,
    body_patten: QueryHITLDetailBodySearch,
    created_at: Annotated[RangeFilter, Depends(datetime_range_filter_factory("created_at", HITLDetailModel))],
    region_id: Annotated[UUID | None, Query()] = None,
    region_index: Annotated[int | None, Query(ge=-1)] = None,
) -> HITLDetailCollection:
    """Get Human-in-the-loop details."""
    if region_index is not None and region_id is None:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, "region_index requires region_id")
    query = (
        select(HITLDetailModel)
        .join(TI, HITLDetailModel.ti_id == TI.id)
        .join(TI.dag_run)
        .options(
            joinedload(HITLDetailModel.task_instance).options(
                joinedload(TI.dag_run).joinedload(DagRun.dag_model),
                joinedload(TI.task_instance_note),
                joinedload(TI.dag_version).joinedload(DagVersion.bundle),
                joinedload(TI.rendered_task_instance_fields),
            ),
        )
    )
    if dag_id != "~":
        query = query.where(TI.dag_id == dag_id)
    if dag_run_id != "~":
        query = query.where(TI.run_id == dag_run_id)
    if region_id is not None:
        query = query.where(TI.region_id == region_id)
    if region_index is not None:
        query = query.where(TI.region_index == region_index)
    hitl_detail_select, total_entries = paginated_select(
        statement=query,
        filters=[
            # permission filter
            readable_ti_filter,
            # ti related filter
            dag_id_pattern,
            dag_id_prefix_pattern,
            task_id,
            task_id_pattern,
            task_id_prefix_pattern,
            map_index,
            ti_state,
            teams,
            # hitl detail related filter
            response_received,
            responded_by_user_id,
            responded_by_user_name,
            subject_patten,
            body_patten,
            created_at,
        ],
        offset=offset,
        limit=limit,
        order_by=order_by,
        session=session,
    )

    hitl_details = session.scalars(hitl_detail_select).all()
    load_legacy_rendered_fields([detail.task_instance for detail in hitl_details], session=session)

    resolver = TaskCoordinateResolver(dag_bag, session)
    resolver.prefetch_regions([detail.task_instance for detail in hitl_details])

    return HITLDetailCollection(
        hitl_details=[
            HITLDetail.model_validate(
                HITLDetailView(detail, TaskCoordinateView(detail.task_instance, resolver))
            )
            for detail in hitl_details
        ],
        total_entries=total_entries,
    )
