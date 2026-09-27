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

import logging
from contextlib import suppress
from functools import partial
from typing import TYPE_CHECKING, Annotated
from urllib.parse import quote
from uuid import UUID

import attrs
from cadwyn import current_dependency_solver
from fastapi import APIRouter, Body, Depends, HTTPException, Path, Query, Request, Response, status
from fastapi.datastructures import URL
from fastapi.responses import RedirectResponse
from pydantic import BeforeValidator
from sqlalchemy import select
from sqlalchemy.sql.selectable import Select

from airflow.api_fastapi.common.dagbag import DagBagDep
from airflow.api_fastapi.common.db.common import SessionDep
from airflow.api_fastapi.common.types import DecodedJsonValue
from airflow.api_fastapi.common.xcom import reject_reserved_xcom_key
from airflow.api_fastapi.core_api.openapi.exceptions import create_openapi_http_exception_doc
from airflow.api_fastapi.execution_api.datamodels.token import DagParseToken, ExecutionToken, TIToken
from airflow.api_fastapi.execution_api.datamodels.xcom import (
    GetXcomFilterParams,
    GetXComSliceFilterParams,
    XComKeysRequest,
    XComResponse,
    XComSequenceIndexResponse,
    XComSequenceSliceResponse,
)
from airflow.api_fastapi.execution_api.in_process import TRIGGER_TI_ID_HEADER
from airflow.api_fastapi.execution_api.security import (
    _IN_PROCESS_TRIGGERER_ID,
    CurrentExecutionToken,
    DagInGrantedBundle,
    ExecutionAPIRoute,
    ExecutionOrDagParseToken,
    is_write_request,
    reads_only,
    require_task_token,
)
from airflow.api_fastapi.execution_api.versions.v2026_10_30 import IdentifyArchivedTaskStateUpdates
from airflow.api_fastapi.execution_api.versions.v2027_02_28 import ResolveOmittedXComMapIndexByTaskDefinition
from airflow.exceptions import TaskNotFound
from airflow.models.dagrun import DagRun
from airflow.models.dynamic_region import (
    SENTINEL_REGION_ID,
    AmbiguousProducerError,
    build_loop_sequence_order,
)
from airflow.models.task_coordinates import (
    TaskCoordinateResolver,
    build_coordinate_filters,
    enclosing_loop,
    get_public_map_index,
)
from airflow.models.taskinstance import TaskInstance
from airflow.models.trigger import Trigger
from airflow.models.xcom import XCOM_RETURN_KEY, XComModel, xcom_entity
from airflow.utils.db import get_query_count
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.orm.util import AliasedClass
    from sqlalchemy.sql.elements import ColumnElement

    from airflow.models.dagbag import DBDagBag


def has_xcom_access(
    dag_id: str,
    run_id: str,
    task_id: str,
    request: Request,
    session: SessionDep,
    token: ExecutionToken = CurrentExecutionToken,
) -> bool:
    """
    Check whether the requesting task may access the XCom for ``dag_id``.

    In multi-team mode, XCom access is scoped by team ownership (resolved via the
    ``dag -> bundle -> team`` chain). There is no cross-team XCom sharing:

    * reads (``GET``/``HEAD``, or a ``reads_only`` route) are allowed for the requester's own team or for
      global (teamless) dags;
    * writes and deletes are allowed only for the requester's own team; a team
      task may not mutate a global dag's XCom, mirroring how team-scoped
      Variables and Connections behave.

    When multi-team mode is disabled this is a no-op and all access is allowed,
    consistent with Airflow's single-team security model where workers within a
    deployment trust each other. Note this enforces the boundary at the Execution
    API only; it does not constrain code paths with direct database access (e.g.
    the Dag File Processor or Triggerer).
    """
    from airflow.configuration import conf

    write = is_write_request(request)
    xcom_key = request.path_params.get("key")

    log.debug(
        "Checking %s XCom access for task instance '%s' to XCom '%s' on dag '%s'",
        "write" if write else "read",
        token.id,
        xcom_key,
        dag_id,
    )

    if not conf.getboolean("core", "multi_team"):
        return True
    if isinstance(token, DagParseToken):
        # Its bundle grants, enforced by DagInGrantedBundle on the routes that admit it, replace team checks.
        return True

    from airflow.api_fastapi.execution_api.security import (
        _team_name_for_callback_stmt,
        _team_name_for_dag_stmt,
        _team_name_for_ti_stmt,
    )

    requester_team = session.scalar(_team_name_for_ti_stmt(token.id))
    if requester_team is None:
        requester_team = session.scalar(_team_name_for_callback_stmt(token.id))
    target_team = session.scalar(_team_name_for_dag_stmt(dag_id))

    # Same team (including a teamless task accessing a global, teamless dag) is always allowed.
    if target_team == requester_team:
        return True
    # Reads may additionally reach global (teamless) dags; writes and deletes may not.
    if not write and target_team is None:
        return True

    raise HTTPException(
        status_code=status.HTTP_403_FORBIDDEN,
        detail={
            "reason": "access_denied",
            "message": "Task does not have access to this XCom in multi-team mode",
        },
    )


def _get_resolver(dag_bag: DagBagDep, session: SessionDep) -> TaskCoordinateResolver:
    return TaskCoordinateResolver(dag_bag, session)


router = APIRouter(
    route_class=ExecutionAPIRoute,
    responses={
        status.HTTP_401_UNAUTHORIZED: {"description": "Unauthorized"},
        status.HTTP_403_FORBIDDEN: {"description": "Task does not have access to the XCom"},
        status.HTTP_404_NOT_FOUND: {"description": "XCom not found"},
    },
    dependencies=[Depends(has_xcom_access)],
)

log = logging.getLogger(__name__)

_ResolverDep = Annotated[TaskCoordinateResolver, Depends(_get_resolver)]


def _get_calling_ti(token: ExecutionToken, *, session: Session) -> TaskInstance | None:
    """Return the requesting task instance, or None for any other caller."""
    if token.claims.scope != "execution":
        return None
    return session.get(TaskInstance, token.id)


@attrs.frozen
class _XComRead:
    """The XCom rows a read selects, and whether they are the executions of a loop task seen from outside it."""

    statement: Select
    loop_sequence: bool = False

    def get_order(self, entity: AliasedClass, *, descending: bool = False) -> tuple[ColumnElement, ...]:
        """Order the rows by their place in the sequence the read returns, or reverse that order."""
        columns = (
            build_loop_sequence_order(entity.region_id, entity.region_index)
            if self.loop_sequence
            else (entity.map_index,)
        )
        return tuple(column.desc() if descending else column.asc() for column in columns)


def _build_xcom_read(
    *,
    dag_id: str,
    run_id: str,
    task_id: str,
    key: str | None,
    resolver: TaskCoordinateResolver,
    token: ExecutionToken,
    map_index: int | None = None,
    include_prior_dates: bool = False,
    previous_iteration: bool = False,
    sequence: bool = False,
    region_id: UUID | None = None,
    region_index: int | None = None,
    session: Session,
) -> _XComRead:
    """
    Select the XCom rows of the producers visible to the calling task instance.

    A ``sequence`` read returns several values in order. When it targets a loop task from outside that
    loop, it covers every iteration of the task rather than the one a caller inside the loop would see.

    ``region_id`` and ``region_index`` name the producer's region and pass explicitly, whatever the
    caller's own: a value that points at other XComs of its producer (an iterated task's result) reads
    them from the pass it was pushed in, by a reader outside the loop or in a later pass alike.

    ``key`` None selects the rows of every key, for a caller that filters keys itself.
    """
    read = partial(
        XComModel.get_many,
        dag_ids=dag_id,
        run_id=run_id,
        task_ids=task_id,
        key=key,
        include_prior_dates=include_prior_dates,
    )
    try:
        if previous_iteration and include_prior_dates:
            raise ValueError("previous_iteration cannot be combined with prior dates")
        scoped = region_id is not None or region_index is not None
        if scoped and include_prior_dates:
            raise ValueError("An explicit producer region cannot be combined with prior dates")
        if region_id not in (None, SENTINEL_REGION_ID) and region_index is None:
            # A region alone names every pass of it, and a read of one value would answer with
            # whichever the database returns first.
            raise ValueError("An explicit producer region_id requires its region_index")
        # An explicit region is checked below, also for a task without regions: it is refused or not
        # found there rather than answered with the task's top-level value.
        if (
            not previous_iteration
            and not scoped
            and not resolver.has_regions(dag_id, None if include_prior_dates else run_id, task_id)
        ):
            return _XComRead(read(region_id=SENTINEL_REGION_ID, map_indexes=map_index))
        caller = _get_calling_ti(token, session=session)
        if include_prior_dates:
            task = None
            if session.scalar(select(DagRun.id).where(DagRun.dag_id == dag_id, DagRun.run_id == run_id)):
                with suppress(TaskNotFound):
                    task = resolver.get_task(
                        dag_id,
                        run_id,
                        task_id,
                        dag_version_id=caller.dag_version_id
                        if caller and (caller.dag_id, caller.run_id) == (dag_id, run_id)
                        else None,
                    )
            if task is not None and enclosing_loop(task) is not None:
                raise ValueError("Prior-date lookups are not supported for tasks inside a loop")
            return _XComRead(
                read(region_id=SENTINEL_REGION_ID, include_node_regions=True, map_indexes=map_index)
            )
        loop_sequence = sequence and resolver.is_loop_task_read_from_outside(
            dag_id=dag_id, run_id=run_id, task_id=task_id, caller=caller
        )
        return _XComRead(
            XComModel.get_many(
                run_id=run_id,
                key=key,
                producer_ids=resolver.select_producer_ids(
                    dag_id=dag_id,
                    run_id=run_id,
                    task_id=task_id,
                    caller=caller,
                    map_indexes=map_index,
                    previous_iteration=previous_iteration,
                    all_iterations=loop_sequence,
                    region_id=region_id,
                    region_index=region_index,
                ),
            ),
            loop_sequence=loop_sequence,
        )
    except AmbiguousProducerError as error:
        raise HTTPException(status.HTTP_409_CONFLICT, str(error)) from error
    except ValueError as error:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error


def _resolve_trigger_token(
    request: Request,
    session: SessionDep,
    token: ExecutionToken = CurrentExecutionToken,
    dependency_solver=Depends(current_dependency_solver),
) -> ExecutionToken:
    """
    Return the identity an XCom request acts as.

    A request made by a trigger's code carries its task instance's id in ``TRIGGER_TI_ID_HEADER``. The
    triggerer subprocess can forge the header, so it is only honoured on the triggerer's in-process API.

    A write acts as the claimed task instance only while it is deferred on a trigger assigned to the calling
    triggerer. A read acts as it while that try is live, in any state, because a trigger's ``on_kill`` runs
    after the task instance leaves ``deferred`` and the trigger row is gone; reads are not a security
    boundary on this API, which already serves every XCom. Anything else gets a 403.
    """
    header = request.headers.get(TRIGGER_TI_ID_HEADER)
    # The endpoint runs with Cadwyn's re-solved dependencies, so checking there reuses the endpoint's session.
    if header is None or dependency_solver != "cadwyn":
        return token

    triggerer_id = request.scope.get(_IN_PROCESS_TRIGGERER_ID)
    if triggerer_id is None:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "reason": "access_denied",
                "message": f"{TRIGGER_TI_ID_HEADER} is only accepted from the triggerer",
            },
        )

    try:
        claimed = UUID(header)
    except ValueError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"reason": "invalid_request", "message": f"{TRIGGER_TI_ID_HEADER} must be a UUID"},
        )

    if request.method in ("GET", "HEAD"):
        permitted = (
            session.scalar(
                select(TaskInstance.working_set)
                .where(TaskInstance.id == claimed)
                .execution_options(include_all_attempts=True)
            )
            is True
        )
        denial = "Task instance is not a live attempt"
    else:
        permitted = (
            session.scalar(
                select(TaskInstance.id)
                .join(Trigger, Trigger.id == TaskInstance.trigger_id)
                .where(
                    TaskInstance.id == claimed,
                    Trigger.triggerer_id == triggerer_id,
                    TaskInstance.state == TaskInstanceState.DEFERRED,
                )
            )
            is not None
        )
        denial = "Task instance is not deferred on a trigger assigned to this triggerer"
    if not permitted:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={"reason": "access_denied", "message": denial},
        )
    return token.model_copy(update={"id": claimed})


_TriggerAwareToken = Depends(_resolve_trigger_token)


def _resolve_trigger_ti_token(token: ExecutionToken = _TriggerAwareToken) -> TIToken:
    return require_task_token(token)


_TriggerAwareTIToken = Depends(_resolve_trigger_ti_token)


@router.get(
    "/{dag_id}/{run_id}/{task_id}/{key:path}/item/{offset}",
    dependencies=[ExecutionOrDagParseToken, DagInGrantedBundle],
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_400_BAD_REQUEST, "The request selects an invalid combination of producers"),
            (status.HTTP_409_CONFLICT, "Several live task instances produce the requested value"),
        ]
    ),
    description="Get a single XCom value from a mapped task by sequence index",
)
def get_mapped_xcom_by_index(
    dag_id: str,
    run_id: str,
    task_id: str,
    key: Annotated[str, Path(min_length=1)],
    offset: int,
    session: SessionDep,
    resolver: _ResolverDep,
    previous_iteration: bool = False,
    token: ExecutionToken = _TriggerAwareToken,
) -> XComSequenceIndexResponse:
    xcom_read = _build_xcom_read(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        key=key,
        session=session,
        resolver=resolver,
        token=token,
        previous_iteration=previous_iteration,
        sequence=True,
    )
    entity = xcom_entity(xcom_read.statement)
    xcom_query = xcom_read.statement.order_by(None)
    if offset >= 0:
        xcom_query = xcom_query.order_by(*xcom_read.get_order(entity)).offset(offset)
    else:
        xcom_query = xcom_query.order_by(*xcom_read.get_order(entity, descending=True)).offset(-1 - offset)

    result: XComModel | None
    if (result := session.scalars(xcom_query.limit(1)).first()) is None:
        message = (
            f"XCom with {key=} {offset=} not found for task {task_id!r} in DAG run {run_id!r} of {dag_id!r}"
        )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"reason": "not_found", "message": message},
        )
    return XComSequenceIndexResponse(result.value)


def _get_sliced_query_or_empty(query: Select, low: int, high: int) -> Select:
    low = max(low, 0)
    if high <= low:
        return query.limit(0)
    return query.slice(low, high)


@router.get(
    "/{dag_id}/{run_id}/{task_id}/{key:path}/slice",
    dependencies=[ExecutionOrDagParseToken, DagInGrantedBundle],
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_400_BAD_REQUEST, "The request selects an invalid combination of producers"),
            (status.HTTP_409_CONFLICT, "Several live task instances produce the requested value"),
        ]
    ),
    description="Get XCom values from a mapped task by sequence slice",
)
def get_mapped_xcom_by_slice(
    dag_id: str,
    run_id: str,
    task_id: str,
    key: Annotated[str, Path(min_length=1)],
    params: Annotated[GetXComSliceFilterParams, Query()],
    session: SessionDep,
    resolver: _ResolverDep,
    token: ExecutionToken = _TriggerAwareToken,
) -> XComSequenceSliceResponse:
    xcom_read = _build_xcom_read(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        key=key,
        session=session,
        resolver=resolver,
        token=token,
        include_prior_dates=params.include_prior_dates,
        previous_iteration=params.previous_iteration,
        sequence=True,
    )
    entity = xcom_entity(xcom_read.statement)
    query = xcom_read.statement.order_by(None)
    ascending, descending = xcom_read.get_order(entity), xcom_read.get_order(entity, descending=True)

    step = params.step or 1

    # We want to optimize negative slicing (e.g. seq[-10:]) by not doing an
    # additional COUNT query if possible. This is possible unless both start and
    # stop are explicitly given and have different signs.
    if (start := params.start) is None:
        if (stop := params.stop) is None:
            if step >= 0:
                query = query.order_by(*ascending)
            else:
                query = query.order_by(*descending)
                step = -step
        elif stop >= 0:
            query = query.order_by(*ascending)
            if step >= 0:
                query = query.limit(stop)
            else:
                query = query.offset(stop + 1)
        else:
            query = query.order_by(*descending)
            step = -step
            if step > 0:
                query = query.limit(-stop - 1)
            else:
                query = query.offset(-stop)
    elif start >= 0:
        query = query.order_by(*ascending)
        if (stop := params.stop) is None:
            if step >= 0:
                query = query.offset(start)
            else:
                query = query.limit(start + 1)
        else:
            if stop < 0:
                stop += get_query_count(query, session=session)
            if step >= 0:
                query = _get_sliced_query_or_empty(query, start, stop)
            else:
                query = _get_sliced_query_or_empty(query, stop + 1, start + 1)
    else:
        query = query.order_by(*descending)
        step = -step
        if (stop := params.stop) is None:
            if step > 0:
                query = query.offset(-start - 1)
            else:
                query = query.limit(-start)
        else:
            if stop >= 0:
                stop -= get_query_count(query, session=session)
            if step > 0:
                query = _get_sliced_query_or_empty(query, -1 - start, -1 - stop)
            else:
                query = _get_sliced_query_or_empty(query, -stop, -start)

    values = [row.value for row in session.execute(query.with_only_columns(entity.value)).all()]
    if step != 1:
        values = values[::step]
    return XComSequenceSliceResponse(values)


@router.head(
    "/{dag_id}/{run_id}/{task_id}/{key:path}",
    dependencies=[ExecutionOrDagParseToken, DagInGrantedBundle],
    responses={
        **create_openapi_http_exception_doc(
            [
                (status.HTTP_400_BAD_REQUEST, "map_index cannot be specified in a HEAD request"),
                (status.HTTP_409_CONFLICT, "Several live task instances produce the requested value"),
            ]
        ),
        status.HTTP_200_OK: {
            "description": "Metadata about the number of matching XCom values",
            "headers": {
                "Content-Range": {
                    "schema": {"pattern": r"^map_indexes \d+$"},
                    "description": "The number of (mapped) XCom values found for this task.",
                },
            },
        },
    },
    description="Returns the count of mapped XCom values found in the `Content-Range` response header",
)
def head_xcom(
    dag_id: str,
    run_id: str,
    task_id: str,
    key: str,
    response: Response,
    session: SessionDep,
    resolver: _ResolverDep,
    map_index: Annotated[int | None, Query()] = None,
    previous_iteration: bool = False,
    token: ExecutionToken = _TriggerAwareToken,
) -> None:
    """Get the count of XComs from database - not other XCom Backends."""
    if map_index is not None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={"reason": "invalid_request", "message": "Cannot specify map_index in a HEAD request"},
        )

    xcom_query = _build_xcom_read(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        key=key,
        session=session,
        resolver=resolver,
        token=token,
        previous_iteration=previous_iteration,
        sequence=True,
    ).statement
    count = get_query_count(xcom_query, session=session)
    # Tell the caller how many items in this query. We define a custom range unit (HTTP spec only defines
    # "bytes" but we can add our own)
    response.headers["Content-Range"] = f"map_indexes {count}"


def _resolve_omitted_map_index(
    *,
    dag_id: str,
    run_id: str,
    task_id: str,
    params: GetXcomFilterParams,
    resolver: TaskCoordinateResolver,
    caller: TaskInstance | None,
) -> int | None:
    """
    Return the map index to read for an omitted one, or None for every instance.

    A mapped operator, or a task in a mapped task group, reads every instance,
    however many it expanded to. The task is looked up in the Dag version its
    run uses, or the caller's own if the caller is in the same run, as reads of
    a given map index do.

    Everything else reads -1: an unmapped task, one that cannot be found, a read
    with ``offset`` or ``include_prior_dates``, and older API versions. A task
    with no regional instances in the run is never mapped, so the Dag is only
    loaded for a task that has some.
    """
    if params.offset is not None or params.include_prior_dates:
        return -1
    if not ResolveOmittedXComMapIndexByTaskDefinition.is_applied:
        return -1
    if not resolver.has_regions(dag_id, run_id, task_id):
        return -1
    if caller is not None and (caller.dag_id, caller.run_id) == (dag_id, run_id):
        dag_version_id = caller.dag_version_id
    else:
        dag_version_id = None
    try:
        task = resolver.get_task(dag_id, run_id, task_id, dag_version_id=dag_version_id)
    except AmbiguousProducerError as error:
        raise HTTPException(status.HTTP_409_CONFLICT, str(error)) from error
    except (TaskNotFound, ValueError):
        return -1
    return None if task.get_needs_expansion() else -1


@router.get(
    "/{dag_id}/{run_id}/{task_id}/{key:path}",
    dependencies=[ExecutionOrDagParseToken, DagInGrantedBundle],
    responses={
        **create_openapi_http_exception_doc(
            [
                (status.HTTP_400_BAD_REQUEST, "The request selects an invalid combination of producers"),
                (status.HTTP_409_CONFLICT, "Several live task instances produce the requested value"),
            ]
        ),
        status.HTTP_307_TEMPORARY_REDIRECT: {
            "description": "An omitted map index reads every instance of a mapped task, from the slice",
        },
    },
    description="Get a single XCom Value",
    response_model=XComResponse,
)
def get_xcom(
    dag_id: str,
    run_id: str,
    task_id: str,
    key: Annotated[str, Path(min_length=1)],
    params: Annotated[GetXcomFilterParams, Query()],
    request: Request,
    session: SessionDep,
    resolver: _ResolverDep,
    token: ExecutionToken = _TriggerAwareToken,
) -> XComResponse | RedirectResponse:
    """
    Get an Airflow XCom from database - not other XCom Backends.

    A read of every instance of a mapped task is redirected to the slice
    endpoint, which lists one stored value per instance.
    """
    if params.map_index is not None:
        map_index: int | None = params.map_index
    else:
        map_index = _resolve_omitted_map_index(
            dag_id=dag_id,
            run_id=run_id,
            task_id=task_id,
            params=params,
            resolver=resolver,
            caller=_get_calling_ti(token, session=session),
        )
    owner = None
    if token.claims.scope == "execution":
        owner = session.execute(
            select(TaskInstance.id, TaskInstance.working_set)
            .where(
                TaskInstance.id == token.id,
                TaskInstance.dag_id == dag_id,
                TaskInstance.run_id == run_id,
                TaskInstance.task_id == task_id,
                *build_coordinate_filters(TaskInstance, map_index=map_index),
            )
            .limit(1)
            .execution_options(include_all_attempts=True)
        ).first()
    if (
        owner is not None
        and owner.working_set is None
        and not params.include_prior_dates
        and params.offset is None
    ):
        identify_archived = IdentifyArchivedTaskStateUpdates.is_applied
        raise HTTPException(
            status_code=status.HTTP_410_GONE if identify_archived else status.HTTP_404_NOT_FOUND,
            detail={
                "reason": "not_found",
                "message": (
                    "Task Instance not found in the working set; its attempt has been archived"
                    if identify_archived
                    else "Task Instance not found"
                ),
            },
        )
    if map_index is None:
        if params.region_id is not None or params.region_index is not None:
            # The slice endpoint takes no region: redirected there, the read would be answered
            # from the caller's own pass, or from every pass.
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST,
                "An explicit producer region cannot be combined with a read of every instance of a "
                "mapped task: name a map_index",
            )
        segment = quote(key, safe="")
        segment = {".": "%2E", "..": "%2E%2E"}.get(segment, segment)
        return RedirectResponse(URL(path=f"{segment}/slice", query=request.url.query))
    xcom_read = _build_xcom_read(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        key=key,
        session=session,
        resolver=resolver,
        token=token,
        map_index=map_index if params.offset is None else None,
        include_prior_dates=params.include_prior_dates,
        previous_iteration=params.previous_iteration,
        sequence=params.offset is not None,
        region_id=params.region_id,
        region_index=params.region_index,
    )
    entity = xcom_entity(xcom_read.statement)
    xcom_query = xcom_read.statement
    if params.offset is not None:
        xcom_query = xcom_query.where(entity.value.is_not(None)).order_by(None)
        if params.offset >= 0:
            xcom_query = xcom_query.order_by(*xcom_read.get_order(entity)).offset(params.offset)
        else:
            xcom_query = xcom_query.order_by(*xcom_read.get_order(entity, descending=True)).offset(
                -1 - params.offset
            )

    # We use `BaseXCom.get_many` to fetch XComs directly from the database, bypassing the XCom Backend.
    # This avoids deserialization via the backend (e.g., from a remote storage like S3) and instead
    # retrieves the raw serialized value from the database. By not relying on `XCom.get_many` or `XCom.get_one`
    # (which automatically deserializes using the backend), we avoid potential
    # performance hits from retrieving large data files into the API server.
    result: XComModel | None
    if (result := session.scalars(xcom_query.limit(1)).first()) is None:
        if params.offset is None:
            message = (
                f"XCom with {key=} map_index={map_index} not found for "
                f"task {task_id!r} in DAG run {run_id!r} of {dag_id!r}"
            )
        else:
            message = (
                f"XCom with {key=} offset={params.offset} not found for "
                f"task {task_id!r} in DAG run {run_id!r} of {dag_id!r}"
            )
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail={"reason": "not_found", "message": message},
        )

    return XComResponse(key=key, value=result.value)


@router.post(
    "/{dag_id}/{run_id}/{task_id}",
    dependencies=[ExecutionOrDagParseToken, DagInGrantedBundle],
    responses=create_openapi_http_exception_doc(
        [
            (status.HTTP_400_BAD_REQUEST, "The request selects an invalid combination of producers"),
            (status.HTTP_409_CONFLICT, "Several live task instances produce the requested value"),
        ]
    ),
    summary="Get multiple XCom values by keys",
    description=(
        "Fetch multiple XCom values by key list in a single database query. "
        "Optimised for XComIterable iteration, reducing N round-trips to one."
    ),
)
@reads_only
def get_xcom_by_keys(
    dag_id: str,
    run_id: str,
    task_id: str,
    request_body: XComKeysRequest,
    session: SessionDep,
    resolver: _ResolverDep,
    map_index: Annotated[int, Query()] = -1,
    previous_iteration: bool = False,
    region_id: Annotated[UUID | None, Query()] = None,
    region_index: Annotated[int | None, Query()] = None,
    token: ExecutionToken = CurrentExecutionToken,
) -> XComSequenceSliceResponse:
    """
    Fetch multiple XCom values by different keys in a single database query.

    The producer is resolved as for a single-key read: inside a loop the keys are read from the
    caller's iteration, from the previous one with ``previous_iteration``, or from the region and
    pass ``region_id`` and ``region_index`` name, as an iterated task's result does.
    """
    key_list = request_body.keys
    if not key_list:
        return XComSequenceSliceResponse([])

    xcom_read = _build_xcom_read(
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        key=None,
        session=session,
        resolver=resolver,
        token=token,
        map_index=map_index,
        previous_iteration=previous_iteration,
        region_id=region_id,
        region_index=region_index,
    ).statement
    entity = xcom_entity(xcom_read)
    query = (
        xcom_read.with_only_columns(entity.key, entity.value).where(entity.key.in_(key_list)).order_by(None)
    )
    rows = {row.key: row.value for row in session.execute(query)}
    return XComSequenceSliceResponse([rows.get(key) for key in key_list])


def _reject_raw_bytes(value):
    # The body is the bare value, so a non-JSON body reaches here as raw bytes, which are never
    # decoded JSON. Reject them so the request fails validation with 422 instead of reaching the
    # database, where serializing bytes fails with a 500. Model bodies do not need this: FastAPI
    # already rejects a non-JSON body for them.
    if isinstance(value, (bytes, bytearray)):
        raise ValueError("A decoded JSON value cannot be raw bytes; send the value as a JSON body")
    return value


# TODO: once we have JWT tokens, then remove dag_id/run_id/task_id from the URL and just use the info in
# the token
@router.post(
    "/{dag_id}/{run_id}/{task_id}/{key:path}",
    status_code=status.HTTP_201_CREATED,
    responses=create_openapi_http_exception_doc(
        [
            (
                status.HTTP_400_BAD_REQUEST,
                "The key is empty or reserved, the value is too large to map or is unserializable, "
                "or the target is in a loop the caller is not in",
            ),
            (
                status.HTTP_409_CONFLICT,
                "Several live task instances match the producer",
            ),
        ]
    ),
)
def set_xcom(
    dag_id: str,
    run_id: str,
    task_id: str,
    key: Annotated[str, Path(min_length=1)],
    session: SessionDep,
    dag_bag: DagBagDep,
    value: Annotated[
        DecodedJsonValue,
        BeforeValidator(_reject_raw_bytes),
        Body(
            description="A JSON-formatted string representing the value to set for the XCom.",
            openapi_examples={
                "simple_value": {
                    "summary": "Simple value",
                    "value": '"value1"',
                },
                "dict_value": {
                    "summary": "Dictionary value",
                    "value": '{"key2": "value2"}',
                },
                "list_value": {
                    "summary": "List value",
                    "value": '["value1"]',
                },
            },
        ),
    ] = None,
    map_index: Annotated[int, Query()] = -1,
    dag_result: Annotated[bool, Query(description="Whether this XCom is a dag result")] = False,
    mapped_length: Annotated[
        int | None, Query(ge=0, description="Number of mapped tasks this value expands into")
    ] = None,
    token=_TriggerAwareTIToken,
):
    """Set an Airflow XCom."""
    from airflow.configuration import conf

    reject_reserved_xcom_key(key)

    # Validate that the provided key is not empty
    # XCom keys must be non-empty strings to ensure proper data retrieval and avoid ambiguity.
    if not key:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "reason": "invalid_key",
                "message": "XCom key must be a non-empty string.",
            },
        )

    if mapped_length is not None:
        # The scheduler only ever reads a length off the return value, so any other key is write-only.
        if key != XCOM_RETURN_KEY:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail={
                    "reason": "invalid_mapped_length_key",
                    "message": f"mapped_length is only valid for the {XCOM_RETURN_KEY!r} key.",
                },
            )
        max_map_length = conf.getint("core", "max_map_length", fallback=1024)
        if mapped_length > max_map_length:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail={
                    "reason": "unmappable_return_value_length",
                    "message": "pushed value is too large to map as a downstream's dependency",
                },
            )

    # else:
    # TODO: Can/should we check if a client _hasn't_ provided this for an upstream of a mapped task? That
    # means loading the serialized dag and that seems like a relatively costly operation for minimal benefit
    # (the mapped task would fail in a moment as it can't be expanded anyway.)
    owner = _find_writer_id(
        token,
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=map_index,
        dag_bag=dag_bag,
        session=session,
    )
    if owner is None:
        raise HTTPException(
            status.HTTP_404_NOT_FOUND,
            detail={"reason": "not_found", "message": f"Task Instance {task_id!r} not found in {run_id!r}"},
        )
    try:
        # We expect serialised value from the caller - sdk, do not serialise in here
        XComModel.set_for_attempt(
            key=key,
            value=value,
            task_instance_id=owner,
            serialize=False,
            dag_result=dag_result,
            mapped_length=mapped_length,
            session=session,
        )
    except ValueError as e:
        raise HTTPException(status.HTTP_404_NOT_FOUND, str(e))
    except TypeError as e:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail={
                "reason": "invalid_format",
                "message": f"XCom value is not a valid JSON: {e}",
            },
        )

    return {"message": "XCom successfully set"}


@router.delete(
    "/{dag_id}/{run_id}/{task_id}/{key:path}",
    responses={
        **create_openapi_http_exception_doc(
            [
                (
                    status.HTTP_400_BAD_REQUEST,
                    "The key is reserved, or the target is in a loop the caller is not in",
                ),
                (status.HTTP_409_CONFLICT, "Several live task instances match the producer"),
            ]
        ),
        status.HTTP_404_NOT_FOUND: {"description": "XCom not found"},
    },
    description="Delete a single XCom Value",
)
def delete_xcom(
    session: SessionDep,
    dag_bag: DagBagDep,
    dag_id: str,
    run_id: str,
    task_id: str,
    key: Annotated[str, Path(min_length=1)],
    map_index: Annotated[int, Query()] = -1,
    token=_TriggerAwareTIToken,
):
    """Delete a single XCom Value."""
    reject_reserved_xcom_key(key)

    owner = _find_writer_id(
        token,
        dag_id=dag_id,
        run_id=run_id,
        task_id=task_id,
        map_index=map_index,
        dag_bag=dag_bag,
        session=session,
    )
    if owner is not None:
        XComModel.delete_for_attempts(
            producer_ids=select(TaskInstance.id).where(TaskInstance.id == owner),
            key=key,
            session=session,
        )
    return {"message": f"XCom with key: {key} successfully deleted."}


def _find_writer_id(
    token: TIToken,
    *,
    dag_id: str,
    run_id: str,
    task_id: str,
    map_index: int,
    dag_bag: DBDagBag,
    session: Session,
) -> UUID | None:
    """Resolve the task instance a write targets with the rule reads use, working from the caller."""
    caller = session.get(TaskInstance, token.id, execution_options={"include_all_attempts": True})
    # A write admitted for an attempt that has since been archived must stay with that attempt.
    if (
        caller is not None
        and (caller.dag_id, caller.run_id, caller.task_id) == (dag_id, run_id, task_id)
        and get_public_map_index(caller, session=session) == map_index
    ):
        return caller.id
    try:
        ids = session.scalars(
            TaskCoordinateResolver(dag_bag, session)
            .select_producer_ids(
                dag_id=dag_id, run_id=run_id, task_id=task_id, caller=caller, map_indexes=map_index
            )
            .limit(2)
        ).all()
    except AmbiguousProducerError as error:
        raise HTTPException(status.HTTP_409_CONFLICT, str(error)) from error
    except ValueError as error:
        raise HTTPException(status.HTTP_400_BAD_REQUEST, str(error)) from error
    if len(ids) > 1:
        raise HTTPException(
            status.HTTP_409_CONFLICT,
            f"More than one live task instance matches {dag_id}.{task_id} in run {run_id}",
        )
    return ids[0] if ids else None
