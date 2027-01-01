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
"""Task sub-commands."""

from __future__ import annotations

import importlib
import json
import logging
import os
import re
import textwrap
from contextlib import redirect_stdout
from typing import TYPE_CHECKING, Any, Protocol, cast

import uuid6
from sqlalchemy import select

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import deprecated_for_airflowctl, fetch_dag_run_from_run_id_or_logical_date_string
from airflow.exceptions import (
    AirflowConfigException,
    AirflowException,
    DagRunNotFound,
    NotMapped,
    TaskInstanceNotFound,
    TaskNotFound,
)
from airflow.models import TaskInstance
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun, get_or_create_dagrun
from airflow.models.dynamic_region import SENTINEL_REGION_ID, DynamicRegion
from airflow.models.expandinput import NotFullyPopulated
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_coordinates import (
    TaskCoordinateResolver,
    enclosing_loop,
    mapped_region_expression,
    public_map_index_expression,
)
from airflow.models.xcom import XCOM_RETURN_KEY
from airflow.sdk.definitions.dag import DAG, _run_task
from airflow.sdk.definitions.param import ParamsDict
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.serialized_objects import DagSerialization
from airflow.ti_deps.dep_context import DepContext
from airflow.ti_deps.dependencies_deps import SCHEDULER_QUEUED_DEPS
from airflow.utils import cli as cli_utils
from airflow.utils.cli import (
    get_bagged_dag,
    get_dags,
    get_db_dag,
    suppress_logs_and_warning,
)
from airflow.utils.helpers import ask_yesno
from airflow.utils.platform import getuser
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.state import DagRunState, State
from airflow.utils.types import DagRunTriggeredByType, DagRunType

if TYPE_CHECKING:
    from typing import Literal

    from sqlalchemy.orm.session import Session

    from airflow.dag_processing.dagbag import BaggedDAG
    from airflow.sdk import Context
    from airflow.sdk.types import Operator as SdkOperator
    from airflow.serialization.definitions.mappedoperator import Operator

    CreateIfNecessary = Literal[False, "db", "memory"]

log = logging.getLogger(__name__)


def _generate_temporary_run_id() -> str:
    """
    Generate a ``run_id`` for a DAG run that will be created temporarily.

    This is used mostly by ``airflow task test`` to create a DAG run that will
    be deleted after the task is run.
    """
    return f"__airflow_temporary_run_{timezone.utcnow().isoformat()}__"


def _get_dag_run(
    *,
    dag: SerializedDAG,
    create_if_necessary: CreateIfNecessary,
    logical_date_or_run_id: str | None = None,
    session: Session | None = None,
) -> tuple[DagRun, bool]:
    """
    Try to retrieve a DAG run from a string representing either a run ID or logical date.

    This checks DAG runs like this:

    1. If the input ``logical_date_or_run_id`` matches a DAG run ID, return the run.
    2. Try to parse the input as a date. If that works, and the resulting
       date matches a DAG run's logical date, return the run.
    3. If ``create_if_necessary`` is *False* and the input works for neither of
       the above, raise ``DagRunNotFound``.
    4. Try to create a new DAG run. If the input looks like a date, use it as
       the logical date; otherwise use it as a run ID and set the logical date
       to the current time.
    """
    if not logical_date_or_run_id and not create_if_necessary:
        raise ValueError("Must provide `logical_date_or_run_id` if not `create_if_necessary`.")

    logical_date = None
    if logical_date_or_run_id:
        dag_run, logical_date = fetch_dag_run_from_run_id_or_logical_date_string(
            dag_id=dag.dag_id,
            value=logical_date_or_run_id,
            session=cast("Session", session),
        )
        if dag_run is not None:
            return dag_run, False
        if not create_if_necessary:
            raise DagRunNotFound(
                f"DagRun for {dag.dag_id} with run_id or logical_date of {logical_date_or_run_id!r} not found"
            )

    dag_run_logical_date = timezone.coerce_datetime(logical_date)
    data_interval = (
        dag.timetable.infer_manual_data_interval(run_after=dag_run_logical_date)
        if dag_run_logical_date
        else None
    )
    run_after = data_interval.end if data_interval else timezone.utcnow()
    try:
        user = getuser()
    except AirflowConfigException as e:
        log.warning("Failed to get user name from os: %s, not setting the triggering user", e)
        user = None
    if create_if_necessary == "memory":
        dag_run = DagRun(
            dag_id=dag.dag_id,
            run_id=logical_date_or_run_id,
            run_type=DagRunType.MANUAL,
            logical_date=dag_run_logical_date,
            data_interval=data_interval,
            run_after=run_after,
            triggered_by=DagRunTriggeredByType.CLI,
            triggering_user_name=user,
            state=DagRunState.RUNNING,
        )
        return dag_run, True
    if create_if_necessary == "db":
        dag_run = get_or_create_dagrun(
            dag=dag,
            run_id=_generate_temporary_run_id(),
            logical_date=dag_run_logical_date,
            data_interval=data_interval,
            run_after=run_after,
            triggered_by=DagRunTriggeredByType.CLI,
            triggering_user_name=user,
            session=cast("Session", session),
            start_date=logical_date or run_after,
            conf=None,
        )
        return dag_run, True
    raise ValueError(f"unknown create_if_necessary value: {create_if_necessary!r}")


@provide_session
def _get_ti(
    task: Operator,
    map_index: int,
    *,
    logical_date_or_run_id: str | None = None,
    pool: str | None = None,
    create_if_necessary: CreateIfNecessary = False,
    session: Session = NEW_SESSION,
):
    dag = task.dag
    if dag is None:
        raise ValueError("Cannot get task instance for a task not assigned to a DAG")

    # this check is imperfect because diff dags could have tasks with same name
    # but in a task, dag_id is a property that accesses its dag, and we don't
    # currently include the dag when serializing an operator
    if task.task_id not in dag.task_dict:
        raise ValueError(f"Provided task {task.task_id} is not in dag '{dag.dag_id}.")

    if not logical_date_or_run_id and not create_if_necessary:
        raise ValueError("Must provide `logical_date_or_run_id` if not `create_if_necessary`.")
    if enclosing_loop(task) is not None:
        raise ValueError("A loop task requires an explicit region scope")
    if task.get_needs_expansion():
        if map_index < 0:
            raise RuntimeError("No map_index passed to mapped task")
    elif map_index >= 0:
        raise RuntimeError("map_index passed to non-mapped task")
    dag_run, dr_created = _get_dag_run(
        dag=dag,
        logical_date_or_run_id=logical_date_or_run_id,
        create_if_necessary=create_if_necessary,
        session=session,
    )

    producers = TaskCoordinateResolver(DBDagBag(), session).resolve(
        dag_id=dag_run.dag_id,
        run_id=dag_run.run_id,
        task_id=task.task_id,
        map_indexes=map_index,
    )
    ti_or_none = producers[0] if producers else None
    ti: TaskInstance
    if ti_or_none is None:
        if not create_if_necessary:
            raise TaskInstanceNotFound(
                f"TaskInstance for {dag.dag_id}, {task.task_id}, map={map_index} with "
                f"run_id or logical_date of {logical_date_or_run_id!r} not found"
            )
        if map_index >= 0:
            try:
                total = task.get_parse_time_mapped_ti_count()
                if map_index >= total:
                    raise RuntimeError(
                        f"map_index {map_index} is out of range. "
                        f"Task '{task.task_id}' has {total} mapped instance(s) [0..{total - 1}]."
                    )
            except NotFullyPopulated:
                pass  # Dynamic mapping — cannot validate at parse time
            except NotMapped:
                raise RuntimeError(f"Task '{task.task_id}' is not mapped; map_index must be -1.")
        dag_version = DagVersion.get_latest_version(dag.dag_id, session=session)
        if not dag_version:
            # TODO: Remove this once DagVersion.get_latest_version is guaranteed to return a DagVersion/raise
            raise ValueError(
                f"Cannot create TaskInstance for {dag.dag_id} because the Dag is not serialized."
            )
        region_id = SENTINEL_REGION_ID
        if map_index >= 0:
            existing_region_id = session.scalar(
                select(DynamicRegion.id)
                .where(
                    DynamicRegion.dag_id == dag.dag_id,
                    DynamicRegion.run_id == dag_run.run_id,
                    DynamicRegion.node_id == task.task_id,
                )
                .order_by(DynamicRegion.id.desc())
                .limit(1)
            )
            has_legacy_instances = existing_region_id is None and session.scalar(
                select(
                    select(TaskInstance.id)
                    .where(
                        TaskInstance.working_set.is_(True),
                        TaskInstance.dag_id == dag.dag_id,
                        TaskInstance.run_id == dag_run.run_id,
                        TaskInstance.task_id == task.task_id,
                    )
                    .exists()
                )
            )
            if existing_region_id is not None:
                region_id = existing_region_id
            elif not has_legacy_instances:
                if dag_run in session:
                    region_id = DynamicRegion.get_or_create(
                        dag_id=dag.dag_id, run_id=dag_run.run_id, node_id=task.task_id, session=session
                    ).id
                else:
                    region_id = uuid6.uuid7()
        ti = TaskInstance(
            task,
            run_id=dag_run.run_id,
            region_id=region_id,
            region_index=map_index,
            dag_version_id=dag_version.id,
        )
        if dag_run in session:
            session.add(ti)
        ti.dag_run = dag_run
    else:
        ti = ti_or_none

    # we do refresh_from_task so that if TI has come back via RPC, we ensure that ti.task
    # is the original task object and not the result of the round trip
    ti.refresh_from_task(task, pool_override=pool, dag_run=dag_run)

    ti.dag_model  # we must ensure dag model is loaded eagerly for bundle info
    # eagerly load consumed_asset_events for template rendering (needed for triggering_asset_events context)
    if ti.dag_run is not None:
        _ = ti.dag_run.consumed_asset_events

    return ti, dr_created


def _get_template_context(ti: TaskInstance, task: SdkOperator) -> Context:
    from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
        DagRun,
        TaskInstance,
        TIRunContext,
        task_instance_to_runtime,
    )
    from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

    runtime_ti = RuntimeTaskInstance.model_construct(
        **task_instance_to_runtime(
            ti,
            model=TaskInstance,
            map_index=ti.region_index
            if ti.region_id == SENTINEL_REGION_ID or task.get_needs_expansion()
            else -1,
        ).model_dump(exclude_unset=True),
        task=task,
        _ti_context_from_server=TIRunContext(
            dag_run=DagRun.model_validate(ti.dag_run, from_attributes=True),
            max_tries=ti.max_tries,
            variables=[],
            connections=[],
            xcom_keys_to_clear=[],
        ),
    )
    return runtime_ti.get_template_context()


class TaskCommandMarker:
    """Marker for listener hooks, to properly detect from which component they are called."""


@deprecated_for_airflowctl("airflowctl tasks failed-deps")
@cli_utils.action_cli(check_db=False)
@providers_configuration_loaded
def task_failed_deps(args) -> None:
    """
    Get task instance dependencies that were not met.

    Returns the unmet dependencies for a task instance from the perspective of the
    scheduler (i.e. why a task instance doesn't get scheduled and then queued by the
    scheduler, and then run by an executor).
    >>> airflow tasks failed-deps tutorial sleep 2015-01-01
    Task instance dependencies not met:
    Dagrun Running: Task instance's dagrun did not exist: Unknown reason
    Trigger Rule: Task's trigger rule 'all_success' requires all upstream tasks
    to have succeeded, but found 1 non-success(es).
    """
    task = get_db_dag(args.bundle_name, args.dag_id).get_task(task_id=args.task_id)
    ti, _ = _get_ti(task, args.map_index, logical_date_or_run_id=args.logical_date_or_run_id)
    dep_context = DepContext(deps=SCHEDULER_QUEUED_DEPS)
    failed_deps = list(ti.get_failed_dep_statuses(dep_context=dep_context))
    # TODO, Do we want to print or log this
    if failed_deps:
        print("Task instance dependencies not met:")
        for dep in failed_deps:
            print(f"{dep.dep_name}: {dep.reason}")
    else:
        print("Task instance dependencies are all met.")


@deprecated_for_airflowctl("airflowctl tasks state")
@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
def task_state(args) -> None:
    """
    Return the state of a TaskInstance at the command line.

    >>> airflow tasks state tutorial sleep 2015-01-01
    success
    """
    if not (dag := SerializedDagModel.get_dag(args.dag_id)):
        raise SystemExit(f"Can not find dag {args.dag_id!r}")
    task = dag.get_task(task_id=args.task_id)
    ti, _ = _get_ti(task, args.map_index, logical_date_or_run_id=args.logical_date_or_run_id)
    print(ti.state)


@deprecated_for_airflowctl("airflowctl tasks list")
@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
def task_list(args, dag: BaggedDAG | None = None) -> None:
    """List the tasks within a DAG at the command line."""
    dag = dag or get_bagged_dag(args.bundle_name, args.dag_id, allow_lang_sdk_dag=True)
    tasks = sorted(t.task_id for t in dag.tasks)
    print("\n".join(tasks))


class _SupportedDebugger(Protocol):
    def post_mortem(self) -> None: ...
    def set_trace(self) -> None: ...


SUPPORTED_DEBUGGER_MODULES = [
    "pudb",
    "web_pdb",
    "pdbr",
    "ipdb",
    "pdb",
]


def _guess_debugger() -> _SupportedDebugger:
    """
    Try to guess the debugger used by the user.

    When it doesn't find any user-installed debugger, returns ``pdb``.

    List of supported debuggers:

    * `pudb <https://github.com/inducer/pudb>`__
    * `web_pdb <https://github.com/romanvm/python-web-pdb>`__
    * `pdbr <https://github.com/cansarigol/pdbr>`__
    * `ipdb <https://github.com/gotcha/ipdb>`__
    * `pdb <https://docs.python.org/3/library/pdb.html>`__
    """
    exc: Exception
    for mod_name in SUPPORTED_DEBUGGER_MODULES:
        try:
            return cast("_SupportedDebugger", importlib.import_module(mod_name))
        except ImportError as e:
            exc = e
    raise exc


@deprecated_for_airflowctl("airflowctl tasks states-for-dag-run")
@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
@provide_session
def task_states_for_dag_run(args, *, session: Session = NEW_SESSION) -> None:
    """Get the status of all task instances in a DagRun."""
    dag_run, _ = fetch_dag_run_from_run_id_or_logical_date_string(
        dag_id=args.dag_id,
        value=args.logical_date_or_run_id,
        session=session,
    )

    if dag_run is None:
        raise DagRunNotFound(
            f"DagRun for {args.dag_id} with run_id or logical_date of {args.logical_date_or_run_id!r} "
            "not found"
        )

    rows = session.execute(
        select(
            TaskInstance,
            public_map_index_expression(TaskInstance),
            mapped_region_expression(TaskInstance),
        ).where(
            TaskInstance.working_set.is_(True),
            TaskInstance.dag_id == dag_run.dag_id,
            TaskInstance.run_id == dag_run.run_id,
        )
    ).all()
    task_instances = [ti for ti, _, _ in rows]
    map_indexes = {ti.id: map_index for ti, map_index, _ in rows}
    has_mapped_instances = any(map_index >= 0 for map_index in map_indexes.values())
    has_loop_instances = any(
        ti.region_id != SENTINEL_REGION_ID and not in_own_region for ti, _, in_own_region in rows
    )

    def format_task_instance(ti: TaskInstance) -> dict[str, str]:
        data = {
            "dag_id": ti.dag_id,
            "logical_date": dag_run.logical_date.isoformat() if dag_run.logical_date else "",
            "task_id": ti.task_id,
            "state": ti.state or "",
            "start_date": ti.start_date.isoformat() if ti.start_date else "",
            "end_date": ti.end_date.isoformat() if ti.end_date else "",
        }
        if has_mapped_instances:
            map_index = map_indexes[ti.id]
            data["map_index"] = str(map_index) if map_index >= 0 else ""
        if has_loop_instances:
            data["region_id"] = str(ti.region_id)
            data["region_index"] = str(ti.region_index)
        return data

    AirflowConsole().print_as(data=task_instances, output=args.output, mapper=format_task_instance)


def _validate_test_xcom_tasks(dag: SerializedDAG, xcoms: list[dict[str, Any]]) -> None:
    for xcom in xcoms:
        task_id = xcom["task_id"]
        try:
            task = dag.get_task(task_id)
        except TaskNotFound as e:
            raise AirflowException(
                f"Cannot pass an XCom for task {task_id!r}: task not found in Dag {dag.dag_id!r}."
            ) from e
        if task.get_needs_expansion():
            raise AirflowException(
                f"Cannot pass an XCom for mapped task {task_id!r}: "
                "the --xcoms option supports unmapped upstream tasks only."
            )


def _inject_test_xcoms(
    *, dag: SerializedDAG, ti: TaskInstance, xcoms: list[dict[str, Any]]
) -> list[tuple[str, Any]]:
    from airflow.models.xcom import get_xcom_model
    from airflow.sdk.bases.xcom import XComCoordinate
    from airflow.sdk.execution_time.comms import XComResult
    from airflow.sdk.execution_time.xcom import XCom

    injected: list[tuple[str, Any]] = []
    try:
        with create_session() as session:
            xcom_model = get_xcom_model()
            for xcom in xcoms:
                task_id = xcom["task_id"]
                key = xcom.get("key", XCOM_RETURN_KEY)
                upstream_task = dag.get_task(task_id)
                upstream_ti, _ = _get_ti(
                    upstream_task,
                    -1,
                    logical_date_or_run_id=ti.run_id,
                    create_if_necessary="db",
                    session=session,
                )
                upstream_ti.state = State.SUCCESS
                stored = XCom._store(
                    XComCoordinate(dag_id=dag.dag_id, run_id=ti.run_id, task_id=task_id),
                    -1,
                    key,
                    xcom["value"],
                )
                injected.append((key, stored))
                xcom_model.set_for_attempt(
                    task_instance_id=upstream_ti.id,
                    key=key,
                    value=stored,
                    serialize=False,
                    session=session,
                )
    except Exception:
        for key, stored in injected:
            XCom.purge(XComResult(key=key, value=stored))
        raise
    return injected


@cli_utils.action_cli(check_db=False)
def task_test(args, dag: DAG | None = None) -> None:
    """Test task for a given dag_id."""
    # We want to log output from operators etc to show up here. Normally
    # airflow.task would redirect to a file, but here we want it to propagate
    # up to the normal airflow handler.

    from airflow.sdk._shared.secrets_masker import SecretsMasker

    SecretsMasker.enable_log_masking()

    handlers = logging.getLogger("airflow.task").handlers
    already_has_stream_handler = False
    for handler in handlers:
        already_has_stream_handler = isinstance(handler, logging.StreamHandler)
        if already_has_stream_handler:
            break
    if not already_has_stream_handler:
        logging.getLogger("airflow.task").propagate = True

    env_vars = {"AIRFLOW_TEST_MODE": "True"}
    if args.env_vars:
        env_vars.update(args.env_vars)
    os.environ.update(env_vars)

    if dag:
        sdk_dag = dag
        scheduler_dag = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    else:
        sdk_dag = get_bagged_dag(args.bundle_name, args.dag_id)
        scheduler_dag = get_db_dag(args.bundle_name, args.dag_id)

    sdk_task = sdk_dag.get_task(args.task_id)

    # Add CLI provided task_params to task.params
    if args.task_params:
        passed_in_params = json.loads(args.task_params)
        sdk_task.params.update(passed_in_params)

    if sdk_task.params and isinstance(sdk_task.params, ParamsDict):
        sdk_task.params.validate()

    xcoms = args.xcoms or []
    if xcoms:
        _validate_test_xcom_tasks(scheduler_dag, xcoms)

    ti, dr_created = _get_ti(
        scheduler_dag.get_task(args.task_id),
        args.map_index,
        logical_date_or_run_id=args.logical_date_or_run_id,
        create_if_necessary="db",
    )
    injected_xcoms: list[tuple[str, Any]] = []
    try:
        if xcoms:
            if not dr_created:
                raise AirflowException(
                    "The --xcoms option can only be used with a temporary test Dag run. "
                    "Run without a run id or logical date, or pass one that does not exist yet."
                )
            injected_xcoms = _inject_test_xcoms(dag=scheduler_dag, ti=ti, xcoms=xcoms)

        # TODO: move bulk of this logic into the SDK: http://github.com/apache/airflow/issues/54658
        from airflow.sdk._shared.secrets_masker import RedactedIO

        with redirect_stdout(RedactedIO()):
            _run_task(ti=ti, task=sdk_task, run_triggerer=True)
        if ti.state == State.FAILED and args.post_mortem:
            debugger = _guess_debugger()
            debugger.set_trace()
    finally:
        if not already_has_stream_handler:
            # Make sure to reset back to normal. When run for CLI this doesn't
            # matter, but it does for test suite
            logging.getLogger("airflow.task").propagate = False
        try:
            if injected_xcoms:
                from airflow.sdk.execution_time.comms import XComResult
                from airflow.sdk.execution_time.xcom import XCom

                for key, stored in injected_xcoms:
                    XCom.purge(XComResult(key=key, value=stored))
        finally:
            if dr_created:
                with create_session() as session:
                    session.delete(ti.dag_run)


@cli_utils.action_cli(check_db=False)
@suppress_logs_and_warning
@providers_configuration_loaded
def task_render(args, dag: DAG | None = None) -> None:
    """Render and displays templated fields for a given task."""
    if dag:
        sdk_dag = dag
        scheduler_dag = DagSerialization.from_dict(DagSerialization.to_dict(dag))
    else:
        sdk_dag = get_bagged_dag(args.bundle_name, args.dag_id)
        scheduler_dag = get_db_dag(args.bundle_name, args.dag_id)
    ti, _ = _get_ti(
        scheduler_dag.get_task(task_id=args.task_id),
        args.map_index,
        logical_date_or_run_id=args.logical_date_or_run_id,
        create_if_necessary="memory",
    )

    task = sdk_dag.get_task(args.task_id)
    context = _get_template_context(ti, task)
    task.render_template_fields(context)
    for attr in task.template_fields:
        print(
            textwrap.dedent(
                f"""\
                # ----------------------------------------------------------
                # property: {attr}
                # ----------------------------------------------------------
                """
            ),
            getattr(context["task"], attr),  # This shouldn't be dedented.
            sep="",
        )


@deprecated_for_airflowctl("airflowctl tasks clear")
@cli_utils.action_cli(check_db=False)
@providers_configuration_loaded
def task_clear(args) -> None:
    """Clear all task instances or only those matched by regex for a DAG(s)."""
    logging.basicConfig(level=logging.INFO, format=settings.SIMPLE_LOG_FORMAT)
    task_pattern = None
    if args.task_regex:
        try:
            task_pattern = re.compile(args.task_regex)
        except re.error as e:
            raise SystemExit(f"Invalid --task-regex {args.task_regex!r}: {e}")

    if args.dag_id and not args.bundle_name and not args.dag_regex and not args.task_regex:
        dags = [get_db_dag(bundle_names=args.bundle_name, dag_id=args.dag_id)]
    else:
        # todo clear command only accepts a single dag_id. no reason for get_dags with 's' except regex?
        # Reading from_db because clear method still not implemented in Task SDK DAG
        dags = get_dags(args.bundle_name, args.dag_id, use_regex=args.dag_regex, from_db=True)

        if task_pattern:
            for idx, dag in enumerate(dags):
                dags[idx] = dag.partial_subset(
                    task_ids={task_id for task_id in dag.task_ids if task_pattern.search(task_id)},
                    include_downstream=args.downstream,
                    include_upstream=args.upstream,
                )

    if not args.yes:
        tis = SerializedDAG.clear_dags(
            dags,
            start_date=args.start_date,
            end_date=args.end_date,
            only_failed=args.only_failed,
            only_running=args.only_running,
            dry_run=True,
        )
        if not tis:
            print("Nothing to clear.")
            return
        if not ask_yesno(f"You are about to delete these {len(tis)} tasks:\n{tis}\n\nAre you sure? [y/n]"):
            print("Cancelled, nothing was cleared.")
            return

    cleared = SerializedDAG.clear_dags(
        dags,
        start_date=args.start_date,
        end_date=args.end_date,
        only_failed=args.only_failed,
        only_running=args.only_running,
        keep_task_state=args.keep_task_state,
    )
    if not cleared:
        print("Nothing to clear.")
