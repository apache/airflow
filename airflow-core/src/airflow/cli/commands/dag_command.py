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

"""Dag sub-commands."""

from __future__ import annotations

import ast
import datetime
import difflib
import errno
import json
import logging
import operator
import re
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast

from sqlalchemy import func, or_, select

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.api.client import get_current_api_client
from airflow.api_fastapi.core_api.datamodels.dags import DAGResponse
from airflow.cli.simple_table import AirflowConsole
from airflow.cli.utils import deprecated_for_airflowctl, fetch_dag_run_from_run_id_or_logical_date_string
from airflow.dag_processing.bundles.base import unpack_bundle_version
from airflow.dag_processing.bundles.manager import DagBundlesManager
from airflow.dag_processing.dagbag import BundleDagBag, DagBag, sync_bag_to_db
from airflow.exceptions import AirflowConfigException, AirflowException
from airflow.jobs.job import Job
from airflow.models import DagModel, DagRun, TaskInstance
from airflow.models.errors import ParseImportError
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.taskinstance import clear_task_instances_for_runs
from airflow.serialization.serialized_objects import DagSerialization
from airflow.timetables.base import TimeRestriction
from airflow.utils import cli as cli_utils
from airflow.utils.cli import (
    get_bagged_dag,
    get_db_dag,
    suppress_logs_and_warning,
    validate_dag_bundle_arg,
)
from airflow.utils.helpers import ask_yesno, chunks
from airflow.utils.platform import getuser
from airflow.utils.providers_configuration_loader import providers_configuration_loaded
from airflow.utils.session import NEW_SESSION, create_session, provide_session
from airflow.utils.state import DagRunState, DagSchedulingState, TaskInstanceState
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from graphviz.dot import Dot
    from sqlalchemy.orm import Session

    from airflow import DAG
    from airflow.dag_processing.dagbag import BaggedDAG
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.timetables.base import DagRunInfo

DAG_DETAIL_FIELDS = {*DAGResponse.model_fields, *DAGResponse.model_computed_fields}

log = logging.getLogger(__name__)

# Chunk size for bulk delete.
_RUN_CHUNK_SIZE = 500


def _normalize_serialized_dag_for_stability_check(serialized_dag: dict[str, Any]) -> dict[str, Any]:
    normalized = SerializedDagModel._sort_serialized_dag_dict(serialized_dag)
    normalized["dag"].pop("fileloc", None)
    normalized["dag"].pop("bundle_name", None)
    return normalized


def _serialize_dag_for_stability_check(dag: BaggedDAG) -> tuple[str, dict[str, Any]]:
    serialized_dag = DagSerialization.to_dict(dag)
    return SerializedDagModel.hash(serialized_dag), serialized_dag


def _format_stability_diff(
    dag_id: str,
    first_serialized_dag: dict[str, Any],
    second_serialized_dag: dict[str, Any],
    second_parse_number: int,
) -> str:
    first_serialized_dag = _normalize_serialized_dag_for_stability_check(first_serialized_dag)
    second_serialized_dag = _normalize_serialized_dag_for_stability_check(second_serialized_dag)
    before = json.dumps(first_serialized_dag, indent=2, sort_keys=True).splitlines()
    after = json.dumps(second_serialized_dag, indent=2, sort_keys=True).splitlines()
    diff = difflib.unified_diff(
        before,
        after,
        fromfile=f"{dag_id} (parse 1)",
        tofile=f"{dag_id} (parse {second_parse_number})",
        lineterm="",
    )
    return "\n".join(diff)


def _parse_dags_for_stability_check(dag_folder: str | None) -> DagBag:
    return DagBag(dag_folder=dag_folder, load_op_links=False)


def _get_stability_error_summary(error: str) -> str:
    lines = [line.strip() for line in error.splitlines() if line.strip()]
    return lines[-1] if lines else "Unknown error"


@cli_utils.action_cli(check_db=False)
@providers_configuration_loaded
def dag_stability_check(args) -> None:
    dag_folder = Path(args.dag_folder or settings.DAGS_FOLDER).expanduser()
    if not dag_folder.exists():
        print(f"Dag stability check failed: Dag path {str(dag_folder)!r} does not exist.")
        raise SystemExit(1)

    selection = f" for Dag {args.dag_id!r}" if args.dag_id else ""
    print(
        f"Checking serialized Dag stability{selection} in {str(dag_folder)!r} "
        f"across {args.num_parses} parsing passes."
    )

    baseline_hashes: dict[str, str] = {}
    baseline_serialized_dags: dict[str, dict[str, Any]] = {}
    dag_ids_by_parse: list[set[str]] = []
    import_errors_by_parse: dict[int, dict[str, str]] = {}
    serialization_errors: list[tuple[int, str, str]] = []
    unstable_dags: dict[str, tuple[int, str, dict[str, Any]]] = {}

    for parse_number in range(1, args.num_parses + 1):
        log.info("Running Dag stability parsing pass %d of %d", parse_number, args.num_parses)
        dagbag = _parse_dags_for_stability_check(str(dag_folder))
        if dagbag.import_errors:
            import_errors_by_parse[parse_number] = dagbag.import_errors

        dags = dagbag.dags
        if args.dag_id is not None:
            dags = {args.dag_id: dagbag.dags[args.dag_id]} if args.dag_id in dagbag.dags else {}
        dag_ids_by_parse.append(set(dags))

        errors_before_serialization = len(serialization_errors)
        for dag_id, dag in sorted(dags.items()):
            try:
                dag_hash, serialized_dag = _serialize_dag_for_stability_check(dag)
            except Exception as exception:
                log.debug("Failed to serialize Dag %r", dag_id, exc_info=True)
                serialization_errors.append(
                    (parse_number, dag_id, f"{type(exception).__name__}: {exception}")
                )
                continue
            if parse_number == 1:
                baseline_hashes[dag_id] = dag_hash
                baseline_serialized_dags[dag_id] = serialized_dag
            elif dag_id in baseline_hashes and dag_id not in unstable_dags:
                if baseline_hashes[dag_id] != dag_hash:
                    unstable_dags[dag_id] = (parse_number, dag_hash, serialized_dag)

        has_discovery_failure = parse_number > 1 and dag_ids_by_parse[0] != dag_ids_by_parse[-1]
        has_new_serialization_error = len(serialization_errors) > errors_before_serialization
        if args.fail_fast and (
            dagbag.import_errors
            or has_new_serialization_error
            or has_discovery_failure
            or unstable_dags
            or not dags
        ):
            break

    completed_parses = len(dag_ids_by_parse)
    all_dag_ids: set[str] = set().union(*dag_ids_by_parse)
    dag_label = "Dag" if len(all_dag_ids) == 1 else "Dags"
    inconsistent_dag_ids = {
        dag_id for dag_id in all_dag_ids if any(dag_id not in dag_ids for dag_ids in dag_ids_by_parse)
    }
    no_dags_found = not all_dag_ids
    check_failed = bool(
        import_errors_by_parse
        or serialization_errors
        or inconsistent_dag_ids
        or unstable_dags
        or no_dags_found
    )

    if check_failed:
        print("\nDag stability check failed.")
        if no_dags_found:
            if args.dag_id:
                print(f"\nDag {args.dag_id!r} was not found in any parsing pass.")
            else:
                print("\nNo Dags were found in any parsing pass.")
        for parse_number, import_errors in sorted(import_errors_by_parse.items()):
            print(f"\nImport errors in parsing pass {parse_number}:")
            for path, import_error in sorted(import_errors.items()):
                print(f"  - {path}: {_get_stability_error_summary(import_error)}")
        if serialization_errors:
            print("\nSerialization errors:")
            for parse_number, dag_id, serialization_error in serialization_errors:
                print(f"  - Parse {parse_number}, Dag {dag_id!r}: {serialization_error}")
        if inconsistent_dag_ids:
            print("\nDags were not discovered in every parsing pass:")
            for dag_id in sorted(inconsistent_dag_ids):
                found = [
                    parse_number
                    for parse_number, dag_ids in enumerate(dag_ids_by_parse, start=1)
                    if dag_id in dag_ids
                ]
                missing = [
                    parse_number
                    for parse_number, dag_ids in enumerate(dag_ids_by_parse, start=1)
                    if dag_id not in dag_ids
                ]
                print(f"  - {dag_id}: found in {found}; missing from {missing}")
        if unstable_dags:
            print("\nDags with unstable serialized output:")
            for dag_id, (parse_number, dag_hash, serialized_dag) in sorted(unstable_dags.items()):
                print(
                    f"\nDag {dag_id!r} changed between parsing passes 1 and {parse_number} "
                    f"({baseline_hashes[dag_id]} -> {dag_hash}):"
                )
                diff = _format_stability_diff(
                    dag_id, baseline_serialized_dags[dag_id], serialized_dag, parse_number
                )
                print(diff or "No normalized diff is available.")
        print(
            f"\nChecked {len(all_dag_ids)} unique {dag_label} across "
            f"{completed_parses} of {args.num_parses} requested parsing passes."
        )
        raise SystemExit(1)

    print(
        f"Dag stability check passed: {len(all_dag_ids)} {dag_label} produced stable serialized output "
        f"across {completed_parses} parsing passes."
    )


@deprecated_for_airflowctl("airflowctl dags trigger")
@cli_utils.action_cli
@providers_configuration_loaded
def dag_trigger(args) -> None:
    """Create a dag run for the specified dag."""
    api_client = get_current_api_client()
    try:
        user = getuser()
    except AirflowConfigException as e:
        log.warning("Failed to get user name from os: %s, not setting the triggering user", e)
        user = None
    try:
        message = api_client.trigger_dag(
            dag_id=args.dag_id,
            run_id=args.run_id,
            conf=args.conf,
            logical_date=args.logical_date,
            triggering_user_name=user,
            replace_microseconds=args.replace_microseconds,
        )
        AirflowConsole().print_as(
            data=[message] if message is not None else [],
            output=args.output,
        )
    except OSError as err:
        raise AirflowException(err)


@deprecated_for_airflowctl("airflowctl dags delete")
@cli_utils.action_cli
@providers_configuration_loaded
def dag_delete(args) -> None:
    """Delete all DB records related to the specified dag."""
    api_client = get_current_api_client()
    if (
        args.yes
        or input("This will drop all existing records related to the specified DAG. Proceed? (y/n)").upper()
        == "Y"
    ):
        try:
            message = api_client.delete_dag(dag_id=args.dag_id)
            print(message)
        except OSError as err:
            raise AirflowException(err)
    else:
        print("Cancelled")


@deprecated_for_airflowctl("airflowctl dags clear")
@cli_utils.action_cli
@providers_configuration_loaded
@provide_session
def dag_clear(args, *, session: Session = NEW_SESSION) -> None:
    """
    Clear Dag runs selected by run_id, partition_key, or a partition_date window.

    When a partition_date window is given, both bounds are interpreted in the
    timetable's local timezone.
    --partition-date-start is the inclusive start; --partition-date-end is the
    inclusive end.  A date-only value (no time component) is treated as local
    midnight of that date.
    """
    has_range = args.partition_date_start is not None or args.partition_date_end is not None
    selectors_used = sum([args.run_id is not None, args.partition_key is not None, has_range])
    if selectors_used == 0:
        raise SystemExit(
            "One of --run-id, --partition-key, or --partition-date-start / --partition-date-end "
            "must be provided."
        )
    if selectors_used > 1:
        raise SystemExit(
            "--run-id, --partition-key, and --partition-date-start / --partition-date-end are "
            "mutually exclusive; provide exactly one selector."
        )
    if (
        args.partition_date_start is not None
        and args.partition_date_end is not None
        and args.partition_date_start > args.partition_date_end
    ):
        raise SystemExit("--partition-date-start must be on or before --partition-date-end.")

    dag = get_db_dag(bundle_names=None, dag_id=args.dag_id)

    query = select(DagRun.run_id, DagRun.partition_key, DagRun.partition_date).where(
        DagRun.dag_id == args.dag_id
    )
    if args.run_id is not None:
        query = query.where(DagRun.run_id == args.run_id)
    elif args.partition_key is not None:
        query = query.where(DagRun.partition_key == args.partition_key)
    else:
        query = query.where(DagRun.partition_date.is_not(None))
        query = DagRun.apply_partition_date_window(
            query,
            timetable=dag.timetable,
            start=args.partition_date_start,
            end=args.partition_date_end,
        )
    query = query.order_by(DagRun.partition_date, DagRun.run_id)

    runs = list(session.execute(query).all())
    if not runs:
        print("No matching Dag runs found.")
        return

    run_ids = [run.run_id for run in runs]
    if not args.yes:
        listing = "\n".join(
            f"  {run.run_id}  partition_key={run.partition_key}  partition_date={run.partition_date}"
            for run in runs
        )
        question = (
            f"You are about to clear {len(runs)} Dag run(s) of {args.dag_id!r}:\n"
            f"{listing}\n\nAre you sure? [y/n]"
        )
        if not ask_yesno(question):
            print("Cancelled, nothing was cleared.")
            return

    cleared = _bulk_clear_runs(
        args.dag_id,
        run_ids,
        only_failed=args.only_failed,
        only_running=args.only_running,
        keep_task_state=args.keep_task_state,
        session=session,
    )
    print(f"Cleared {cleared} task instance(s) across {len(run_ids)} Dag run(s).")


def _bulk_clear_runs(
    dag_id: str,
    run_ids: list[str],
    only_failed: bool,
    only_running: bool,
    session: Session,
    keep_task_state: bool = False,
) -> int:
    """Clear task instances for the given run_ids in chunks instead of one transaction per run."""
    state_filter: list[TaskInstanceState] = []
    if only_failed:
        state_filter += [TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED]
    if only_running:
        state_filter += [TaskInstanceState.RUNNING]

    cleared = 0
    for chunk_run_ids in chunks(run_ids, _RUN_CHUNK_SIZE):
        ti_query = select(TaskInstance).where(
            TaskInstance.dag_id == dag_id,
            TaskInstance.run_id.in_(chunk_run_ids),
        )
        if state_filter:
            ti_query = ti_query.where(TaskInstance.state.in_(state_filter))
        tis = session.scalars(ti_query).all()
        if not tis:
            continue
        clear_task_instances_for_runs(
            tis,
            session=session,
            later_loop_iterations=not state_filter,
            keep_task_state=keep_task_state,
            whole_task_keys=() if state_filter else {(ti.dag_id, ti.run_id, ti.task_id) for ti in tis},
        )
        session.flush()
        cleared += len(tis)

    return cleared


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl dags pause")
@providers_configuration_loaded
def dag_pause(args, dag: DAG | None = None) -> None:
    """Pauses a DAG."""
    set_is_paused(True, args, dag)


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl dags unpause")
@providers_configuration_loaded
def dag_unpause(args, dag: DAG | None = None) -> None:
    """Unpauses a DAG."""
    set_is_paused(False, args, dag)


@providers_configuration_loaded
@provide_session
def set_is_paused(is_paused: bool, args, dag: DAG | None = None, *, session: Session = NEW_SESSION) -> None:
    """Set is_paused for DAG by a given dag_id."""
    if dag:
        # A Dag object fully determines the target, so pattern matching has nothing left to match on.
        args.dag_id = dag.dag_id
        args.treat_dag_id_as_regex = False
    query = select(DagModel)
    if args.treat_dag_id_as_regex:
        query = query.where(DagModel.dag_id.regexp_match(args.dag_id))
    else:
        query = query.where(DagModel.dag_id == args.dag_id)

    query = query.where(or_(DagModel.is_paused != is_paused, DagModel.is_draining))

    matched_dags = list(session.scalars(query).all())
    if not matched_dags:
        if args.output in ("table", "plain"):
            print(f"No {'un' if is_paused else ''}paused DAGs were found")
        else:
            AirflowConsole().print_as(data=[], output=args.output)
        return

    if not args.yes and args.treat_dag_id_as_regex:
        dags_ids = [dag_model.dag_id for dag_model in matched_dags]
        question = (
            f"You are about to {'un' if not is_paused else ''}pause {len(dags_ids)} DAGs:\n"
            f"{','.join(dags_ids)}"
            f"\n\nAre you sure? [y/n]"
        )
        if not ask_yesno(question):
            print("Operation cancelled by user")
            return

    def _update_is_paused(dag_model: DagModel) -> bool:
        old_is_paused = dag_model.is_paused
        dag_model.set_scheduling_state(DagSchedulingState.PAUSED if is_paused else DagSchedulingState.ACTIVE)
        return old_is_paused

    old_values = [
        {"dag_id": dag_model.dag_id, "is_paused": _update_is_paused(dag_model)} for dag_model in matched_dags
    ]
    session.commit()
    AirflowConsole().print_as(data=old_values, output=args.output)


@providers_configuration_loaded
def dag_dependencies_show(args) -> None:
    """Display DAG dependencies, save to file or show as imgcat image."""
    from airflow.utils.dot_renderer import render_dag_dependencies

    deduplicated_dag_dependencies = {
        dag_id: list(set(dag_dependencies))
        for dag_id, dag_dependencies in SerializedDagModel.get_dag_dependencies().items()
    }
    dot = render_dag_dependencies(deduplicated_dag_dependencies)
    filename = args.save
    imgcat = args.imgcat

    if filename and imgcat:
        raise SystemExit(
            "Option --save and --imgcat are mutually exclusive. "
            "Please remove one option to execute the command.",
        )
    if filename:
        _save_dot_to_file(dot, filename)
    elif imgcat:
        _display_dot_via_imgcat(dot)
    else:
        print(dot.source)


@providers_configuration_loaded
def dag_show(args) -> None:
    """Display DAG or saves its graphic representation to the file."""
    from airflow.models.serialized_dag import SerializedDagModel
    from airflow.utils.dot_renderer import render_dag

    if not (dag := SerializedDagModel.get_dag(dag_id=args.dag_id)):
        raise SystemExit(f"Can not find dag {args.dag_id!r} in database")

    dot = render_dag(dag)
    filename = args.save
    imgcat = args.imgcat

    if filename and imgcat:
        raise SystemExit(
            "Option --save and --imgcat are mutually exclusive. "
            "Please remove one option to execute the command.",
        )
    if filename:
        _save_dot_to_file(dot, filename)
    elif imgcat:
        _display_dot_via_imgcat(dot)
    else:
        print(dot.source)


def _display_dot_via_imgcat(dot: Dot) -> None:
    data = dot.pipe(format="png")
    try:
        with subprocess.Popen("imgcat", stdout=subprocess.PIPE, stdin=subprocess.PIPE) as proc:
            out, err = proc.communicate(data)
            if out:
                print(out.decode("utf-8"))
            if err:
                print(err.decode("utf-8"))
    except OSError as e:
        if e.errno == errno.ENOENT:
            raise SystemExit("Failed to execute. Make sure the imgcat executables are on your systems 'PATH'")
        raise


def _save_dot_to_file(dot: Dot, filename: str) -> None:
    filename_without_ext, _, ext = filename.rpartition(".")
    dot.render(filename=filename_without_ext, format=ext, cleanup=True)
    print(f"File {filename} saved")


def _get_dagbag_dag_details(dag: BaggedDAG) -> dict:
    """Return a dagbag dag details dict."""
    from airflow.serialization.encoders import coerce_to_core_timetable

    core_timetable = coerce_to_core_timetable(dag.timetable)
    return {
        "dag_id": dag.dag_id,
        "dag_display_name": dag.dag_display_name,
        "bundle_name": None,
        "bundle_version": None,
        "is_paused": None,
        "scheduling_state": None,
        "is_stale": None,
        "last_parsed_time": None,
        "last_parse_duration": None,
        "last_expired": None,
        "relative_fileloc": dag.relative_fileloc,
        "fileloc": dag.fileloc,
        "file_token": None,
        "owners": dag.owner,
        "description": dag.description,
        "timetable_summary": core_timetable.summary,
        "timetable_description": core_timetable.description,
        "timetable_partitioned": core_timetable.partitioned,
        "timetable_periodic": core_timetable.periodic,
        "tags": dag.tags,
        "max_active_tasks": dag.max_active_tasks,
        "max_active_runs": dag.max_active_runs,
        "max_consecutive_failed_dag_runs": dag.max_consecutive_failed_dag_runs,
        "has_task_concurrency_limits": any(
            t.max_active_tis_per_dag is not None or t.max_active_tis_per_dagrun is not None for t in dag.tasks
        ),
        "has_import_errors": False,
        "next_dagrun_data_interval_start": None,
        "next_dagrun_data_interval_end": None,
        "next_dagrun_logical_date": None,
        "next_dagrun_run_after": None,
        "allowed_run_types": dag.allowed_run_types,
        "is_backfillable": core_timetable.periodic
        and (dag.allowed_run_types is None or DagRunType.BACKFILL_JOB in dag.allowed_run_types),
    }


@deprecated_for_airflowctl("airflowctl dags state")
@cli_utils.action_cli
@providers_configuration_loaded
@provide_session
def dag_state(args, *, session: Session = NEW_SESSION) -> None:
    """
    Return the state (and conf if exists) of a DagRun at the command line.

    >>> airflow dags state tutorial 2015-01-01T00:00:00.000000
    running
    >>> airflow dags state a_dag_with_conf_passed 2015-01-01T00:00:00.000000
    failed, {"name": "bob", "age": "42"}
    """
    dag = DagModel.get_dagmodel(args.dag_id, session=session)

    if not dag:
        raise SystemExit(f"DAG: {args.dag_id} does not exist in 'dag' table")
    dr, _ = fetch_dag_run_from_run_id_or_logical_date_string(
        dag_id=dag.dag_id,
        value=args.logical_date_or_run_id,
        session=session,
    )
    if not dr:
        print(None)
    elif dr.conf:
        print(f"{dr.state}, {json.dumps(dr.conf)}")
    else:
        print(dr.state)


@deprecated_for_airflowctl("airflowctl dags next-execution")
@cli_utils.action_cli
@providers_configuration_loaded
def dag_next_execution(args) -> None:
    """
    Return information of a Dag's next execution at the command line.

    >>> airflow dags next-execution tutorial
    2018-08-31 10:38:00

    For a traditional Dag (not using partitions), this prints the logical date
    of the next run by default. For a Dag using partitions, the next partition
    key is printed. A different field can be printed instead using the CLI flag
    ``--field``.

    A ``--table`` CLI flag can be used instead to print all relevant fields of
    the next execution. What fields are considered relevant depends on the
    schedule used by the Dag.

    Use ``--num-execution`` to print more than one execution.
    """
    from airflow.models.serialized_dag import SerializedDagModel

    if args.table and args.field:
        raise SystemExit("Cannot use --table and --field together")

    with create_session() as session:
        dag = SerializedDagModel.get_dag(args.dag_id, session=session)
        last_parsed_dag: DagModel | None = session.scalars(
            select(DagModel).where(DagModel.dag_id == args.dag_id)
        ).one_or_none()

    if not dag or not last_parsed_dag:
        raise SystemExit(f"DAG: {args.dag_id} does not exist in the database")

    if last_parsed_dag.is_paused:
        print("[INFO] Please be reminded this DAG is PAUSED now.", file=sys.stderr)

    def iter_next_dagrun_info() -> Iterator[DagRunInfo | None]:
        yield (dagrun_info := dag.timetable.next_run_info_from_dag_model(dag_model=last_parsed_dag))
        if dagrun_info is None:
            return
        for _ in range(1, args.num_executions):
            dagrun_info = dag.timetable.next_dagrun_info_v2(
                last_dagrun_info=dagrun_info,
                restriction=TimeRestriction(earliest=None, latest=None, catchup=True),
            )
            yield dagrun_info
            if dagrun_info is None:
                break

    if args.table:
        if last_parsed_dag.timetable_partitioned:
            columns = ["partition_key", "partition_date", "run_after"]
        else:
            columns = ["logical_date", "data_interval.start", "data_interval.end", "run_after"]
        getters = [(c, operator.attrgetter(c)) for c in columns]
        rows = []
        for info in iter_next_dagrun_info():
            if info is None:
                print(
                    "[WARN] No following schedule can be found. "
                    "This DAG may have schedule interval '@once' or `None`.",
                    file=sys.stderr,
                )
            else:
                rows.append({n: f(info) for n, f in getters})
        AirflowConsole().print_as_table(rows)
        return

    if args.field:
        getter = operator.attrgetter(args.field)
    elif last_parsed_dag.timetable_partitioned:
        getter = operator.attrgetter("partition_key")
    else:
        getter = operator.attrgetter("logical_date")

    for info in iter_next_dagrun_info():
        if info is None:
            print(
                "[WARN] No following schedule can be found. "
                "This DAG may have schedule interval '@once' or `None`.",
                file=sys.stderr,
            )
            print(None)
        else:
            value = getter(info)
            if isinstance(value, datetime.datetime):  # Backward compat in format.
                value = value.isoformat()
            print(value)


@deprecated_for_airflowctl("airflowctl dags list")
@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
@provide_session
def dag_list_dags(args, *, session: Session = NEW_SESSION) -> None:
    """Display dags with or without stats at the command line."""
    cols = args.columns if args.columns else []

    if invalid_cols := [c for c in cols if c not in DAG_DETAIL_FIELDS]:
        from rich import print as rich_print

        rich_print(
            f"[red][bold]Error:[/bold] Ignoring the following invalid columns: {invalid_cols}.  "
            f"List of valid columns: {sorted(DAG_DETAIL_FIELDS)}",
            file=sys.stderr,
        )

    dagbag_import_errors = 0
    dags_list = []
    if args.local:
        from airflow.dag_processing.dagbag import DagBag

        # Get import errors from the local area
        if args.bundle_name:
            manager = DagBundlesManager()
            validate_dag_bundle_arg(args.bundle_name)
            all_bundles = list(manager.get_all_dag_bundles())
            bundles_to_search = set(args.bundle_name)

            for bundle in all_bundles:
                if bundle.name in bundles_to_search:
                    bundle.initialize()
                    bundle_dagbag = BundleDagBag(
                        bundle.path, bundle_path=bundle.path, bundle_name=bundle.name
                    )
                    bundle_dagbag.collect_dags()
                    dags_list.extend(list(bundle_dagbag.dags.values()))
                    dagbag_import_errors += len(bundle_dagbag.import_errors)
        else:
            dagbag = DagBag()
            dagbag.collect_dags()
            dags_list.extend(list(dagbag.dags.values()))
            dagbag_import_errors += len(dagbag.import_errors)
    else:
        dags_list.extend(
            cast("DAG", dag) for dag in SerializedDagModel.read_all_dags(session=session).values()
        )
        pie_stmt = select(func.count()).select_from(ParseImportError)
        if args.bundle_name:
            pie_stmt = pie_stmt.where(ParseImportError.bundle_name.in_(args.bundle_name))
        dagbag_import_errors = session.scalar(pie_stmt) or 0

    if dagbag_import_errors > 0:
        from rich import print as rich_print

        rich_print(
            "[red][bold]Error:[/bold] Failed to load all files. "
            "For details, run `airflow dags list-import-errors`",
            file=sys.stderr,
        )

    def get_dag_detail(dag: BaggedDAG) -> dict:
        if dag_model := DagModel.get_dagmodel(dag.dag_id, session=session):
            dag_detail = DAGResponse.model_validate(dag_model, from_attributes=True).model_dump()
        else:
            dag_detail = _get_dagbag_dag_details(dag)
        if not cols:
            return dag_detail
        return {col: dag_detail[col] for col in cols if col in DAG_DETAIL_FIELDS}

    def filter_dags_by_bundle(
        dags: Iterable[BaggedDAG], bundle_names: list[str] | None
    ) -> Iterable[BaggedDAG]:
        """Filter DAGs based on the specified bundle name, if provided."""
        if not bundle_names:
            return dags

        validate_dag_bundle_arg(bundle_names)
        selected_dag_ids = set(
            session.scalars(select(DagModel.dag_id).where(DagModel.bundle_name.in_(bundle_names)))
        )
        return (dag for dag in dags if dag.dag_id in selected_dag_ids)

    AirflowConsole().print_as(
        data=sorted(
            filter_dags_by_bundle(dags_list, args.bundle_name if not args.local else None),
            key=operator.attrgetter("dag_id"),
        ),
        output=args.output,
        mapper=get_dag_detail,
    )


@deprecated_for_airflowctl("airflowctl dags get-details")
@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
@provide_session
def dag_details(args, *, session: Session = NEW_SESSION):
    """Get DAG details given a DAG id."""
    dag = DagModel.get_dagmodel(args.dag_id, session=session)
    if not dag:
        raise SystemExit(f"DAG: {args.dag_id} does not exist in 'dag' table")
    dag_detail = DAGResponse.from_orm(dag).model_dump()

    if args.output in ["table", "plain"]:
        data = [{"property_name": key, "property_value": value} for key, value in dag_detail.items()]
    else:
        data = [dag_detail]

    AirflowConsole().print_as(
        data=data,
        output=args.output,
    )


@cli_utils.action_cli
@deprecated_for_airflowctl("airflowctl dags list-import-errors")
@suppress_logs_and_warning
@providers_configuration_loaded
@provide_session
def dag_list_import_errors(args, *, session: Session = NEW_SESSION) -> None:
    """Display dags with import errors on the command line."""
    data = []

    if args.local:
        # Get import errors from local areas

        if args.bundle_name:
            manager = DagBundlesManager()
            validate_dag_bundle_arg(args.bundle_name)
            all_bundles = list(manager.get_all_dag_bundles())
            bundles_to_search = set(args.bundle_name)

            for bundle in all_bundles:
                if bundle.name in bundles_to_search:
                    bundle.initialize()
                    bundle_dagbag = BundleDagBag(
                        bundle.path, bundle_path=bundle.path, bundle_name=bundle.name
                    )
                    for filename, errors in bundle_dagbag.import_errors.items():
                        data.append({"bundle_name": bundle.name, "filepath": filename, "error": errors})
        else:
            dagbag = DagBag()
            for filename, errors in dagbag.import_errors.items():
                data.append({"filepath": filename, "error": errors})

    else:
        # Get import errors from the DB
        query = select(ParseImportError)
        if args.bundle_name:
            validate_dag_bundle_arg(args.bundle_name)
            query = query.where(ParseImportError.bundle_name.in_(args.bundle_name))

        dagbag_import_errors = session.scalars(query).all()

        for import_error in dagbag_import_errors:
            data.append(
                {
                    "bundle_name": import_error.bundle_name or "",
                    "filepath": import_error.filename or "",
                    "error": import_error.stacktrace or "",
                }
            )
    AirflowConsole().print_as(
        data=data,
        output=args.output,
    )
    if data:
        sys.exit(1)


@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
def dag_report(args) -> None:
    """Display dagbag stats at the command line."""
    manager = DagBundlesManager()

    all_bundles = list(manager.get_all_dag_bundles())
    if args.bundle_name:
        validate_dag_bundle_arg(args.bundle_name)
        bundles_to_reserialize = set(args.bundle_name)
    else:
        bundles_to_reserialize = {b.name for b in all_bundles}

    all_dagbag_stats = []
    for bundle in all_bundles:
        if bundle.name not in bundles_to_reserialize:
            continue
        bundle.initialize()
        dagbag = BundleDagBag(bundle.path, bundle_path=bundle.path, bundle_name=bundle.name)
        all_dagbag_stats.extend(dagbag.dagbag_stats)

    AirflowConsole().print_as(
        data=all_dagbag_stats,
        output=args.output,
        mapper=lambda x: {
            "file": x.file,
            "duration": x.duration,
            "dag_num": x.dag_num,
            "task_num": x.task_num,
            "dags": sorted(ast.literal_eval(x.dags)),
        },
    )


@deprecated_for_airflowctl("airflowctl jobs list")
@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
@provide_session
def dag_list_jobs(args, dag: DAG | None = None, *, session: Session = NEW_SESSION) -> None:
    """List latest n jobs."""
    queries = []
    if dag:
        args.dag_id = dag.dag_id
    if args.dag_id:
        dag = DagModel.get_dagmodel(args.dag_id, session=session)

        if not dag:
            raise SystemExit(f"DAG: {args.dag_id} does not exist in 'dag' table")
        queries.append(Job.dag_id == args.dag_id)

    if args.state:
        queries.append(Job.state == args.state)

    fields = ["dag_id", "state", "job_type", "start_date", "end_date"]
    all_jobs_iter = session.scalars(
        select(Job).where(*queries).order_by(Job.start_date.desc()).limit(args.limit)
    )
    all_jobs = [{f: str(job.__getattribute__(f)) for f in fields} for job in all_jobs_iter]

    AirflowConsole().print_as(
        data=all_jobs,
        output=args.output,
    )


@deprecated_for_airflowctl("airflowctl dagrun list")
@cli_utils.action_cli
@suppress_logs_and_warning
@providers_configuration_loaded
@provide_session
def dag_list_dag_runs(args, dag: DAG | None = None, *, session: Session = NEW_SESSION) -> None:
    """List dag runs for a given DAG."""
    if dag:
        args.dag_id = dag.dag_id
    else:
        dag = DagModel.get_dagmodel(args.dag_id, session=session)

        if not dag:
            raise SystemExit(f"DAG: {args.dag_id} does not exist in 'dag' table")

    state = args.state.lower() if args.state else None
    dag_runs = DagRun.find(
        dag_id=args.dag_id,
        state=state,
        no_backfills=args.no_backfill,
        logical_start_date=args.start_date,
        logical_end_date=args.end_date,
        session=session,
    )
    dag_runs.sort(key=operator.attrgetter("run_after"), reverse=True)
    # Slice after sorting so `--limit` reliably returns the most recent runs,
    # independent of insertion order in DagRun.find().
    if getattr(args, "limit", None):
        dag_runs = dag_runs[: args.limit]

    def _render_dagrun(dr: DagRun) -> dict[str, str]:
        return {
            "dag_id": dr.dag_id,
            "run_id": dr.run_id,
            "state": dr.state,
            "run_after": dr.run_after.isoformat(),
            "logical_date": dr.logical_date.isoformat() if dr.logical_date else "",
            "start_date": dr.start_date.isoformat() if dr.start_date else "",
            "end_date": dr.end_date.isoformat() if dr.end_date else "",
        }

    AirflowConsole().print_as(data=dag_runs, output=args.output, mapper=_render_dagrun)


@cli_utils.action_cli
@providers_configuration_loaded
@provide_session
def dag_test(args, dag: DAG | None = None, *, session: Session = NEW_SESSION) -> None:
    """Execute one single DagRun for a given DAG and logical date."""
    run_conf = None
    if args.conf:
        try:
            run_conf = json.loads(args.conf)
        except ValueError as e:
            raise SystemExit(f"Configuration {args.conf!r} is not valid JSON. Error: {e}")
    logical_date = args.logical_date or timezone.utcnow()
    use_executor = args.use_executor

    mark_success_pattern = (
        re.compile(args.mark_success_pattern) if args.mark_success_pattern is not None else None
    )

    dag = dag or get_bagged_dag(
        bundle_names=args.bundle_name,
        dag_id=args.dag_id,
        dagfile_path=args.dagfile_path,
    )
    if not dag:
        raise AirflowException(
            f"Dag {args.dag_id!r} could not be found; either it does not exist or it failed to parse."
        )

    dr: DagRun = dag.test(
        logical_date=logical_date,
        run_conf=run_conf,
        use_executor=use_executor,
        mark_success_pattern=mark_success_pattern,
    )
    show_dagrun = args.show_dagrun
    imgcat = args.imgcat_dagrun
    filename = args.save_dagrun
    if show_dagrun or imgcat or filename:
        tis = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag.dag_id,
                TaskInstance.run_id == dr.run_id,
            )
        ).all()

        from airflow.utils.dot_renderer import render_dag

        dot_graph = render_dag(cast("SerializedDAG", dag), tis=list(tis))
        print()
        if filename:
            _save_dot_to_file(dot_graph, filename)
        if imgcat:
            _display_dot_via_imgcat(dot_graph)
        if show_dagrun:
            print(dot_graph.source)

    if dr and dr.state == DagRunState.FAILED:
        raise SystemExit("DagRun failed")


@cli_utils.action_cli
@providers_configuration_loaded
@provide_session
def dag_reserialize(args, *, session: Session = NEW_SESSION) -> None:
    """Serialize a DAG instance."""
    manager = DagBundlesManager()
    manager.sync_bundles_to_db(session=session)
    session.commit()

    all_bundles = list(manager.get_all_dag_bundles())
    if args.bundle_name:
        validate_dag_bundle_arg(args.bundle_name)
        bundles_to_reserialize = set(args.bundle_name)
    else:
        bundles_to_reserialize = {b.name for b in all_bundles}

    for bundle in all_bundles:
        if bundle.name not in bundles_to_reserialize:
            continue
        bundle.initialize()
        dag_bag = BundleDagBag(bundle.path, bundle_path=bundle.path, bundle_name=bundle.name)
        version, version_data = unpack_bundle_version(bundle.get_current_version(), bundle)
        sync_bag_to_db(
            dag_bag, bundle.name, bundle_version=version, version_data=version_data, session=session
        )
