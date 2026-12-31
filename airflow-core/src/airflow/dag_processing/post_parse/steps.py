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

import copy
import dataclasses
from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any, cast

from pydantic import ConfigDict, ValidationError, validate_call

from airflow.dag_processing.dag_result_checks import check_dag_result_tasks
from airflow.dag_processing.dagbag import _get_bundle_team_name, _validate_executor_fields
from airflow.dag_processing.loop_checks import normalize_loops
from airflow.dag_processing.mapped_task_checks import check_mapped_tasks
from airflow.dag_processing.post_parse.assets import (
    DeclaredAsset,
    drop_null_ports,
    iter_asset_watchers,
    iter_declared_assets,
    iter_declared_references,
)
from airflow.dag_processing.post_parse.schedule import find_plugin_timetable, iter_plugin_mappers
from airflow.models.pool import Pool
from airflow.sdk import Asset, AssetAlias
from airflow.sdk.coordinators._sidecar.jobs.parse import (
    BuildPartitionMapperRef,
    BuildTimetableRef,
    BuildWatcherTrigger,
    BuiltPartitionMapper,
    BuiltTimetable,
    BuiltWatcherTrigger,
    NormalizeAsset,
    NormalizedAsset,
)
from airflow.serialization.dag_dependency import DagDependency
from airflow.serialization.definitions.mappedoperator import SerializedMappedOperator
from airflow.serialization.encoders import encode_asset_like, encode_timetable
from airflow.serialization.enums import DagAttributeTypes, Encoding
from airflow.serialization.lang_sdk.encoders import build_timetable
from airflow.serialization.lang_sdk.helpers import describe_validation_error, is_stored_form
from airflow.serialization.serialized_objects import (
    BaseSerialization,
    DagSerialization,
    OperatorSerialization,
    _DependencyDetector,
)

if TYPE_CHECKING:
    from collections.abc import Iterable

    from airflow.dag_processing.post_parse.context import PostParseContext
    from airflow.dag_processing.post_parse.sidecar import DagRequests
    from airflow.sdk import DAG
    from airflow.sdk.definitions.asset import AssetRef
    from airflow.sdk.types import Operator as SdkOperator
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.definitions.mappedoperator import Operator as SerializedOperator


class RawDagStep(ABC):
    """A step on the raw Dag data, before it is validated."""

    def collect_sidecar_requests(self, data: dict[str, Any], requests: DagRequests) -> None:
        """
        Add to *requests* what this step needs the Python sidecar to answer, read from the raw *data* alone.

        The Dag processor sends the requests of every Dag in the file in one call before any step runs, and
        the step reads each answer in ``apply`` with ``ctx.sidecar_result``. The default asks for nothing.
        """

    @abstractmethod
    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        """Change *data* in place; an exception is the import error of this Dag."""


class SerializedDagStep(ABC):
    """A step on a Dag that validated, with the raw data that gets stored."""

    @abstractmethod
    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        """
        Check *dag* and change *data* in place; an exception is the import error of this Dag.

        *dag* is *data* deserialized, so a change to *data* is not seen in *dag*.
        """


class FillConfigDefaults(RawDagStep):
    """Fill the Dag settings the runtime left unset from the Airflow config."""

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        DagSerialization.fill_config_defaults(data)


class NormalizeAssets(RawDagStep):
    """
    Store each asset, alias and reference as a Python Dag does, so one asset has one key in every language.

    It reads the assets a Dag schedules on and the inlets and outlets of its tasks. The Python sidecar constructs
    each ``Asset``, since only it runs the URI handlers of providers. An alias or a reference runs none, so it is
    constructed here. A reference keeps its raw URI, as in Python.
    """

    def collect_sidecar_requests(self, data: dict[str, Any], requests: DagRequests) -> None:
        for asset in iter_declared_assets(data["dag"]):
            requests.add(NormalizeAsset, asset.location, asset.arguments)
        for reference in iter_declared_references(data["dag"]):
            try:
                _construct_reference(reference)
            except ValueError as e:
                requests.errors.append(str(e))

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        drop_null_ports(data["dag"])
        for asset in iter_declared_assets(data["dag"]):
            asset.replace_arguments(ctx.sidecar_result(asset.location, NormalizedAsset).asset)
        for reference in iter_declared_references(data["dag"]):
            reference.replace_arguments(encode_asset_like(_construct_reference(reference)))


_construct_asset_ref = validate_call(config=ConfigDict(strict=True))(Asset.ref)


def _construct_reference(reference: DeclaredAsset) -> AssetAlias | AssetRef:
    """
    Construct the alias or the reference that an SDK wrote, where a null is an argument that is left out.

    :raises ValueError: naming where it sits and what Python refuses.
    """
    is_alias = reference.type == DagAttributeTypes.ASSET_ALIAS
    kind = "asset alias" if is_alias else "asset reference"
    arguments = {name: value for name, value in reference.arguments.items() if value is not None}
    try:
        return AssetAlias(**arguments) if is_alias else _construct_asset_ref(**arguments)
    except ValidationError as e:
        raise ValueError(describe_validation_error(e, kind, reference.location)) from e
    except (TypeError, ValueError) as e:
        raise ValueError(f"Invalid {kind} at {reference.location}: {e}") from e


class BuildPartitionMappers(RawDagStep):
    """
    Replace each partition mapper of a plugin with its stored form, as a Python Dag has it.

    An SDK writes a mapper as the import path of its class with the arguments to construct it. Only the sidecar
    constructs one that a plugin registers, also when a built-in mapper holds it. ``BuildTimetables`` constructs
    the built-in ones with their timetable.
    """

    def collect_sidecar_requests(self, data: dict[str, Any], requests: DagRequests) -> None:
        for location, envelope in iter_plugin_mappers(data["dag"]):
            requests.add(BuildPartitionMapperRef, location, envelope)

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        for location, envelope in iter_plugin_mappers(data["dag"]):
            _replace(envelope, ctx.sidecar_result(location, BuiltPartitionMapper).envelope)


def _replace(envelope: dict[str, Any], stored: dict[str, Any]) -> None:
    envelope.clear()
    envelope.update(stored)


class BuildWatcherTriggers(RawDagStep):
    """
    Build the trigger of each asset watcher in the Python sidecar, so it is stored as a Python Dag's is.

    An SDK writes a trigger as a reference to a Python class with the arguments to construct it. Only the
    sidecar imports the class, which must be a ``BaseEventTrigger``, so no user code runs in the Dag
    processor. The stored trigger is what the constructed trigger serializes to, so a wrapper such as
    ``MessageQueueTrigger`` is stored as the provider trigger it wraps.
    """

    def collect_sidecar_requests(self, data: dict[str, Any], requests: DagRequests) -> None:
        for location, watcher in iter_asset_watchers(data["dag"]):
            requests.add(BuildWatcherTrigger, location, watcher)

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        for location, watcher in iter_asset_watchers(data["dag"]):
            watcher["trigger"] = ctx.sidecar_result(location, BuiltWatcherTrigger).trigger


class BuildTimetables(RawDagStep):
    """
    Replace the ``timetable`` of the Dag with the stored form of the timetable its schedule describes.

    An SDK sends a cron expression or a preset as a string, no schedule as null, and any other timetable as
    the import path of its class with the arguments to construct it. The step builds the timetable a Python Dag
    gets, as ``schedule`` does, with the Dag's own timezone for a cron expression. A built-in is constructed here,
    around the assets, watcher triggers and partition mappers that the earlier steps stored. Only the sidecar
    constructs a timetable that a plugin registers. A timetable in the stored form is left as it is, for the
    validation to decode.
    """

    def collect_sidecar_requests(self, data: dict[str, Any], requests: DagRequests) -> None:
        if plugin := find_plugin_timetable(data["dag"]):
            location, envelope = plugin
            requests.add(BuildTimetableRef, location, envelope)

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag = data["dag"]
        if plugin := find_plugin_timetable(dag):
            location, envelope = plugin
            _replace(envelope, ctx.sidecar_result(location, BuiltTimetable).envelope)
        if "timetable" not in dag or is_stored_form(dag["timetable"]):
            return
        dag["timetable"] = encode_timetable(build_timetable(dag))


class ApplyTeamRules(SerializedDagStep):
    """
    Check each task's executor and move tasks in the default pool to the team's, as the Dag bag does.

    The bundle's team owns the Dag.

    :raises UnknownExecutorException: if a task's executor is not available to the team or globally.
    """

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        if ctx.bundle_config is not None:
            team_name = ctx.bundle_config.team_name
        else:
            team_name = _get_bundle_team_name(ctx.bundle_name)
        _validate_executor_fields(dag, ctx.bundle_name, team_name=team_name)
        if not team_name:
            return
        tasks = {task.task_id: task for task in dag.tasks}
        for encoded in data["dag"]["tasks"]:
            task_data = encoded[Encoding.VAR]
            if tasks[task_data["task_id"]].pool != Pool.DEFAULT_POOL_NAME:
                continue
            # A mapped task reads its pool from its partial kwargs first.
            target = task_data.setdefault("partial_kwargs", {}) if task_data.get("_is_mapped") else task_data
            target["pool"] = Pool.get_default_team_pool_name(team_name)


class NormalizeLoops(SerializedDagStep):
    """Refuse a loop core cannot run and make each loop's gate its only way out."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        normalize_loops(data, dag)


class CheckMappedTasks(SerializedDagStep):
    """Apply the rules a Python Dag gets to the mapped tasks and the arguments that bind to them."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        check_mapped_tasks(data, dag)


class CheckDagResultTasks(SerializedDagStep):
    """Refuse a Dag result task that has no return value to report."""

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        check_dag_result_tasks(dag)


class DeriveDagDependencies(SerializedDagStep):
    """
    Derive every asset dependency of the Dag, and keep the trigger and sensor dependencies the SDK wrote.

    It runs the detectors Python runs when it serializes a Dag, on the normalized assets of the schedule and
    of the task outlets. An asset dependency the SDK wrote is dropped, since its URI is not normalized.
    """

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        derived = [*_detect_schedule_dependencies(dag), *_detect_outlet_dependencies(dag)]
        written = [
            dep
            for dep in data["dag"].get("dag_dependencies") or ()
            if dep.get("dependency_type") in _WRITTEN_DEPENDENCY_TYPES
        ]
        data["dag"]["dag_dependencies"] = _merge_dependencies(derived, written)


_WRITTEN_DEPENDENCY_TYPES = frozenset({"trigger", "sensor"})


def _detect_schedule_dependencies(dag: SerializedDAG) -> list[DagDependency]:
    """Return the dependencies of the assets that *dag* schedules on."""
    # The detectors are typed for the objects of a Python Dag file, and read a deserialized Dag as well.
    return list(_DependencyDetector.detect_dag_dependencies(cast("DAG", dag)))


def _detect_outlet_dependencies(dag: SerializedDAG) -> list[DagDependency]:
    """Return the dependencies of the outlets of each task of *dag*."""
    return [
        dep
        for task in dag.tasks
        for dep in OperatorSerialization.detect_dependencies(
            cast("SdkOperator", _decode_mapped_outlets(task))
        )
    ]


def _merge_dependencies(
    derived: Iterable[DagDependency], written: Iterable[dict[str, Any]]
) -> list[dict[str, Any]]:
    """Return the *derived* and *written* dependencies in their stored form, sorted and without duplicates."""
    dependencies = [*derived, *(DagDependency(**dep) for dep in written)]
    unique = {(d.source, d.target, d.dependency_type, d.dependency_id): d for d in dependencies}
    return [dataclasses.asdict(dep) for dep in sorted(unique.values())]


def _decode_mapped_outlets(task: SerializedOperator) -> SerializedOperator:
    """Return *task* with its outlets decoded, which only a mapped task keeps encoded, in its partial arguments."""
    if not isinstance(task, SerializedMappedOperator) or "outlets" not in task.partial_kwargs:
        return task
    decoded = copy.copy(task)
    decoded.partial_kwargs = {
        **task.partial_kwargs,
        "outlets": [BaseSerialization.deserialize(item) for item in task.partial_kwargs["outlets"]],
    }
    return decoded


PRE_VALIDATE_STEPS: tuple[RawDagStep, ...] = (
    FillConfigDefaults(),
    NormalizeAssets(),
    BuildPartitionMappers(),
    BuildWatcherTriggers(),
    BuildTimetables(),
)
POST_VALIDATE_STEPS: tuple[SerializedDagStep, ...] = (
    ApplyTeamRules(),
    NormalizeLoops(),
    CheckMappedTasks(),
    CheckDagResultTasks(),
    DeriveDagDependencies(),
)


def run_steps(data: dict[str, Any], ctx: PostParseContext) -> None:
    """
    Run the pre-validate steps, the validation and the post-validate steps on one Dag, in order.

    *data* is changed in place into what gets stored. An exception is the import error of this Dag.
    """
    for raw_step in PRE_VALIDATE_STEPS:
        raw_step.apply(data, ctx)
    dag = DagSerialization.validate_serialized_dag(data)
    for step in POST_VALIDATE_STEPS:
        step.apply(data, dag, ctx)
