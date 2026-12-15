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

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Any

from airflow.dag_processing.dag_result_checks import check_dag_result_tasks
from airflow.dag_processing.dagbag import _get_bundle_team_name, _validate_executor_fields
from airflow.dag_processing.loop_checks import normalize_loops
from airflow.dag_processing.mapped_task_checks import check_mapped_tasks
from airflow.models.pool import Pool
from airflow.serialization.encoders import encode_timetable
from airflow.serialization.enums import Encoding
from airflow.serialization.lang_sdk.encoders import build_timetable
from airflow.serialization.lang_sdk.helpers import is_stored_form
from airflow.serialization.serialized_objects import DagSerialization

if TYPE_CHECKING:
    from airflow.dag_processing.post_parse.context import PostParseContext
    from airflow.dag_processing.post_parse.sidecar import DagRequests
    from airflow.serialization.definitions.dag import SerializedDAG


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


class BuildTimetables(RawDagStep):
    """
    Replace the ``timetable`` of the Dag with the stored form of the timetable its schedule describes.

    An SDK sends a cron expression or a preset as a string, no schedule as null, and a built-in timetable as
    the import path of its class with the arguments to construct it. The step builds the timetable a Python Dag
    gets, as ``schedule`` does, with the Dag's own timezone for a cron expression. A timetable in the stored form
    is left as it is, for the validation to decode.
    """

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag = data["dag"]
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


PRE_VALIDATE_STEPS: tuple[RawDagStep, ...] = (FillConfigDefaults(), BuildTimetables())
POST_VALIDATE_STEPS: tuple[SerializedDagStep, ...] = (
    ApplyTeamRules(),
    NormalizeLoops(),
    CheckMappedTasks(),
    CheckDagResultTasks(),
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
