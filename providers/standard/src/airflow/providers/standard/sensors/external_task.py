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

import datetime
import os
import typing
import warnings
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, ClassVar
from urllib.parse import urljoin

import pendulum
from jinja2 import TemplateSyntaxError, nodes

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models.dag import DagModel
from airflow.providers.common.compat.sdk import (
    AirflowSkipException,
    BaseOperatorLink,
    BaseSensorOperator,
    XCom,
    conf,
)
from airflow.providers.standard.exceptions import (
    DuplicateStateError,
    ExternalDagDeletedError,
    ExternalDagFailedError,
    ExternalDagNotFoundError,
    ExternalTaskFailedError,
    ExternalTaskGroupFailedError,
    ExternalTaskGroupNotFoundError,
    ExternalTaskNotFoundError,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.triggers.external_task import WorkflowTrigger
from airflow.providers.standard.utils.sensor_helper import (
    _check_external_task_existence,
    _get_count,
    _get_external_task_group_task_ids,
)
from airflow.providers.standard.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    BaseOperator,
)
from airflow.utils.file import correct_maybe_zipped
from airflow.utils.state import State, TaskInstanceState

if not AIRFLOW_V_3_0_PLUS:
    from airflow.utils.session import NEW_SESSION, provide_session

if AIRFLOW_V_3_2_PLUS:
    from airflow.dag_processing.dagbag import DagBag
else:
    from airflow.models.dagbag import DagBag  # type: ignore[attr-defined, no-redef]

try:
    from airflow.sdk import ExternalClearTarget
except ImportError:  # Airflow without cross-Dag clear targets
    ExternalClearTarget = None  # type: ignore[assignment,misc]

if TYPE_CHECKING:
    import jinja2
    from sqlalchemy.orm import Session

    from airflow.providers.common.compat.sdk import Context, TaskInstanceKey
    from airflow.providers.standard.utils.sensor_helper import StatesByRunAndTask, TaskStatesByRun
    from airflow.sdk.types import RuntimeTaskInstanceProtocol

XCOM_EXTERNAL_RUN_IDS = "external_run_ids"


def _build_airflow_ui_url(path: str) -> str:
    base_url = conf.get("api", "base_url", fallback="/")
    return urljoin(base_url.rstrip("/") + "/", path)


class ExternalDagLink(BaseOperatorLink):
    """
    Operator link for ExternalTaskSensor and ExternalTaskMarker.

    It allows users to access DAG waited with ExternalTaskSensor or cleared by ExternalTaskMarker.
    """

    name = "External DAG"

    def get_link(self, operator: BaseOperator, *, ti_key: TaskInstanceKey) -> str:
        if TYPE_CHECKING:
            assert isinstance(operator, (ExternalTaskMarker, ExternalTaskSensor))

        external_dag_id = operator.external_dag_id

        if not AIRFLOW_V_3_0_PLUS:
            from airflow.models.renderedtifields import RenderedTaskInstanceFields
            from airflow.models.taskinstancekey import TaskInstanceKey as CoreTaskInstanceKey

            core_ti_key = CoreTaskInstanceKey(
                dag_id=ti_key.dag_id,
                task_id=ti_key.task_id,
                run_id=ti_key.run_id,
                try_number=ti_key.try_number,
                map_index=ti_key.map_index,
            )

            if template_fields := RenderedTaskInstanceFields.get_templated_fields(core_ti_key):
                external_dag_id: str = template_fields.get("external_dag_id", operator.external_dag_id)  # type: ignore[no-redef]

        if AIRFLOW_V_3_0_PLUS:
            external_run_ids = XCom.get_value(ti_key=ti_key, key=XCOM_EXTERNAL_RUN_IDS)
            if not external_run_ids:
                return _build_airflow_ui_url(f"dags/{external_dag_id}")
            if len(external_run_ids) > 1:
                return _build_airflow_ui_url(f"dags/{external_dag_id}/runs")
            return _build_airflow_ui_url(f"dags/{external_dag_id}/runs/{external_run_ids[0]}")
        from airflow.utils.helpers import build_airflow_url_with_query  # type:ignore[attr-defined]

        query = {"dag_id": external_dag_id, "run_id": ti_key.run_id}
        return build_airflow_url_with_query(query)


class ExternalTaskSensor(BaseSensorOperator):
    """
    Waits for a different DAG, task group, or task to complete for a specific logical date.

    If both `external_task_group_id` and `external_task_id` are ``None`` (default), the sensor
    waits for the DAG.
    Values for `external_task_group_id` and `external_task_id` can't be set at the same time.

    By default, the ExternalTaskSensor will wait for the external task to
    succeed, at which point it will also succeed. However, by default it will
    *not* fail if the external task fails, but will continue to check the status
    until the sensor times out (thus giving you time to retry the external task
    without also having to clear the sensor).

    By default, the ExternalTaskSensor will not skip if the external task skips.
    To change this, simply set ``skipped_states=[TaskInstanceState.SKIPPED]``.
    Note that if you are monitoring multiple tasks, and one enters error state
    and the other enters a skipped state, then the external task will react to
    whichever one it sees first. If both happen together, then the failed state
    takes priority.

    It is possible to alter the default behavior by setting states which
    cause the sensor to fail, e.g. by setting ``allowed_states=[DagRunState.FAILED]``
    and ``failed_states=[DagRunState.SUCCESS]`` you will flip the behaviour to
    get a sensor which goes green when the external task *fails* and immediately
    goes red if the external task *succeeds*!

    Note that ``soft_fail`` is respected when examining the failed_states. Thus
    if the external task enters a failed state and ``soft_fail == True`` the
    sensor will _skip_ rather than fail. As a result, setting ``soft_fail=True``
    and ``failed_states=[DagRunState.SKIPPED]`` will result in the sensor
    skipping if the external task skips. However, this is a contrived
    example---consider using ``skipped_states`` if you would like this
    behaviour. Using ``skipped_states`` allows the sensor to skip if the target
    fails, but still enter failed state on timeout. Using ``soft_fail == True``
    as above will cause the sensor to skip if the target fails, but also if it
    times out.

    :param external_dag_id: The dag_id that contains the task you want to
        wait for. (templated)
    :param external_task_id: The task_id that contains the task you want to
        wait for. (templated)
    :param external_task_ids: The list of task_ids that you want to wait for. (templated)
        If ``None`` (default value) the sensor waits for the DAG. Either
        external_task_id or external_task_ids can be passed to
        ExternalTaskSensor, but not both. On Airflow 3, a mapped task is done when all of its map
        indexes are in ``allowed_states`` (``removed`` ones are ignored), and one map index in
        ``failed_states`` or ``skipped_states`` fails or skips the sensor.
    :param external_task_group_id: The task_group_id that contains the task you want to
        wait for. (templated) On Airflow 3 the sensor fails or skips as soon as any task instance of
        the group is in ``failed_states`` or ``skipped_states``, and succeeds when all of them are in
        ``allowed_states``; map indexes left ``removed`` by a rerun with fewer items are ignored.
    :param allowed_states: Iterable of allowed states, default is ``['success']``
    :param skipped_states: Iterable of states to make this task mark as skipped, default is ``None``
    :param failed_states: Iterable of failed or dis-allowed states, default is ``None``
    :param execution_delta: time difference with the previous execution to
        look at, the default is the same logical date as the current task or DAG.
        For yesterday, use [positive!] datetime.timedelta(days=1). Either
        execution_delta or execution_date_fn can be passed to
        ExternalTaskSensor, but not both.
    :param execution_date_fn: function that receives the current execution's logical date as the first
        positional argument and optionally any number of keyword arguments available in the
        context dictionary, and returns the desired logical dates to query.
        Either execution_delta or execution_date_fn can be passed to ExternalTaskSensor,
        but not both.
    :param check_existence: Set to `True` to check if the external task exists (when
        external_task_id is not None) or check if the DAG to wait for exists (when
        external_task_id is None), and immediately cease waiting if the external task
        or DAG does not exist (default value: False).
        On Airflow 3 a worker has no database access, so tasks and task groups are checked
        through the execution API against each awaited Dag run once that run exists: the API
        reports a task or task group that the run's Dag version does not define. Until the run
        exists the sensor keeps waiting, and so does it with an API server that does not report
        unknown tasks. Whether the Dag itself is registered is not checked on Airflow 3.
    :param poke_interval: polling period in seconds to check for the status
    :param poll_interval: (DEPRECATED) use ``poke_interval`` instead
    :param deferrable: Run sensor in deferrable mode
    """

    template_fields = ["external_dag_id", "external_task_id", "external_task_ids", "external_task_group_id"]
    ui_color = "#4db7db"
    operator_extra_links = [ExternalDagLink()]

    def __init__(
        self,
        *,
        external_dag_id: str,
        external_task_id: str | None = None,
        external_task_ids: Collection[str] | None = None,
        external_task_group_id: str | None = None,
        allowed_states: Iterable[str] | None = None,
        skipped_states: Iterable[str] | None = None,
        failed_states: Iterable[str] | None = None,
        execution_delta: datetime.timedelta | None = None,
        execution_date_fn: Callable | None = None,
        check_existence: bool = False,
        poll_interval: float | None = None,
        deferrable: bool = conf.getboolean("operators", "default_deferrable", fallback=False),
        **kwargs,
    ):
        if poll_interval is not None:
            warnings.warn(
                "Parameter `poll_interval` is deprecated and will be removed in a future release. "
                "Use `poke_interval` instead.",
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
            kwargs.setdefault("poke_interval", poll_interval)

        super().__init__(**kwargs)

        self.allowed_states: list[str] = (
            list(allowed_states) if allowed_states else [TaskInstanceState.SUCCESS.value]
        )
        self.skipped_states = list(skipped_states) if skipped_states else []
        self.failed_states = list(failed_states) if failed_states else []

        total_states = set(self.allowed_states + self.skipped_states + self.failed_states)

        if len(total_states) != len(self.allowed_states) + len(self.skipped_states) + len(self.failed_states):
            raise DuplicateStateError(
                "Duplicate values provided across allowed_states, skipped_states and failed_states."
            )

        # convert [] to None
        if not external_task_ids:
            external_task_ids = None

        # can't set both single task id and a list of task ids
        if external_task_id is not None and external_task_ids is not None:
            raise ValueError(
                "Only one of `external_task_id` or `external_task_ids` may "
                "be provided to ExternalTaskSensor; "
                "use external_task_id or external_task_ids or external_task_group_id."
            )

        # since both not set, convert the single id to a 1-elt list - from here on, we only consider the list
        if external_task_id is not None:
            external_task_ids = [external_task_id]

        if external_task_group_id is not None and external_task_ids is not None:
            raise ValueError(
                "Only one of `external_task_group_id` or `external_task_ids` may "
                "be provided to ExternalTaskSensor; "
                "use external_task_id or external_task_ids or external_task_group_id."
            )

        # check the requested states are all valid states for the target type, be it dag or task
        if external_task_ids or external_task_group_id:
            if not total_states <= set(State.task_states):
                raise ValueError(
                    "Valid values for `allowed_states`, `skipped_states` and `failed_states` "
                    "when `external_task_id` or `external_task_ids` or `external_task_group_id` "
                    f"is not `None`: {State.task_states}"
                )

        elif not total_states <= set(State.dag_states):
            raise ValueError(
                "Valid values for `allowed_states`, `skipped_states` and `failed_states` "
                f"when `external_task_id` and `external_task_group_id` is `None`: {State.dag_states}"
            )

        if execution_delta is not None and execution_date_fn is not None:
            raise ValueError(
                "Only one of `execution_delta` or `execution_date_fn` may "
                "be provided to ExternalTaskSensor; not both."
            )

        self.execution_delta = execution_delta
        self.execution_date_fn = execution_date_fn
        self.external_dag_id = external_dag_id
        self.external_task_id = external_task_id
        self.external_task_ids = external_task_ids
        self.external_task_group_id = external_task_group_id
        self.check_existence = check_existence
        self._has_checked_existence = False
        self.deferrable = deferrable
        self.external_dates_filter: str | None = None

    @property
    def poll_interval(self) -> float:
        """Deprecated alias for poke_interval."""
        warnings.warn(
            "Attribute poll_interval is deprecated and will be removed in a future release. "
            "Use poke_interval instead.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return self.poke_interval

    @poll_interval.setter
    def poll_interval(self, value: float) -> None:
        warnings.warn(
            "Attribute poll_interval is deprecated and will be removed in a future release. "
            "Use poke_interval instead.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        self.poke_interval = value

    def _get_dttm_filter(self, context: Context) -> Sequence[datetime.datetime]:
        logical_date = self._get_logical_date(context)

        if self.execution_delta:
            return [logical_date - self.execution_delta]
        if self.execution_date_fn:
            result = self._handle_execution_date_fn(context=context)
            return result if isinstance(result, list) else [result]
        return [logical_date]

    @staticmethod
    def _serialize_dttm_filter(dttm_filter: Sequence[datetime.datetime]) -> str:
        return ",".join(dt.isoformat() for dt in dttm_filter)

    def poke(self, context: Context) -> bool:
        # delay check to poke rather than __init__ in case it was supplied as XComArgs
        if self.external_task_ids and len(self.external_task_ids) > len(set(self.external_task_ids)):
            raise ValueError("Duplicate task_ids passed in external_task_ids parameter")

        dttm_filter = self._get_dttm_filter(context)
        serialized_dttm_filter = self._serialize_dttm_filter(dttm_filter)
        # Save as attribute - to be used by listeners
        self.external_dates_filter = serialized_dttm_filter

        if self.external_task_ids:
            self.log.info(
                "Poking for tasks %s in dag %s on %s ... ",
                self.external_task_ids,
                self.external_dag_id,
                serialized_dttm_filter,
            )

        if self.external_task_group_id:
            self.log.info(
                "Poking for task_group '%s' in dag '%s' on %s ... ",
                self.external_task_group_id,
                self.external_dag_id,
                serialized_dttm_filter,
            )

        if self.external_dag_id and not self.external_task_group_id and not self.external_task_ids:
            self.log.info(
                "Poking for DAG '%s' on %s ... ",
                self.external_dag_id,
                serialized_dttm_filter,
            )

        if AIRFLOW_V_3_0_PLUS:
            return self._poke_af3(context, dttm_filter)
        return self._poke_af2(dttm_filter)

    def _poke_af3(self, context: Context, dttm_filter: Sequence[datetime.datetime]) -> bool:
        from airflow.providers.standard.utils.sensor_helper import (
            _count_runs_by_task_states,
            _get_count_by_matched_states,
            _states_by_run_and_task,
            _unambiguous_task_id_groups,
        )

        ti = context["ti"]
        if self.check_existence and not self._has_checked_existence:
            self._check_for_existence_af3(ti, dttm_filter)
        task_states_by_run: StatesByRunAndTask | None = None
        group_task_states: TaskStatesByRun | None = None

        def _get_count(states: list[str], *, any_instance: bool = False) -> int:
            """
            Return how many of the external runs match ``states``.

            With ``any_instance`` (failed and skipped states) a run counts when any of its task instances is
            in ``states``, otherwise only when all of them are.
            """
            nonlocal task_states_by_run, group_task_states
            if self.external_task_ids:
                # States per task instance rather than a count: a mapped task has one task instance per
                # map index. Read once per poke for the failed, skipped and allowed checks; ids whose state
                # keys could be confused ("load" and "load_1") are asked for in separate calls.
                if task_states_by_run is None:
                    task_states_by_run = _states_by_run_and_task(
                        (
                            group,
                            ti.get_task_states(
                                dag_id=self.external_dag_id,
                                task_ids=group,
                                logical_dates=list(dttm_filter),
                            ),
                        )
                        for group in _unambiguous_task_id_groups(self.external_task_ids)
                    )
                return _count_runs_by_task_states(
                    task_states_by_run, self.external_task_ids, states, any_instance=any_instance
                )
            if self.external_task_group_id:
                # Read once per poke for the failed, skipped and allowed checks.
                if group_task_states is None:
                    group_task_states = ti.get_task_states(
                        dag_id=self.external_dag_id,
                        task_group_id=self.external_task_group_id,
                        logical_dates=list(dttm_filter),
                    )
                return _get_count_by_matched_states(group_task_states, states, any_instance=any_instance)
            return ti.get_dr_count(
                dag_id=self.external_dag_id,
                logical_dates=list(dttm_filter),
                states=states,
            )

        def _states_read() -> Mapping[str, typing.Any] | None:
            """Return the task states this poke has read, keyed by run ID, to take the run IDs from."""
            return task_states_by_run if self.external_task_ids else group_task_states

        if self.failed_states:
            count_failed = _get_count(self.failed_states, any_instance=True)
            if count_failed > 0:
                self._push_external_run_ids(context, dttm_filter, _states_read())
            self._handle_failed_states(count_failed)

        if self.skipped_states:
            count_skipped = _get_count(self.skipped_states, any_instance=True)
            if count_skipped > 0:
                self._push_external_run_ids(context, dttm_filter, _states_read())
            self._handle_skipped_states(count_skipped)

        count_allowed = _get_count(self.allowed_states)
        if count_allowed != len(dttm_filter):
            return False
        self._push_external_run_ids(context, dttm_filter, _states_read())
        return True

    def _push_external_run_ids(
        self,
        context: Context,
        dttm_filter: Sequence[datetime.datetime],
        task_states_by_run: Mapping[str, typing.Any] | None = None,
    ) -> None:
        """
        Store the run IDs of the external Dag runs matched by ``dttm_filter`` for ExternalDagLink.

        :param task_states_by_run: task states keyed by run ID that this poke has already read; the run IDs
            are taken from it instead of reading the states again.
        """
        # Runs before the sensor raises or returns its result, so a failure here must not replace that
        # result. Without the XCom, ExternalDagLink falls back to the external Dag page.
        try:
            if task_states_by_run is None:
                # The Execution API has no lookup from logical date to run ID; the task states map is keyed by run ID.
                task_states_by_run = context["ti"].get_task_states(
                    dag_id=self.external_dag_id,
                    task_ids=list(self.external_task_ids) if self.external_task_ids else None,
                    task_group_id=self.external_task_group_id,
                    logical_dates=list(dttm_filter),
                )
            context["ti"].xcom_push(key=XCOM_EXTERNAL_RUN_IDS, value=sorted(task_states_by_run))
        except Exception:
            self.log.warning(
                "Could not store the matched run IDs of external Dag %s for the External DAG link",
                self.external_dag_id,
                exc_info=True,
            )

    def _handle_failed_states(self, count_failed: float | int) -> None:
        """Handle failed states and raise appropriate exceptions."""
        if count_failed > 0:
            if self.external_task_ids:
                if self.soft_fail:
                    raise AirflowSkipException(
                        f"Some of the external tasks {self.external_task_ids} "
                        f"in DAG {self.external_dag_id} failed. Skipping due to soft_fail."
                    )
                raise ExternalTaskFailedError(
                    f"Some of the external tasks {self.external_task_ids} "
                    f"in DAG {self.external_dag_id} failed."
                )
            if self.external_task_group_id:
                if self.soft_fail:
                    raise AirflowSkipException(
                        f"The external task_group '{self.external_task_group_id}' "
                        f"in DAG '{self.external_dag_id}' failed. Skipping due to soft_fail."
                    )
                raise ExternalTaskGroupFailedError(
                    f"The external task_group '{self.external_task_group_id}' "
                    f"in DAG '{self.external_dag_id}' failed."
                )
            if self.soft_fail:
                raise AirflowSkipException(
                    f"The external DAG {self.external_dag_id} failed. Skipping due to soft_fail."
                )
            raise ExternalDagFailedError(f"The external DAG {self.external_dag_id} failed.")

    def _handle_skipped_states(self, count_skipped: float | int) -> None:
        """Handle skipped states and raise appropriate exceptions."""
        if count_skipped > 0:
            if self.external_task_ids:
                raise AirflowSkipException(
                    f"Some of the external tasks {self.external_task_ids} "
                    f"in DAG {self.external_dag_id} reached a state in our states-to-skip-on list. Skipping."
                )
            if self.external_task_group_id:
                raise AirflowSkipException(
                    f"The external task_group '{self.external_task_group_id}' "
                    f"in DAG {self.external_dag_id} reached a state in our states-to-skip-on list. Skipping."
                )
            raise AirflowSkipException(
                f"The external DAG {self.external_dag_id} reached a state in our states-to-skip-on list. "
                "Skipping."
            )

    if not AIRFLOW_V_3_0_PLUS:

        @provide_session
        def _poke_af2(
            self, dttm_filter: Sequence[datetime.datetime], *, session: Session = NEW_SESSION
        ) -> bool:
            if self.check_existence and not self._has_checked_existence:
                self._check_for_existence(session=session)

            if self.failed_states:
                count_failed = self.get_count(dttm_filter, session, self.failed_states)
                self._handle_failed_states(count_failed)

            if self.skipped_states:
                count_skipped = self.get_count(dttm_filter, session, self.skipped_states)
                self._handle_skipped_states(count_skipped)

            count_allowed = self.get_count(dttm_filter, session, self.allowed_states)
            return count_allowed == len(dttm_filter)

    def execute(self, context: Context) -> None:
        """Run on the worker and defer using the triggers if deferrable is set to True."""
        if not self.deferrable:
            super().execute(context)
        else:
            # Determine the timeout to use: prefer timeout parameter, fallback to execution_timeout
            timeout_value = self.timeout
            if not timeout_value and self.execution_timeout:
                timeout_value = self.execution_timeout.total_seconds()

            dttm_filter = self._get_dttm_filter(context)
            if AIRFLOW_V_3_0_PLUS:
                self.defer(
                    timeout=datetime.timedelta(seconds=timeout_value) if timeout_value else None,
                    trigger=WorkflowTrigger(
                        external_dag_id=self.external_dag_id,
                        external_task_group_id=self.external_task_group_id,
                        external_task_ids=self.external_task_ids,
                        allowed_states=self.allowed_states,
                        failed_states=self.failed_states,
                        skipped_states=self.skipped_states,
                        poke_interval=self.poke_interval,
                        soft_fail=self.soft_fail,
                        logical_dates=list(dttm_filter),
                        run_ids=None,
                        execution_dates=None,
                        check_existence=self.check_existence,
                    ),
                    method_name="execute_complete",
                )
            else:
                # TODO: Remove this block when Airflow 2 support is dropped
                if self.check_existence and not self._has_checked_existence:
                    from airflow.utils.session import create_session

                    with create_session() as session:
                        self._check_for_existence(session=session)

                self.defer(
                    timeout=datetime.timedelta(seconds=timeout_value) if timeout_value else None,
                    trigger=WorkflowTrigger(
                        external_dag_id=self.external_dag_id,
                        external_task_group_id=self.external_task_group_id,
                        external_task_ids=self.external_task_ids,
                        allowed_states=self.allowed_states,
                        failed_states=self.failed_states,
                        skipped_states=self.skipped_states,
                        poke_interval=self.poke_interval,
                        soft_fail=self.soft_fail,
                        execution_dates=list(dttm_filter),
                        logical_dates=None,
                        run_ids=None,
                    ),
                    method_name="execute_complete",
                )

    def execute_complete(self, context: Context, event: dict[str, typing.Any] | None = None) -> None:
        """Execute when the trigger fires - return immediately."""
        if event is None:
            raise ExternalTaskNotFoundError("No event received from trigger")

        # Re-set as attribute after coming back from deferral - to be used by listeners
        dttm_filter = self._get_dttm_filter(context)
        self.external_dates_filter = self._serialize_dttm_filter(dttm_filter)

        if AIRFLOW_V_3_0_PLUS and event["status"] in ("success", "skipped", "failed"):
            self._push_external_run_ids(context, dttm_filter)

        if event["status"] == "success":
            self.log.info("External tasks %s has executed successfully.", self.external_task_ids)
        elif event["status"] == "skipped":
            raise AirflowSkipException("External job has skipped skipping.")
        elif event["status"] == "failed":
            if self.soft_fail:
                raise AirflowSkipException("External job has failed skipping.")
            raise ExternalDagFailedError("External job has failed.")
        elif event["status"] == "not_found":
            # A missing task or task group is a configuration error rather than a sensor failure,
            # so like the poke path this is raised regardless of soft_fail.
            message = event.get("message") or (
                f"The external tasks or task group awaited in Dag {self.external_dag_id} do not exist."
            )
            if event.get("kind") == "task_group":
                raise ExternalTaskGroupNotFoundError(message)
            raise ExternalTaskNotFoundError(message)
        else:
            if self.soft_fail:
                raise AirflowSkipException("External job has failed skipping.")
            raise ExternalTaskNotFoundError(
                "Error occurred while trying to retrieve task status. Please, check the "
                "name of executed task and Dag."
            )

    def _check_for_existence_af3(
        self, ti: RuntimeTaskInstanceProtocol, dttm_filter: Sequence[datetime.datetime]
    ) -> None:
        """
        Check that the awaited tasks or task group exist, through the execution API.

        A worker has no database access on Airflow 3, so unlike ``_check_for_existence`` this
        relies on what the execution API reports: a task or task group that the Dag version of
        an existing awaited run does not define. While a run does not exist yet nothing can be
        concluded, so the check is repeated on later pokes until every awaited run has been seen.

        :param ti: the task instance running this sensor, used to reach the execution API
        :param dttm_filter: the logical dates of the awaited Dag runs
        """
        if not self.external_task_ids and not self.external_task_group_id:
            self._has_checked_existence = True
            return

        self._has_checked_existence = _check_external_task_existence(
            ti,
            external_dag_id=self.external_dag_id,
            external_task_ids=self.external_task_ids,
            external_task_group_id=self.external_task_group_id,
            logical_dates=list(dttm_filter),
        )

    def _check_for_existence(self, session: Session) -> None:
        dag_to_wait = DagModel.get_current(self.external_dag_id, session=session)

        if not dag_to_wait:
            raise ExternalDagNotFoundError(f"The external DAG {self.external_dag_id} does not exist.")

        path = correct_maybe_zipped(dag_to_wait.fileloc)
        if not path or not os.path.exists(path):
            raise ExternalDagDeletedError(f"The external DAG {self.external_dag_id} was deleted.")

        if self.external_task_ids:
            refreshed_dag_info = DagBag(dag_to_wait.fileloc).get_dag(self.external_dag_id)
            if not refreshed_dag_info:
                raise ExternalDagNotFoundError(
                    f"The external DAG {self.external_dag_id} could not be loaded."
                )
            for external_task_id in self.external_task_ids:
                if not refreshed_dag_info.has_task(external_task_id):
                    raise ExternalTaskNotFoundError(
                        f"The external task {external_task_id} in DAG {self.external_dag_id} does not exist."
                    )

        if self.external_task_group_id:
            refreshed_dag_info = DagBag(dag_to_wait.fileloc).get_dag(self.external_dag_id)
            if not refreshed_dag_info:
                raise ExternalDagNotFoundError(
                    f"The external DAG {self.external_dag_id} could not be loaded."
                )
            if not refreshed_dag_info.has_task_group(self.external_task_group_id):
                raise ExternalTaskGroupNotFoundError(
                    f"The external task group '{self.external_task_group_id}' in "
                    f"DAG '{self.external_dag_id}' does not exist."
                )

        self._has_checked_existence = True

    def get_count(self, dttm_filter: Sequence[datetime.datetime], session: Session, states: list[str]) -> int:
        """
        Get the count of records against dttm filter and states.

        :param dttm_filter: date time filter for logical date
        :param session: airflow session object
        :param states: task or dag states
        :return: count of record against the filters
        """
        warnings.warn(
            "This method is deprecated and will be removed in future.", DeprecationWarning, stacklevel=2
        )
        return _get_count(
            dttm_filter,
            self.external_task_ids,
            self.external_task_group_id,
            self.external_dag_id,
            states,
            session=session,
        )

    def get_external_task_group_task_ids(
        self, session: Session, dttm_filter: Sequence[datetime.datetime]
    ) -> list[tuple[str, int]]:
        warnings.warn(
            "This method is deprecated and will be removed in future.", DeprecationWarning, stacklevel=2
        )
        if self.external_task_group_id is None:
            return []
        return _get_external_task_group_task_ids(
            list(dttm_filter), self.external_task_group_id, self.external_dag_id, session
        )

    def _get_logical_date(self, context: Context) -> datetime.datetime:
        """
        Handle backwards- and forwards-compatible retrieval of the date.

        to pass as the positional argument to execution_date_fn.
        """
        # Airflow 3.x: contexts define "logical_date" (or fall back to dag_run.run_after).
        if AIRFLOW_V_3_0_PLUS:
            logical_date = context.get("logical_date")
            dag_run = context.get("dag_run")
            if logical_date:
                return logical_date
            if dag_run and hasattr(dag_run, "run_after") and dag_run.run_after:
                return dag_run.run_after
            raise ValueError("Either `logical_date` or `dag_run.run_after` must be provided in the context")

        # Airflow 2.x and earlier: contexts used "execution_date"
        execution_date = context.get("execution_date")
        if not execution_date:
            raise ValueError("Either `execution_date` must be provided in the context`")
        if not isinstance(execution_date, datetime.datetime):
            raise ValueError("execution_date must be a datetime object")
        return execution_date

    def _handle_execution_date_fn(self, context: Context) -> datetime.datetime | list[datetime.datetime]:
        """
        Handle backward compatibility.

        This function is to handle backwards compatibility with how this operator was
        previously where it only passes the logical date, but also allow for the newer
        implementation to pass all context variables as keyword arguments, to allow
        for more sophisticated returns of dates to return.
        """
        from airflow.utils.operator_helpers import make_kwargs_callable

        # Remove "logical_date" because it is already a mandatory positional argument
        logical_date = self._get_logical_date(context)
        kwargs = {k: v for k, v in context.items() if k not in {"execution_date", "logical_date"}}
        # Add "context" in the kwargs for backward compatibility (because context used to be
        # an acceptable argument of execution_date_fn)
        kwargs["context"] = context
        if TYPE_CHECKING:
            assert self.execution_date_fn is not None
        kwargs_callable = make_kwargs_callable(self.execution_date_fn)
        return kwargs_callable(logical_date, **kwargs)


def _literal_text(env: jinja2.Environment, value: object) -> str | None:
    """Return the text of a template field that holds no template syntax, otherwise ``None``."""
    # Anything but a string (a callable, a ``literal()`` wrapper) is left to render on a worker.
    if not isinstance(value, str):
        return None
    try:
        body = env.parse(value).body
    except TemplateSyntaxError:
        return None
    text = []
    for node in body:
        if not isinstance(node, nodes.Output):
            return None
        for part in node.nodes:
            if not isinstance(part, nodes.TemplateData):
                return None
            text.append(part.data)
    return "".join(text)


class ExternalTaskMarker(EmptyOperator):
    """
    Use this operator to indicate that a task on a different DAG depends on this task.

    When this task is cleared with "Recursive" selected, Airflow will clear the task on
    the other DAG and its downstream tasks recursively. Transitive dependencies are followed
    until the recursion_depth is reached.

    :param external_dag_id: The dag_id that contains the dependent task that needs to be cleared.
    :param external_task_id: The task_id of the dependent task that needs to be cleared.
    :param logical_date: The logical date of the dependent task execution that needs to be cleared.
        Defaults to the logical date of this task's own run; a run without one clears nothing.
    :param recursion_depth: The maximum level of transitive dependencies allowed. Default is 10.
        This is mostly used for preventing cyclic dependencies. It is fine to increase
        this number if necessary. However, too many levels of transitive dependencies will make
        it slower to clear tasks in the web UI.
    """

    template_fields = ["external_dag_id", "external_task_id", "logical_date"]
    if not AIRFLOW_V_3_0_PLUS:
        template_fields.append("execution_date")

    ui_color = "#4db7db"
    operator_extra_links = [ExternalDagLink()]

    # The _serialized_fields are lazily loaded when get_serialized_fields() method is called
    __serialized_fields: ClassVar[frozenset[str] | None] = None

    def __init__(
        self,
        *,
        external_dag_id: str,
        external_task_id: str,
        logical_date: str | datetime.datetime | None = None,
        recursion_depth: int = 10,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.external_dag_id = external_dag_id
        self.external_task_id = external_task_id
        self.logical_date: str | None
        if isinstance(logical_date, datetime.datetime):
            self.logical_date = logical_date.isoformat()
        elif isinstance(logical_date, str):
            self.logical_date = logical_date
        elif logical_date is None:
            # Airflow 2's webserver renders this template when clearing; Airflow 3 reads the run's date.
            self.logical_date = None if AIRFLOW_V_3_0_PLUS else "{{ logical_date.isoformat() }}"
        else:
            raise TypeError(
                f"Expected str or datetime.datetime type for logical_date. Got {type(logical_date)}"
            )

        if not AIRFLOW_V_3_0_PLUS:
            self.execution_date = self.logical_date

        if recursion_depth <= 0:
            raise ValueError("recursion_depth should be a positive integer")
        self.recursion_depth = recursion_depth

    @property
    def inherits_from_empty_operator(self) -> bool:  # type: ignore[override]
        # The marker only needs a worker when Airflow can follow a target and has to render it first.
        return ExternalClearTarget is None or self.external_clear_target is not None

    @property
    def external_clear_target(self) -> ExternalClearTarget | None:
        """The target when no field needs rendering, so Airflow stores it with the Dag version."""
        if ExternalClearTarget is None:
            return None
        env = self.get_template_env()
        dag_id = _literal_text(env, self.external_dag_id)
        task_id = _literal_text(env, self.external_task_id)
        if dag_id is None or task_id is None:
            return None
        logical_date: datetime.datetime | None = None
        if self.logical_date is not None:
            if (literal := _literal_text(env, self.logical_date)) is None:
                return None
            try:
                parsed = pendulum.parse(literal)
            except ValueError:
                # Left to the worker, which fails the task with the bad value.
                return None
            if not isinstance(parsed, datetime.datetime):
                return None
            logical_date = parsed
        return ExternalClearTarget(
            dag_id=dag_id, task_id=task_id, logical_date=logical_date, recursion_depth=self.recursion_depth
        )

    def get_external_clear_target(self, context: Context) -> ExternalClearTarget | None:
        rendered: object = self.logical_date
        if rendered is None:
            # The run's own logical date, filled in by the task runner.
            return ExternalClearTarget(
                dag_id=self.external_dag_id,
                task_id=self.external_task_id,
                recursion_depth=self.recursion_depth,
            )
        if isinstance(rendered, str):
            try:
                rendered = pendulum.parse(rendered)
            except ValueError as e:
                raise ValueError(f"logical_date must render to a date and time, got {rendered!r}") from e
        if not isinstance(rendered, datetime.datetime):
            raise ValueError(f"logical_date must render to a date and time, got {rendered!r}")
        return ExternalClearTarget(
            dag_id=self.external_dag_id,
            task_id=self.external_task_id,
            logical_date=rendered,
            recursion_depth=self.recursion_depth,
        )

    @classmethod
    def get_serialized_fields(cls):
        """Serialize ExternalTaskMarker to contain exactly these fields + templated_fields ."""
        if not cls.__serialized_fields:
            cls.__serialized_fields = frozenset(super().get_serialized_fields() | {"recursion_depth"})
        return cls.__serialized_fields
