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
import typing
from collections.abc import Collection
from typing import Any

from asgiref.sync import sync_to_async
from sqlalchemy import func, select

from airflow.models import DagRun
from airflow.providers.standard.exceptions import ExternalTaskGroupNotFoundError, ExternalTaskNotFoundError
from airflow.providers.standard.utils.sensor_helper import _get_count
from airflow.providers.standard.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.triggers.base import BaseTrigger, TriggerEvent

if typing.TYPE_CHECKING:
    from datetime import datetime

    from sqlalchemy.orm import Session

    from airflow.providers.standard.utils.sensor_helper import StatesByRunAndTask, TaskStatesByRun
    from airflow.utils.state import DagRunState


class WorkflowTrigger(BaseTrigger):
    """
    A trigger to monitor tasks, task group and dag execution in Apache Airflow.

    :param external_dag_id: The ID of the external dag.
    :param run_ids: A list of run ids for the external dag.
    :param external_task_ids: A collection of external task IDs to wait for.
    :param external_task_group_id: The ID of the external task group to wait for.
    :param failed_states: States considered as failed for external tasks.
    :param skipped_states: States considered as skipped for external tasks.
    :param allowed_states: States considered as successful for external tasks.
    :param poke_interval: The interval (in seconds) for poking the external tasks.
    :param soft_fail: If True, the trigger will not fail the entire dag on external task failure.
    :param logical_dates: A list of logical dates for the external dag.
    :param check_existence: If True, ask the execution API whether the external tasks or task group
        exist in each awaited Dag run once that run exists, and fire a ``not_found`` event when it
        reports them missing. Airflow 3 only.
    """

    def __init__(
        self,
        external_dag_id: str,
        run_ids: list[str] | None = None,
        execution_dates: list[datetime] | None = None,
        logical_dates: list[datetime] | None = None,
        external_task_ids: typing.Collection[str] | None = None,
        external_task_group_id: str | None = None,
        failed_states: Collection[str] | None = None,
        skipped_states: Collection[str] | None = None,
        allowed_states: Collection[str] | None = None,
        poke_interval: float = 2.0,
        soft_fail: bool = False,
        check_existence: bool = False,
        **kwargs,
    ):
        self.external_dag_id = external_dag_id
        self.external_task_ids = external_task_ids
        self.external_task_group_id = external_task_group_id
        self.failed_states = failed_states
        self.skipped_states = skipped_states
        self.allowed_states = allowed_states
        self.run_ids = run_ids
        self.poke_interval = poke_interval
        self.soft_fail = soft_fail
        self.execution_dates = execution_dates
        self.logical_dates = logical_dates
        self.check_existence = check_existence
        super().__init__(**kwargs)

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the trigger param and module path."""
        data: dict[str, typing.Any] = {
            "external_dag_id": self.external_dag_id,
            "external_task_ids": self.external_task_ids,
            "external_task_group_id": self.external_task_group_id,
            "failed_states": self.failed_states,
            "skipped_states": self.skipped_states,
            "allowed_states": self.allowed_states,
            "poke_interval": self.poke_interval,
            "soft_fail": self.soft_fail,
        }
        if AIRFLOW_V_3_0_PLUS:
            data["run_ids"] = self.run_ids
            data["logical_dates"] = self.logical_dates
            data["check_existence"] = self.check_existence
        else:
            data["execution_dates"] = self.execution_dates

        return "airflow.providers.standard.triggers.external_task.WorkflowTrigger", data

    async def run(self) -> typing.AsyncIterator[TriggerEvent]:
        """Check periodically tasks, task group or dag status."""
        if AIRFLOW_V_3_0_PLUS:
            run_id_or_dates = (self.run_ids or self.logical_dates) or []
        else:
            run_id_or_dates = self.execution_dates or []

        async def get_count(
            states: Collection[str] | None,
            task_states: StatesByRunAndTask | TaskStatesByRun | None,
            *,
            any_instance: bool = False,
        ) -> int:
            if AIRFLOW_V_3_0_PLUS:
                return await self._get_count_af_3(states, any_instance=any_instance, task_states=task_states)
            return await self._get_count(states)

        # Tasks and task groups can only be verified against a Dag run that exists, so this is
        # repeated at every poll until every awaited run has been seen.
        existence_checked = not (
            AIRFLOW_V_3_0_PLUS
            and self.check_existence
            and (self.external_task_ids or self.external_task_group_id)
        )

        while True:
            if not existence_checked:
                try:
                    existence_checked = await self._check_existence_af_3()
                except ExternalTaskGroupNotFoundError as e:
                    yield TriggerEvent({"status": "not_found", "kind": "task_group", "message": str(e)})
                    return
                except ExternalTaskNotFoundError as e:
                    yield TriggerEvent({"status": "not_found", "kind": "task", "message": str(e)})
                    return

            # On Airflow 3 the task states are read once per poll, for the failed, skipped and allowed checks.
            task_states = await self._read_task_states_af_3() if AIRFLOW_V_3_0_PLUS else None

            if self.failed_states:
                failed_count = await get_count(self.failed_states, task_states, any_instance=True)
                if failed_count > 0:
                    yield TriggerEvent({"status": "failed"})
                    return

            if self.skipped_states:
                skipped_count = await get_count(self.skipped_states, task_states, any_instance=True)
                if skipped_count > 0:
                    yield TriggerEvent({"status": "skipped"})
                    return
            allowed_count = await get_count(self.allowed_states, task_states)

            if allowed_count == len(run_id_or_dates):
                yield TriggerEvent({"status": "success"})
                return
            self.log.info("Sleeping for %s seconds", self.poke_interval)
            await asyncio.sleep(self.poke_interval)

    async def _check_existence_af_3(self) -> bool:
        """Check the awaited tasks or task group against the runs that exist; True once every run was checked."""
        from airflow.providers.standard.utils.sensor_helper import _check_external_task_existence
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        return await sync_to_async(_check_external_task_existence)(
            RuntimeTaskInstance,
            external_dag_id=self.external_dag_id,
            external_task_ids=self.external_task_ids,
            external_task_group_id=self.external_task_group_id,
            logical_dates=self.logical_dates,
            run_ids=self.run_ids,
        )

    async def _read_task_states_af_3(self) -> StatesByRunAndTask | TaskStatesByRun | None:
        """
        Read the states of the external task instances, by run; None when waiting for whole Dag runs.

        With ``external_task_ids`` the result is a ``StatesByRunAndTask``,
        ``{run_id: {task_id: [state of each task instance]}}``: states per task instance rather than a count,
        as a mapped task has one task instance per map index. Ids whose state keys could be confused
        (``load`` and ``load_1``) are asked for in separate calls. With ``external_task_group_id`` it is the
        ``get_task_states`` response as is, a ``TaskStatesByRun``, ``{run_id: {key: state}}``.
        """
        from airflow.providers.standard.utils.sensor_helper import (
            _states_by_run_and_task,
            _unambiguous_task_id_groups,
        )
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        if self.external_task_ids:
            responses = []
            for group in _unambiguous_task_id_groups(self.external_task_ids):
                response = await sync_to_async(RuntimeTaskInstance.get_task_states)(
                    dag_id=self.external_dag_id,
                    task_ids=group,
                    logical_dates=self.logical_dates,
                    run_ids=self.run_ids,
                )
                responses.append((group, response))
            return _states_by_run_and_task(responses)
        if self.external_task_group_id:
            return await sync_to_async(RuntimeTaskInstance.get_task_states)(
                dag_id=self.external_dag_id,
                task_group_id=self.external_task_group_id,
                logical_dates=self.logical_dates,
                run_ids=self.run_ids,
            )
        return None

    async def _get_count_af_3(
        self,
        states: Collection[str] | None,
        *,
        any_instance: bool = False,
        task_states: StatesByRunAndTask | TaskStatesByRun | None = None,
    ) -> int:
        """
        Return how many of the external runs match ``states``.

        :param any_instance: count a run if any of its task instances is in ``states`` (failed and skipped
            states) instead of only if all of them are; for ``external_task_ids`` and a task group.
        :param task_states: the states ``_read_task_states_af_3`` returned for this poll, read when omitted:
            a ``StatesByRunAndTask`` with ``external_task_ids``, the raw ``TaskStatesByRun`` with
            ``external_task_group_id``.
        """
        from airflow.providers.standard.utils.sensor_helper import (
            _count_runs_by_task_states,
            _get_count_by_matched_states,
        )
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        if (self.external_task_ids or self.external_task_group_id) and task_states is None:
            task_states = await self._read_task_states_af_3()
        if self.external_task_ids:
            return _count_runs_by_task_states(
                task_states or {}, self.external_task_ids, states, any_instance=any_instance
            )
        if self.external_task_group_id:
            count = await sync_to_async(_get_count_by_matched_states)(
                run_id_task_state_map=task_states or {},
                states=states or [],
                any_instance=any_instance,
            )
            return count
        count = await sync_to_async(RuntimeTaskInstance.get_dr_count)(
            dag_id=self.external_dag_id,
            logical_dates=self.logical_dates,
            run_ids=self.run_ids,
            states=list(states) if states else None,
        )
        return count

    @sync_to_async
    def _get_count(self, states: Collection[str] | None) -> int:
        """
        Get the count of records against dttm filter and states. Async wrapper for _get_count.

        :param states: task or dag states
        :return The count of records.
        """
        return _get_count(
            dttm_filter=self.run_ids if AIRFLOW_V_3_0_PLUS else self.execution_dates,
            external_task_ids=self.external_task_ids,
            external_task_group_id=self.external_task_group_id,
            external_dag_id=self.external_dag_id,
            states=states,
        )


class DagStateTrigger(BaseTrigger):
    """
    Waits asynchronously for a dag to complete for a specific run_id.

    :param dag_id: The dag_id that contains the task you want to wait for
    :param states: allowed states, default is ``['success']``
    :param run_ids: The run_id of dag run.
    :param poll_interval: The time interval in seconds to check the state.
        The default value is 5.0 sec.
    """

    def __init__(
        self,
        dag_id: str,
        states: list[DagRunState],
        run_ids: list[str] | None = None,
        execution_dates: list[datetime] | None = None,
        poll_interval: float = 5.0,
    ):
        super().__init__()
        self.dag_id = dag_id
        self.states = states
        self.run_ids = run_ids
        self.execution_dates = execution_dates
        self.poll_interval = poll_interval

    def serialize(self) -> tuple[str, dict[str, typing.Any]]:
        """Serialize DagStateTrigger arguments and classpath."""
        data = {
            "dag_id": self.dag_id,
            "states": self.states,
            "poll_interval": self.poll_interval,
            "run_ids": self.run_ids,
            "execution_dates": self.execution_dates,
        }

        return "airflow.providers.standard.triggers.external_task.DagStateTrigger", data

    async def run(self) -> typing.AsyncIterator[TriggerEvent]:
        """Check periodically if the dag run exists, and has hit one of the states yet, or not."""
        runs_ids_or_dates = 0
        if self.run_ids:
            runs_ids_or_dates = len(self.run_ids)
        elif self.execution_dates:
            runs_ids_or_dates = len(self.execution_dates)

        cls_path, data = self.serialize()

        if AIRFLOW_V_3_0_PLUS:
            data.update(  # update with {run_id: run_state} dict
                await self.validate_count_dags_af_3(runs_ids_or_dates_len=runs_ids_or_dates)
            )
            yield TriggerEvent((cls_path, data))
            return
        else:
            while True:
                num_dags = await self.count_dags()
                if num_dags == runs_ids_or_dates:
                    yield TriggerEvent((cls_path, data))
                    return
                await asyncio.sleep(self.poll_interval)

    async def validate_count_dags_af_3(self, runs_ids_or_dates_len: int = 0) -> dict[str, str]:
        from airflow.sdk.execution_time.task_runner import RuntimeTaskInstance

        run_states: dict[str, str] = {}  # {run_id: run_state}
        while True:
            num_dags = await sync_to_async(RuntimeTaskInstance.get_dr_count)(
                dag_id=self.dag_id,
                run_ids=self.run_ids,
                states=self.states,  # type: ignore[arg-type]
                logical_dates=self.execution_dates,
            )
            if num_dags == runs_ids_or_dates_len:
                if isinstance(self.run_ids, list):
                    for run_id in self.run_ids:
                        state = await sync_to_async(RuntimeTaskInstance.get_dagrun_state)(
                            dag_id=self.dag_id,
                            run_id=run_id,
                        )
                        run_states[run_id] = state
                        return run_states
            await asyncio.sleep(self.poll_interval)

    if not AIRFLOW_V_3_0_PLUS:
        from airflow.utils.session import NEW_SESSION, provide_session  # type: ignore[misc]

        @sync_to_async
        @provide_session
        def count_dags(self, *, session: Session = NEW_SESSION) -> int:
            """Count how many dag runs in the database match our criteria."""
            _dag_run_date_condition = (
                DagRun.run_id.in_(self.run_ids or [])
                if AIRFLOW_V_3_0_PLUS
                else DagRun.execution_date.in_(self.execution_dates)
            )
            stmt = (
                select(func.count())
                .select_from(DagRun)
                .where(
                    DagRun.dag_id == self.dag_id,
                    DagRun.state.in_(self.states),
                    _dag_run_date_condition,
                )
            )
            result = session.execute(stmt).scalar()
            return result or 0
