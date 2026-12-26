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
import time
from unittest import mock

import pytest

from airflow.models.dag import DAG
from airflow.models.dagrun import DagRun
from airflow.providers.common.compat.sdk import timezone
from airflow.providers.standard.triggers.external_task import DagStateTrigger, WorkflowTrigger
from airflow.triggers.base import TriggerEvent
from airflow.utils.state import DagRunState

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

_DATES = (
    {"run_ids": ["external_task_run_id"]}
    if AIRFLOW_V_3_0_PLUS
    else {"execution_dates": [timezone.datetime(2022, 1, 1)]}
)
key, value = next(iter(_DATES.items()))


def _api_server_error(status_code: int, message: str | None = None):
    """Build the error a trigger gets back when an execution API call fails."""
    from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
    from airflow.sdk.execution_time.comms import ErrorResponse

    return AirflowRuntimeError(
        ErrorResponse(
            error=ErrorType.API_SERVER_ERROR,
            detail={
                "status_code": status_code,
                "message": f"Server returned {status_code}",
                "detail": {"detail": {"reason": "not_found", "message": message}} if message else None,
            },
        )
    )


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow 3")
class TestWorkflowTrigger:
    DAG_ID = "external_task"
    TASK_ID = "external_task_op"
    RUN_ID = "external_task_run_id"
    STATES = ["success", "fail"]
    LOGICAL_DATE = timezone.datetime(2022, 1, 1)

    @pytest.mark.flaky(reruns=5)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_success(self, mock_get_task_states):
        """check the task states get read correctly."""
        mock_get_task_states.side_effect = mocked_get_task_states({self.TASK_ID: "success"})

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            external_task_ids=[self.TASK_ID],
            allowed_states=self.STATES,
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        fake_task = asyncio.create_task(fake_async_fun())
        await trigger_task
        await fake_task
        assert fake_task.done()  # confirm that get_task_states is done in an async fashion
        assert trigger_task.done()
        result = trigger_task.result()
        assert result.payload == {"status": "success"}

        mock_get_task_states.assert_called_once_with(
            dag_id="external_task",
            task_ids=["external_task_op"],
            logical_dates=[self.LOGICAL_DATE],
            run_ids=None,
        )
        # test that it returns after yielding
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @pytest.mark.flaky(reruns=5)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_failed(self, mock_get_task_states):
        mock_get_task_states.side_effect = mocked_get_task_states({self.TASK_ID: "fail"})

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            run_ids=[self.RUN_ID],
            external_task_ids=[self.TASK_ID],
            failed_states=self.STATES,
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        fake_task = asyncio.create_task(fake_async_fun())
        await trigger_task
        await fake_task
        assert fake_task.done()  # confirm that get_task_states is done in an async fashion
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "failed"}
        mock_get_task_states.assert_called_once_with(
            dag_id="external_task",
            task_ids=["external_task_op"],
            logical_dates=[self.LOGICAL_DATE],
            run_ids=[self.RUN_ID],
        )
        # test that it returns after yielding
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @pytest.mark.asyncio
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    async def test_task_workflow_trigger_fail_count_eq_0(self, mock_get_task_states):
        # Not in a failed state, so the allowed check runs next and succeeds.
        mock_get_task_states.return_value = {self.RUN_ID: {self.TASK_ID: "success"}}

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            run_ids=[self.RUN_ID],
            external_task_ids=[self.TASK_ID],
            failed_states=["failed"],
            allowed_states=["success"],
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        await trigger_task
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "success"}

        # One read of the task states serves both the failed and the allowed check.
        mock_get_task_states.assert_called_once_with(
            dag_id="external_task",
            task_ids=["external_task_op"],
            logical_dates=[self.LOGICAL_DATE],
            run_ids=[self.RUN_ID],
        )

        # test that it returns after yielding
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @pytest.mark.flaky(reruns=5)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_skipped(self, mock_get_task_states):
        mock_get_task_states.side_effect = mocked_get_task_states({self.TASK_ID: "success"})

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            external_task_ids=[self.TASK_ID],
            skipped_states=self.STATES,
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        fake_task = asyncio.create_task(fake_async_fun())
        await trigger_task
        await fake_task
        assert fake_task.done()  # confirm that get_task_states is done in an async fashion
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "skipped"}
        mock_get_task_states.assert_called_once_with(
            dag_id="external_task",
            task_ids=["external_task_op"],
            logical_dates=[self.LOGICAL_DATE],
            run_ids=None,
        )

    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @mock.patch("asyncio.sleep", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_sleep_success(self, mock_sleep, mock_get_task_states):
        mock_get_task_states.side_effect = [
            {"run_id": {self.TASK_ID: "running"}},
            {"run_id": {self.TASK_ID: "success"}},
        ]

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            external_task_ids=[self.TASK_ID],
            allowed_states=["success"],
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        await trigger_task
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "success"}
        mock_get_task_states.assert_called()
        assert mock_get_task_states.call_count == 2

        # test that it returns after yielding
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

        mock_sleep.assert_awaited()
        assert mock_sleep.await_count == 1

    @pytest.mark.parametrize(
        ("task_ids", "polls", "expected_status"),
        [
            pytest.param(
                ["mapped"],
                [{"mapped_0": "success", "mapped_1": "success", "mapped_2": "success"}],
                "success",
                id="mapped-task-with-all-map-indexes-done",
            ),
            pytest.param(
                ["a", "b"],
                [
                    {"a_0": "success", "a_1": "success", "b": "running"},
                    {"a_0": "success", "a_1": "success", "b": "success"},
                ],
                "success",
                id="waits-for-the-unmapped-task-next-to-a-done-mapped-one",
            ),
            pytest.param(
                ["a", "b"],
                [{"a": "failed", "b": "success"}],
                "failed",
                id="one-of-two-tasks-failed",
            ),
            pytest.param(
                ["a", "b"],
                [{"a_0": "success", "a_1": "failed", "b": "running"}],
                "failed",
                id="one-failed-map-index",
            ),
            pytest.param(
                ["a", "b"],
                [{"a": "skipped", "b": "success"}],
                "skipped",
                id="one-of-two-tasks-skipped",
            ),
            pytest.param(
                ["mapped"],
                [{"mapped_0": "success", "mapped_1": "success", "mapped_2": "removed"}],
                "success",
                id="removed-map-index-after-a-shorter-rerun",
            ),
        ],
    )
    @mock.patch("airflow.providers.standard.triggers.external_task.asyncio.sleep", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_with_mapped_tasks_and_partial_outcomes(
        self, mock_get_task_states, mock_sleep, task_ids, polls, expected_status
    ):
        # Each poll reads the task states once, for the failed, skipped and allowed checks.
        mock_get_task_states.side_effect = [
            *({self.RUN_ID: poll} for poll in polls),
            # Fail fast instead of hanging if the trigger polls again: a StopIteration from an exhausted
            # side_effect cannot be set on the future of sync_to_async, so the await would never return.
            AssertionError("polled again after the last expected poll"),
        ]

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            run_ids=[self.RUN_ID],
            external_task_ids=task_ids,
            allowed_states=["success"],
            failed_states=["failed"],
            skipped_states=["skipped"],
            poke_interval=0.2,
        )

        event = await trigger.run().__anext__()

        assert event == TriggerEvent({"status": expected_status})
        assert mock_sleep.await_count == len(polls) - 1

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.standard.triggers.external_task.asyncio.sleep", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    async def test_task_workflow_trigger_with_task_ids_whose_state_keys_could_be_confused(
        self, mock_get_task_states, mock_sleep
    ):
        # Map index 1 of "load" and the task "load_1" have the same key in get_task_states; the trigger asks
        # for them in separate calls, so it waits while "load_1" runs although "load" is done.
        polls = [
            {"load": {"load_0": "success", "load_1": "success"}, "load_1": {"load_1": "running"}},
            {"load": {"load_0": "success", "load_1": "success"}, "load_1": {"load_1": "success"}},
        ]
        calls = iter(polls)
        current: dict = {}

        def get_task_states(*, task_ids, **_):
            nonlocal current
            if task_ids == ["load"]:
                current = next(calls)
            return {self.RUN_ID: current[task_ids[0]]}

        mock_get_task_states.side_effect = get_task_states
        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            run_ids=[self.RUN_ID],
            external_task_ids=["load", "load_1"],
            allowed_states=["success"],
            poke_interval=0.2,
        )

        event = await trigger.run().__anext__()

        assert event == TriggerEvent({"status": "success"})
        assert mock_sleep.await_count == 1
        assert [c.kwargs["task_ids"] for c in mock_get_task_states.call_args_list] == [
            ["load"],
            ["load_1"],
        ] * 2

    @pytest.mark.parametrize(
        ("polls", "expected_status"),
        [
            pytest.param(
                [{"group.a": "running", "group.b": "running"}, {"group.a": "failed", "group.b": "running"}],
                "failed",
                id="one-task-failed-while-another-runs",
            ),
            pytest.param(
                [{"group.m_0": "success", "group.m_1": "skipped"}],
                "skipped",
                id="one-map-index-skipped",
            ),
            pytest.param(
                [{"group.m_0": "success", "group.m_1": "success", "group.m_2": "removed"}],
                "success",
                id="removed-map-index-after-a-shorter-rerun",
            ),
        ],
    )
    @mock.patch("airflow.providers.standard.triggers.external_task.asyncio.sleep", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_with_task_group_partial_outcomes(
        self, mock_get_task_states, mock_sleep, polls, expected_status
    ):
        # Each poll reads the task states once, for the failed, skipped and allowed checks.
        mock_get_task_states.side_effect = [
            *({self.RUN_ID: poll} for poll in polls),
            # Fail fast instead of hanging if the trigger polls again: a StopIteration from an exhausted
            # side_effect cannot be set on the future of sync_to_async, so the await would never return.
            AssertionError("polled again after the last expected poll"),
        ]

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            run_ids=[self.RUN_ID],
            external_task_group_id="group",
            allowed_states=["success"],
            failed_states=["failed"],
            skipped_states=["skipped"],
            poke_interval=0.2,
        )

        event = await trigger.run().__anext__()

        assert event == TriggerEvent({"status": expected_status})
        assert mock_sleep.await_count == len(polls) - 1
        assert mock_get_task_states.call_count == len(polls)

    @pytest.mark.parametrize(
        (
            "task_ids",
            "task_group_id",
            "states",
            "logical_dates",
            "mock_ti_count",
            "mock_task_states",
            "mock_dag_count",
            "expected",
        ),
        [
            (
                ["task_id_one", "task_id_two"],
                None,
                ["success"],
                [
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                ],
                None,
                {
                    "run_id_one": {"task_id_one": "success", "task_id_two": "success"},
                    "run_id_two": {"task_id_one": "success", "task_id_two": "success"},
                },
                None,
                2,
            ),
            (
                [],
                "task_group_id",
                ["success"],
                [
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                ],
                None,
                {"run_id_one": {"group1.task_id": "success"}, "run_id_two": {"group1.task_id": "success"}},
                None,
                2,
            ),
            (
                [],
                "task_group_id",
                ["success"],
                [
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                ],
                None,
                {
                    "run_id_one": {"task_group_id.task_id": "success"},
                    "run_id_two": {"task_group_id.task_id": "failed"},
                },
                None,
                1,
            ),
            (
                [],
                "task_group_id",
                ["success"],
                [
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                ],
                None,
                {
                    "run_id_one": {"task_group_id.task_id": "success"},
                    "run_id_two": {"task_group_id.task_id": "skipped"},
                },
                None,
                1,
            ),
            (
                [],
                None,
                ["success"],
                [
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                    timezone.datetime(2020, 7, 6, 13, tzinfo=timezone.utc),
                ],
                None,
                None,
                2,
                2,
            ),
        ],
        ids=[
            "with_task_ids",
            "with task_group_id only",
            "with task_group_id and some task_ids failed",
            "without task_group_id and some task_ids skipped",
            "no task_ids or task_group_id",
        ],
    )
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_ti_count", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_dr_count", autospec=True)
    @pytest.mark.asyncio
    async def test_get_count_af_3(
        self,
        mock_get_dr_count,
        mock_get_task_states,
        mock_get_ti_count,
        task_ids,
        task_group_id,
        states,
        logical_dates,
        mock_ti_count,
        mock_task_states,
        mock_dag_count,
        expected,
    ):
        """
        case1: when provided two task_ids, and two dag runs where both tasks succeeded, the count is 2 runs
        case2: when provided task_group_id, and two dag runs, the get_ti_count should return 2(each dag run returns 1 task group)
        case3: when not provided any task_ids or task_group_id, the get_dr_count should return 2(total dag runs 2)
        """

        mock_get_ti_count.return_value = mock_ti_count
        mock_get_dr_count.return_value = mock_dag_count
        mock_get_task_states.return_value = mock_task_states

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=logical_dates,
            external_task_ids=task_ids,
            external_task_group_id=task_group_id,
            allowed_states=states,
            poke_interval=0.2,
        )

        get_count_af_3 = await trigger._get_count_af_3(states)
        assert get_count_af_3 == expected

        if task_ids:
            mock_get_task_states.assert_called_once()
            mock_get_ti_count.assert_not_called()
            mock_get_dr_count.assert_not_called()

        elif task_group_id:
            mock_get_task_states.assert_called_once()
            assert mock_get_task_states.call_count == 1
            mock_get_ti_count.assert_not_called()
            assert mock_get_ti_count.call_count == 0
            mock_get_dr_count.assert_not_called()
            assert mock_get_dr_count.call_count == 0

        if not task_ids and not task_group_id:
            mock_get_dr_count.assert_called_once()
            assert mock_get_dr_count.call_count == 1
            mock_get_ti_count.assert_not_called()
            assert mock_get_ti_count.call_count == 0
            mock_get_task_states.assert_not_called()
            assert mock_get_task_states.call_count == 0

    def test_serialization(self):
        """
        Asserts that the WorkflowTrigger correctly serializes its arguments and classpath.
        """
        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            run_ids=[self.RUN_ID],
            failed_states=["failed"],
            skipped_states=["skipped"],
            external_task_ids=[self.TASK_ID],
            allowed_states=self.STATES,
            poke_interval=5,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.standard.triggers.external_task.WorkflowTrigger"
        assert kwargs == {
            "external_dag_id": self.DAG_ID,
            "logical_dates": [self.LOGICAL_DATE],
            "run_ids": [self.RUN_ID],
            "external_task_ids": [self.TASK_ID],
            "external_task_group_id": None,
            "failed_states": ["failed"],
            "skipped_states": ["skipped"],
            "allowed_states": self.STATES,
            "poke_interval": 5,
            "soft_fail": False,
            "check_existence": False,
        }

    def test_serialization_check_existence(self):
        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            external_task_ids=[self.TASK_ID],
            check_existence=True,
        )
        _, kwargs = trigger.serialize()
        assert kwargs["check_existence"] is True

    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_dr_count", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_task_not_found(self, mock_get_task_states, mock_get_dr_count):
        """The API reporting the awaited task unknown to the run ends the wait with a not_found event."""
        mock_get_dr_count.return_value = 1
        mock_get_task_states.side_effect = _api_server_error(
            404, f"Task {self.TASK_ID} not found in DAG {self.DAG_ID}"
        )
        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            external_task_ids=[self.TASK_ID],
            allowed_states=self.STATES,
            poke_interval=0.2,
            check_existence=True,
        )
        gen = trigger.run()
        result = await gen.__anext__()
        assert result.payload["status"] == "not_found"
        assert result.payload["kind"] == "task"
        assert self.TASK_ID in result.payload["message"]
        mock_get_dr_count.assert_called_once_with(dag_id=self.DAG_ID, logical_dates=[self.LOGICAL_DATE])
        mock_get_task_states.assert_called_once_with(
            dag_id=self.DAG_ID, task_ids=[self.TASK_ID], logical_dates=[self.LOGICAL_DATE]
        )
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_dr_count", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_task_group_not_found(self, mock_get_task_states, mock_get_dr_count):
        """The API reporting the group unknown to the run ends the wait with a not_found event."""
        mock_get_dr_count.return_value = 1
        mock_get_task_states.side_effect = _api_server_error(
            404, f"Task group missing_group not found in DAG {self.DAG_ID}"
        )
        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            run_ids=[self.RUN_ID],
            external_task_group_id="missing_group",
            allowed_states=self.STATES,
            poke_interval=0.2,
            check_existence=True,
        )
        gen = trigger.run()
        result = await gen.__anext__()
        assert result.payload["status"] == "not_found"
        assert result.payload["kind"] == "task_group"
        assert "missing_group" in result.payload["message"]
        mock_get_task_states.assert_called_once_with(
            dag_id=self.DAG_ID, task_group_id="missing_group", run_ids=[self.RUN_ID]
        )
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_dr_count", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_task_states", autospec=True)
    @mock.patch("airflow.providers.standard.triggers.external_task.asyncio.sleep", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_waits_for_run_before_checking(
        self, mock_sleep, mock_get_task_states, mock_get_dr_count
    ):
        """Nothing is concluded while the run is missing; once it exists the task is verified and the wait goes on."""
        mock_get_dr_count.side_effect = [0, 1]

        def get_task_states(**kwargs):
            if "run_ids" not in kwargs:
                return {}  # the existence check: the API knows the task once the run exists
            # the state poll: the task reaches an allowed state only after the run exists
            if mock_get_dr_count.call_count < 2:
                return {}
            return {self.RUN_ID: {self.TASK_ID: "success"}}

        mock_get_task_states.side_effect = get_task_states
        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            logical_dates=[self.LOGICAL_DATE],
            external_task_ids=[self.TASK_ID],
            allowed_states=self.STATES,
            poke_interval=0.2,
            check_existence=True,
        )
        gen = trigger.run()
        result = await gen.__anext__()
        assert result.payload == {"status": "success"}
        assert mock_get_dr_count.call_count == 2
        existence_checks = [c for c in mock_get_task_states.call_args_list if "run_ids" not in c.kwargs]
        assert existence_checks == [
            mock.call(dag_id=self.DAG_ID, task_ids=[self.TASK_ID], logical_dates=[self.LOGICAL_DATE])
        ]
        mock_sleep.assert_awaited_once()
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()


@pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only for Airflow 2")
class TestWorkflowTriggerAF2:
    DAG_ID = "external_task"
    TASK_ID = "external_task_op"
    RUN_ID = "external_task_run_id"
    STATES = ["success", "fail"]

    @pytest.mark.flaky(reruns=5)
    @mock.patch("airflow.providers.standard.triggers.external_task._get_count", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_success(self, mock_get_count):
        """check the db count get called correctly."""
        mock_get_count.side_effect = mocked_get_count

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            **_DATES,
            external_task_ids=[self.TASK_ID],
            allowed_states=self.STATES,
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        fake_task = asyncio.create_task(fake_async_fun())
        await trigger_task
        assert fake_task.done()  # confirm that get_count is done in an async fashion
        assert trigger_task.done()
        result = trigger_task.result()
        assert result.payload == {"status": "success"}

        mock_get_count.assert_called_once_with(
            dttm_filter=value,
            external_task_ids=["external_task_op"],
            external_task_group_id=None,
            external_dag_id="external_task",
            states=["success", "fail"],
        )
        # test that it returns after yielding
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @pytest.mark.flaky(reruns=5)
    @mock.patch("airflow.providers.standard.triggers.external_task._get_count", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_failed(self, mock_get_count):
        mock_get_count.side_effect = mocked_get_count

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            **_DATES,
            external_task_ids=[self.TASK_ID],
            failed_states=self.STATES,
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        fake_task = asyncio.create_task(fake_async_fun())
        await trigger_task
        assert fake_task.done()  # confirm that get_count is done in an async fashion
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "failed"}
        mock_get_count.assert_called_once_with(
            dttm_filter=value,
            external_task_ids=["external_task_op"],
            external_task_group_id=None,
            external_dag_id="external_task",
            states=["success", "fail"],
        )
        # test that it returns after yielding
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @mock.patch("airflow.providers.standard.triggers.external_task._get_count", autospec=True)
    @mock.patch("asyncio.sleep", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_fail_count_eq_0(self, mock_sleep, mock_get_count):
        mock_get_count.side_effect = [
            0,
            1,
        ]

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            **_DATES,
            external_task_ids=[self.TASK_ID],
            failed_states=self.STATES,
            allowed_states=self.STATES,
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        await trigger_task
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "success"}

        assert mock_get_count.call_count == 2
        mock_get_count.assert_has_calls(
            [
                mock.call(
                    dttm_filter=value,
                    external_task_ids=["external_task_op"],
                    external_task_group_id=None,
                    external_dag_id="external_task",
                    states=["success", "fail"],
                ),
            ]
            * 2
        )

        mock_sleep.assert_not_called()

        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

    @pytest.mark.flaky(reruns=5)
    @mock.patch("airflow.providers.standard.triggers.external_task._get_count", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_skipped(self, mock_get_count):
        mock_get_count.side_effect = mocked_get_count

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            **_DATES,
            external_task_ids=[self.TASK_ID],
            skipped_states=self.STATES,
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        fake_task = asyncio.create_task(fake_async_fun())
        await trigger_task
        assert fake_task.done()  # confirm that get_count is done in an async fashion
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "skipped"}
        mock_get_count.assert_called_once_with(
            dttm_filter=value,
            external_task_ids=["external_task_op"],
            external_task_group_id=None,
            external_dag_id="external_task",
            states=["success", "fail"],
        )

    @mock.patch("airflow.providers.standard.triggers.external_task._get_count", autospec=True)
    @mock.patch("asyncio.sleep", autospec=True)
    @pytest.mark.asyncio
    async def test_task_workflow_trigger_sleep_success(self, mock_sleep, mock_get_count):
        mock_get_count.side_effect = [0, 1]

        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            **_DATES,
            external_task_ids=[self.TASK_ID],
            poke_interval=0.2,
        )

        gen = trigger.run()
        trigger_task = asyncio.create_task(gen.__anext__())
        await trigger_task
        assert trigger_task.done()
        result = trigger_task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == {"status": "success"}
        mock_get_count.assert_called()
        assert mock_get_count.call_count == 2

        # test that it returns after yielding
        with pytest.raises(StopAsyncIteration):
            await gen.__anext__()

        mock_sleep.assert_awaited()
        assert mock_sleep.await_count == 1

    def test_serialization(self):
        """
        Asserts that the WorkflowTrigger correctly serializes its arguments and classpath.
        """
        trigger = WorkflowTrigger(
            external_dag_id=self.DAG_ID,
            **_DATES,
            external_task_ids=[self.TASK_ID],
            allowed_states=self.STATES,
            poke_interval=5,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.standard.triggers.external_task.WorkflowTrigger"
        assert kwargs == {
            "external_dag_id": self.DAG_ID,
            **_DATES,
            "external_task_ids": [self.TASK_ID],
            "external_task_group_id": None,
            "failed_states": None,
            "skipped_states": None,
            "allowed_states": self.STATES,
            "poke_interval": 5,
            "soft_fail": False,
        }


class TestDagStateTrigger:
    DAG_ID = "test_dag_state_trigger"
    RUN_ID = "external_task_run_id"
    STATES = ["success", "fail"]
    EXECUTION_DATE = timezone.datetime(2022, 1, 1)

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Airflow 3 had a different implementation")
    async def test_dag_state_trigger(self, session):
        """
        Assert that the DagStateTrigger only goes off on or after a DagRun
        reaches an allowed state (i.e. SUCCESS).
        """
        dag = DAG(self.DAG_ID, schedule=None, start_date=timezone.datetime(2022, 1, 1))
        run_id_or_execution_date = (
            {"run_id": "external_task_run_id"}
            if AIRFLOW_V_3_0_PLUS
            else {"execution_date": timezone.datetime(2022, 1, 1), "run_id": "external_task_run_id"}
        )
        dag_run = DagRun(dag_id=dag.dag_id, run_type="manual", **run_id_or_execution_date)
        session.add(dag_run)
        session.commit()

        trigger = DagStateTrigger(
            dag_id=dag.dag_id,
            states=self.STATES,
            **_DATES,
            poll_interval=0.2,
        )

        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # It should not have produced a result
        assert task.done() is False

        # Progress the dag to a "success" state so that yields a TriggerEvent
        dag_run.state = DagRunState.SUCCESS
        session.commit()
        await asyncio.sleep(0.5)
        assert task.done() is True

        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 2 had a different implementation")
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_dr_count", autospec=True)
    async def test_dag_state_trigger_af_3(self, mock_get_dag_run_count, session):
        """
        Assert that the DagStateTrigger only goes off on or after a DagRun
        reaches an allowed state (i.e. SUCCESS).
        """

        # Mock the get_dag_run_count_by_run_ids_and_states function to return 0 first time
        mock_get_dag_run_count.return_value = 0
        dag = DAG(self.DAG_ID, schedule=None, start_date=timezone.datetime(2022, 1, 1))

        dag_run = DagRun(
            dag_id=dag.dag_id,
            run_type="manual",
            run_id="external_task_run_id",
            logical_date=timezone.datetime(2022, 1, 1),
        )
        session.add(dag_run)
        session.commit()

        trigger = DagStateTrigger(
            dag_id=dag.dag_id,
            states=self.STATES,
            run_ids=["external_task_run_id"],
            poll_interval=0.2,
            execution_dates=[timezone.datetime(2022, 1, 1)],
        )

        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)

        # It should not have produced a result
        assert task.done() is False

        # Progress the dag to a "success" state so that yields a TriggerEvent
        dag_run.state = DagRunState.SUCCESS
        session.commit()

        # Mock the get_dag_run_count_by_run_ids_and_states function to return 1 second time
        mock_get_dag_run_count.return_value = 1
        await asyncio.sleep(0.5)
        assert task.done() is True

        # Prevents error when task is destroyed while in "pending" state
        asyncio.get_event_loop().stop()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 2 had a different implementation")
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_dr_count", autospec=True)
    @mock.patch("airflow.sdk.execution_time.task_runner.RuntimeTaskInstance.get_dagrun_state", autospec=True)
    async def test_dag_state_trigger_af_3_return_type(
        self, mock_get_dagrun_state, mock_get_dag_run_count, session
    ):
        """
        Assert that the DagStateTrigger returns a tuple with classpath and event_data.
        """
        mock_get_dag_run_count.return_value = 1
        mock_get_dagrun_state.return_value = DagRunState.SUCCESS
        dag = DAG(f"{self.DAG_ID}_return_type", schedule=None, start_date=timezone.datetime(2022, 1, 1))

        dag_run = DagRun(
            dag_id=dag.dag_id,
            run_type="manual",
            run_id="external_task_run_id",
            logical_date=timezone.datetime(2022, 1, 1),
        )
        dag_run.state = DagRunState.SUCCESS
        session.add(dag_run)
        session.commit()

        trigger = DagStateTrigger(
            dag_id=dag.dag_id,
            states=self.STATES,
            run_ids=["external_task_run_id"],
            poll_interval=0.2,
            execution_dates=[timezone.datetime(2022, 1, 1)],
        )

        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is True

        result = task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == (
            "airflow.providers.standard.triggers.external_task.DagStateTrigger",
            {
                "dag_id": "test_dag_state_trigger_return_type",
                "execution_dates": [
                    timezone.datetime(2022, 1, 1, 0, 0, tzinfo=timezone.utc),
                ],
                "external_task_run_id": DagRunState.SUCCESS,
                "poll_interval": 0.2,
                "run_ids": ["external_task_run_id"],
                "states": ["success", "fail"],
            },
        )
        asyncio.get_event_loop().stop()

    @pytest.mark.db_test
    @pytest.mark.asyncio
    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="Test only AF2 implementation.")
    async def test_dag_state_trigger_af_2_return_type(self, session):
        """
        Assert that the DagStateTrigger returns a tuple with classpath and event_data.
        """
        dag = DAG(f"{self.DAG_ID}_return_type", schedule=None, start_date=timezone.datetime(2022, 1, 1))

        dag_run = DagRun(
            dag_id=dag.dag_id,
            run_type="manual",
            run_id="external_task_run_id",
            execution_date=timezone.datetime(2022, 1, 1),
        )
        dag_run.state = DagRunState.SUCCESS
        session.add(dag_run)
        session.commit()

        trigger = DagStateTrigger(
            dag_id=dag.dag_id,
            states=self.STATES,
            run_ids=["external_task_run_id"],
            poll_interval=0.2,
            execution_dates=[timezone.datetime(2022, 1, 1)],
        )

        task = asyncio.create_task(trigger.run().__anext__())
        await asyncio.sleep(0.5)
        assert task.done() is True

        result = task.result()
        assert isinstance(result, TriggerEvent)
        assert result.payload == (
            "airflow.providers.standard.triggers.external_task.DagStateTrigger",
            {
                "dag_id": "test_dag_state_trigger_return_type",
                "execution_dates": [
                    timezone.datetime(2022, 1, 1, 0, 0, tzinfo=timezone.utc),
                ],
                # 'external_task_run_id': DagRunState.SUCCESS,  # This is only appended in AF3
                "poll_interval": 0.2,
                "run_ids": ["external_task_run_id"],
                "states": ["success", "fail"],
            },
        )
        asyncio.get_event_loop().stop()

    def test_serialization(self):
        """Asserts that the DagStateTrigger correctly serializes its arguments and classpath."""
        trigger = DagStateTrigger(
            dag_id=self.DAG_ID,
            states=self.STATES,
            run_ids=[TestDagStateTrigger.RUN_ID],
            execution_dates=[TestDagStateTrigger.EXECUTION_DATE],
            poll_interval=5,
        )
        classpath, kwargs = trigger.serialize()
        assert classpath == "airflow.providers.standard.triggers.external_task.DagStateTrigger"
        assert kwargs == {
            "dag_id": self.DAG_ID,
            "states": self.STATES,
            "run_ids": [TestDagStateTrigger.RUN_ID],
            "execution_dates": [TestDagStateTrigger.EXECUTION_DATE],
            "poll_interval": 5,
        }


def mocked_get_count(*args, **kwargs):
    time.sleep(0.0001)
    return 1


def mocked_get_task_states(task_states):
    """Side effect for RuntimeTaskInstance.get_task_states returning ``task_states`` for one run, slowly."""

    def get_task_states(*args, **kwargs):
        time.sleep(0.0001)
        return {"run_id": dict(task_states)}

    return get_task_states


async def fake_async_fun():
    await asyncio.sleep(0.00005)
