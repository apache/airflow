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
from __future__ import annotations

from unittest import mock

import pytest
from tenacity import stop_after_attempt, wait_incrementing

from airflow.models import Connection
from airflow.providers.databricks.hooks.databricks import RunState, SQLStatementState, WarehouseState
from airflow.providers.databricks.triggers.databricks import (
    DatabricksExecutionTrigger,
    DatabricksSQLStatementExecutionTrigger,
    DatabricksWarehouseStateTrigger,
)
from airflow.triggers.base import TriggerEvent

pytestmark = pytest.mark.db_test


DEFAULT_CONN_ID = "databricks_default"
HOST = "xx.cloud.databricks.com"
LOGIN = "login"
PASSWORD = "password"
POLLING_INTERVAL_SECONDS = 30
RETRY_DELAY = 10
RETRY_LIMIT = 3
RUN_ID = 1
STATEMENT_ID = "statement_id"
STATEMENT_END_TIME = 9999999999.0
TASK_RUN_ID1 = 11
TASK_RUN_ID1_KEY = "first_task"
TASK_RUN_ID2 = 22
TASK_RUN_ID2_KEY = "second_task"
TASK_RUN_ID3 = 33
TASK_RUN_ID3_KEY = "third_task"
# A failed first attempt of a task and the retry Databricks queued for it. Until the retry starts,
# Databricks lists it with start_time 0.
FAILED_ATTEMPT = {"run_id": TASK_RUN_ID1, "task_key": TASK_RUN_ID1_KEY, "start_time": 1, "attempt_number": 0}
QUEUED_RETRY = {"run_id": TASK_RUN_ID2, "task_key": TASK_RUN_ID1_KEY, "start_time": 0, "attempt_number": 1}
JOB_ID = 42
RUN_PAGE_URL = "https://XX.cloud.databricks.com/#jobs/1/runs/1"
CALLER = "DatabricksSubmitRunOperator"
ERROR_MESSAGE = "error message from databricks API"
GET_RUN_OUTPUT_RESPONSE = {"metadata": {}, "error": ERROR_MESSAGE, "notebook_output": {}}
INVALID_RETRY_ARGS_PATTERN = (
    "does not support non-serializable retry_args/databricks_retry_args when deferrable=True"
)
UNSUPPORTED_RETRY_ARGS = [
    pytest.param({"wait": wait_incrementing(start=1, increment=1, max=3)}, id="wait_incrementing"),
    pytest.param({"stop": stop_after_attempt(3)}, id="stop_after_attempt"),
]

RUN_LIFE_CYCLE_STATES = ["PENDING", "RUNNING", "TERMINATING", "TERMINATED", "SKIPPED", "INTERNAL_ERROR"]

LIFE_CYCLE_STATE_PENDING = "PENDING"
LIFE_CYCLE_STATE_TERMINATED = "TERMINATED"
LIFE_CYCLE_STATE_INTERNAL_ERROR = "INTERNAL_ERROR"

STATE_MESSAGE = "Waiting for cluster"

GET_RUN_RESPONSE_PENDING = {
    "job_id": JOB_ID,
    "run_page_url": RUN_PAGE_URL,
    "state": {
        "life_cycle_state": LIFE_CYCLE_STATE_PENDING,
        "state_message": STATE_MESSAGE,
        "result_state": None,
    },
}
GET_RUN_RESPONSE_TERMINATED = {
    "job_id": JOB_ID,
    "run_page_url": RUN_PAGE_URL,
    "state": {
        "life_cycle_state": LIFE_CYCLE_STATE_TERMINATED,
        "state_message": None,
        "result_state": "SUCCESS",
    },
}
GET_RUN_RESPONSE_TERMINATED_WITH_FAILED = {
    "job_id": JOB_ID,
    "run_page_url": RUN_PAGE_URL,
    "state": {
        "life_cycle_state": LIFE_CYCLE_STATE_INTERNAL_ERROR,
        "state_message": None,
        "result_state": "FAILED",
    },
    "tasks": [
        {
            "run_id": TASK_RUN_ID1,
            "task_key": TASK_RUN_ID1_KEY,
            "state": {
                "life_cycle_state": "TERMINATED",
                "result_state": "FAILED",
                "state_message": "Workload failed, see run output for details",
            },
        },
        {
            "run_id": TASK_RUN_ID2,
            "task_key": TASK_RUN_ID2_KEY,
            "state": {
                "life_cycle_state": "TERMINATED",
                "result_state": "SUCCESS",
                "state_message": None,
            },
        },
        {
            "run_id": TASK_RUN_ID3,
            "task_key": TASK_RUN_ID3_KEY,
            "state": {
                "life_cycle_state": "TERMINATED",
                "result_state": "FAILED",
                "state_message": "Workload failed, see run output for details",
            },
        },
    ],
}

TRIGGER_INIT_CASES = [
    pytest.param(
        DatabricksExecutionTrigger,
        {
            "run_id": RUN_ID,
            "databricks_conn_id": DEFAULT_CONN_ID,
        },
        id="execution_trigger",
    ),
    pytest.param(
        DatabricksSQLStatementExecutionTrigger,
        {
            "statement_id": STATEMENT_ID,
            "databricks_conn_id": DEFAULT_CONN_ID,
            "end_time": 1234567890.0,
        },
        id="sql_statement_trigger",
    ),
    pytest.param(
        DatabricksWarehouseStateTrigger,
        {
            "warehouse_id": "wh-1",
            "target_state": "RUNNING",
            "databricks_conn_id": DEFAULT_CONN_ID,
            "end_time": 1234567890.0,
        },
        id="warehouse_state_trigger",
    ),
]


@pytest.mark.parametrize("retry_args", UNSUPPORTED_RETRY_ARGS)
@pytest.mark.parametrize(("trigger_cls", "trigger_kwargs"), TRIGGER_INIT_CASES)
def test_trigger_init_rejects_non_serializable_retry_args(trigger_cls, trigger_kwargs, retry_args):
    with pytest.raises(ValueError, match=INVALID_RETRY_ARGS_PATTERN):
        trigger_cls(**trigger_kwargs, retry_args=retry_args)


class TestDatabricksExecutionTrigger:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=DEFAULT_CONN_ID,
                conn_type="databricks",
                host=HOST,
                login=LOGIN,
                password=PASSWORD,
                extra=None,
            )
        )

        self.trigger = DatabricksExecutionTrigger(
            run_id=RUN_ID,
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            run_page_url=RUN_PAGE_URL,
        )

    def test_serialize(self):
        assert self.trigger.serialize() == (
            "airflow.providers.databricks.triggers.databricks.DatabricksExecutionTrigger",
            {
                "run_id": RUN_ID,
                "databricks_conn_id": DEFAULT_CONN_ID,
                "polling_period_seconds": POLLING_INTERVAL_SECONDS,
                "retry_delay": 10,
                "retry_limit": 3,
                "retry_args": None,
                "run_page_url": RUN_PAGE_URL,
                "repair_run": False,
                "caller": "DatabricksExecutionTrigger",
                "workflow_run_id": None,
                "databricks_task_key": None,
                "max_retries": None,
            },
        )

    def test_serialize_round_trip_caller(self):
        trigger = DatabricksExecutionTrigger(
            run_id=RUN_ID,
            databricks_conn_id=DEFAULT_CONN_ID,
            caller=CALLER,
        )
        _, kwargs = trigger.serialize()
        restored = DatabricksExecutionTrigger(**kwargs)
        assert restored.caller == CALLER

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_output")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_page_url")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state")
    async def test_run_return_success(
        self, mock_get_run_state, mock_get_run_page_url, mock_get_run, mock_get_run_output
    ):
        mock_get_run_page_url.return_value = RUN_PAGE_URL
        mock_get_run_state.return_value = RunState(
            life_cycle_state=LIFE_CYCLE_STATE_TERMINATED,
            state_message="",
            result_state="SUCCESS",
        )
        mock_get_run.return_value = GET_RUN_RESPONSE_TERMINATED
        mock_get_run_output.return_value = GET_RUN_OUTPUT_RESPONSE

        trigger_event = self.trigger.run()
        async for event in trigger_event:
            assert event == TriggerEvent(
                {
                    "run_id": RUN_ID,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="SUCCESS"
                    ).to_json(),
                    "run_page_url": RUN_PAGE_URL,
                    "repair_run": False,
                    "errors": [],
                }
            )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_output")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_page_url")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state")
    async def test_run_return_failure(
        self, mock_get_run_state, mock_get_run_page_url, mock_get_run, mock_get_run_output
    ):
        mock_get_run_page_url.return_value = RUN_PAGE_URL
        mock_get_run_state.return_value = RunState(
            life_cycle_state=LIFE_CYCLE_STATE_TERMINATED,
            state_message="",
            result_state="FAILED",
        )
        mock_get_run_output.return_value = GET_RUN_OUTPUT_RESPONSE
        mock_get_run.return_value = GET_RUN_RESPONSE_TERMINATED_WITH_FAILED

        trigger_event = self.trigger.run()
        async for event in trigger_event:
            assert event == TriggerEvent(
                {
                    "run_id": RUN_ID,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"
                    ).to_json(),
                    "run_page_url": RUN_PAGE_URL,
                    "repair_run": False,
                    "errors": [
                        {"task_key": TASK_RUN_ID1_KEY, "run_id": TASK_RUN_ID1, "error": ERROR_MESSAGE},
                        {"task_key": TASK_RUN_ID3_KEY, "run_id": TASK_RUN_ID3, "error": ERROR_MESSAGE},
                    ],
                }
            )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_output")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run")
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state")
    async def test_sleep_between_retries(
        self, mock_get_run_state, mock_sleep, mock_get_run, mock_get_run_output
    ):
        mock_get_run_state.side_effect = [
            RunState(
                life_cycle_state=LIFE_CYCLE_STATE_PENDING,
                state_message="",
                result_state="",
            ),
            RunState(
                life_cycle_state=LIFE_CYCLE_STATE_TERMINATED,
                state_message="",
                result_state="SUCCESS",
            ),
        ]
        mock_get_run.return_value = GET_RUN_RESPONSE_TERMINATED
        mock_get_run_output.return_value = GET_RUN_OUTPUT_RESPONSE

        trigger_event = self.trigger.run()
        async for event in trigger_event:
            assert event == TriggerEvent(
                {
                    "run_id": RUN_ID,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="SUCCESS"
                    ).to_json(),
                    "run_page_url": RUN_PAGE_URL,
                    "repair_run": False,
                    "errors": [],
                }
            )
        mock_sleep.assert_called_once()
        mock_sleep.assert_called_with(POLLING_INTERVAL_SECONDS)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_output")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run")
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state")
    async def test_run_waits_out_waiting_for_retry_state(
        self, mock_get_run_state, mock_sleep, mock_get_run, mock_get_run_output
    ):
        # A native retry surfaces WAITING_FOR_RETRY between attempts; the trigger must keep polling
        # rather than crash on an unexpected life cycle state.
        mock_get_run_state.side_effect = [
            RunState(life_cycle_state="WAITING_FOR_RETRY", state_message="", result_state=""),
            RunState(life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="SUCCESS"),
        ]
        mock_get_run.return_value = GET_RUN_RESPONSE_TERMINATED
        mock_get_run_output.return_value = GET_RUN_OUTPUT_RESPONSE

        async for event in self.trigger.run():
            assert event == TriggerEvent(
                {
                    "run_id": RUN_ID,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="SUCCESS"
                    ).to_json(),
                    "run_page_url": RUN_PAGE_URL,
                    "repair_run": False,
                    "errors": [],
                }
            )
        mock_sleep.assert_called_once_with(POLLING_INTERVAL_SECONDS)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.get_run_tasks")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state")
    async def test_run_workflow_task_retry_in_flight_succeeds(
        self, mock_get_run_state, mock_get_run_tasks, mock_sleep
    ):
        # First attempt fails while the parent run is still active; a later attempt succeeds and
        # the trigger must emit a success event rather than failing on the first attempt.
        mock_get_run_tasks.side_effect = [
            [{"run_id": TASK_RUN_ID1, "task_key": TASK_RUN_ID1_KEY, "start_time": 1}],
            [
                {"run_id": TASK_RUN_ID1, "task_key": TASK_RUN_ID1_KEY, "start_time": 1},
                {"run_id": TASK_RUN_ID2, "task_key": TASK_RUN_ID1_KEY, "start_time": 2},
            ],
        ]
        mock_get_run_state.side_effect = [
            RunState(life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"),
            RunState(life_cycle_state=LIFE_CYCLE_STATE_PENDING, state_message="", result_state=""),
            RunState(life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="SUCCESS"),
        ]

        trigger = DatabricksExecutionTrigger(
            run_id=TASK_RUN_ID1,
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            run_page_url=RUN_PAGE_URL,
            workflow_run_id=RUN_ID,
            databricks_task_key=TASK_RUN_ID1_KEY,
        )

        events = [event async for event in trigger.run()]
        assert events == [
            TriggerEvent(
                {
                    "run_id": TASK_RUN_ID2,
                    "run_page_url": RUN_PAGE_URL,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="SUCCESS"
                    ).to_json(),
                    "repair_run": False,
                    "errors": [],
                }
            )
        ]
        mock_sleep.assert_called_once_with(POLLING_INTERVAL_SECONDS)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_output")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.get_run_tasks")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state")
    async def test_run_workflow_task_failed_attempt_waits_for_parent(
        self, mock_get_run_state, mock_get_run_tasks, mock_get_run, mock_get_run_output, mock_sleep
    ):
        mock_get_run_tasks.return_value = [
            {"run_id": TASK_RUN_ID1, "task_key": TASK_RUN_ID1_KEY, "start_time": 1}
        ]
        mock_get_run_state.side_effect = [
            RunState(life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"),
            RunState(life_cycle_state="RUNNING", state_message="", result_state=""),
            RunState(life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"),
            RunState(life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"),
        ]
        mock_get_run.return_value = GET_RUN_RESPONSE_TERMINATED_WITH_FAILED
        mock_get_run_output.return_value = GET_RUN_OUTPUT_RESPONSE

        trigger = DatabricksExecutionTrigger(
            run_id=TASK_RUN_ID1,
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            run_page_url=RUN_PAGE_URL,
            workflow_run_id=RUN_ID,
            databricks_task_key=TASK_RUN_ID1_KEY,
        )

        events = [event async for event in trigger.run()]
        assert events == [
            TriggerEvent(
                {
                    "run_id": TASK_RUN_ID1,
                    "run_page_url": RUN_PAGE_URL,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"
                    ).to_json(),
                    "repair_run": False,
                    "errors": [
                        {"task_key": TASK_RUN_ID1_KEY, "run_id": TASK_RUN_ID1, "error": ERROR_MESSAGE},
                        {"task_key": TASK_RUN_ID3_KEY, "run_id": TASK_RUN_ID3, "error": ERROR_MESSAGE},
                    ],
                }
            )
        ]
        mock_sleep.assert_called_once_with(POLLING_INTERVAL_SECONDS)

    @pytest.mark.parametrize(
        ("max_retries", "attempt_number", "polls"),
        [
            pytest.param(1, 1, 1, id="native-retries-exhausted"),
            # Databricks may still start an attempt on its own, so the failure waits for the next poll.
            pytest.param(0, 0, 2, id="no-native-retries"),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_output")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run")
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.get_run_tasks")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state")
    async def test_run_workflow_task_reports_failure_once_retries_exhausted(
        self,
        mock_get_run_state,
        mock_get_run_tasks,
        mock_sleep,
        mock_get_run,
        mock_get_run_output,
        max_retries,
        attempt_number,
        polls,
    ):
        mock_get_run_tasks.return_value = [
            {
                "run_id": TASK_RUN_ID1,
                "task_key": TASK_RUN_ID1_KEY,
                "start_time": 1,
                "attempt_number": attempt_number,
            }
        ]
        mock_get_run_state.return_value = RunState(
            life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"
        )
        mock_get_run.return_value = GET_RUN_RESPONSE_TERMINATED_WITH_FAILED
        mock_get_run_output.return_value = GET_RUN_OUTPUT_RESPONSE

        trigger = DatabricksExecutionTrigger(
            run_id=TASK_RUN_ID1,
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            run_page_url=RUN_PAGE_URL,
            workflow_run_id=RUN_ID,
            databricks_task_key=TASK_RUN_ID1_KEY,
            max_retries=max_retries,
        )

        events = [event async for event in trigger.run()]
        assert events == [
            TriggerEvent(
                {
                    "run_id": TASK_RUN_ID1,
                    "run_page_url": RUN_PAGE_URL,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"
                    ).to_json(),
                    "repair_run": False,
                    "errors": [
                        {"task_key": TASK_RUN_ID1_KEY, "run_id": TASK_RUN_ID1, "error": ERROR_MESSAGE},
                        {"task_key": TASK_RUN_ID3_KEY, "run_id": TASK_RUN_ID3, "error": ERROR_MESSAGE},
                    ],
                }
            )
        ]
        assert mock_sleep.call_count == polls - 1
        assert mock_get_run_state.call_args_list == [mock.call(TASK_RUN_ID1)] * polls

    @pytest.mark.parametrize(
        ("task_listings", "retry_states"),
        [
            pytest.param(
                [[FAILED_ATTEMPT, QUEUED_RETRY]] * 2,
                ["WAITING_FOR_RETRY", LIFE_CYCLE_STATE_TERMINATED],
                id="retry-already-queued",
            ),
            pytest.param(
                [[FAILED_ATTEMPT], [FAILED_ATTEMPT, QUEUED_RETRY]],
                [LIFE_CYCLE_STATE_TERMINATED],
                id="retry-listed-a-poll-later",
            ),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep", autospec=True)
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.get_run_tasks", autospec=True)
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_run_state", autospec=True)
    async def test_run_workflow_task_follows_attempt_started_by_databricks(
        self, mock_get_run_state, mock_get_run_tasks, mock_sleep, task_listings, retry_states
    ):
        # Without native retries (max_retries=0) Databricks can still retry a failed task on its own,
        # as serverless compute does. The first attempt failed; the retry decides the result.
        mock_get_run_tasks.side_effect = task_listings
        failed = RunState(
            life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="FAILED"
        )
        run_states = {
            TASK_RUN_ID1: iter([failed]),
            TASK_RUN_ID2: iter(
                RunState(
                    life_cycle_state=life_cycle_state,
                    state_message="",
                    result_state="SUCCESS" if life_cycle_state == LIFE_CYCLE_STATE_TERMINATED else "",
                )
                for life_cycle_state in retry_states
            ),
        }
        mock_get_run_state.side_effect = lambda hook, run_id: next(run_states[run_id])

        trigger = DatabricksExecutionTrigger(
            run_id=TASK_RUN_ID1,
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            run_page_url=RUN_PAGE_URL,
            workflow_run_id=RUN_ID,
            databricks_task_key=TASK_RUN_ID1_KEY,
            max_retries=0,
        )

        events = [event async for event in trigger.run()]
        assert events == [
            TriggerEvent(
                {
                    "run_id": TASK_RUN_ID2,
                    "run_page_url": RUN_PAGE_URL,
                    "run_state": RunState(
                        life_cycle_state=LIFE_CYCLE_STATE_TERMINATED, state_message="", result_state="SUCCESS"
                    ).to_json(),
                    "repair_run": False,
                    "errors": [],
                }
            )
        ]
        mock_sleep.assert_called_once_with(POLLING_INTERVAL_SECONDS)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.cancel_run")
    async def test_on_kill_cancels_run(self, mock_cancel_run):
        await self.trigger.on_kill()
        mock_cancel_run.assert_called_once_with(RUN_ID)

    @pytest.mark.parametrize(
        "tasks",
        [
            pytest.param(
                [
                    {"run_id": TASK_RUN_ID1, "task_key": TASK_RUN_ID1_KEY, "start_time": 1},
                    {"run_id": TASK_RUN_ID2, "task_key": TASK_RUN_ID1_KEY, "start_time": 2},
                ],
                id="later-start-time",
            ),
            pytest.param([FAILED_ATTEMPT, QUEUED_RETRY], id="queued-retry"),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.get_run_tasks")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.cancel_run")
    async def test_on_kill_workflow_task_cancels_latest_attempt(
        self, mock_cancel_run, mock_get_run_tasks, tasks
    ):
        # The original attempt may be terminal after a retry; on_kill must cancel the latest attempt
        # (under the same task_key) instead of the now-stale run_id the trigger was created with.
        mock_get_run_tasks.return_value = tasks
        trigger = DatabricksExecutionTrigger(
            run_id=TASK_RUN_ID1,
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            run_page_url=RUN_PAGE_URL,
            workflow_run_id=RUN_ID,
            databricks_task_key=TASK_RUN_ID1_KEY,
        )

        await trigger.on_kill()
        mock_get_run_tasks.assert_called_once_with(RUN_ID)
        mock_cancel_run.assert_called_once_with(TASK_RUN_ID2)


class TestDatabricksSQLStatementExecutionTrigger:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        self.end_time = STATEMENT_END_TIME
        create_connection_without_db(
            Connection(
                conn_id=DEFAULT_CONN_ID,
                conn_type="databricks",
                host=HOST,
                login=LOGIN,
                password=PASSWORD,
                extra=None,
            )
        )

        self.trigger = DatabricksSQLStatementExecutionTrigger(
            statement_id=STATEMENT_ID,
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            end_time=self.end_time,
        )

    def test_serialize(self):
        assert self.trigger.serialize() == (
            "airflow.providers.databricks.triggers.databricks.DatabricksSQLStatementExecutionTrigger",
            {
                "statement_id": STATEMENT_ID,
                "databricks_conn_id": DEFAULT_CONN_ID,
                "end_time": self.end_time,
                "polling_period_seconds": POLLING_INTERVAL_SECONDS,
                "retry_delay": 10,
                "retry_limit": 3,
                "retry_args": None,
                "caller": "DatabricksSQLStatementExecutionTrigger",
            },
        )

    def test_serialize_round_trip_caller(self):
        trigger = DatabricksSQLStatementExecutionTrigger(
            statement_id=STATEMENT_ID,
            databricks_conn_id=DEFAULT_CONN_ID,
            end_time=self.end_time,
            caller=CALLER,
        )
        _, kwargs = trigger.serialize()
        restored = DatabricksSQLStatementExecutionTrigger(**kwargs)
        assert restored.caller == CALLER

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_sql_statement_state")
    async def test_run_return_success(self, mock_a_get_sql_statement_state):
        mock_a_get_sql_statement_state.return_value = SQLStatementState(state="SUCCEEDED")

        trigger_event = self.trigger.run()
        async for event in trigger_event:
            assert event == TriggerEvent(
                {
                    "statement_id": STATEMENT_ID,
                    "state": SQLStatementState(state="SUCCEEDED").to_json(),
                    "error": {},
                }
            )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_sql_statement_state")
    async def test_run_return_failure(self, mock_a_get_sql_statement_state):
        mock_a_get_sql_statement_state.return_value = SQLStatementState(
            state="FAILED",
            error_code="500",
            error_message="Something went wrong",
        )

        trigger_event = self.trigger.run()
        async for event in trigger_event:
            assert event == TriggerEvent(
                {
                    "statement_id": STATEMENT_ID,
                    "state": SQLStatementState(
                        state="FAILED",
                        error_code="500",
                        error_message="Something went wrong",
                    ).to_json(),
                    "error": {
                        "error_code": "500",
                        "error_message": "Something went wrong",
                    },
                }
            )

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_sql_statement_state")
    async def test_sleep_between_retries(self, mock_a_get_sql_statement_state, mock_sleep):
        mock_a_get_sql_statement_state.side_effect = [
            SQLStatementState(
                state="PENDING",
            ),
            SQLStatementState(
                state="SUCCEEDED",
            ),
        ]

        trigger_event = self.trigger.run()
        async for event in trigger_event:
            assert event == TriggerEvent(
                {
                    "statement_id": STATEMENT_ID,
                    "state": SQLStatementState(state="SUCCEEDED").to_json(),
                    "error": {},
                }
            )
        mock_sleep.assert_called_once()
        mock_sleep.assert_called_with(POLLING_INTERVAL_SECONDS)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.cancel_sql_statement")
    async def test_on_kill_cancels_statement(self, mock_cancel_sql_statement):
        await self.trigger.on_kill()
        mock_cancel_sql_statement.assert_called_once_with(STATEMENT_ID)


WAREHOUSE_ID = "wh-1"
WAREHOUSE_END_TIME = 9999999999.0
WAREHOUSE_TIMEOUT_SECONDS = 30.0
WAREHOUSE_CALLER = "DatabricksStartWarehouseOperator"


class TestDatabricksWarehouseStateTrigger:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=DEFAULT_CONN_ID,
                conn_type="databricks",
                host=HOST,
                login=LOGIN,
                password=PASSWORD,
                extra=None,
            )
        )
        self.trigger = DatabricksWarehouseStateTrigger(
            warehouse_id=WAREHOUSE_ID,
            target_state="RUNNING",
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            end_time=WAREHOUSE_END_TIME,
        )

    def test_serialize(self):
        assert self.trigger.serialize() == (
            "airflow.providers.databricks.triggers.databricks.DatabricksWarehouseStateTrigger",
            {
                "warehouse_id": WAREHOUSE_ID,
                "target_state": "RUNNING",
                "databricks_conn_id": DEFAULT_CONN_ID,
                "end_time": WAREHOUSE_END_TIME,
                "polling_period_seconds": POLLING_INTERVAL_SECONDS,
                "retry_delay": 10,
                "retry_limit": 3,
                "retry_args": None,
                "caller": "DatabricksWarehouseStateTrigger",
            },
        )

    def test_serialize_round_trip_preserves_end_time(self):
        trigger = DatabricksWarehouseStateTrigger(
            warehouse_id=WAREHOUSE_ID,
            target_state="STOPPED",
            databricks_conn_id=DEFAULT_CONN_ID,
            end_time=WAREHOUSE_END_TIME,
            caller=WAREHOUSE_CALLER,
        )
        _, kwargs = trigger.serialize()
        restored = DatabricksWarehouseStateTrigger(**kwargs)
        assert restored.caller == WAREHOUSE_CALLER
        assert restored.target_state == "STOPPED"
        assert restored.end_time == WAREHOUSE_END_TIME

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_warehouse_state")
    async def test_run_return_success(self, mock_a_get_warehouse_state):
        mock_a_get_warehouse_state.return_value = WarehouseState("RUNNING")

        events = [event async for event in self.trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "success",
                    "warehouse_id": WAREHOUSE_ID,
                    "target_state": "RUNNING",
                    "last_state": "RUNNING",
                    "state": WarehouseState("RUNNING").to_json(),
                }
            )
        ]

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_warehouse_state")
    async def test_run_keeps_polling_stale_stopped(self, mock_a_get_warehouse_state, mock_sleep):
        mock_a_get_warehouse_state.side_effect = [
            WarehouseState("STOPPED"),
            WarehouseState("RUNNING"),
        ]

        events = [event async for event in self.trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "success",
                    "warehouse_id": WAREHOUSE_ID,
                    "target_state": "RUNNING",
                    "last_state": "RUNNING",
                    "state": WarehouseState("RUNNING").to_json(),
                }
            )
        ]
        mock_sleep.assert_called_once_with(POLLING_INTERVAL_SECONDS)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_warehouse_state")
    async def test_run_return_deleted(self, mock_a_get_warehouse_state):
        mock_a_get_warehouse_state.return_value = WarehouseState("DELETING")

        events = [event async for event in self.trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "deleted",
                    "warehouse_id": WAREHOUSE_ID,
                    "target_state": "RUNNING",
                    "last_state": "DELETING",
                    "state": WarehouseState("DELETING").to_json(),
                }
            )
        ]

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.triggers.databricks.time.time", return_value=0)
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_warehouse_state")
    async def test_run_timeout(self, mock_a_get_warehouse_state, mock_sleep, mock_time):
        mock_a_get_warehouse_state.return_value = WarehouseState("STARTING")
        trigger = DatabricksWarehouseStateTrigger(
            warehouse_id=WAREHOUSE_ID,
            target_state="RUNNING",
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            end_time=WAREHOUSE_TIMEOUT_SECONDS,
        )

        def advance_to_deadline(seconds):
            mock_time.return_value = seconds

        mock_sleep.side_effect = advance_to_deadline

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "timeout",
                    "warehouse_id": WAREHOUSE_ID,
                    "target_state": "RUNNING",
                    "last_state": "STARTING",
                    "state": WarehouseState("STARTING").to_json(),
                }
            )
        ]
        mock_a_get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)
        mock_sleep.assert_called_once_with(WAREHOUSE_TIMEOUT_SECONDS)

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.triggers.databricks.time.time", return_value=0)
    @mock.patch("airflow.providers.databricks.triggers.databricks.asyncio.sleep")
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_warehouse_state")
    async def test_run_accepts_target_received_after_deadline(
        self, mock_a_get_warehouse_state, mock_sleep, mock_time
    ):
        def get_state_after_deadline(_):
            mock_time.return_value = WAREHOUSE_TIMEOUT_SECONDS + 1
            return WarehouseState("RUNNING")

        mock_a_get_warehouse_state.side_effect = get_state_after_deadline
        trigger = DatabricksWarehouseStateTrigger(
            warehouse_id=WAREHOUSE_ID,
            target_state="RUNNING",
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            end_time=WAREHOUSE_TIMEOUT_SECONDS,
        )

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "success",
                    "warehouse_id": WAREHOUSE_ID,
                    "target_state": "RUNNING",
                    "last_state": "RUNNING",
                    "state": WarehouseState("RUNNING").to_json(),
                }
            )
        ]
        mock_sleep.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.databricks.hooks.databricks.DatabricksHook.a_get_warehouse_state")
    async def test_run_times_out_when_serialized_end_time_already_passed(self, mock_a_get_warehouse_state):
        trigger = DatabricksWarehouseStateTrigger(
            warehouse_id=WAREHOUSE_ID,
            target_state="RUNNING",
            databricks_conn_id=DEFAULT_CONN_ID,
            polling_period_seconds=POLLING_INTERVAL_SECONDS,
            end_time=0,
        )

        events = [event async for event in trigger.run()]

        assert events == [
            TriggerEvent(
                {
                    "status": "timeout",
                    "warehouse_id": WAREHOUSE_ID,
                    "target_state": "RUNNING",
                    "last_state": "unknown",
                }
            )
        ]
        mock_a_get_warehouse_state.assert_not_called()
