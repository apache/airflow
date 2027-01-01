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

import time
from unittest import mock

import pytest
import time_machine
from tenacity import stop_after_attempt, wait_incrementing

from airflow.providers.common.compat.sdk import DAG, TaskDeferred
from airflow.providers.databricks.exceptions import DatabricksWarehouseError
from airflow.providers.databricks.hooks.databricks import DatabricksHook, WarehouseState
from airflow.providers.databricks.operators.warehouse import (
    DatabricksEditWarehouseOperator,
    DatabricksStartWarehouseOperator,
    DatabricksStopWarehouseOperator,
)
from airflow.providers.databricks.triggers.databricks import DatabricksWarehouseStateTrigger

TASK_ID = "warehouse-lifecycle"
WAREHOUSE_ID = "wh-1"


class TestDatabricksEditWarehouseOperator:
    @mock.patch("airflow.providers.databricks.operators.warehouse.DatabricksHook", autospec=True)
    def test_execute(self, mock_hook):
        payload = {"cluster_size": "Small", "auto_stop_mins": 0, "enable_photon": False}
        retry_args = {"stop": stop_after_attempt(5)}
        operator = DatabricksEditWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            json=payload,
            databricks_conn_id="custom_databricks",
            databricks_retry_limit=5,
            databricks_retry_delay=2,
            databricks_retry_args=retry_args,
        )

        assert operator.execute(None) is None

        mock_hook.assert_called_once_with(
            "custom_databricks",
            retry_limit=5,
            retry_delay=2,
            retry_args=retry_args,
            caller="DatabricksEditWarehouseOperator",
        )
        assert mock_hook.return_value.mock_calls == [mock.call.edit_warehouse(WAREHOUSE_ID, payload)]

    @mock.patch("airflow.providers.databricks.operators.warehouse.DatabricksHook", autospec=True)
    def test_execute_renders_templates(self, mock_hook):
        with DAG(dag_id="edit_warehouse", render_template_as_native_obj=True):
            operator = DatabricksEditWarehouseOperator(
                task_id=TASK_ID,
                warehouse_id="{{ params.warehouse_id }}",
                databricks_conn_id="{{ params.conn_id }}",
                json={
                    "auto_stop_mins": "{{ params.auto_stop_mins }}",
                    "enable_photon": "{{ params.enable_photon }}",
                    "tags": {"custom_tags": [{"key": "run_date", "value": "{{ ds }}"}]},
                },
            )
        operator.render_template_fields(
            context={
                "ds": "2026-11-04",
                "params": {
                    "warehouse_id": WAREHOUSE_ID,
                    "conn_id": "rendered_databricks",
                    "auto_stop_mins": 0,
                    "enable_photon": False,
                },
            }
        )

        operator.execute(None)

        assert mock_hook.call_args.args == ("rendered_databricks",)
        mock_hook.return_value.edit_warehouse.assert_called_once_with(
            WAREHOUSE_ID,
            {
                "auto_stop_mins": 0,
                "enable_photon": False,
                "tags": {"custom_tags": [{"key": "run_date", "value": "2026-11-04"}]},
            },
        )

    @mock.patch("airflow.providers.databricks.operators.warehouse.DatabricksHook", autospec=True)
    def test_rejects_empty_rendered_warehouse_id(self, mock_hook):
        operator = DatabricksEditWarehouseOperator(
            task_id=TASK_ID, warehouse_id="{{ params.warehouse_id }}", json={"auto_stop_mins": 10}
        )
        operator.render_template_fields(context={"params": {"warehouse_id": ""}})

        with pytest.raises(ValueError, match="warehouse_id must be provided"):
            operator.execute(None)

        mock_hook.assert_not_called()

    @pytest.mark.parametrize("payload", [None, [], '{"auto_stop_mins": 10}'])
    @mock.patch("airflow.providers.databricks.operators.warehouse.DatabricksHook", autospec=True)
    def test_rejects_non_dictionary_payload(self, mock_hook, payload):
        operator = DatabricksEditWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, json=payload)

        with pytest.raises(TypeError, match="json must be a dictionary"):
            operator.execute(None)

        mock_hook.assert_not_called()

    @mock.patch("airflow.providers.databricks.operators.warehouse.DatabricksHook", autospec=True)
    def test_rejects_empty_payload(self, mock_hook):
        operator = DatabricksEditWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, json={})

        with pytest.raises(ValueError, match="json must contain at least one warehouse setting"):
            operator.execute(None)

        mock_hook.assert_not_called()


class TestDatabricksStartWarehouseOperator:
    @pytest.mark.parametrize(
        "first_polled_state",
        ["STARTING", "STOPPED"],
        ids=["transitioning", "stale-stopped"],
    )
    @mock.patch("airflow.providers.databricks.operators.warehouse.time.sleep", autospec=True)
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_starts_then_waits_until_running(self, mock_hook_property, mock_sleep, first_polled_state):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.side_effect = [
            WarehouseState("STOPPED"),
            WarehouseState(first_polled_state),
            WarehouseState("RUNNING"),
        ]
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            polling_period_seconds=0,
        )

        operator.execute(None)

        hook.start_warehouse.assert_called_once_with(WAREHOUSE_ID)
        assert hook.get_warehouse_state.call_count == 3
        mock_sleep.assert_called_once_with(0)

    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_skips_start_when_already_running(self, mock_hook_property):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState("RUNNING")
        operator = DatabricksStartWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID)

        operator.execute(None)

        hook.start_warehouse.assert_not_called()
        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)

    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_skips_start_when_starting_without_waiting(self, mock_hook_property):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState("STARTING")
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            wait_for_termination=False,
        )

        operator.execute(None)

        hook.start_warehouse.assert_not_called()
        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)

    @mock.patch("airflow.providers.databricks.operators.warehouse.time.sleep", autospec=True)
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_starts_while_stopping_and_waits_until_running(self, mock_hook_property, mock_sleep):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.side_effect = [
            WarehouseState("STOPPING"),
            WarehouseState("STOPPING"),
            WarehouseState("RUNNING"),
        ]
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            polling_period_seconds=0,
        )

        operator.execute(None)

        hook.start_warehouse.assert_called_once_with(WAREHOUSE_ID)
        assert hook.get_warehouse_state.call_count == 3
        mock_sleep.assert_called_once_with(0)


class TestDatabricksStopWarehouseOperator:
    @mock.patch("airflow.providers.databricks.operators.warehouse.time.sleep", autospec=True)
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_stops_then_waits_until_stopped(self, mock_hook_property, mock_sleep):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.side_effect = [
            WarehouseState("RUNNING"),
            WarehouseState("STOPPING"),
            WarehouseState("STOPPED"),
        ]
        operator = DatabricksStopWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            polling_period_seconds=0,
        )

        operator.execute(None)

        hook.stop_warehouse.assert_called_once_with(WAREHOUSE_ID)
        assert hook.get_warehouse_state.call_count == 3
        mock_sleep.assert_called_once_with(0)

    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_skips_stop_when_already_stopped(self, mock_hook_property):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState("STOPPED")
        operator = DatabricksStopWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID)

        operator.execute(None)

        hook.stop_warehouse.assert_not_called()
        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)

    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_skips_stop_when_stopping_without_waiting(self, mock_hook_property):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState("STOPPING")
        operator = DatabricksStopWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            wait_for_termination=False,
        )

        operator.execute(None)

        hook.stop_warehouse.assert_not_called()
        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)


class TestDatabricksWarehouseOperatorBase:
    @pytest.mark.parametrize(
        ("operator_class", "initial_state", "failure_state", "transition_method", "target_state"),
        [
            (DatabricksStartWarehouseOperator, "STOPPED", "DELETING", "start_warehouse", "RUNNING"),
            (DatabricksStopWarehouseOperator, "RUNNING", "DELETED", "stop_warehouse", "STOPPED"),
        ],
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_execute_raises_on_failure_state(
        self,
        mock_stop_hook_property,
        mock_start_hook_property,
        operator_class,
        initial_state,
        failure_state,
        transition_method,
        target_state,
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_start_hook_property.return_value = hook
        mock_stop_hook_property.return_value = hook
        hook.get_warehouse_state.side_effect = [
            WarehouseState(initial_state),
            WarehouseState(failure_state),
        ]
        operator = operator_class(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID)

        with pytest.raises(
            DatabricksWarehouseError,
            match=f"entered {failure_state} while waiting for {target_state}",
        ):
            operator.execute(None)

        getattr(hook, transition_method).assert_called_once_with(WAREHOUSE_ID)

    @pytest.mark.parametrize(
        ("operator_class", "initial_state", "target_state", "transition_method"),
        [
            (DatabricksStartWarehouseOperator, "STARTING", "RUNNING", "start_warehouse"),
            (DatabricksStopWarehouseOperator, "STOPPING", "STOPPED", "stop_warehouse"),
        ],
    )
    @mock.patch("airflow.providers.databricks.operators.warehouse.time.sleep", autospec=True)
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_transition_in_progress_skips_request_and_continues_waiting(
        self,
        mock_stop_hook_property,
        mock_start_hook_property,
        mock_sleep,
        operator_class,
        initial_state,
        target_state,
        transition_method,
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_start_hook_property.return_value = hook
        mock_stop_hook_property.return_value = hook
        hook.get_warehouse_state.side_effect = [
            WarehouseState(initial_state),
            WarehouseState(initial_state),
            WarehouseState(target_state),
        ]
        operator = operator_class(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            polling_period_seconds=0,
        )

        operator.execute(None)

        getattr(hook, transition_method).assert_not_called()
        assert hook.get_warehouse_state.call_count == 3
        mock_sleep.assert_called_once_with(0)

    @pytest.mark.parametrize(
        ("operator_class", "initial_state", "transition_method"),
        [
            (DatabricksStartWarehouseOperator, "STOPPED", "start_warehouse"),
            (DatabricksStopWarehouseOperator, "RUNNING", "stop_warehouse"),
        ],
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_transition_without_waiting(
        self,
        mock_stop_hook_property,
        mock_start_hook_property,
        operator_class,
        initial_state,
        transition_method,
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_start_hook_property.return_value = hook
        mock_stop_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState(initial_state)
        operator = operator_class(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            wait_for_termination=False,
        )

        operator.execute(None)

        getattr(hook, transition_method).assert_called_once_with(WAREHOUSE_ID)
        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)

    @mock.patch("airflow.providers.databricks.operators.warehouse.time.sleep", autospec=True)
    @mock.patch(
        "airflow.providers.databricks.operators.warehouse.time.monotonic",
        autospec=True,
        return_value=0,
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_wait_caps_sleep_and_does_not_poll_after_deadline(
        self, mock_hook_property, mock_monotonic, mock_sleep
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.side_effect = [WarehouseState("STARTING"), WarehouseState("RUNNING")]
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            polling_period_seconds=30,
            timeout=10,
        )

        def advance_to_deadline(seconds):
            mock_monotonic.return_value = seconds

        mock_sleep.side_effect = advance_to_deadline

        with pytest.raises(
            DatabricksWarehouseError,
            match="did not reach RUNNING within 10s; last state: STARTING",
        ):
            operator._wait_for_state("RUNNING")

        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)
        mock_sleep.assert_called_once_with(10)

    @mock.patch("airflow.providers.databricks.operators.warehouse.time.sleep", autospec=True)
    @mock.patch(
        "airflow.providers.databricks.operators.warehouse.time.monotonic",
        autospec=True,
        return_value=0,
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_wait_accepts_target_received_after_deadline(
        self, mock_hook_property, mock_monotonic, mock_sleep
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook

        def get_state_after_deadline(_):
            mock_monotonic.return_value = 11
            return WarehouseState("RUNNING")

        hook.get_warehouse_state.side_effect = get_state_after_deadline
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            timeout=10,
        )

        operator._wait_for_state("RUNNING")

        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)
        mock_sleep.assert_not_called()

    @mock.patch("airflow.providers.databricks.operators.warehouse.time.sleep", autospec=True)
    @mock.patch(
        "airflow.providers.databricks.operators.warehouse.time.monotonic",
        autospec=True,
        return_value=0,
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_wait_rejects_deleted_state_received_after_deadline(
        self, mock_hook_property, mock_monotonic, mock_sleep
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook

        def get_state_after_deadline(_):
            mock_monotonic.return_value = 11
            return WarehouseState("DELETED")

        hook.get_warehouse_state.side_effect = get_state_after_deadline
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            timeout=10,
        )

        with pytest.raises(
            DatabricksWarehouseError,
            match="entered DELETED while waiting for RUNNING",
        ):
            operator._wait_for_state("RUNNING")

        hook.get_warehouse_state.assert_called_once_with(WAREHOUSE_ID)
        mock_sleep.assert_not_called()

    def test_operator_template_fields(self):
        expected = ("databricks_conn_id", "warehouse_id")
        assert DatabricksStartWarehouseOperator.template_fields == expected
        assert DatabricksStopWarehouseOperator.template_fields == expected

    @pytest.mark.parametrize(
        ("operator_class", "warehouse_id"),
        [
            (DatabricksStartWarehouseOperator, ""),
            (DatabricksStartWarehouseOperator, None),
            (DatabricksStopWarehouseOperator, ""),
            (DatabricksStopWarehouseOperator, None),
        ],
    )
    def test_invalid_warehouse_id(self, operator_class, warehouse_id):
        operator = operator_class(task_id=TASK_ID, warehouse_id=warehouse_id)

        with pytest.raises(ValueError, match="warehouse_id must be provided"):
            operator.execute(None)

    @mock.patch("airflow.providers.databricks.operators.warehouse.DatabricksHook", autospec=True)
    def test_operator_builds_hook(self, mock_hook_class):
        retry_args = {"reraise": True}
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            databricks_conn_id="custom_conn",
            databricks_retry_limit=7,
            databricks_retry_delay=4,
            databricks_retry_args=retry_args,
        )

        assert operator._hook is mock_hook_class.return_value
        mock_hook_class.assert_called_once_with(
            "custom_conn",
            retry_limit=7,
            retry_delay=4,
            retry_args=retry_args,
            caller="DatabricksStartWarehouseOperator",
        )


INVALID_RETRY_ARGS_PATTERN = (
    "does not support non-serializable retry_args/databricks_retry_args when deferrable=True"
)
UNSUPPORTED_RETRY_ARGS = [
    pytest.param({"wait": wait_incrementing(start=1, increment=1, max=3)}, id="wait_incrementing"),
    pytest.param({"stop": stop_after_attempt(3)}, id="stop_after_attempt"),
]


class TestDatabricksWarehouseOperatorDeferrable:
    @pytest.mark.parametrize(
        ("operator_class", "initial_state", "transition_method", "target_state"),
        [
            (DatabricksStartWarehouseOperator, "STOPPED", "start_warehouse", "RUNNING"),
            (DatabricksStopWarehouseOperator, "RUNNING", "stop_warehouse", "STOPPED"),
        ],
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @time_machine.travel("2026-08-19 12:00:00", tick=False)
    def test_execute_defers_until_target_state(
        self,
        mock_stop_hook_property,
        mock_start_hook_property,
        operator_class,
        initial_state,
        transition_method,
        target_state,
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_start_hook_property.return_value = hook
        mock_stop_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState(initial_state)
        operator = operator_class(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, deferrable=True)

        with pytest.raises(TaskDeferred) as exc:
            operator.execute(None)

        getattr(hook, transition_method).assert_called_once_with(WAREHOUSE_ID)
        assert isinstance(exc.value.trigger, DatabricksWarehouseStateTrigger)
        assert exc.value.method_name == "execute_complete"
        assert exc.value.trigger.warehouse_id == WAREHOUSE_ID
        assert exc.value.trigger.target_state == target_state
        assert exc.value.trigger.end_time == pytest.approx(time.time() + 3600)
        assert exc.value.trigger.caller == operator_class.__name__

    @pytest.mark.parametrize(
        "first_polled_state",
        ["STARTING", "STOPPED"],
        ids=["transitioning", "stale-stopped"],
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_start_defers_after_stale_or_starting_precheck(self, mock_hook_property, first_polled_state):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState(first_polled_state)
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, deferrable=True
        )

        with pytest.raises(TaskDeferred) as exc:
            operator.execute(None)

        if first_polled_state == "STARTING":
            hook.start_warehouse.assert_not_called()
        else:
            hook.start_warehouse.assert_called_once_with(WAREHOUSE_ID)
        assert exc.value.trigger.target_state == "RUNNING"

    @pytest.mark.parametrize(
        ("operator_class", "target_state"),
        [
            (DatabricksStartWarehouseOperator, WarehouseState("RUNNING")),
            (DatabricksStopWarehouseOperator, WarehouseState("STOPPED")),
        ],
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_already_at_target_does_not_defer(
        self, mock_stop_hook_property, mock_start_hook_property, operator_class, target_state
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_start_hook_property.return_value = hook
        mock_stop_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = target_state
        operator = operator_class(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, deferrable=True)

        operator.execute(None)

        hook.start_warehouse.assert_not_called()
        hook.stop_warehouse.assert_not_called()

    @pytest.mark.parametrize(
        ("operator_class", "initial_state", "transition_method"),
        [
            (DatabricksStartWarehouseOperator, "STOPPED", "start_warehouse"),
            (DatabricksStopWarehouseOperator, "RUNNING", "stop_warehouse"),
        ],
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_wait_for_termination_false_does_not_defer(
        self,
        mock_stop_hook_property,
        mock_start_hook_property,
        operator_class,
        initial_state,
        transition_method,
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_start_hook_property.return_value = hook
        mock_stop_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState(initial_state)
        operator = operator_class(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            deferrable=True,
            wait_for_termination=False,
        )

        operator.execute(None)

        getattr(hook, transition_method).assert_called_once_with(WAREHOUSE_ID)

    @pytest.mark.parametrize(
        ("operator_class", "initial_state", "target_state", "transition_method"),
        [
            (DatabricksStartWarehouseOperator, "STARTING", "RUNNING", "start_warehouse"),
            (DatabricksStopWarehouseOperator, "STOPPING", "STOPPED", "stop_warehouse"),
        ],
    )
    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    @mock.patch.object(
        DatabricksStopWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_in_progress_transition_defers_without_duplicate_request(
        self,
        mock_stop_hook_property,
        mock_start_hook_property,
        operator_class,
        initial_state,
        target_state,
        transition_method,
    ):
        hook = mock.Mock(spec=DatabricksHook)
        mock_start_hook_property.return_value = hook
        mock_stop_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState(initial_state)
        operator = operator_class(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, deferrable=True)

        with pytest.raises(TaskDeferred) as exc:
            operator.execute(None)

        getattr(hook, transition_method).assert_not_called()
        assert exc.value.trigger.target_state == target_state

    @mock.patch.object(
        DatabricksStartWarehouseOperator,
        "_hook",
        new_callable=mock.PropertyMock,
        return_value=mock.sentinel.warehouse_hook,
    )
    def test_start_while_stopping_defers_after_start_request(self, mock_hook_property):
        hook = mock.Mock(spec=DatabricksHook)
        mock_hook_property.return_value = hook
        hook.get_warehouse_state.return_value = WarehouseState("STOPPING")
        operator = DatabricksStartWarehouseOperator(
            task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, deferrable=True
        )

        with pytest.raises(TaskDeferred) as exc:
            operator.execute(None)

        hook.start_warehouse.assert_called_once_with(WAREHOUSE_ID)
        assert exc.value.trigger.target_state == "RUNNING"

    @pytest.mark.parametrize("retry_args", UNSUPPORTED_RETRY_ARGS)
    @pytest.mark.parametrize(
        "operator_class",
        [DatabricksStartWarehouseOperator, DatabricksStopWarehouseOperator],
    )
    def test_deferrable_rejects_non_serializable_retry_args(self, operator_class, retry_args):
        with pytest.raises(ValueError, match=INVALID_RETRY_ARGS_PATTERN):
            operator_class(
                task_id=TASK_ID,
                warehouse_id=WAREHOUSE_ID,
                deferrable=True,
                databricks_retry_args=retry_args,
            )

    def test_execute_complete_success(self):
        operator = DatabricksStartWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID)
        event = {
            "status": "success",
            "warehouse_id": WAREHOUSE_ID,
            "target_state": "RUNNING",
            "last_state": "RUNNING",
            "state": WarehouseState("RUNNING").to_json(),
        }

        assert operator.execute_complete(None, event) is None

    def test_execute_complete_deleted_raises(self):
        operator = DatabricksStartWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID)
        event = {
            "status": "deleted",
            "warehouse_id": WAREHOUSE_ID,
            "target_state": "RUNNING",
            "last_state": "DELETING",
            "state": WarehouseState("DELETING").to_json(),
        }

        with pytest.raises(
            DatabricksWarehouseError,
            match="entered DELETING while waiting for RUNNING",
        ):
            operator.execute_complete(None, event)

    def test_execute_complete_timeout_raises(self):
        operator = DatabricksStopWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, timeout=12)
        event = {
            "status": "timeout",
            "warehouse_id": WAREHOUSE_ID,
            "target_state": "STOPPED",
            "last_state": "STOPPING",
        }

        with pytest.raises(
            DatabricksWarehouseError,
            match="did not reach STOPPED within 12s; last state: STOPPING",
        ):
            operator.execute_complete(None, event)

    def test_execute_complete_missing_event_raises(self):
        operator = DatabricksStartWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID)

        with pytest.raises(DatabricksWarehouseError, match="completed without an event"):
            operator.execute_complete(None, None)

    def test_execute_complete_unexpected_status_raises(self):
        operator = DatabricksStartWarehouseOperator(task_id=TASK_ID, warehouse_id=WAREHOUSE_ID)

        with pytest.raises(DatabricksWarehouseError, match="unexpected status 'boom'"):
            operator.execute_complete(
                None,
                {
                    "status": "boom",
                    "warehouse_id": WAREHOUSE_ID,
                    "target_state": "RUNNING",
                    "last_state": "STARTING",
                },
            )
