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

from datetime import UTC, datetime, timedelta
from unittest import mock

import pytest
import time_machine
from google.api_core.exceptions import NotFound
from google.cloud.bigquery import TableReference

from airflow.providers.common.compat.sdk import AirflowException, AirflowSensorTimeout, TaskDeferred
from airflow.providers.google.cloud.sensors.bigquery import (
    BigQueryRoutineExistenceSensor,
    BigQueryStreamingBufferEmptySensor,
    BigQueryTableExistenceSensor,
    BigQueryTablePartitionExistenceSensor,
    BigQueryTablePartitionReadySensor,
)
from airflow.providers.google.cloud.triggers.bigquery import (
    BigQueryStreamingBufferEmptyTrigger,
    BigQueryTableExistenceTrigger,
    BigQueryTablePartitionExistenceTrigger,
    BigQueryTablePartitionReadyTrigger,
)

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

TEST_PROJECT_ID = "test_project"
TEST_DATASET_ID = "test_dataset"
TEST_TABLE_ID = "test_table"
TEST_GCP_CONN_ID = "test_gcp_conn_id"
TEST_PARTITION_ID = "20200101"
TEST_IMPERSONATION_CHAIN = ["ACCOUNT_1", "ACCOUNT_2", "ACCOUNT_3"]


class TestBigqueryTableExistenceSensor:
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_passing_arguments_to_hook(self, mock_hook):
        task = BigQueryTableExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.table_exists.return_value = True
        results = task.poke(mock.MagicMock())

        assert results is True

        mock_hook.assert_called_once_with(
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.table_exists.assert_called_once_with(
            project_id=TEST_PROJECT_ID, dataset_id=TEST_DATASET_ID, table_id=TEST_TABLE_ID
        )

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryTableExistenceSensor.defer")
    def test_table_existence_sensor_finish_before_deferred(self, mock_defer, mock_hook):
        task = BigQueryTableExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
            deferrable=True,
        )
        mock_hook.return_value.table_exists.return_value = True
        task.execute(mock.MagicMock())
        assert not mock_defer.called

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_execute_deferred(self, mock_hook):
        """
        Asserts that a task is deferred and a BigQueryTableExistenceTrigger will be fired
        when the BigQueryTableExistenceSensor is executed.
        """
        task = BigQueryTableExistenceSensor(
            task_id="check_table_exists",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            deferrable=True,
        )
        mock_hook.return_value.table_exists.return_value = False
        with pytest.raises(TaskDeferred) as exc:
            task.execute(mock.MagicMock())
        assert isinstance(exc.value.trigger, BigQueryTableExistenceTrigger), (
            "Trigger is not a BigQueryTableExistenceTrigger"
        )

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_deferred_trigger_receives_impersonation_chain(self, mock_hook):
        task = BigQueryTableExistenceSensor(
            task_id="check_table_exists",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
            deferrable=True,
        )
        mock_hook.return_value.table_exists.return_value = False

        with pytest.raises(TaskDeferred) as exc:
            task.execute(mock.MagicMock())

        assert exc.value.trigger.impersonation_chain == TEST_IMPERSONATION_CHAIN

    def test_execute_deferred_failure(self):
        """Tests that an expected exception is raised in case of error event"""
        task = BigQueryTableExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            deferrable=True,
        )
        with pytest.raises(AirflowException):
            task.execute_complete(context={}, event={"status": "error", "message": "test failure message"})

    def test_execute_complete(self):
        """Asserts that logging occurs as expected"""
        task = BigQueryTableExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            deferrable=True,
        )
        table_uri = f"{TEST_PROJECT_ID}:{TEST_DATASET_ID}.{TEST_TABLE_ID}"
        with mock.patch.object(task.log, "info") as mock_log_info:
            task.execute_complete(context={}, event={"status": "success", "message": "Job completed"})
        mock_log_info.assert_called_with("Sensor checks existence of table: %s", table_uri)

    def test_execute_defered_complete_event_none(self):
        """Asserts that logging occurs as expected"""
        task = BigQueryTableExistenceSensor(
            task_id="task-id", project_id=TEST_PROJECT_ID, dataset_id=TEST_DATASET_ID, table_id=TEST_TABLE_ID
        )
        with pytest.raises(AirflowException):
            task.execute_complete(context={}, event=None)


class TestBigqueryTablePartitionExistenceSensor:
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_passing_arguments_to_hook(self, mock_hook):
        task = BigQueryTablePartitionExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.table_partition_exists.return_value = True
        results = task.poke(mock.MagicMock())

        assert results is True

        mock_hook.assert_called_once_with(
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.table_partition_exists.assert_called_once_with(
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
        )

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryTablePartitionExistenceSensor.defer")
    def test_table_partition_existence_sensor_finish_before_deferred(self, mock_defer, mock_hook):
        """
        Asserts that a task is deferred and a BigQueryTablePartitionExistenceTrigger will be fired
        when the BigQueryTablePartitionExistenceSensor is executed and deferrable is set to True.
        """
        task = BigQueryTablePartitionExistenceSensor(
            task_id="test_task_id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            deferrable=True,
        )
        mock_hook.return_value.table_partition_exists.return_value = True
        task.execute(mock.MagicMock())
        assert not mock_defer.called

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_execute_with_deferrable_mode(self, mock_hook):
        """
        Asserts that a task is deferred and a BigQueryTablePartitionExistenceTrigger will be fired
        when the BigQueryTablePartitionExistenceSensor is executed and deferrable is set to True.
        """
        task = BigQueryTablePartitionExistenceSensor(
            task_id="test_task_id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            deferrable=True,
        )
        mock_hook.return_value.table_partition_exists.return_value = False
        with pytest.raises(TaskDeferred) as exc:
            task.execute(context={})
        assert isinstance(exc.value.trigger, BigQueryTablePartitionExistenceTrigger), (
            "Trigger is not a BigQueryTablePartitionExistenceTrigger"
        )

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_deferred_trigger_receives_impersonation_chain(self, mock_hook):
        task = BigQueryTablePartitionExistenceSensor(
            task_id="test_task_id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
            deferrable=True,
        )
        mock_hook.return_value.table_partition_exists.return_value = False

        with pytest.raises(TaskDeferred) as exc:
            task.execute(context={})

        assert exc.value.trigger.impersonation_chain == TEST_IMPERSONATION_CHAIN

    def test_execute_with_deferrable_mode_execute_failure(self):
        """Tests that an AirflowException is raised in case of error event"""
        task = BigQueryTablePartitionExistenceSensor(
            task_id="test_task_id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            deferrable=True,
        )
        with pytest.raises(AirflowException):
            task.execute_complete(context={}, event={"status": "error", "message": "test failure message"})

    def test_execute_complete_event_none(self):
        """Asserts that logging occurs as expected"""
        task = BigQueryTablePartitionExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            deferrable=True,
        )
        with pytest.raises(AirflowException, match="No event received in trigger callback"):
            task.execute_complete(context={}, event=None)

    def test_execute_complete(self):
        """Asserts that logging occurs as expected"""
        task = BigQueryTablePartitionExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            deferrable=True,
        )
        table_uri = f"{TEST_PROJECT_ID}:{TEST_DATASET_ID}.{TEST_TABLE_ID}"
        with mock.patch.object(task.log, "info") as mock_log_info:
            task.execute_complete(context={}, event={"status": "success", "message": "test"})
        mock_log_info.assert_called_with(
            'Sensor checks existence of partition: "%s" in table: %s', TEST_PARTITION_ID, table_uri
        )


class TestBigQueryRoutineExistenceSensor:
    ROUTINE_ID = "test_routine_id"

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_returns_true_when_routine_exists(self, mock_hook):
        task = BigQueryRoutineExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            routine_id=self.ROUTINE_ID,
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )
        assert task.poke(mock.MagicMock()) is True

        mock_hook.assert_called_once_with(
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.get_routine.assert_called_once_with(
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            routine_id=self.ROUTINE_ID,
        )

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_returns_false_when_routine_missing(self, mock_hook):
        mock_hook.return_value.get_routine.side_effect = NotFound("not found")
        task = BigQueryRoutineExistenceSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            dataset_id=TEST_DATASET_ID,
            routine_id=self.ROUTINE_ID,
        )
        assert task.poke(mock.MagicMock()) is False


@pytest.fixture
def context():
    """
    Creates an empty context.
    """
    context = {}
    return context


def _make_streaming_sensor(**overrides):
    kwargs = {
        "task_id": "task-id",
        "project_id": TEST_PROJECT_ID,
        "dataset_id": TEST_DATASET_ID,
        "table_id": TEST_TABLE_ID,
    }
    kwargs.update(overrides)
    return BigQueryStreamingBufferEmptySensor(**kwargs)


class TestBigQueryStreamingBufferEmptySensor:
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_returns_true_when_buffer_absent(self, mock_hook):
        sensor = _make_streaming_sensor(
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
            empty_confirmations=1,
        )
        mock_table = mock.MagicMock(streaming_buffer=None)
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock_table

        assert sensor.poke(mock.MagicMock()) is True

        mock_hook.assert_called_once_with(
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
        )
        mock_hook.return_value.get_client.assert_called_once_with(project_id=TEST_PROJECT_ID)
        get_table_call = mock_hook.return_value.get_client.return_value.get_table
        get_table_call.assert_called_once()
        # ``Client.get_table`` is given a ``TableReference``, never the legacy
        # ``project:dataset.table`` string, which the BigQuery client rejects.
        table_ref = get_table_call.call_args.args[0]
        assert isinstance(table_ref, TableReference)
        assert table_ref.project == TEST_PROJECT_ID
        assert table_ref.dataset_id == TEST_DATASET_ID
        assert table_ref.table_id == TEST_TABLE_ID

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_returns_false_when_buffer_present(self, mock_hook):
        sensor = _make_streaming_sensor()
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock.MagicMock(
            streaming_buffer={"estimatedRows": 10}
        )

        assert sensor.poke(mock.MagicMock()) is False

    @pytest.mark.parametrize(
        ("empty_confirmations", "expected_results"),
        [
            pytest.param(2, [False, True], id="default"),
            pytest.param(3, [False, False, True], id="three_confirmations"),
        ],
    )
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_requires_consecutive_empty_confirmations(
        self,
        mock_hook,
        empty_confirmations,
        expected_results,
    ):
        sensor = _make_streaming_sensor(empty_confirmations=empty_confirmations)
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock.MagicMock(
            streaming_buffer=None
        )

        # A single absent reading is ambiguous (metadata lag), so the sensor only
        # reports empty after the configured number of consecutive empty readings.
        for expected in expected_results:
            assert sensor.poke(mock.MagicMock()) is expected

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_resets_confirmations_when_buffer_reappears(self, mock_hook):
        sensor = _make_streaming_sensor(empty_confirmations=2)
        get_table = mock_hook.return_value.get_client.return_value.get_table
        get_table.side_effect = [
            mock.MagicMock(streaming_buffer=None),
            mock.MagicMock(streaming_buffer={"estimatedRows": 5}),
            mock.MagicMock(streaming_buffer=None),
            mock.MagicMock(streaming_buffer=None),
        ]

        assert sensor.poke(mock.MagicMock()) is False  # 1st empty
        assert sensor.poke(mock.MagicMock()) is False  # buffer reappears, counter resets
        assert sensor.poke(mock.MagicMock()) is False  # empty again, count restarts at 1
        assert sensor.poke(mock.MagicMock()) is True  # 2nd consecutive empty

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="get_first_reschedule_date is Airflow 3 only")
    @pytest.mark.parametrize(
        ("elapsed", "expected_timeout"),
        [
            pytest.param(None, 100, id="first_try"),
            pytest.param(30, 70, id="after_reschedules"),
        ],
    )
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_execute_defers_to_trigger_with_remaining_timeout_in_reschedule_mode(
        self, mock_hook, elapsed, expected_timeout
    ):
        now = datetime(2026, 1, 1, tzinfo=UTC)
        sensor = _make_streaming_sensor(
            mode="reschedule", poke_interval=10, timeout=100, empty_confirmations=3
        )
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock.MagicMock(
            streaming_buffer=None
        )
        ti = mock.MagicMock(spec=["get_first_reschedule_date"])
        ti.get_first_reschedule_date.return_value = (
            None if elapsed is None else now - timedelta(seconds=elapsed)
        )

        with time_machine.travel(now, tick=False), pytest.raises(TaskDeferred) as exc:
            sensor.execute({"ti": ti})

        trigger = exc.value.trigger
        assert isinstance(trigger, BigQueryStreamingBufferEmptyTrigger)
        assert trigger.empty_confirmations == 3
        assert trigger.poll_interval == 10
        assert exc.value.timeout == timedelta(seconds=expected_timeout)
        assert exc.value.method_name == "execute_complete"

    @pytest.mark.skipif(AIRFLOW_V_3_0_PLUS, reason="_orig_start_date only exists in Airflow 2")
    @mock.patch("airflow.sensors.base._orig_start_date", autospec=True)
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_defers_with_remaining_timeout_in_reschedule_mode_on_airflow_2(
        self, mock_hook, mock_orig_start_date
    ):
        now = datetime(2026, 1, 1, tzinfo=UTC)
        mock_orig_start_date.return_value = now - timedelta(seconds=30)
        sensor = _make_streaming_sensor(mode="reschedule", poke_interval=10, timeout=100, retries=2)
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock.MagicMock(
            streaming_buffer=None
        )
        ti = mock.MagicMock(
            spec=["dag_id", "task_id", "run_id", "map_index", "max_tries"],
            dag_id="dag",
            task_id="task-id",
            run_id="run",
            map_index=-1,
            max_tries=3,
        )

        with time_machine.travel(now, tick=False), pytest.raises(TaskDeferred) as exc:
            sensor.poke({"ti": ti})

        mock_orig_start_date.assert_called_once_with(
            dag_id="dag", task_id="task-id", run_id="run", map_index=-1, try_number=2
        )
        assert exc.value.timeout == timedelta(seconds=70)

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="get_first_reschedule_date is Airflow 3 only")
    @mock.patch(
        "airflow.providers.google.cloud.sensors.bigquery.BigQueryStreamingBufferEmptySensor.defer",
        autospec=True,
    )
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_execute_times_out_instead_of_deferring_when_reschedule_timeout_elapsed(
        self, mock_hook, mock_defer
    ):
        sensor = _make_streaming_sensor(mode="reschedule", poke_interval=10, timeout=100)
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock.MagicMock(
            streaming_buffer=None
        )
        now = datetime(2026, 1, 1, tzinfo=UTC)
        ti = mock.MagicMock(spec=["get_first_reschedule_date"])
        ti.get_first_reschedule_date.return_value = now - timedelta(seconds=500)

        with time_machine.travel(now, tick=False), pytest.raises(AirflowSensorTimeout):
            sensor.execute({"ti": ti})

        mock_defer.assert_not_called()

    def test_init_rejects_non_positive_empty_confirmations(self):
        with pytest.raises(ValueError, match="empty_confirmations must be at least 1"):
            _make_streaming_sensor(empty_confirmations=0)

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_raises_value_error_when_table_not_found(self, mock_hook):
        mock_hook.return_value.get_client.return_value.get_table.side_effect = NotFound("missing")

        with pytest.raises(ValueError, match="not found"):
            _make_streaming_sensor().poke(mock.MagicMock())

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_poke_propagates_unexpected_errors(self, mock_hook):
        mock_hook.return_value.get_client.return_value.get_table.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            _make_streaming_sensor().poke(mock.MagicMock())

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryStreamingBufferEmptySensor.defer")
    def test_execute_does_not_defer_when_buffer_already_empty(self, mock_defer, mock_hook):
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock.MagicMock(
            streaming_buffer=None
        )

        _make_streaming_sensor(deferrable=True, empty_confirmations=1).execute(mock.MagicMock())

        mock_defer.assert_not_called()

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook")
    def test_execute_defers_with_trigger_when_buffer_not_empty(self, mock_hook):
        sensor = _make_streaming_sensor(
            gcp_conn_id=TEST_GCP_CONN_ID,
            impersonation_chain=TEST_IMPERSONATION_CHAIN,
            deferrable=True,
            empty_confirmations=3,
        )
        mock_hook.return_value.get_client.return_value.get_table.return_value = mock.MagicMock(
            streaming_buffer={"estimatedRows": 1}
        )

        with pytest.raises(TaskDeferred) as exc:
            sensor.execute(mock.MagicMock())

        trigger = exc.value.trigger
        assert isinstance(trigger, BigQueryStreamingBufferEmptyTrigger)
        # impersonation_chain must be passed directly to the trigger, not buried in hook_params,
        # otherwise async hook construction silently drops it.
        assert trigger.impersonation_chain == TEST_IMPERSONATION_CHAIN
        assert trigger.gcp_conn_id == TEST_GCP_CONN_ID
        assert trigger.project_id == TEST_PROJECT_ID
        assert trigger.dataset_id == TEST_DATASET_ID
        assert trigger.table_id == TEST_TABLE_ID
        assert trigger.empty_confirmations == 3

    def test_execute_complete_returns_message_on_success(self):
        sensor = _make_streaming_sensor(deferrable=True)
        assert sensor.execute_complete(context={}, event={"status": "success", "message": "ok"}) == "ok"

    def test_execute_complete_raises_runtime_error_on_error_event(self):
        with pytest.raises(RuntimeError, match="boom"):
            _make_streaming_sensor(deferrable=True).execute_complete(
                context={}, event={"status": "error", "message": "boom"}
            )

    def test_execute_complete_raises_value_error_when_event_is_none(self):
        with pytest.raises(ValueError, match="No event received in trigger callback"):
            _make_streaming_sensor(deferrable=True).execute_complete(context={}, event=None)


def _make_ready_sensor(**overrides):
    kwargs = {
        "task_id": "task-id",
        "project_id": TEST_PROJECT_ID,
        "dataset_id": TEST_DATASET_ID,
        "table_id": TEST_TABLE_ID,
        "partition_id": TEST_PARTITION_ID,
        "gcp_conn_id": TEST_GCP_CONN_ID,
        "impersonation_chain": TEST_IMPERSONATION_CHAIN,
    }
    kwargs.update(overrides)
    return BigQueryTablePartitionReadySensor(**kwargs)


class TestBigQueryTablePartitionReadySensor:
    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook", autospec=True)
    def test_poke(self, mock_hook):
        mock_hook.return_value.is_partition_ready.return_value = True
        sensor = _make_ready_sensor(settle_period=timedelta(minutes=5))

        assert sensor.poke({}) is True

        mock_hook.assert_called_once_with(
            gcp_conn_id=TEST_GCP_CONN_ID, impersonation_chain=TEST_IMPERSONATION_CHAIN
        )
        mock_hook.return_value.is_partition_ready.assert_called_once_with(
            dataset_id=TEST_DATASET_ID,
            table_id=TEST_TABLE_ID,
            partition_id=TEST_PARTITION_ID,
            project_id=TEST_PROJECT_ID,
            settle_period_seconds=300.0,
        )

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook", autospec=True)
    def test_execute_defers_when_not_ready(self, mock_hook):
        mock_hook.return_value.is_partition_ready.return_value = False
        sensor = _make_ready_sensor(deferrable=True, poke_interval=120)

        with pytest.raises(TaskDeferred) as exc:
            sensor.execute({})

        trigger = exc.value.trigger
        assert isinstance(trigger, BigQueryTablePartitionReadyTrigger)
        assert trigger.partition_id == TEST_PARTITION_ID
        assert trigger.settle_period_seconds == 600.0
        assert trigger.poll_interval == 120

    @mock.patch("airflow.providers.google.cloud.sensors.bigquery.BigQueryHook", autospec=True)
    @mock.patch(
        "airflow.providers.google.cloud.sensors.bigquery.BigQueryTablePartitionReadySensor.defer",
        autospec=True,
    )
    def test_execute_does_not_defer_when_ready(self, mock_defer, mock_hook):
        mock_hook.return_value.is_partition_ready.return_value = True

        _make_ready_sensor(deferrable=True).execute({})

        mock_defer.assert_not_called()

    def test_execute_complete_success(self):
        assert _make_ready_sensor().execute_complete({}, {"status": "success", "message": "ok"}) == "ok"
