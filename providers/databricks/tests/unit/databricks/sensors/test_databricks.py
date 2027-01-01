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

from airflow.models.dag import DAG
from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowSensorTimeout,
    AirflowSkipException,
    BaseSensorOperator,
    TaskDeferred,
    timezone,
)
from airflow.providers.databricks.hooks.databricks import SQLStatementState
from airflow.providers.databricks.sensors.databricks import DatabricksSQLStatementsSensor
from airflow.providers.databricks.triggers.databricks import DatabricksSQLStatementExecutionTrigger

DEFAULT_CONN_ID = "databricks_default"
STATEMENT = "select * from test.test;"
STATEMENT_ID = "statement_id"
TASK_ID = "task_id"
WAREHOUSE_ID = "warehouse_id"
INVALID_RETRY_ARGS_PATTERN = (
    "does not support non-serializable retry_args/databricks_retry_args when deferrable=True"
)
UNSUPPORTED_RETRY_ARGS = [
    pytest.param({"wait": wait_incrementing(start=1, increment=1, max=3)}, id="wait_incrementing"),
    pytest.param({"stop": stop_after_attempt(3)}, id="stop_after_attempt"),
]


class TestDatabricksSQLStatementsSensor:
    """
    Validate and test the functionality of the DatabricksSQLStatementsSensor. This Sensor borrows heavily
    from the DatabricksSQLStatementOperator, meaning that much of the testing logic is also reused.
    """

    @staticmethod
    def _configure_running_deferrable_hook(db_mock):
        db_mock.post_sql_statement.return_value = STATEMENT_ID
        db_mock.get_sql_statement_state.return_value = SQLStatementState("RUNNING")

    def test_init_statement(self):
        """Test initialization for traditional use-case (statement)."""
        op = DatabricksSQLStatementsSensor(task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID)

        assert op.statement == STATEMENT
        assert op.warehouse_id == WAREHOUSE_ID

    def test_init_statement_id(self):
        """Test initialization when a statement_id is passed, rather than a statement."""
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement_id=STATEMENT_ID, warehouse_id=WAREHOUSE_ID
        )

        assert op.statement_id == STATEMENT_ID
        assert op.warehouse_id == WAREHOUSE_ID

    @pytest.mark.parametrize(
        ("statement", "statement_id"),
        [
            (STATEMENT, STATEMENT_ID),
            (STATEMENT, ""),
            ("", ""),
        ],
    )
    def test_both_statements_included_validated_at_init(self, statement, statement_id):
        with pytest.raises(ValueError, match="Provide exactly one of"):
            DatabricksSQLStatementsSensor(
                statement=statement,
                statement_id=statement_id,
                task_id=TASK_ID,
                warehouse_id=WAREHOUSE_ID,
            )

    @pytest.mark.parametrize(
        ("statement", "statement_id"),
        [
            ("{{ None }}", STATEMENT_ID),
            (STATEMENT, "{{ None }}"),
            ("{{ None }}", "{{ None }}"),
        ],
    )
    def test_both_provided_with_template_renders_to_none_validated_at_init(self, statement, statement_id):
        """
        Both statement and statement_id are provided; at least one is a template that
        would render to None under render_template_as_native_obj=True. The constructor
        must raise before any rendering occurs, so the check is pinned to __init__.
        If the exclusivity check were moved to execute(), this test would fail because
        the constructor would succeed and if rendered before execute() the template
        would render to None making it appear only one value was provided so the moved
        check would not catch the exclusivity violation
        """
        dag = DAG(
            dag_id="test_native_obj_dag",
            start_date=timezone.datetime(2025, 1, 1),
            schedule=None,
            render_template_as_native_obj=True,
        )
        with pytest.raises(ValueError, match="Provide exactly one of"):
            DatabricksSQLStatementsSensor(
                task_id=TASK_ID,
                warehouse_id=WAREHOUSE_ID,
                statement=statement,
                statement_id=statement_id,
                dag=dag,
            )

    @pytest.mark.parametrize(
        ("statement", "statement_id"),
        [
            (None, None),
            ("", None),
        ],
    )
    def test_both_statements_missing_validated_at_execute(self, statement, statement_id):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, warehouse_id=WAREHOUSE_ID, statement=statement, statement_id=statement_id
        )
        with pytest.raises(ValueError, match="One of either statement or statement_id"):
            op.execute(None)

    @pytest.mark.parametrize(
        ("statement", "statement_id"),
        [
            (None, "{{ None }}"),
            ("{{ None }}", None),
        ],
    )
    def test_both_missing_after_template_rendered_validated_at_execute(self, statement, statement_id):
        dag = DAG(
            dag_id="test_native_obj_dag",
            start_date=timezone.datetime(2025, 1, 1),
            schedule=None,
            render_template_as_native_obj=True,
        )
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            warehouse_id=WAREHOUSE_ID,
            statement=statement,
            statement_id=statement_id,
            dag=dag,
        )
        context = {"dag": dag}
        op.render_template_fields(context)
        with pytest.raises(ValueError, match="One of either statement or statement_id"):
            op.execute(context)

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_exec_success(self, db_mock_class):
        """Test the execute function for non-deferrable execution."""
        expected_json = {
            "statement": STATEMENT,
            "warehouse_id": WAREHOUSE_ID,
            "catalog": None,
            "schema": None,
            "parameters": None,
            "wait_timeout": "0s",
        }

        op = DatabricksSQLStatementsSensor(task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID)
        db_mock = db_mock_class.return_value
        db_mock.post_sql_statement.return_value = STATEMENT_ID
        db_mock.get_sql_statement_state.return_value = SQLStatementState("SUCCEEDED")

        op.execute(None)  # No context is being passed in

        db_mock_class.assert_called_once_with(
            DEFAULT_CONN_ID,
            retry_limit=op.databricks_retry_limit,
            retry_delay=op.databricks_retry_delay,
            retry_args=None,
            caller="DatabricksSQLStatementsSensor",
        )

        # Since a statement is being passed in rather than a statement_id, we're asserting that the
        # post_sql_statement method is called once
        db_mock.post_sql_statement.assert_called_once_with(expected_json)
        assert op.statement_id == STATEMENT_ID

    @pytest.mark.parametrize("final_state", ["FAILED", "CANCELED"])
    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook", autospec=True)
    def test_exec_waits_for_statement_and_fails_with_it(self, db_mock_class, final_state):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID, poke_interval=0
        )
        db_mock = db_mock_class.return_value
        db_mock.post_sql_statement.return_value = STATEMENT_ID
        db_mock.get_sql_statement_state.side_effect = [
            SQLStatementState("PENDING"),
            SQLStatementState("RUNNING"),
            SQLStatementState(final_state, error_message="Table not found"),
        ]

        with pytest.raises(AirflowException, match=f"{STATEMENT_ID} failed with error: Table not found"):
            op.execute(None)

        assert db_mock.get_sql_statement_state.call_args_list == [mock.call(STATEMENT_ID)] * 3

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook", autospec=True)
    def test_exec_waits_for_running_statement_to_succeed(self, db_mock_class):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID, poke_interval=0
        )
        db_mock = db_mock_class.return_value
        db_mock.post_sql_statement.return_value = STATEMENT_ID
        db_mock.get_sql_statement_state.side_effect = [
            SQLStatementState("RUNNING"),
            SQLStatementState("SUCCEEDED"),
        ]

        op.execute(None)

        assert db_mock.get_sql_statement_state.call_count == 2

    @pytest.mark.parametrize(
        ("soft_fail", "expected"), [(False, AirflowSensorTimeout), (True, AirflowSkipException)]
    )
    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook", autospec=True)
    def test_exec_timeout_cancels_running_statement(self, db_mock_class, soft_fail, expected):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            poke_interval=0,
            timeout=0,
            soft_fail=soft_fail,
        )
        db_mock = db_mock_class.return_value
        db_mock.post_sql_statement.return_value = STATEMENT_ID
        db_mock.get_sql_statement_state.return_value = SQLStatementState("RUNNING")

        with pytest.raises(expected):
            op.execute(None)

        db_mock.cancel_sql_statement.assert_called_once_with(STATEMENT_ID)

    @mock.patch.object(BaseSensorOperator, "execute", autospec=True, side_effect=AirflowSkipException)
    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook", autospec=True)
    def test_exec_skip_does_not_cancel_finished_statement(self, db_mock_class, base_execute):
        op = DatabricksSQLStatementsSensor(task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID)
        db_mock = db_mock_class.return_value
        db_mock.post_sql_statement.return_value = STATEMENT_ID
        db_mock.get_sql_statement_state.return_value = SQLStatementState("FAILED")

        with pytest.raises(AirflowSkipException):
            op.execute(None)

        db_mock.cancel_sql_statement.assert_not_called()

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook", autospec=True)
    def test_reschedule_mode_with_statement_is_rejected(self, db_mock_class):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID, mode="reschedule"
        )

        with pytest.raises(ValueError, match="would submit the statement again on every reschedule"):
            op.execute(None)

        db_mock_class.return_value.post_sql_statement.assert_not_called()

    @pytest.mark.parametrize(
        ("deferrable", "wait_for_termination", "expected"),
        [(True, True, TaskDeferred), (False, False, None)],
        ids=["deferrable", "no-wait"],
    )
    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook", autospec=True)
    def test_reschedule_mode_with_statement_is_allowed_when_not_polling(
        self, db_mock_class, deferrable, wait_for_termination, expected
    ):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            mode="reschedule",
            deferrable=deferrable,
            wait_for_termination=wait_for_termination,
        )
        self._configure_running_deferrable_hook(db_mock_class.return_value)

        if expected is None:
            op.execute(None)
        else:
            with pytest.raises(expected):
                op.execute(None)

        db_mock_class.return_value.post_sql_statement.assert_called_once()

    @mock.patch.object(BaseSensorOperator, "execute", autospec=True)
    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook", autospec=True)
    def test_reschedule_mode_with_statement_id_polls(self, db_mock_class, base_execute):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement_id=STATEMENT_ID, warehouse_id=WAREHOUSE_ID, mode="reschedule"
        )

        op.execute(None)

        base_execute.assert_called_once_with(op, None)
        db_mock_class.return_value.post_sql_statement.assert_not_called()

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_on_kill(self, db_mock_class):
        """
        Test the on_kill method. This is actually part of the DatabricksSQLStatementMixin, so the
        test logic will match that with the same name for DatabricksSQLStatementOperator.
        """
        # Behavior here will remain the same whether a statement or statement_id is passed
        op = DatabricksSQLStatementsSensor(task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID)
        db_mock = db_mock_class.return_value
        op.statement_id = STATEMENT_ID

        # When on_kill is executed, it should call the cancel_sql_statement method
        op.on_kill()
        db_mock.cancel_sql_statement.assert_called_once_with(STATEMENT_ID)

    def test_wait_for_termination_is_default(self):
        """Validate that the default value for wait_for_termination is True."""
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement="select * from test.test;", warehouse_id=WAREHOUSE_ID
        )

        assert op.wait_for_termination

    @pytest.mark.parametrize(
        argnames=("statement_state", "expected_poke_result"),
        argvalues=[
            ("RUNNING", False),
            ("SUCCEEDED", True),
        ],
    )
    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_poke(self, db_mock_class, statement_state, expected_poke_result):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
        )
        db_mock = db_mock_class.return_value
        db_mock.get_sql_statement_state.return_value = SQLStatementState(statement_state)

        poke_result = op.poke(None)

        assert poke_result == expected_poke_result

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_poke_failure(self, db_mock_class):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
        )
        db_mock = db_mock_class.return_value
        db_mock.get_sql_statement_state.return_value = SQLStatementState("FAILED")

        with pytest.raises(AirflowException):
            op.poke(None)

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_execute_task_deferred(self, db_mock_class):
        """
        Test that the statement is successfully deferred. This behavior will remain the same whether a
        statement or a statement_id is passed.
        """
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            deferrable=True,
        )
        db_mock = db_mock_class.return_value
        db_mock.get_sql_statement_state.return_value = SQLStatementState("RUNNING")

        with pytest.raises(TaskDeferred) as exc:
            op.execute(None)

        assert isinstance(exc.value.trigger, DatabricksSQLStatementExecutionTrigger)
        assert exc.value.method_name == "execute_complete"

    @pytest.mark.parametrize("retry_args", UNSUPPORTED_RETRY_ARGS)
    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_execute_task_deferred_rejects_non_serializable_retry_args(self, db_mock_class, retry_args):
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            deferrable=True,
            databricks_retry_args=retry_args,
        )
        db_mock = db_mock_class.return_value
        self._configure_running_deferrable_hook(db_mock)

        with pytest.raises(ValueError, match=INVALID_RETRY_ARGS_PATTERN):
            op.execute(None)

    def test_execute_complete_success(self):
        """
        Test the execute_complete function in case the Trigger has returned a successful completion event.
        This method is part of the DatabricksSQLStatementsMixin. Note that this is only being tested when
        in deferrable mode.
        """
        event = {
            "statement_id": STATEMENT_ID,
            "state": SQLStatementState("SUCCEEDED").to_json(),
            "error": {},
        }

        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            deferrable=True,
        )
        assert op.execute_complete(context=None, event=event) is None

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_execute_complete_failure(self, db_mock_class):
        """Test execute_complete function in case the Trigger has returned a failure completion event."""
        event = {
            "statement_id": STATEMENT_ID,
            "state": SQLStatementState("FAILED").to_json(),
            "error": SQLStatementState(
                state="FAILED", error_code="500", error_message="Something Went Wrong"
            ).to_json(),
        }
        op = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            deferrable=True,
        )

        with pytest.raises(AirflowException, match="^SQL Statement execution failed with terminal state: .*"):
            op.execute_complete(context=None, event=event)

    def test_query_tags_defaults(self):
        sensor = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID
        )
        assert sensor.query_tags == {}
        assert sensor.include_airflow_query_tags is True

    def test_query_tags_in_template_fields(self):
        assert "query_tags" in DatabricksSQLStatementsSensor.template_fields

    def test_query_tags_stored(self):
        sensor = DatabricksSQLStatementsSensor(
            task_id=TASK_ID, statement=STATEMENT, warehouse_id=WAREHOUSE_ID, query_tags={"env": "prod"}
        )
        assert sensor.query_tags == {"env": "prod"}

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_execute_passes_query_tags_to_post_sql_statement(self, db_mock_class):
        db_mock = db_mock_class.return_value
        db_mock.get_sql_statement_state.return_value = SQLStatementState("SUCCEEDED")
        db_mock.post_sql_statement.return_value = STATEMENT_ID

        sensor = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            query_tags={"team": "data"},
            include_airflow_query_tags=False,
        )
        sensor.execute(context=None)

        posted_json = db_mock.post_sql_statement.call_args[0][0]
        assert posted_json["query_tags"] == [{"key": "team", "value": "data"}]

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_execute_omits_query_tags_when_none(self, db_mock_class):
        db_mock = db_mock_class.return_value
        db_mock.get_sql_statement_state.return_value = SQLStatementState("SUCCEEDED")
        db_mock.post_sql_statement.return_value = STATEMENT_ID

        sensor = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            include_airflow_query_tags=False,
        )
        sensor.execute(context=None)

        posted_json = db_mock.post_sql_statement.call_args[0][0]
        assert "query_tags" not in posted_json

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_execute_includes_airflow_query_tags(self, db_mock_class):
        db_mock = db_mock_class.return_value
        db_mock.get_sql_statement_state.return_value = SQLStatementState("SUCCEEDED")
        db_mock.post_sql_statement.return_value = STATEMENT_ID

        sensor = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement=STATEMENT,
            warehouse_id=WAREHOUSE_ID,
            query_tags={"custom": "value"},
        )
        mock_ti = mock.MagicMock(spec=["dag_id", "task_id", "run_id", "try_number", "map_index", "xcom_push"])
        mock_ti.dag_id = "my_dag"
        mock_ti.task_id = "my_task"
        mock_ti.run_id = "run_1"
        mock_ti.try_number = 1
        mock_ti.map_index = -1

        sensor.execute(context={"ti": mock_ti})

        posted_json = db_mock.post_sql_statement.call_args[0][0]
        tag_keys = {t["key"] for t in posted_json["query_tags"]}
        assert "airflow_dag_id" in tag_keys
        assert "custom" in tag_keys

    @mock.patch("airflow.providers.databricks.sensors.databricks.DatabricksHook")
    def test_execute_skips_query_tags_when_statement_id_provided(self, db_mock_class):
        db_mock = db_mock_class.return_value

        sensor = DatabricksSQLStatementsSensor(
            task_id=TASK_ID,
            statement_id=STATEMENT_ID,
            warehouse_id=WAREHOUSE_ID,
            query_tags={"env": "test"},
            include_airflow_query_tags=False,
            wait_for_termination=False,
        )
        sensor.execute(context=None)

        db_mock.post_sql_statement.assert_not_called()
