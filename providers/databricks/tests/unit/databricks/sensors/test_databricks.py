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

import logging
from unittest import mock

import pytest
from tenacity import stop_after_attempt, wait_incrementing

from airflow.models.dag import DAG
from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowSkipException,
    TaskDeferred,
    timezone,
)
from airflow.providers.databricks.exceptions import DatabricksApiError, DatabricksJobRunError
from airflow.providers.databricks.hooks.databricks import DatabricksHook, SQLStatementState
from airflow.providers.databricks.operators.databricks import DatabricksJobRunLink
from airflow.providers.databricks.sensors.databricks import (
    RETRY_LISTING_DELAY_SECONDS,
    DatabricksJobRunSensor,
    DatabricksSQLStatementsSensor,
)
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
        """
        Test the execute function for non-deferrable execution. This same exact behavior is expected when the
        statement itself fails, so no test_exec_failure_statement is implemented.
        """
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


RUN_ID = 101
TASK_KEY = "transform"
RUN_PAGE_URL = "https://example.cloud.databricks.com/jobs/1/runs/101"
SENSOR_MODULE = "airflow.providers.databricks.sensors.databricks"

RUNNING = {"life_cycle_state": "RUNNING"}
SUCCESS = {"life_cycle_state": "TERMINATED", "result_state": "SUCCESS"}
FAILED = {"life_cycle_state": "TERMINATED", "result_state": "FAILED", "state_message": "boom"}
RUN_FAILED = {"life_cycle_state": "INTERNAL_ERROR", "result_state": "FAILED", "state_message": "boom"}


def _build_task(state, *, run_id=1, attempt_number=0, end_time=0, task_key=TASK_KEY):
    return {
        "task_key": task_key,
        "run_id": run_id,
        "attempt_number": attempt_number,
        "end_time": end_time,
        "state": state,
        "run_page_url": f"{RUN_PAGE_URL}/tasks/{run_id}",
    }


def _build_run(state, *tasks):
    run = {"run_id": RUN_ID, "state": state, "run_page_url": RUN_PAGE_URL}
    return {**run, "tasks": list(tasks)} if tasks else run


@pytest.fixture
def get_run():
    with mock.patch.object(DatabricksHook, "get_run", autospec=True) as mocked:
        yield mocked


@pytest.fixture
def get_run_output():
    with mock.patch.object(DatabricksHook, "get_run_output", autospec=True) as mocked:
        mocked.return_value = {"error": "ValueError: bad input"}
        yield mocked


@pytest.fixture
def sleep():
    with mock.patch(f"{SENSOR_MODULE}.time", autospec=True) as mocked:
        yield mocked.sleep


@pytest.fixture
def ti():
    return mock.Mock(spec=["xcom_push"])


@pytest.mark.usefixtures("get_run_output")
class TestDatabricksJobRunSensor:
    @staticmethod
    def _build_sensor(**kwargs):
        return DatabricksJobRunSensor(**{"task_id": TASK_ID, "run_id": RUN_ID, **kwargs})

    @pytest.mark.parametrize("task_key", [None, TASK_KEY])
    @pytest.mark.parametrize(
        "state",
        [
            {"life_cycle_state": "QUEUED"},
            {"life_cycle_state": "PENDING"},
            {"life_cycle_state": "BLOCKED"},
            {"life_cycle_state": "RUNNING"},
            {"life_cycle_state": "TERMINATING"},
            {"life_cycle_state": "TERMINATING", "result_state": "SUCCESS"},
            {"life_cycle_state": "WAITING_FOR_RETRY"},
        ],
    )
    def test_poke_waits_while_active(self, get_run, ti, state, task_key):
        get_run.return_value = _build_run(state, _build_task(state))

        assert self._build_sensor(databricks_task_key=task_key).poke({"ti": ti}) is False

    @pytest.mark.parametrize(
        ("task_key", "run_state"),
        [
            pytest.param(None, SUCCESS, id="run"),
            pytest.param(TASK_KEY, RUNNING, id="task-while-siblings-run"),
            pytest.param(TASK_KEY, RUN_FAILED, id="task-although-run-failed"),
        ],
    )
    def test_poke_succeeds(self, get_run, ti, task_key, run_state):
        get_run.return_value = _build_run(run_state, _build_task(SUCCESS, end_time=5))

        assert self._build_sensor(databricks_task_key=task_key).poke({"ti": ti}) is True

    @pytest.mark.parametrize("task_key", [None, TASK_KEY])
    @pytest.mark.parametrize(
        ("life_cycle_state", "result_state"),
        [
            ("TERMINATED", "FAILED"),
            ("TERMINATED", "TIMEDOUT"),
            ("TERMINATED", "CANCELED"),
            ("TERMINATED", "SUCCESS_WITH_FAILURES"),
            ("TERMINATED", "A_STATE_ADDED_LATER"),
            ("INTERNAL_ERROR", "FAILED"),
            ("INTERNAL_ERROR", ""),
            ("SKIPPED", "MAXIMUM_CONCURRENT_RUNS_REACHED"),
            ("SKIPPED", "EXCLUDED"),
            ("SKIPPED", "UPSTREAM_FAILED"),
            ("SKIPPED", "UPSTREAM_CANCELED"),
            ("SKIPPED", "DISABLED"),
        ],
    )
    def test_poke_fails_on_every_other_final_state(
        self, get_run, ti, sleep, life_cycle_state, result_state, task_key
    ):
        state = {"life_cycle_state": life_cycle_state, "result_state": result_state, "state_message": "why"}
        # The run itself can succeed although the watched task never ran.
        get_run.return_value = _build_run(SUCCESS if task_key else state, _build_task(state, end_time=5))

        with pytest.raises(DatabricksJobRunError) as exc_info:
            self._build_sensor(databricks_task_key=task_key).poke({"ti": ti})

        name = f"Task {TASK_KEY} of Databricks run {RUN_ID}" if task_key else f"Databricks run {RUN_ID}"
        assert str(exc_info.value).startswith(f"{name} did not succeed")
        for expected in (life_cycle_state, result_state, "why", RUN_PAGE_URL):
            assert expected in str(exc_info.value)
        assert ("Errors:" in str(exc_info.value)) is (result_state == "FAILED")
        sleep.assert_not_called()

    @pytest.mark.parametrize(("task_key", "reported"), [(None, [1, 2]), (TASK_KEY, [1])])
    def test_poke_reports_errors_of_the_watched_tasks(self, get_run, get_run_output, ti, task_key, reported):
        get_run.return_value = _build_run(
            RUN_FAILED,
            _build_task(FAILED, run_id=1, end_time=5),
            _build_task(FAILED, run_id=2, end_time=5, task_key="other"),
        )

        with pytest.raises(DatabricksJobRunError, match="ValueError: bad input"):
            self._build_sensor(databricks_task_key=task_key).poke({"ti": ti})
        assert [call.args[1] for call in get_run_output.call_args_list] == reported

    @pytest.mark.parametrize(
        "error", [DatabricksApiError("no output", http_status_code=400), ConnectionError("dropped")]
    )
    def test_poke_reports_failure_when_details_are_unavailable(self, get_run, get_run_output, ti, error):
        get_run.return_value = _build_run(RUN_FAILED, _build_task(FAILED, end_time=5))
        get_run_output.side_effect = error

        with pytest.raises(DatabricksJobRunError, match="boom"):
            self._build_sensor().poke({"ti": ti})

    @pytest.mark.parametrize("reverse", [False, True])
    def test_poke_follows_listed_retry(self, get_run, ti, sleep, reverse):
        tasks = [
            _build_task(FAILED, run_id=1, attempt_number=0, end_time=5),
            _build_task({"life_cycle_state": "WAITING_FOR_RETRY"}, run_id=2, attempt_number=1),
        ]
        get_run.return_value = _build_run(RUNNING, *(reversed(tasks) if reverse else tasks))

        assert self._build_sensor(databricks_task_key=TASK_KEY).poke({"ti": ti}) is False
        sleep.assert_not_called()

    def test_poke_follows_retry_listed_after_the_failure(self, get_run, ti, sleep):
        failed = _build_task(FAILED, run_id=1, attempt_number=0, end_time=5)
        retry = _build_task({"life_cycle_state": "WAITING_FOR_RETRY"}, run_id=2, attempt_number=1)
        get_run.return_value = _build_run(RUNNING, failed)

        def list_retry(_):
            get_run.return_value = _build_run(RUNNING, failed, retry)

        sleep.side_effect = list_retry

        assert self._build_sensor(databricks_task_key=TASK_KEY).poke({"ti": ti}) is False
        sleep.assert_called_once()

    def test_poke_fails_when_no_retry_follows(self, get_run, ti, sleep):
        get_run.return_value = _build_run(RUNNING, _build_task(FAILED, end_time=5))

        with pytest.raises(DatabricksJobRunError, match="ValueError: bad input"):
            self._build_sensor(databricks_task_key=TASK_KEY).poke({"ti": ti})
        sleep.assert_called_once_with(RETRY_LISTING_DELAY_SECONDS)
        assert get_run.call_count == 2

    @pytest.mark.parametrize("listed", [[], ["other"]])
    @mock.patch.object(DatabricksJobRunSensor, "log", spec=logging.Logger)
    def test_poke_waits_for_task_not_listed_yet(self, log, get_run, ti, listed):
        get_run.return_value = _build_run(RUNNING, *(_build_task(RUNNING, task_key=key) for key in listed))

        assert self._build_sensor(databricks_task_key=TASK_KEY).poke({"ti": ti}) is False
        assert listed in log.warning.call_args.args
        ti.xcom_push.assert_called_once_with(key="run_page_url", value=RUN_PAGE_URL)

    def test_poke_fails_when_task_was_never_listed(self, get_run, ti):
        get_run.return_value = _build_run(SUCCESS, _build_task(SUCCESS, task_key="other"))

        with pytest.raises(DatabricksJobRunError, match=r"does not exist.*\['other'\]"):
            self._build_sensor(databricks_task_key=TASK_KEY).poke({"ti": ti})

    @pytest.mark.parametrize("run_id", [RUN_ID, str(RUN_ID)])
    def test_poke_converts_run_id(self, get_run, ti, run_id):
        get_run.return_value = _build_run(SUCCESS)

        self._build_sensor(run_id=run_id).poke({"ti": ti})
        get_run.assert_called_once_with(mock.ANY, RUN_ID)

    @pytest.mark.parametrize("run_id", [None, "", "None", "abc", 1.5, True, [1]])
    def test_poke_rejects_invalid_run_id(self, get_run, ti, run_id):
        with pytest.raises(ValueError, match="run_id must be the numeric ID"):
            self._build_sensor(run_id=run_id).poke({"ti": ti})
        get_run.assert_not_called()

    @pytest.mark.parametrize("rendered", [None, "", "None"])
    def test_poke_rejects_task_key_rendered_to_nothing(self, get_run, ti, rendered):
        sensor = self._build_sensor(databricks_task_key="{{ missing }}")
        sensor.databricks_task_key = rendered

        with pytest.raises(ValueError, match="empty after rendering"):
            sensor.poke({"ti": ti})
        get_run.assert_not_called()

    @mock.patch.object(DatabricksHook, "__init__", autospec=True, return_value=None)
    def test_poke_uses_rendered_fields_and_retry_settings(self, hook_init, get_run, ti):
        get_run.return_value = _build_run(RUNNING, _build_task(SUCCESS, end_time=5))
        sensor = self._build_sensor(
            databricks_conn_id="{{ conn_id }}",
            run_id="{{ job_run_id }}",
            databricks_task_key="{{ key }}",
            databricks_retry_limit=5,
            databricks_retry_delay=2,
            databricks_retry_args={"reraise": True},
        )
        sensor.render_template_fields({"conn_id": "my_conn", "job_run_id": RUN_ID, "key": TASK_KEY})

        assert sensor.poke({"ti": ti}) is True
        get_run.assert_called_once_with(mock.ANY, RUN_ID)
        hook_init.assert_called_once_with(
            mock.ANY,
            "my_conn",
            retry_limit=5,
            retry_delay=2,
            retry_args={"reraise": True},
            caller="DatabricksJobRunSensor",
        )

    @pytest.mark.parametrize("rendered", [0, 123])
    def test_poke_matches_task_key_rendered_to_int(self, get_run, ti, rendered):
        get_run.return_value = _build_run(RUNNING, _build_task(SUCCESS, task_key=str(rendered)))
        sensor = self._build_sensor(databricks_task_key="{{ key }}")
        sensor.databricks_task_key = rendered

        assert sensor.poke({"ti": ti}) is True

    def test_poke_shares_run_page_url_once_per_attempt(self, get_run, ti):
        first = _build_run(RUNNING, _build_task(RUNNING, run_id=1))
        second = _build_run(
            RUNNING,
            _build_task(FAILED, run_id=1, end_time=5),
            _build_task(RUNNING, run_id=2, attempt_number=1),
        )
        get_run.side_effect = [first, first, second]
        sensor = self._build_sensor(databricks_task_key=TASK_KEY)

        for _ in range(3):
            sensor.poke({"ti": ti})

        assert ti.xcom_push.call_args_list == [
            mock.call(key="run_page_url", value=f"{RUN_PAGE_URL}/tasks/1"),
            mock.call(key="run_page_url", value=f"{RUN_PAGE_URL}/tasks/2"),
        ]
        assert [type(link) for link in sensor.operator_extra_links] == [DatabricksJobRunLink]

    def test_poke_does_not_push_xcom_when_disabled(self, get_run, ti):
        get_run.return_value = _build_run(RUNNING)

        self._build_sensor(do_xcom_push=False).poke({"ti": ti})
        ti.xcom_push.assert_not_called()

    @pytest.mark.parametrize(
        ("task_key", "reason"),
        [
            pytest.param(None, "boom", id="failed-run"),
            pytest.param("typo", "does not exist", id="missing-task"),
        ],
    )
    def test_execute_skips_with_soft_fail(self, get_run, ti, task_key, reason):
        get_run.return_value = _build_run(RUN_FAILED, _build_task(FAILED, end_time=5))

        with pytest.raises(AirflowSkipException, match=reason):
            self._build_sensor(databricks_task_key=task_key, soft_fail=True, timeout=0).execute({"ti": ti})

    @mock.patch.object(DatabricksJobRunSensor, "log", spec=logging.Logger)
    def test_execute_logs_the_failure_that_never_fail_skips(self, log, get_run, ti):
        get_run.return_value = _build_run(RUN_FAILED)

        with pytest.raises(AirflowSkipException):
            self._build_sensor(never_fail=True).execute({"ti": ti})
        assert "boom" in log.warning.call_args.args[0]

    def test_execute_polls_until_success(self, get_run, ti):
        get_run.side_effect = [_build_run(RUNNING), _build_run(SUCCESS)]

        self._build_sensor(poke_interval=0).execute({"ti": ti})
        assert get_run.call_count == 2

    @mock.patch.object(DatabricksHook, "_do_api_call", autospec=True)
    def test_sensor_never_writes_to_databricks(self, do_api_call, ti):
        do_api_call.return_value = _build_run(RUNNING)
        sensor = self._build_sensor()

        sensor.poke({"ti": ti})
        sensor.on_kill()
        assert [call.args[1][0] for call in do_api_call.call_args_list] == ["GET"]
