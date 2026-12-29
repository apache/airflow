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

import os
from datetime import timedelta
from unittest.mock import ANY, MagicMock, call, create_autospec, patch

import pytest

from airflow.models import DAG, Connection
from airflow.models.taskinstance import TaskInstance
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred, timezone
from airflow.providers.dbt.cloud.hooks.dbt import (
    DbtCloudHook,
    DbtCloudJobRunException,
    DbtCloudJobRunStatus,
    DbtCloudTriggerEventException,
)
from airflow.providers.dbt.cloud.operators.dbt import (
    DbtCloudGetJobRunArtifactOperator,
    DbtCloudListJobRunsOperator,
    DbtCloudListJobsOperator,
    DbtCloudRunJobOperator,
)
from airflow.providers.dbt.cloud.triggers.dbt import DbtCloudRunJobTrigger

from tests_common.test_utils.task_state import get_non_reserved_task_state_writes
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_3_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk.execution_time.comms import XComResult

DEFAULT_DATE = timezone.datetime(2021, 1, 1)
TASK_ID = "run_job_op"
ACCOUNT_ID_CONN = "account_id_conn"
NO_ACCOUNT_ID_CONN = "no_account_id_conn"
DEFAULT_ACCOUNT_ID = 11111
ACCOUNT_ID = 22222
TOKEN = "token"
PROJECT_ID = 33333
PROJECT_NAME = "project_name"
ENVIRONMENT_ID = 44444
ENVIRONMENT_NAME = "environment_name"
JOB_ID = 4444
JOB_NAME = "job_name"
RUN_ID = 5555
EXPECTED_JOB_RUN_OP_EXTRA_LINK = (
    "https://cloud.getdbt.com/#/accounts/{account_id}/projects/{project_id}/runs/{run_id}/"
)
DEFAULT_ACCOUNT_JOB_RUN_RESPONSE = {
    "data": {
        "id": RUN_ID,
        "href": EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
            account_id=DEFAULT_ACCOUNT_ID, project_id=PROJECT_ID, run_id=RUN_ID
        ),
    }
}
EXPLICIT_ACCOUNT_JOB_RUN_RESPONSE = {
    "data": {
        "id": RUN_ID,
        "href": EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
            account_id=ACCOUNT_ID, project_id=PROJECT_ID, run_id=RUN_ID
        ),
    }
}
JOB_RUN_ERROR_RESPONSE = {
    "data": [
        {
            "id": RUN_ID,
            "href": EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
                account_id=ACCOUNT_ID, project_id=PROJECT_ID, run_id=RUN_ID
            ),
            "status": DbtCloudJobRunStatus.ERROR.value,
        }
    ]
}
DEFAULT_ACCOUNT_JOB_RESPONSE = {
    "data": {
        "id": JOB_ID,
        "account_id": DEFAULT_ACCOUNT_ID,
    }
}


def mock_response_json(response: dict):
    run_response = MagicMock(spec=[*response, "json"], **response)
    run_response.json.return_value = response
    return run_response


# TODO: Potential performance issue, converted setup_module to a setup_connections function level fixture
@pytest.fixture(autouse=True)
def setup_connections(create_connection_without_db):
    # Connection with ``account_id`` specified
    conn_account_id = Connection(
        conn_id=ACCOUNT_ID_CONN,
        conn_type=DbtCloudHook.conn_type,
        login=str(DEFAULT_ACCOUNT_ID),
        password=TOKEN,
    )

    # Connection with no ``account_id`` specified
    conn_no_account_id = Connection(
        conn_id=NO_ACCOUNT_ID_CONN,
        conn_type=DbtCloudHook.conn_type,
        password=TOKEN,
    )

    create_connection_without_db(conn_account_id)
    create_connection_without_db(conn_no_account_id)


class TestDbtCloudRunJobOperator:
    def setup_method(self):
        self.dag = DAG("test_dbt_cloud_job_run_op", schedule=None, start_date=DEFAULT_DATE)
        self.mock_ti = MagicMock(spec=TaskInstance)
        self.mock_context = {"ti": self.mock_ti}
        self.config = {
            "job_id": JOB_ID,
            "check_interval": 1,
            "timeout": 3,
            "steps_override": ["dbt run --select my_first_dbt_model"],
            "schema_override": "another_schema",
            "additional_run_config": {"threads_override": 8},
        }

    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_status",
        return_value=DbtCloudJobRunStatus.SUCCESS.value,
        autospec=True,
    )
    @patch("airflow.providers.dbt.cloud.operators.dbt.DbtCloudRunJobOperator.defer", autospec=True)
    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.trigger_job_run", autospec=True)
    def test_execute_succeeded_before_getting_deferred(
        self, mock_trigger_job_run, mock_dbt_hook, mock_defer, mock_job_run_status
    ):
        dbt_op = DbtCloudRunJobOperator(
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            task_id=TASK_ID,
            job_id=JOB_ID,
            check_interval=1,
            timeout=3,
            dag=self.dag,
            deferrable=True,
        )
        dbt_op.execute({"ti": MagicMock(spec=TaskInstance)})
        assert not mock_defer.called

    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_status",
        return_value=DbtCloudJobRunStatus.ERROR.value,
        autospec=True,
    )
    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.log_job_run_failure_details", autospec=True)
    @patch("airflow.providers.dbt.cloud.operators.dbt.DbtCloudRunJobOperator.defer", autospec=True)
    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_execute_failed_before_getting_deferred(
        self, mock_trigger_job_run, mock_dbt_hook, mock_defer, mock_log_failure_details, mock_job_run_status
    ):
        dbt_op = DbtCloudRunJobOperator(
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            task_id=TASK_ID,
            job_id=JOB_ID,
            check_interval=1,
            timeout=3,
            dag=self.dag,
            deferrable=True,
        )
        with pytest.raises(DbtCloudJobRunException):
            dbt_op.execute({"ti": MagicMock(spec=TaskInstance)})
        assert not mock_defer.called

    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_status",
        return_value=DbtCloudJobRunStatus.QUEUED.value,
        autospec=True,
    )
    @patch("airflow.providers.dbt.cloud.operators.dbt.DbtCloudRunJobOperator.defer", autospec=True)
    @patch("airflow.providers.dbt.cloud.operators.dbt.DbtCloudRunJobTrigger", autospec=True)
    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_execute_deferrable_does_not_pass_execution_timeout_to_defer(
        self,
        mock_trigger_job_run,
        mock_dbt_hook,
        mock_dbt_trigger,
        mock_defer,
        mock_job_run_status,
    ):
        dbt_op = DbtCloudRunJobOperator(
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            task_id=TASK_ID,
            job_id=JOB_ID,
            check_interval=1,
            timeout=3,
            dag=self.dag,
            deferrable=True,
            execution_timeout=timedelta(seconds=3),
        )

        dbt_op.execute({"ti": MagicMock(spec=TaskInstance)})

        # Explicitly pass timeout=None to defer() so Airflow's framework-level
        # deferred timeout handling does not raise TaskDeferredTimeout before
        # execute_complete() can perform dbt job cancellation.
        mock_defer.assert_called_once_with(
            ANY,
            method_name="execute_complete",
            trigger=mock_dbt_trigger.return_value,
            timeout=None,
        )

        # The dbt trigger should still receive the calculated execution deadline
        # used for dbt job cancellation handling within execute_complete().
        mock_dbt_trigger.assert_called_once_with(
            conn_id=ACCOUNT_ID_CONN,
            run_id=5555,
            end_time=ANY,
            execution_deadline=ANY,
            account_id=None,
            poll_interval=1,
            hook_params={},
        )

    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_status",
        return_value=DbtCloudJobRunStatus.QUEUED.value,
        autospec=True,
    )
    @patch("airflow.providers.dbt.cloud.operators.dbt.DbtCloudRunJobOperator.defer", autospec=True)
    @patch("airflow.providers.dbt.cloud.operators.dbt.DbtCloudRunJobTrigger", autospec=True)
    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_execute_deferrable_hands_hook_params_to_the_trigger(
        self,
        mock_trigger_job_run,
        mock_dbt_hook,
        mock_dbt_trigger,
        mock_defer,
        mock_job_run_status,
    ):
        hook_params = {"retry_limit": 3, "retry_delay": 2.0}
        dbt_op = DbtCloudRunJobOperator(
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            task_id=TASK_ID,
            job_id=JOB_ID,
            check_interval=1,
            timeout=3,
            dag=self.dag,
            deferrable=True,
            hook_params=hook_params,
        )

        dbt_op.execute({"ti": MagicMock(spec=TaskInstance)})

        assert mock_dbt_trigger.call_args.kwargs["hook_params"] == hook_params

    @pytest.mark.parametrize(
        "status",
        (
            DbtCloudJobRunStatus.QUEUED.value,
            DbtCloudJobRunStatus.STARTING.value,
            DbtCloudJobRunStatus.RUNNING.value,
        ),
    )
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_status",
        autospec=True,
    )
    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_dbt_run_job_op_async(self, mock_trigger_job_run, mock_dbt_hook, mock_job_run_status, status):
        """
        Asserts that a task is deferred and an DbtCloudRunJobTrigger will be fired
        when the DbtCloudRunJobOperator has deferrable param set to True.
        """
        mock_job_run_status.return_value = status
        dbt_op = DbtCloudRunJobOperator(
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            task_id=TASK_ID,
            job_id=JOB_ID,
            check_interval=1,
            timeout=3,
            dag=self.dag,
            deferrable=True,
        )
        with pytest.raises(TaskDeferred) as exc:
            dbt_op.execute({"ti": MagicMock(spec=TaskInstance)})
        assert isinstance(exc.value.trigger, DbtCloudRunJobTrigger), "Trigger is not a DbtCloudRunJobTrigger"

    def test_execute_complete_timeout_without_run_id(self):
        """
        Verify that when a deferrable dbt job emits a timeout event with no run_id,
        the operator cancels the job and fails.
        """

        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
            deferrable=True,
        )

        # Pretend the job was already triggered.
        operator.run_id = None

        # Mock the hook so we can assert cancellation.
        operator.hook = create_autospec(DbtCloudHook, instance=True)

        timeout_event = {
            "status": "timeout",
            "run_id": None,
            "message": "Job run timed out.",
        }

        with pytest.raises(DbtCloudJobRunException):
            operator.execute_complete(
                context=self.mock_context,
                event=timeout_event,
            )

        operator.hook.cancel_job_run.assert_not_called()

    def test_execute_complete_timeout_cancels_job(self):
        """
        Verify that when a deferrable dbt job emits a timeout event,
        the operator cancels the job and fails.
        """
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
            deferrable=True,
        )

        # Pretend the job was already triggered.
        operator.run_id = RUN_ID

        # Mock the hook so we can assert cancellation.
        operator.hook = create_autospec(DbtCloudHook, instance=True)

        timeout_event = {
            "status": "timeout",
            "run_id": RUN_ID,
            "message": "Job run timed out.",
        }

        with pytest.raises(DbtCloudJobRunException, match="has timed out"):
            operator.execute_complete(
                context=self.mock_context,
                event=timeout_event,
            )

        operator.hook.cancel_job_run.assert_called_once_with(
            account_id=operator.account_id,
            run_id=RUN_ID,
        )

    def test_execute_complete_timeout_cancel_job_does_not_mask_original_error(self):
        """
        Verify that when a deferrable dbt job is cancelled after a timeout event is received,
        the original error is not masked.
        """
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
            deferrable=True,
        )

        # Pretend the job was already triggered.
        operator.run_id = RUN_ID

        # Mock the hook so we can assert cancellation.
        operator.hook = create_autospec(DbtCloudHook, instance=True)

        operator.hook.cancel_job_run.side_effect = Exception("Cancellation failed")

        timeout_event = {
            "status": "timeout",
            "run_id": RUN_ID,
            "message": "Job run timed out.",
        }

        with pytest.raises(DbtCloudJobRunException, match="has timed out"):
            operator.execute_complete(
                context=self.mock_context,
                event=timeout_event,
            )

        operator.hook.cancel_job_run.assert_called_once_with(
            account_id=operator.account_id,
            run_id=RUN_ID,
        )

    @pytest.mark.parametrize(
        "event",
        [
            pytest.param(None, id="none"),
            pytest.param({"status": "ended", "run_id": RUN_ID, "message": "m"}, id="unknown-status"),
        ],
    )
    def test_execute_complete_invalid_event_raises_instead_of_succeeding(self, event):
        """Verify a missing or unrecognized trigger event fails loudly instead of succeeding."""
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
            deferrable=True,
        )

        with pytest.raises(DbtCloudTriggerEventException):
            operator.execute_complete(context=self.mock_context, event=event)

    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_by_name",
        return_value=DEFAULT_ACCOUNT_JOB_RESPONSE["data"],
        autospec=True,
    )
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_status",
        return_value=DbtCloudJobRunStatus.SUCCESS.value,
        autospec=True,
    )
    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_dbt_run_job_by_name(
        self, mock_trigger_job_run, mock_dbt_hook, mock_job_run_status, mock_job_by_name
    ):
        """
        Test alternative way to run a job by project,
        environment and job name instead of job id.
        """
        dbt_op = DbtCloudRunJobOperator(
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            task_id=TASK_ID,
            project_name=PROJECT_NAME,
            environment_name=ENVIRONMENT_NAME,
            job_name=JOB_NAME,
            check_interval=1,
            timeout=3,
            dag=self.dag,
        )
        dbt_op.execute({"ti": MagicMock(spec=TaskInstance)})
        mock_trigger_job_run.assert_called_once()

    @pytest.mark.parametrize(
        argnames=("project_name", "environment_name", "job_name"),
        argvalues=[
            (None, ENVIRONMENT_NAME, JOB_NAME),
            (PROJECT_NAME, "", JOB_NAME),
            (PROJECT_NAME, ENVIRONMENT_NAME, None),
            ("", "", ""),
        ],
    )
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_by_name",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RESPONSE),
        autospec=True,
    )
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_status",
        return_value=DbtCloudJobRunStatus.SUCCESS.value,
        autospec=True,
    )
    @patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    @patch(
        "airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_dbt_run_job_by_incorrect_name_raises_exception(
        self,
        mock_trigger_job_run,
        mock_dbt_hook,
        mock_job_run_status,
        mock_job_by_name,
        project_name,
        environment_name,
        job_name,
    ):
        """
        Test alternative way to run a job by project,
        environment and job name instead of job id.

        This test is to check if the operator raises an exception
        when the project, environment or job name is missing.
        """
        dbt_op = DbtCloudRunJobOperator(
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            task_id=TASK_ID,
            project_name=project_name,
            environment_name=environment_name,
            job_name=job_name,
            check_interval=1,
            timeout=3,
            dag=self.dag,
        )
        with pytest.raises(
            ValueError,
            match="Either job_id or project_name, environment_name, and job_name must be provided.",
        ):
            dbt_op.execute({"ti": MagicMock(spec=TaskInstance)})
        mock_trigger_job_run.assert_not_called()

    @patch.object(
        DbtCloudHook,
        "trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    @pytest.mark.parametrize(
        ("job_run_status", "expected_output"),
        [
            (DbtCloudJobRunStatus.SUCCESS.value, "success"),
            (DbtCloudJobRunStatus.ERROR.value, "exception"),
            (DbtCloudJobRunStatus.CANCELLED.value, "exception"),
            (DbtCloudJobRunStatus.RUNNING.value, "timeout"),
            (DbtCloudJobRunStatus.QUEUED.value, "timeout"),
            (DbtCloudJobRunStatus.STARTING.value, "timeout"),
        ],
    )
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_execute_wait_for_termination(
        self, mock_run_job, conn_id, account_id, job_run_status, expected_output, time_machine
    ):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID, dbt_cloud_conn_id=conn_id, account_id=account_id, dag=self.dag, **self.config
        )

        assert operator.dbt_cloud_conn_id == conn_id
        assert operator.job_id == self.config["job_id"]
        assert operator.account_id == account_id
        assert operator.check_interval == self.config["check_interval"]
        assert operator.timeout == self.config["timeout"]
        assert operator.wait_for_termination
        assert operator.steps_override == self.config["steps_override"]
        assert operator.schema_override == self.config["schema_override"]
        assert operator.additional_run_config == self.config["additional_run_config"]

        # Freeze time for avoid real clock side effects
        time_machine.move_to(timezone.datetime(1970, 1, 1), tick=False)

        def fake_sleep(seconds):
            # Shift frozen time every time we call a ``time.sleep`` during this test case.
            # Because we freeze a time, we also need to add a small shift
            # which is emulating time which we spent in a loop
            overall_delta = timedelta(seconds=seconds) + timedelta(microseconds=42)
            time_machine.shift(overall_delta)

        current = 1_000_000.0

        def mock_monotonic():
            nonlocal current
            # Shift frozen time every time we call a ``time.monotonic`` during this test case.
            # Time is shifted as per passing time with time.sleep is mocked at the same level by 60 sec and 42 microseconds.
            # which is emulating time which we spent in a loop
            # Mocking of time.monotonic() and time.monotonic_ns() deprecated from time-machine 3.0.0
            overall_delta = timedelta(seconds=60, microseconds=42)
            current += overall_delta.total_seconds()
            return current

        with (
            patch.object(DbtCloudHook, "get_job_run", autospec=True) as mock_get_job_run,
            patch("airflow.providers.dbt.cloud.hooks.dbt.time.sleep", side_effect=fake_sleep, autospec=True),
            patch(
                "airflow.providers.dbt.cloud.hooks.dbt.time.monotonic",
                side_effect=mock_monotonic,
                autospec=True,
            ),
        ):
            mock_get_job_run.return_value.json.return_value = {
                "data": {"status": job_run_status, "id": RUN_ID}
            }

            if expected_output == "success":
                operator.execute(context=self.mock_context)

                assert mock_run_job.return_value.data["id"] == RUN_ID
            elif expected_output == "exception":
                # The operator should fail if the job run fails or is cancelled.
                error_message = r"reached terminal status (ERROR|CANCELLED)"
                with pytest.raises(DbtCloudJobRunException, match=error_message):
                    operator.execute(context=self.mock_context)
            else:
                # Demonstrating the operator timing out after surpassing the configured timeout value.
                timeout = self.config["timeout"]
                error_message = rf"has not reached a terminal status after {timeout} seconds\.$"
                with pytest.raises(DbtCloudJobRunException, match=error_message):
                    operator.execute(context=self.mock_context)

            mock_run_job.assert_called_once_with(
                ANY,
                account_id=account_id,
                job_id=JOB_ID,
                cause=f"Triggered via Apache Airflow by task {TASK_ID!r} in the {self.dag.dag_id} DAG.",
                steps_override=self.config["steps_override"],
                schema_override=self.config["schema_override"],
                retry_from_failure=False,
                additional_run_config=self.config["additional_run_config"],
            )

            if job_run_status in DbtCloudJobRunStatus.TERMINAL_STATUSES.value:
                if job_run_status in (
                    DbtCloudJobRunStatus.ERROR.value,
                    DbtCloudJobRunStatus.CANCELLED.value,
                ):
                    assert mock_get_job_run.call_count == 2
                else:
                    assert mock_get_job_run.call_count == 1
            else:
                # When the job run status is not in a terminal status or "Success", the operator will
                # continue to call ``get_job_run()`` until a ``timeout`` number of seconds has passed
                assert mock_get_job_run.call_count >= 1

                # To make it more dynamic, try and calculate number of calls
                max_number_of_calls = timeout // self.config["check_interval"] + 1
                assert mock_get_job_run.call_count <= max_number_of_calls

    @patch(
        "airflow.providers.dbt.cloud.operators.dbt.inject_parent_job_information_into_dbt_cloud_cause",
        return_value='{"parent": "info"}',
        autospec=True,
    )
    @patch.object(
        DbtCloudHook,
        "trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_execute_injects_openlineage_parent_job_info_into_cause(self, mock_run_job, mock_inject):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
            wait_for_termination=False,
            openlineage_inject_parent_job_info=True,
        )

        operator.execute(context=self.mock_context)

        mock_inject.assert_called_once_with(
            f"Triggered via Apache Airflow by task {TASK_ID!r} in the {self.dag.dag_id} DAG.",
            self.mock_ti,
        )
        assert mock_run_job.call_args.kwargs["cause"] == '{"parent": "info"}'

    @patch(
        "airflow.providers.dbt.cloud.operators.dbt.inject_parent_job_information_into_dbt_cloud_cause",
        side_effect=lambda cause, ti: cause,
        autospec=True,
    )
    @patch.object(
        DbtCloudHook,
        "trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_execute_injection_skipped_keeps_original_cause(self, mock_run_job, mock_inject):
        # When the identifiers do not fit, the helper returns the cause unchanged.
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
            wait_for_termination=False,
            openlineage_inject_parent_job_info=True,
        )

        operator.execute(context=self.mock_context)

        assert (
            mock_run_job.call_args.kwargs["cause"]
            == f"Triggered via Apache Airflow by task {TASK_ID!r} in the {self.dag.dag_id} DAG."
        )

    @patch(
        "airflow.providers.dbt.cloud.operators.dbt.inject_parent_job_information_into_dbt_cloud_cause",
        autospec=True,
    )
    @patch.object(
        DbtCloudHook,
        "trigger_job_run",
        return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
        autospec=True,
    )
    def test_execute_does_not_inject_parent_job_info_by_default(self, mock_run_job, mock_inject):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
            wait_for_termination=False,
        )

        assert operator.openlineage_inject_parent_job_info is False
        operator.execute(context=self.mock_context)

        mock_inject.assert_not_called()
        assert (
            mock_run_job.call_args.kwargs["cause"]
            == f"Triggered via Apache Airflow by task {TASK_ID!r} in the {self.dag.dag_id} DAG."
        )

    @patch.object(DbtCloudHook, "trigger_job_run", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_execute_no_wait_for_termination(self, mock_run_job, conn_id, account_id):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            trigger_reason=None,
            dag=self.dag,
            wait_for_termination=False,
            **self.config,
        )

        assert operator.dbt_cloud_conn_id == conn_id
        assert operator.job_id == self.config["job_id"]
        assert operator.account_id == account_id
        assert operator.check_interval == self.config["check_interval"]
        assert operator.timeout == self.config["timeout"]
        assert not operator.wait_for_termination
        assert operator.steps_override == self.config["steps_override"]
        assert operator.schema_override == self.config["schema_override"]
        assert operator.additional_run_config == self.config["additional_run_config"]

        with patch.object(DbtCloudHook, "get_job_run", autospec=True) as mock_get_job_run:
            operator.execute(context=self.mock_context)

            mock_run_job.assert_called_once_with(
                ANY,
                account_id=account_id,
                job_id=JOB_ID,
                cause=f"Triggered via Apache Airflow by task {TASK_ID!r} in the {self.dag.dag_id} DAG.",
                steps_override=self.config["steps_override"],
                schema_override=self.config["schema_override"],
                retry_from_failure=False,
                additional_run_config=self.config["additional_run_config"],
            )

            mock_get_job_run.assert_not_called()

    @patch.object(DbtCloudHook, "get_job_runs", autospec=True)
    @patch.object(DbtCloudHook, "trigger_job_run", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_execute_no_wait_for_termination_and_reuse_existing_run(
        self, mock_run_job, mock_get_job_runs, conn_id, account_id
    ):
        mock_get_job_runs.return_value.json.return_value = {
            "data": [
                {
                    "id": 10000,
                    "status": 1,
                    "href": EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
                        account_id=DEFAULT_ACCOUNT_ID, project_id=PROJECT_ID, run_id=RUN_ID
                    ),
                },
                {
                    "id": 10001,
                    "status": 2,
                    "href": EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
                        account_id=DEFAULT_ACCOUNT_ID, project_id=PROJECT_ID, run_id=RUN_ID
                    ),
                },
            ]
        }

        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            trigger_reason=None,
            dag=self.dag,
            wait_for_termination=False,
            reuse_existing_run=True,
            **self.config,
        )

        assert operator.dbt_cloud_conn_id == conn_id
        assert operator.job_id == self.config["job_id"]
        assert operator.account_id == account_id
        assert operator.check_interval == self.config["check_interval"]
        assert operator.timeout == self.config["timeout"]
        assert not operator.wait_for_termination
        assert operator.steps_override == self.config["steps_override"]
        assert operator.schema_override == self.config["schema_override"]
        assert operator.additional_run_config == self.config["additional_run_config"]

        operator.execute(context=self.mock_context)

        mock_run_job.assert_not_called()
        mock_get_job_runs.assert_called_with(
            ANY,
            account_id=account_id,
            payload={
                "job_definition_id": self.config["job_id"],
                "status__in": str(list(DbtCloudJobRunStatus.NON_TERMINAL_STATUSES.value)),
                "order_by": "-created_at",
            },
        )

    @patch.object(DbtCloudHook, "wait_for_job_run_status", autospec=True, return_value=True)
    @patch.object(DbtCloudHook, "trigger_job_run", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_execute_retry_from_failure(self, mock_run_job, mock_wait, conn_id, account_id):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            trigger_reason=None,
            dag=self.dag,
            retry_from_failure=True,
            **self.config,
        )

        assert operator.dbt_cloud_conn_id == conn_id
        assert operator.job_id == self.config["job_id"]
        assert operator.account_id == account_id
        assert operator.check_interval == self.config["check_interval"]
        assert operator.timeout == self.config["timeout"]
        assert operator.retry_from_failure
        assert operator.steps_override == self.config["steps_override"]
        assert operator.schema_override == self.config["schema_override"]
        assert operator.additional_run_config == self.config["additional_run_config"]

        operator.execute(context=self.mock_context)

        mock_run_job.assert_called_once_with(
            ANY,
            account_id=account_id,
            job_id=JOB_ID,
            cause=f"Triggered via Apache Airflow by task {TASK_ID!r} in the {self.dag.dag_id} DAG.",
            steps_override=self.config["steps_override"],
            schema_override=self.config["schema_override"],
            retry_from_failure=True,
            additional_run_config=self.config["additional_run_config"],
        )

    @patch.object(DbtCloudHook, "wait_for_job_run_status", autospec=True, return_value=True)
    @patch.object(DbtCloudHook, "_run_and_get_response", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_execute_retry_from_failure_run(self, mock_run_req, mock_wait, conn_id, account_id):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            trigger_reason=None,
            dag=self.dag,
            retry_from_failure=True,
            **self.config,
        )
        self.mock_context["ti"].try_number = 1

        assert operator.dbt_cloud_conn_id == conn_id
        assert operator.job_id == self.config["job_id"]
        assert operator.account_id == account_id
        assert operator.check_interval == self.config["check_interval"]
        assert operator.timeout == self.config["timeout"]
        assert operator.retry_from_failure
        assert operator.steps_override == self.config["steps_override"]
        assert operator.schema_override == self.config["schema_override"]
        assert operator.additional_run_config == self.config["additional_run_config"]

        operator.execute(context=self.mock_context)

        mock_run_req.assert_called()

    @patch.object(DbtCloudHook, "wait_for_job_run_status", autospec=True, return_value=True)
    @patch.object(
        DbtCloudHook,
        "_run_and_get_response",
        return_value=mock_response_json(JOB_RUN_ERROR_RESPONSE),
        autospec=True,
    )
    @patch.object(DbtCloudHook, "retry_failed_job_run", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_execute_retry_from_failure_rerun(
        self, mock_run_req, mock_rerun_req, mock_wait, conn_id, account_id
    ):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            trigger_reason=None,
            dag=self.dag,
            retry_from_failure=True,
            **self.config,
        )
        self.mock_context["ti"].try_number = 2

        assert operator.dbt_cloud_conn_id == conn_id
        assert operator.job_id == self.config["job_id"]
        assert operator.account_id == account_id
        assert operator.check_interval == self.config["check_interval"]
        assert operator.timeout == self.config["timeout"]
        assert operator.retry_from_failure
        assert operator.steps_override == self.config["steps_override"]
        assert operator.schema_override == self.config["schema_override"]
        assert operator.additional_run_config == self.config["additional_run_config"]

        operator.execute(context=self.mock_context)

        mock_rerun_req.assert_called_once()

    @patch.object(DbtCloudHook, "trigger_job_run", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_custom_trigger_reason(self, mock_run_job, conn_id, account_id):
        custom_trigger_reason = "Some other trigger reason."
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            trigger_reason=custom_trigger_reason,
            dag=self.dag,
            **self.config,
        )

        assert operator.trigger_reason == custom_trigger_reason

        with patch.object(DbtCloudHook, "get_job_run", autospec=True) as mock_get_job_run:
            mock_get_job_run.return_value.json.return_value = {
                "data": {"status": DbtCloudJobRunStatus.SUCCESS.value, "id": RUN_ID}
            }

            operator.execute(context=self.mock_context)

            mock_run_job.assert_called_once_with(
                ANY,
                account_id=account_id,
                job_id=JOB_ID,
                cause=custom_trigger_reason,
                steps_override=self.config["steps_override"],
                schema_override=self.config["schema_override"],
                retry_from_failure=False,
                additional_run_config=self.config["additional_run_config"],
            )

    def test_on_kill_cancels_job_and_confirms_success(self):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
        )

        operator.run_id = RUN_ID
        operator.hook = create_autospec(DbtCloudHook, instance=True)

        # Simulate successful cancellation confirmation.
        operator.hook.wait_for_job_run_status.return_value = True

        operator.on_kill()

        operator.hook.cancel_job_run.assert_called_once_with(
            account_id=operator.account_id,
            run_id=RUN_ID,
        )

        operator.hook.wait_for_job_run_status.assert_called_once_with(
            run_id=RUN_ID,
            account_id=operator.account_id,
            expected_statuses=DbtCloudJobRunStatus.CANCELLED.value,
            check_interval=operator.check_interval,
            timeout=operator.timeout,
        )

    def test_on_kill_best_effort_cancellation_does_not_raise(self):
        operator = DbtCloudRunJobOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            job_id=JOB_ID,
            dag=self.dag,
        )

        operator.run_id = RUN_ID
        operator.hook = create_autospec(DbtCloudHook, instance=True)

        # Simulate cancellation failure.
        operator.hook.cancel_job_run.side_effect = Exception("Cancellation failed")

        # Simulate confirmation also failing (normal path).
        operator.hook.wait_for_job_run_status.side_effect = DbtCloudJobRunException("Still running")

        operator.on_kill()

        operator.hook.cancel_job_run.assert_called_once_with(
            account_id=operator.account_id,
            run_id=RUN_ID,
        )

        operator.hook.wait_for_job_run_status.assert_called_once()

    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    @pytest.mark.db_test
    def test_run_job_operator_link(
        self, conn_id, account_id, dag_maker, create_task_instance_of_operator, request, mock_supervisor_comms
    ):
        ti = create_task_instance_of_operator(
            DbtCloudRunJobOperator,
            dag_id="test_dbt_cloud_run_job_op_link",
            task_id="trigger_dbt_cloud_job",
            dbt_cloud_conn_id=conn_id,
            job_id=JOB_ID,
            account_id=account_id,
        )

        if request.node.callspec.id == "default_account":
            _run_response = DEFAULT_ACCOUNT_JOB_RUN_RESPONSE
        else:
            _run_response = EXPLICIT_ACCOUNT_JOB_RUN_RESPONSE

        ti.xcom_push(key="job_run_url", value=_run_response["data"]["href"])

        if AIRFLOW_V_3_0_PLUS and mock_supervisor_comms:
            mock_supervisor_comms.send.return_value = XComResult(
                key="job_run_url",
                value=EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
                    account_id=account_id or DEFAULT_ACCOUNT_ID,
                    project_id=PROJECT_ID,
                    run_id=_run_response["data"]["id"],
                ),
            )

        task = dag_maker.dag.get_task(ti.task_id)
        url = task.operator_extra_links[0].get_link(operator=ti.task, ti_key=ti.key)

        assert url == (
            EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
                account_id=account_id or DEFAULT_ACCOUNT_ID,
                project_id=PROJECT_ID,
                run_id=_run_response["data"]["id"],
            )
        )


STORED_RUN_ID = 9999
STORED_RUN_URL = EXPECTED_JOB_RUN_OP_EXTRA_LINK.format(
    account_id=DEFAULT_ACCOUNT_ID, project_id=PROJECT_ID, run_id=STORED_RUN_ID
)
STORED_RUN_API_URL = f"https://cloud.getdbt.com/api/v2/accounts/{DEFAULT_ACCOUNT_ID}/runs/{STORED_RUN_ID}/"


@pytest.mark.skipif(
    not AIRFLOW_V_3_3_PLUS, reason="task_state_store (durable execution) requires Airflow 3.3+"
)
@patch.object(DbtCloudHook, "wait_for_job_run_status", autospec=True, return_value=True)
@patch.object(
    DbtCloudHook,
    "trigger_job_run",
    autospec=True,
    return_value=mock_response_json(DEFAULT_ACCOUNT_JOB_RUN_RESPONSE),
)
class TestDbtCloudRunJobOperatorDurable:
    def setup_method(self):
        self.dag = DAG("test_dbt_cloud_job_run_op_durable", schedule=None, start_date=DEFAULT_DATE)
        self.ti = MagicMock(spec=TaskInstance, stats_tags={}, try_number=1)
        self.task_store = MagicMock(spec_set=["get", "set"])
        self.task_store.get.return_value = None
        self.context = {"ti": self.ti, "task_state_store": self.task_store}

    def _operator(self, **kwargs):
        return DbtCloudRunJobOperator(
            task_id=TASK_ID, dbt_cloud_conn_id=ACCOUNT_ID_CONN, job_id=JOB_ID, dag=self.dag, **kwargs
        )

    def _assert_run_xcoms(self, run_id, run_url):
        assert self.ti.xcom_push.call_args_list == [
            call(key="job_run_url", value=run_url),
            call(key="job_run_id", value=run_id),
        ]

    def test_fresh_submit_persists_run_id(self, mock_trigger, mock_wait):
        assert self._operator().execute(self.context) == RUN_ID

        mock_trigger.assert_called_once()
        mock_wait.assert_called_once()
        assert get_non_reserved_task_state_writes(self.task_store) == [call("dbt_cloud_job_run_id", RUN_ID)]
        self._assert_run_xcoms(RUN_ID, DEFAULT_ACCOUNT_JOB_RUN_RESPONSE["data"]["href"])

    @pytest.mark.parametrize(
        ("status", "waits"),
        [
            (DbtCloudJobRunStatus.QUEUED, True),
            (DbtCloudJobRunStatus.STARTING, True),
            (DbtCloudJobRunStatus.RUNNING, True),
            (DbtCloudJobRunStatus.SUCCESS, False),
        ],
    )
    def test_stored_run_is_reused(self, mock_trigger, mock_wait, requests_mock, status, waits):
        self.task_store.get.return_value = STORED_RUN_ID
        requests_mock.get(
            STORED_RUN_API_URL,
            json={"data": {"id": STORED_RUN_ID, "status": status.value, "href": STORED_RUN_URL}},
        )
        operator = self._operator()

        assert operator.execute(self.context) == STORED_RUN_ID

        mock_trigger.assert_not_called()
        assert mock_wait.called is waits
        assert get_non_reserved_task_state_writes(self.task_store) == []
        assert operator.run_id == STORED_RUN_ID
        self._assert_run_xcoms(STORED_RUN_ID, STORED_RUN_URL)

    @pytest.mark.parametrize(
        "response",
        [
            {
                "json": {
                    "data": {
                        "id": STORED_RUN_ID,
                        "status": DbtCloudJobRunStatus.ERROR.value,
                        "href": STORED_RUN_URL,
                    }
                }
            },
            {
                "json": {
                    "data": {
                        "id": STORED_RUN_ID,
                        "status": DbtCloudJobRunStatus.CANCELLED.value,
                        "href": STORED_RUN_URL,
                    }
                }
            },
            {"status_code": 404, "reason": "Not Found"},
        ],
        ids=["error", "cancelled", "not_found"],
    )
    def test_stored_run_not_reusable_submits_fresh(self, mock_trigger, mock_wait, requests_mock, response):
        self.task_store.get.return_value = STORED_RUN_ID
        requests_mock.get(STORED_RUN_API_URL, **response)

        assert self._operator().execute(self.context) == RUN_ID

        mock_trigger.assert_called_once()
        assert get_non_reserved_task_state_writes(self.task_store) == [call("dbt_cloud_job_run_id", RUN_ID)]
        self._assert_run_xcoms(RUN_ID, DEFAULT_ACCOUNT_JOB_RUN_RESPONSE["data"]["href"])

    def test_stored_errored_run_retries_from_failure(self, mock_trigger, mock_wait, requests_mock):
        self.ti.try_number = 2
        self.task_store.get.return_value = STORED_RUN_ID
        requests_mock.get(
            STORED_RUN_API_URL,
            json={
                "data": {
                    "id": STORED_RUN_ID,
                    "status": DbtCloudJobRunStatus.ERROR.value,
                    "href": STORED_RUN_URL,
                }
            },
        )

        assert self._operator(retry_from_failure=True).execute(self.context) == RUN_ID

        mock_trigger.assert_called_once()
        assert mock_trigger.call_args.kwargs["retry_from_failure"] is True
        assert get_non_reserved_task_state_writes(self.task_store) == [call("dbt_cloud_job_run_id", RUN_ID)]

    @patch.object(DbtCloudHook, "get_job_runs", autospec=True)
    def test_stored_run_takes_precedence_over_reuse_existing_run(
        self, mock_get_job_runs, mock_trigger, mock_wait, requests_mock
    ):
        self.ti.try_number = 2
        self.task_store.get.return_value = STORED_RUN_ID
        requests_mock.get(
            STORED_RUN_API_URL,
            json={
                "data": {
                    "id": STORED_RUN_ID,
                    "status": DbtCloudJobRunStatus.RUNNING.value,
                    "href": STORED_RUN_URL,
                }
            },
        )

        assert self._operator(reuse_existing_run=True).execute(self.context) == STORED_RUN_ID

        mock_get_job_runs.assert_not_called()
        mock_trigger.assert_not_called()
        mock_wait.assert_called_once()
        assert mock_wait.call_args.kwargs["run_id"] == STORED_RUN_ID

    def test_stored_run_lookup_error_fails_without_triggering(self, mock_trigger, mock_wait, requests_mock):
        self.task_store.get.return_value = STORED_RUN_ID
        requests_mock.get(STORED_RUN_API_URL, status_code=500, reason="Internal Server Error")

        with pytest.raises(AirflowException, match="^500:"):
            self._operator().execute(self.context)

        mock_trigger.assert_not_called()
        assert get_non_reserved_task_state_writes(self.task_store) == []

    @patch.object(DbtCloudRunJobOperator, "defer", autospec=True)
    @patch.object(
        DbtCloudHook, "get_job_run_status", autospec=True, return_value=DbtCloudJobRunStatus.RUNNING.value
    )
    def test_deferrable_fresh_run_defers_and_persists_run_id(
        self, mock_status, mock_defer, mock_trigger, mock_wait
    ):
        self._operator(deferrable=True).execute(self.context)

        mock_trigger.assert_called_once()
        mock_wait.assert_not_called()
        assert get_non_reserved_task_state_writes(self.task_store) == [call("dbt_cloud_job_run_id", RUN_ID)]
        assert mock_defer.call_args.kwargs["trigger"].run_id == RUN_ID

    @patch.object(DbtCloudRunJobOperator, "defer", autospec=True)
    @patch.object(
        DbtCloudHook, "get_job_run_status", autospec=True, return_value=DbtCloudJobRunStatus.RUNNING.value
    )
    def test_deferrable_reconnect_defers_on_stored_run(
        self, mock_status, mock_defer, mock_trigger, mock_wait, requests_mock
    ):
        self.task_store.get.return_value = STORED_RUN_ID
        requests_mock.get(
            STORED_RUN_API_URL,
            json={
                "data": {
                    "id": STORED_RUN_ID,
                    "status": DbtCloudJobRunStatus.RUNNING.value,
                    "href": STORED_RUN_URL,
                }
            },
        )

        self._operator(deferrable=True).execute(self.context)

        mock_trigger.assert_not_called()
        mock_wait.assert_not_called()
        assert get_non_reserved_task_state_writes(self.task_store) == []
        assert mock_defer.call_args.kwargs["trigger"].run_id == STORED_RUN_ID

    def test_durable_false_never_touches_task_state_store(self, mock_trigger, mock_wait):
        assert self._operator(durable=False).execute(self.context) == RUN_ID

        mock_trigger.assert_called_once()
        self.task_store.get.assert_not_called()
        assert get_non_reserved_task_state_writes(self.task_store) == []


class TestDbtCloudGetJobRunArtifactOperator:
    def setup_method(self):
        self.dag = DAG("test_dbt_cloud_get_artifact_op", schedule=None, start_date=DEFAULT_DATE)

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_artifact", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_get_json_artifact(self, mock_get_artifact, conn_id, account_id, tmp_path, monkeypatch):
        operator = DbtCloudGetJobRunArtifactOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            run_id=RUN_ID,
            account_id=account_id,
            path="path/to/my/manifest.json",
            dag=self.dag,
        )

        mock_get_artifact.return_value.json.return_value = {"data": "file contents"}
        with monkeypatch.context() as ctx:
            # Let's change current working directory to temp,
            # otherwise the output file will be created in the current working directory
            ctx.chdir(tmp_path)
            return_value = operator.execute(context={})

        mock_get_artifact.assert_called_once_with(
            ANY,
            run_id=RUN_ID,
            path="path/to/my/manifest.json",
            account_id=account_id,
            step=None,
        )

        assert operator.output_file_name == f"{RUN_ID}_path-to-my-manifest.json"
        assert os.path.exists(tmp_path / operator.output_file_name)
        assert return_value == operator.output_file_name

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_artifact", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_get_json_artifact_with_step(self, mock_get_artifact, conn_id, account_id, tmp_path, monkeypatch):
        operator = DbtCloudGetJobRunArtifactOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            run_id=RUN_ID,
            account_id=account_id,
            path="path/to/my/manifest.json",
            step=2,
            dag=self.dag,
        )

        mock_get_artifact.return_value.json.return_value = {"data": "file contents"}
        with monkeypatch.context() as ctx:
            # Let's change current working directory to temp,
            # otherwise the output file will be created in the current working directory
            ctx.chdir(tmp_path)
            return_value = operator.execute(context={})

        mock_get_artifact.assert_called_once_with(
            ANY,
            run_id=RUN_ID,
            path="path/to/my/manifest.json",
            account_id=account_id,
            step=2,
        )

        assert operator.output_file_name == f"{RUN_ID}_path-to-my-manifest.json"
        assert os.path.exists(tmp_path / operator.output_file_name)
        assert return_value == operator.output_file_name

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_artifact", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_get_text_artifact(self, mock_get_artifact, conn_id, account_id, tmp_path, monkeypatch):
        operator = DbtCloudGetJobRunArtifactOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            run_id=RUN_ID,
            account_id=account_id,
            path="path/to/my/model.sql",
            dag=self.dag,
        )

        mock_get_artifact.return_value.text = "file contents"
        with monkeypatch.context() as ctx:
            # Let's change current working directory to temp,
            # otherwise the output file will be created in the current working directory
            ctx.chdir(tmp_path)
            return_value = operator.execute(context={})

        mock_get_artifact.assert_called_once_with(
            ANY,
            run_id=RUN_ID,
            path="path/to/my/model.sql",
            account_id=account_id,
            step=None,
        )

        assert operator.output_file_name == f"{RUN_ID}_path-to-my-model.sql"
        assert os.path.exists(tmp_path / operator.output_file_name)
        assert return_value == operator.output_file_name

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_artifact", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_get_text_artifact_with_step(self, mock_get_artifact, conn_id, account_id, tmp_path, monkeypatch):
        operator = DbtCloudGetJobRunArtifactOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            run_id=RUN_ID,
            account_id=account_id,
            path="path/to/my/model.sql",
            step=2,
            dag=self.dag,
        )

        mock_get_artifact.return_value.text = "file contents"
        with monkeypatch.context() as ctx:
            # Let's change current working directory to temp,
            # otherwise the output file will be created in the current working directory
            ctx.chdir(tmp_path)
            return_value = operator.execute(context={})

        mock_get_artifact.assert_called_once_with(
            ANY,
            run_id=RUN_ID,
            path="path/to/my/model.sql",
            account_id=account_id,
            step=2,
        )

        assert operator.output_file_name == f"{RUN_ID}_path-to-my-model.sql"
        assert os.path.exists(tmp_path / operator.output_file_name)
        assert return_value == operator.output_file_name

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_artifact", autospec=True)
    def test_default_output_file_name_uses_rendered_path(self, mock_get_artifact, tmp_path, monkeypatch):
        # The default name flattens "/"->"-", so a templated path must resolve before that.
        operator = DbtCloudGetJobRunArtifactOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=ACCOUNT_ID_CONN,
            run_id=RUN_ID,
            path="{{ params.p }}",
            params={"p": "path/to/my/manifest.json"},
            dag=self.dag,
        )
        operator.render_template_fields({"params": {"p": "path/to/my/manifest.json"}})

        mock_get_artifact.return_value.json.return_value = {"data": "file contents"}
        with monkeypatch.context() as ctx:
            ctx.chdir(tmp_path)
            return_value = operator.execute(context={})

        assert operator.output_file_name == f"{RUN_ID}_path-to-my-manifest.json"
        assert return_value == operator.output_file_name

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.get_job_run_artifact", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
        ids=["default_account", "explicit_account"],
    )
    def test_get_artifact_with_specified_output_file(self, mock_get_artifact, conn_id, account_id, tmp_path):
        specified_output_file = (tmp_path / "run_results.json").as_posix()
        operator = DbtCloudGetJobRunArtifactOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            run_id=RUN_ID,
            account_id=account_id,
            path="run_results.json",
            dag=self.dag,
            output_file_name=specified_output_file,
        )

        mock_get_artifact.return_value.json.return_value = {"data": "file contents"}
        return_value = operator.execute(context={})

        mock_get_artifact.assert_called_once_with(
            ANY,
            run_id=RUN_ID,
            path="run_results.json",
            account_id=account_id,
            step=None,
        )

        assert operator.output_file_name == specified_output_file
        assert os.path.exists(operator.output_file_name)
        assert return_value == operator.output_file_name


class TestDbtCloudListJobsOperator:
    def setup_method(self):
        self.dag = DAG("test_dbt_cloud_list_jobs_op", schedule=None, start_date=DEFAULT_DATE)
        self.mock_ti = MagicMock(spec=TaskInstance)
        self.mock_context = {"ti": self.mock_ti}

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.list_jobs", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id"),
        [(ACCOUNT_ID_CONN, None), (NO_ACCOUNT_ID_CONN, ACCOUNT_ID)],
    )
    def test_execute_list_jobs(self, mock_list_jobs, conn_id, account_id):
        operator = DbtCloudListJobsOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            project_id=PROJECT_ID,
        )

        mock_list_jobs.return_value.json.return_value = {}
        operator.execute(context=self.mock_context)
        mock_list_jobs.assert_called_once_with(
            ANY, account_id=account_id, order_by=None, project_id=PROJECT_ID
        )


class TestDbtCloudListJobRunsOperator:
    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.list_job_runs", autospec=True)
    @pytest.mark.parametrize(
        ("conn_id", "account_id", "job_id"),
        [
            (ACCOUNT_ID_CONN, None, JOB_ID),
            (NO_ACCOUNT_ID_CONN, ACCOUNT_ID, JOB_ID),
            (DbtCloudHook.default_conn_name, None, None),
        ],
    )
    def test_execute_list_job_runs(self, mock_list_job_runs, conn_id, account_id, job_id):
        operator = DbtCloudListJobRunsOperator(
            task_id=TASK_ID,
            dbt_cloud_conn_id=conn_id,
            account_id=account_id,
            job_id=job_id,
        )

        mock_list_job_runs.return_value = [mock_response_json({"data": [{"id": 1}, {"id": 2}]})]

        result = operator.execute(context={})

        mock_list_job_runs.assert_called_once_with(
            ANY,
            account_id=account_id,
            include_related=None,
            job_definition_id=job_id,
            order_by=None,
        )

        assert result == [{"id": 1}, {"id": 2}]

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.list_job_runs", autospec=True)
    def test_execute_without_job_id(self, mock_list_job_runs):
        operator = DbtCloudListJobRunsOperator(task_id=TASK_ID)

        mock_list_job_runs.return_value = [mock_response_json({"data": [{"id": 1}, {"id": 2}]})]

        result = operator.execute(context={})

        mock_list_job_runs.assert_called_once_with(
            ANY,
            account_id=None,
            include_related=None,
            job_definition_id=None,
            order_by=None,
        )

        assert result == [{"id": 1}, {"id": 2}]

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.list_job_runs", autospec=True)
    @pytest.mark.parametrize(
        ("latest_only", "status_filter", "response_data", "expected"),
        [
            # latest_only=True, empty.
            (
                True,
                None,
                [],
                None,
            ),
            # status_filter and latest_only = True, empty.
            (
                True,
                10,
                [{"id": 1, "status": 20}],
                None,
            ),
            # status_filter and latest_only = False, empty.
            (
                False,
                10,
                [{"id": 1, "status": 20}],
                [],
            ),
            # status_filter single.
            (
                False,
                10,
                [{"id": 1, "status": 10}, {"id": 2, "status": 20}],
                [{"id": 1, "status": 10}],
            ),
            # status_filter multiple.
            (
                False,
                [10, 20],
                [
                    {"id": 1, "status": 10},
                    {"id": 2, "status": 20},
                    {"id": 3, "status": 30},
                ],
                [
                    {"id": 1, "status": 10},
                    {"id": 2, "status": 20},
                ],
            ),
            # latest_only and status_filter.
            (
                True,
                10,
                [
                    {"id": 1, "status": 20},
                    {"id": 2, "status": 10},
                    {"id": 3, "status": 10},
                ],
                {"id": 2, "status": 10},
            ),
            # "status" is string.
            (
                False,
                10,
                [{"id": 1, "status": "10"}, {"id": 2, "status": "20"}],
                [{"id": 1, "status": "10"}],
            ),
            # Missing status.
            (
                False,
                10,
                [{"id": 1}, {"id": 2, "status": 10}],
                [{"id": 2, "status": 10}],
            ),
            # 'None' status.
            (
                False,
                10,
                [{"id": 1, "status": None}, {"id": 2, "status": 10}],
                [{"id": 2, "status": 10}],
            ),
        ],
    )
    def test_execute_filtering_and_latest(
        self,
        mock_list_job_runs,
        latest_only,
        status_filter,
        response_data,
        expected,
    ):
        operator = DbtCloudListJobRunsOperator(
            task_id=TASK_ID,
            latest_only=latest_only,
            status_filter=status_filter,
        )

        mock_list_job_runs.return_value = (
            [mock_response_json({"data": response_data})] if response_data else []
        )

        result = operator.execute(context={})

        assert result == expected

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.list_job_runs", autospec=True)
    @pytest.mark.parametrize(
        ("latest_only", "order_by", "expected_order"),
        [
            (True, None, "-created_at"),
            (True, "-id", "-id"),  # user override should win
            (False, None, None),
        ],
    )
    def test_execute_order_by_behavior(
        self,
        mock_list_job_runs,
        latest_only,
        order_by,
        expected_order,
    ):
        operator = DbtCloudListJobRunsOperator(
            task_id=TASK_ID,
            latest_only=latest_only,
            order_by=order_by,
        )

        mock_list_job_runs.return_value = []

        operator.execute(context={})

        mock_list_job_runs.assert_called_once_with(
            ANY,
            account_id=None,
            include_related=None,
            job_definition_id=None,
            order_by=expected_order,
        )

    @patch("airflow.providers.dbt.cloud.hooks.dbt.DbtCloudHook.list_job_runs", autospec=True)
    def test_execute_multiple_pages(self, mock_list_job_runs):
        operator = DbtCloudListJobRunsOperator(task_id=TASK_ID)

        mock_list_job_runs.return_value = [
            mock_response_json({"data": [{"id": 1, "status": 10}]}),
            mock_response_json({"data": [{"id": 2, "status": 20}]}),
        ]

        result = operator.execute(context={})

        assert result == [
            {"id": 1, "status": 10},
            {"id": 2, "status": 20},
        ]
