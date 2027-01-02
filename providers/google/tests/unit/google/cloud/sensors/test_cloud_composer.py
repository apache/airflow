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

import json
from datetime import UTC, datetime
from unittest import mock

import pytest
from requests import HTTPError

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.google.cloud.sensors.cloud_composer import (
    CloudComposerDAGRunSensor,
    CloudComposerExternalTaskSensor,
)
from airflow.providers.standard.exceptions import ExternalTaskFailedError

TEST_PROJECT_ID = "test_project_id"
TEST_OPERATION_NAME = "test_operation_name"
TEST_REGION = "region"
TEST_ENVIRONMENT_ID = "test_env_id"
TEST_COMPOSER_DAG_RUN_ID = "scheduled__2024-05-22T11:10:00+00:00"
TEST_DAG_RUNS_RESULT = lambda state, date_key, run_id_key: [
    {
        "dag_id": "test_dag_id",
        run_id_key: TEST_COMPOSER_DAG_RUN_ID,
        "state": state,
        date_key: "2024-05-22T11:10:00+00:00",
        "start_date": "2024-05-22T11:20:01.531988+00:00",
        "end_date": "2024-05-22T11:20:11.997479+00:00",
    }
]
TEST_EXEC_RESULT = lambda state, date_key: {
    "output": [{"line_number": 1, "content": json.dumps(TEST_DAG_RUNS_RESULT(state, date_key, "run_id"))}],
    "output_end": True,
    "exit_info": {"exit_code": 0, "error": ""},
}
TEST_GET_RESULT = lambda state, date_key: {
    "dag_runs": TEST_DAG_RUNS_RESULT(state, date_key, "dag_run_id"),
    "total_entries": 1,
}
TEST_COMPOSER_EXTERNAL_TASK_ID = "test_external_task_id"
TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID = "test_external_task_group_id"
TEST_TASK_INSTANCES_RESULT = lambda state, date_key, task_id: [
    {
        "task_id": task_id,
        "dag_id": "test_dag_id",
        "state": state,
        date_key: "2024-05-22T11:10:00+00:00",
        "start_date": "2024-05-22T11:20:01.531988+00:00",
        "end_date": "2024-05-22T11:20:11.997479+00:00",
    }
]
TEST_GET_TASK_INSTANCES_RESULT = lambda state, date_key, task_id: {
    "task_instances": TEST_TASK_INSTANCES_RESULT(state, date_key, task_id),
    "total_entries": 1,
}


class TestCloudComposerDAGRunSensor:
    @pytest.mark.parametrize("use_rest_api", [True, False])
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_wait_ready(self, mock_hook, composer_airflow_version, use_rest_api):
        mock_hook.return_value.wait_command_execution_result.return_value = TEST_EXEC_RESULT(
            "success", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )
        mock_hook.return_value.get_dag_runs.return_value = TEST_GET_RESULT(
            "success", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )
        with pytest.warns(AirflowProviderDeprecationWarning):
            task = CloudComposerDAGRunSensor(
                task_id="task-id",
                project_id=TEST_PROJECT_ID,
                region=TEST_REGION,
                environment_id=TEST_ENVIRONMENT_ID,
                composer_dag_id="test_dag_id",
                allowed_states=["success"],
                use_rest_api=use_rest_api,
            )
        task._composer_airflow_version = composer_airflow_version

        assert task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("use_rest_api", [True, False])
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_wait_not_ready(self, mock_hook, composer_airflow_version, use_rest_api):
        mock_hook.return_value.wait_command_execution_result.return_value = TEST_EXEC_RESULT(
            "running", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )
        mock_hook.return_value.get_dag_runs.return_value = TEST_GET_RESULT(
            "running", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )
        with pytest.warns(AirflowProviderDeprecationWarning):
            task = CloudComposerDAGRunSensor(
                task_id="task-id",
                project_id=TEST_PROJECT_ID,
                region=TEST_REGION,
                environment_id=TEST_ENVIRONMENT_ID,
                composer_dag_id="test_dag_id",
                allowed_states=["success"],
                use_rest_api=use_rest_api,
            )
        task._composer_airflow_version = composer_airflow_version

        assert not task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("use_rest_api", [True, False])
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_dag_runs_empty(self, mock_hook, composer_airflow_version, use_rest_api):
        mock_hook.return_value.wait_command_execution_result.return_value = {
            "output": [{"line_number": 1, "content": json.dumps([])}],
            "output_end": True,
            "exit_info": {"exit_code": 0, "error": ""},
        }
        mock_hook.return_value.get_dag_runs.return_value = {
            "dag_runs": [],
            "total_entries": 0,
        }
        with pytest.warns(AirflowProviderDeprecationWarning):
            task = CloudComposerDAGRunSensor(
                task_id="task-id",
                project_id=TEST_PROJECT_ID,
                region=TEST_REGION,
                environment_id=TEST_ENVIRONMENT_ID,
                composer_dag_id="test_dag_id",
                allowed_states=["success"],
                use_rest_api=use_rest_api,
            )
        task._composer_airflow_version = composer_airflow_version

        assert not task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("use_rest_api", [True, False])
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_composer_dag_run_id_wait_ready(self, mock_hook, composer_airflow_version, use_rest_api):
        mock_hook.return_value.wait_command_execution_result.return_value = TEST_EXEC_RESULT(
            "success", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )
        mock_hook.return_value.get_dag_run.return_value = TEST_DAG_RUNS_RESULT(
            "success", "execution_date" if composer_airflow_version < 3 else "logical_date", "dag_run_id"
        )[0]
        mock_hook.return_value.get_dag_runs.return_value = TEST_GET_RESULT(
            "success", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )

        with pytest.warns(AirflowProviderDeprecationWarning):
            task = CloudComposerDAGRunSensor(
                task_id="task-id",
                project_id=TEST_PROJECT_ID,
                region=TEST_REGION,
                environment_id=TEST_ENVIRONMENT_ID,
                composer_dag_id="test_dag_id",
                composer_dag_run_id=TEST_COMPOSER_DAG_RUN_ID,
                allowed_states=["success"],
                use_rest_api=use_rest_api,
            )
        task._composer_airflow_version = composer_airflow_version

        assert task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("use_rest_api", [True, False])
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_composer_dag_run_id_wait_not_ready(self, mock_hook, composer_airflow_version, use_rest_api):
        mock_hook.return_value.wait_command_execution_result.return_value = TEST_EXEC_RESULT(
            "running", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )
        mock_hook.return_value.get_dag_run.return_value = TEST_DAG_RUNS_RESULT(
            "running", "execution_date" if composer_airflow_version < 3 else "logical_date", "dag_run_id"
        )[0]
        mock_hook.return_value.get_dag_runs.return_value = TEST_GET_RESULT(
            "running", "execution_date" if composer_airflow_version < 3 else "logical_date"
        )

        with pytest.warns(AirflowProviderDeprecationWarning):
            task = CloudComposerDAGRunSensor(
                task_id="task-id",
                project_id=TEST_PROJECT_ID,
                region=TEST_REGION,
                environment_id=TEST_ENVIRONMENT_ID,
                composer_dag_id="test_dag_id",
                composer_dag_run_id=TEST_COMPOSER_DAG_RUN_ID,
                allowed_states=["success"],
                use_rest_api=use_rest_api,
            )
        task._composer_airflow_version = composer_airflow_version

        assert not task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize(
        ("composer_airflow_version", "date_key"), [(2, "execution_date"), (3, "logical_date")]
    )
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook", autospec=True)
    def test_requests_only_dag_runs_in_execution_range(self, mock_hook, composer_airflow_version, date_key):
        mock_hook.return_value.get_dag_runs.return_value = TEST_GET_RESULT("success", date_key)
        task = CloudComposerDAGRunSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_dag_id="test_dag_id",
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert task.poke(context={"logical_date": datetime(2024, 5, 23, tzinfo=UTC)})
        assert mock_hook.return_value.get_dag_runs.call_args.kwargs["query_parameters"] == {
            f"{date_key}_gte": "2024-05-22T00:00:00+00:00",
            f"{date_key}_lte": "2024-05-23T00:00:00+00:00",
        }

    @pytest.mark.parametrize(("state", "expected_result"), [("success", True), ("running", False)])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook", autospec=True)
    def test_composer_dag_run_id_requests_the_dag_run(self, mock_hook, state, expected_result):
        mock_hook.return_value.get_dag_run.return_value = TEST_DAG_RUNS_RESULT(
            state, "logical_date", "dag_run_id"
        )[0]
        task = CloudComposerDAGRunSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_dag_id="test_dag_id",
            composer_dag_run_id=TEST_COMPOSER_DAG_RUN_ID,
            allowed_states=["success"],
        )
        task._composer_airflow_version = 3

        assert task.poke(context={"logical_date": datetime(2024, 5, 23)}) is expected_result
        mock_hook.return_value.get_dag_runs.assert_not_called()

    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook", autospec=True)
    def test_composer_dag_run_id_unknown_dag_fails(self, mock_hook):
        mock_hook.return_value.get_dag_run.return_value = None
        mock_hook.return_value.get_dag_runs.side_effect = HTTPError("404 Client Error")
        task = CloudComposerDAGRunSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_dag_id="unknown_dag_id",
            composer_dag_run_id=TEST_COMPOSER_DAG_RUN_ID,
        )
        task._composer_airflow_version = 3

        with pytest.raises(HTTPError):
            task.poke(context={"logical_date": datetime(2024, 5, 23)})


class TestCloudComposerExternalTaskSensor:
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_wait_ready(self, mock_hook, composer_airflow_version):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "success",
            "execution_date" if composer_airflow_version < 3 else "logical_date",
            TEST_COMPOSER_EXTERNAL_TASK_ID,
        )

        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_wait_not_ready(self, mock_hook, composer_airflow_version):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "running",
            "execution_date" if composer_airflow_version < 3 else "logical_date",
            TEST_COMPOSER_EXTERNAL_TASK_ID,
        )

        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert not task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_task_instances_empty(self, mock_hook, composer_airflow_version):
        mock_hook.return_value.get_task_instances.return_value = {
            "task_instances": [],
            "total_entries": 0,
        }

        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert not task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_composer_external_task_id_wait_ready(self, mock_hook, composer_airflow_version):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "success",
            "execution_date" if composer_airflow_version < 3 else "logical_date",
            TEST_COMPOSER_EXTERNAL_TASK_ID,
        )

        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id=TEST_COMPOSER_EXTERNAL_TASK_ID,
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_composer_external_task_id_wait_not_ready(self, mock_hook, composer_airflow_version):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "running",
            "execution_date" if composer_airflow_version < 3 else "logical_date",
            TEST_COMPOSER_EXTERNAL_TASK_ID,
        )

        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id=TEST_COMPOSER_EXTERNAL_TASK_ID,
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert not task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_composer_external_task_group_id_wait_ready(self, mock_hook, composer_airflow_version):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "success",
            "execution_date" if composer_airflow_version < 3 else "logical_date",
            f"{TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID}.{TEST_COMPOSER_EXTERNAL_TASK_ID}",
        )

        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_group_id=TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID,
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_composer_external_task_group_id_wait_not_ready(self, mock_hook, composer_airflow_version):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "running",
            "execution_date" if composer_airflow_version < 3 else "logical_date",
            f"{TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID}.{TEST_COMPOSER_EXTERNAL_TASK_ID}",
        )

        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_group_id=TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID,
            allowed_states=["success"],
        )
        task._composer_airflow_version = composer_airflow_version

        assert not task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    def test_init_does_not_wrap_task_id_into_task_ids(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id=TEST_COMPOSER_EXTERNAL_TASK_ID,
        )

        assert task.composer_external_task_id == TEST_COMPOSER_EXTERNAL_TASK_ID
        assert task.composer_external_task_ids is None

    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_poke_wraps_task_id_into_task_ids(self, mock_hook):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "success",
            "logical_date",
            TEST_COMPOSER_EXTERNAL_TASK_ID,
        )
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id=TEST_COMPOSER_EXTERNAL_TASK_ID,
            allowed_states=["success"],
        )
        task._composer_airflow_version = 3

        context = {"logical_date": datetime(2024, 5, 23, 0, 0, 0)}
        assert task.poke(context=context)
        assert task.composer_external_task_ids == [TEST_COMPOSER_EXTERNAL_TASK_ID]
        assert task.poke(context=context)
        assert task.composer_external_task_ids == [TEST_COMPOSER_EXTERNAL_TASK_ID]

    def test_init_keeps_empty_task_ids_until_poke(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_ids=[],
        )

        assert task.composer_external_task_ids == []

    @mock.patch("airflow.providers.google.cloud.sensors.cloud_composer.CloudComposerHook")
    def test_poke_treats_empty_task_ids_as_unset(self, mock_hook):
        mock_hook.return_value.get_task_instances.return_value = TEST_GET_TASK_INSTANCES_RESULT(
            "success",
            "logical_date",
            TEST_COMPOSER_EXTERNAL_TASK_ID,
        )
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_ids=[],
            allowed_states=["success"],
        )
        task._composer_airflow_version = 3

        task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})
        assert task.composer_external_task_ids is None

    def test_task_id_and_task_ids_are_exclusive_after_render(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id=TEST_COMPOSER_EXTERNAL_TASK_ID,
            composer_external_task_ids=[TEST_COMPOSER_EXTERNAL_TASK_ID],
        )

        with pytest.raises(ValueError, match="Only one of `composer_external_task_id`"):
            task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    def test_empty_task_ids_list_normalizes_before_exclusivity_check(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_group_id=TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID,
            composer_external_task_ids=[],
        )

        assert task.composer_external_task_ids == []

        with (
            mock.patch.object(task, "_get_composer_airflow_version", return_value=3),
            mock.patch.object(task, "poke", return_value=True),
        ):
            task.execute(context={})

        assert task.composer_external_task_ids is None
        assert task.composer_external_task_group_id == TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID

    def test_empty_task_ids_use_dag_state_validation_after_normalize(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_ids=[],
            allowed_states=["up_for_retry"],
        )

        assert task.composer_external_task_ids == []
        with pytest.raises(ValueError, match="composer_external_task_id.*is `None`"):
            task.poke(context={"logical_date": datetime(2024, 5, 23, 0, 0, 0)})

    def test_templated_task_id_is_normalized_after_rendering(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id="{{ target_task_id }}",
        )

        assert task.composer_external_task_ids is None
        task.render_template_fields(context={"target_task_id": TEST_COMPOSER_EXTERNAL_TASK_ID})
        assert task.composer_external_task_id == TEST_COMPOSER_EXTERNAL_TASK_ID
        assert task.composer_external_task_ids is None

        with (
            mock.patch.object(task, "_get_composer_airflow_version", return_value=3),
            mock.patch.object(task, "poke", return_value=True),
        ):
            task.execute(context={})

        assert task.composer_external_task_ids == [TEST_COMPOSER_EXTERNAL_TASK_ID]

    def test_state_validation_uses_rendered_target(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id=lambda *, context, jinja_env: None,
            allowed_states=["up_for_retry"],
        )

        task.render_template_fields(context={})
        assert task.composer_external_task_id is None

        with pytest.raises(ValueError, match="composer_external_task_id.*is `None`"):
            task.execute(context={})

    def test_templated_empty_task_ids_do_not_conflict_with_task_group(self):
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_group_id=TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID,
            composer_external_task_ids=lambda *, context, jinja_env: [],
        )

        task.render_template_fields(context={})
        assert task.composer_external_task_ids == []

        with (
            mock.patch.object(task, "_get_composer_airflow_version", return_value=3),
            mock.patch.object(task, "poke", return_value=True),
        ):
            task.execute(context={})

        assert task.composer_external_task_ids is None
        assert task.composer_external_task_group_id == TEST_COMPOSER_EXTERNAL_TASK_GROUP_ID

    def test_execute_complete_normalizes_single_task_id_for_failed_event(self):
        """Deferrable resume hits execute_complete on a fresh instance; normalize first."""
        task = CloudComposerExternalTaskSensor(
            task_id="task-id",
            project_id=TEST_PROJECT_ID,
            region=TEST_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            composer_external_dag_id="test_dag_id",
            composer_external_task_id="task_a",
            deferrable=True,
        )

        assert task.composer_external_task_ids is None
        with pytest.raises(ExternalTaskFailedError):
            task.execute_complete(context={}, event={"status": "failed"})
        assert task.composer_external_task_ids == ["task_a"]
