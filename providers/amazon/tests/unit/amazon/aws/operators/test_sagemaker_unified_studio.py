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

from unittest.mock import Mock, call, patch

import pytest

from airflow.providers.amazon.aws.hooks.sagemaker_unified_studio import SageMakerNotebookHook
from airflow.providers.amazon.aws.operators.sagemaker_unified_studio import (
    SageMakerNotebookOperator,
)
from airflow.providers.amazon.aws.triggers.sagemaker_unified_studio import (
    SageMakerNotebookJobTrigger,
)
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred

from unit.amazon.aws.utils.test_deferral import expect_deferral_warning


class TestSageMakerNotebookOperator:
    def test_init(self):
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={
                "notebook_path": "tests/amazon/aws/operators/test_notebook.ipynb",
            },
            output_config={"output_format": "ipynb"},
        )

        assert operator.task_id == "test_id"
        assert operator.input_config == {
            "notebook_path": "tests/amazon/aws/operators/test_notebook.ipynb",
        }
        assert operator.output_config == {"output_format": "ipynb"}

    def test_init_with_domain_id_project_id_domain_region(self):
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "path/to/notebook.ipynb"},
            domain_id="dzd-example123456",
            project_id="proj-example123456",
            domain_region="us-east-1",
        )

        assert operator.domain_id == "dzd-example123456"
        assert operator.project_id == "proj-example123456"
        assert operator.domain_region == "us-east-1"

    def test_init_domain_params_default_to_none(self):
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "path/to/notebook.ipynb"},
        )

        assert operator.domain_id is None
        assert operator.project_id is None
        assert operator.domain_region is None

    def test_only_required_params_init(self):
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={
                "notebook_path": "tests/amazon/aws/operators/test_notebook.ipynb",
            },
        )
        assert isinstance(operator, SageMakerNotebookOperator)

    @patch(
        "airflow.providers.amazon.aws.operators.sagemaker_unified_studio.SageMakerNotebookHook", autospec=True
    )
    def test_execute_passes_domain_id_project_id_domain_region_to_hook(self, mock_notebook_hook):
        mock_hook_instance = mock_notebook_hook.return_value
        mock_hook_instance.start_notebook_execution.return_value = {
            "execution_id": "123456",
            "executionType": "test",
        }

        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "path/to/notebook.ipynb"},
            domain_id="dzd-example123456",
            project_id="proj-example123456",
            domain_region="us-west-2",
        )

        operator.execute({})

        mock_notebook_hook.assert_called_once_with(
            domain_id="dzd-example123456",
            project_id="proj-example123456",
            input_config={"input_path": "path/to/notebook.ipynb"},
            output_config={"output_formats": ["NOTEBOOK"]},
            execution_name="test_id",
            domain_region="us-west-2",
            compute={},
            termination_condition={},
            tags={},
            waiter_delay=10,
            waiter_max_attempts=1440,
        )

    @patch(
        "airflow.providers.amazon.aws.operators.sagemaker_unified_studio.SageMakerNotebookHook", autospec=True
    )
    def test_execute_passes_none_domain_params_to_hook(self, mock_notebook_hook):
        """When domain_id/project_id/domain_region are omitted, None is forwarded so the SDK resolves them."""
        mock_hook_instance = mock_notebook_hook.return_value
        mock_hook_instance.start_notebook_execution.return_value = {
            "execution_id": "123456",
            "executionType": "test",
        }

        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "path/to/notebook.ipynb"},
        )

        operator.execute({})

        call_kwargs = mock_notebook_hook.call_args[1]
        assert call_kwargs["domain_id"] is None
        assert call_kwargs["project_id"] is None
        assert call_kwargs["domain_region"] is None

    @patch(
        "airflow.providers.amazon.aws.operators.sagemaker_unified_studio.SageMakerNotebookHook", autospec=True
    )
    def test_execute_success(self, mock_notebook_hook):  # Mock the NotebookHook and its execute method
        mock_hook_instance = mock_notebook_hook.return_value
        mock_hook_instance.start_notebook_execution.return_value = {
            "execution_id": "123456",
            "executionType": "test",
        }

        # Create the operator
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "test_input_path"},
            output_config={"output_uri": "test_output_uri", "output_format": "ipynb"},
        )

        # Execute the operator
        operator.execute({})
        mock_hook_instance.start_notebook_execution.assert_called_once_with()
        mock_hook_instance.wait_for_execution_completion.assert_called_once_with("123456", {})

    @patch(
        "airflow.providers.amazon.aws.operators.sagemaker_unified_studio.SageMakerNotebookHook", autospec=True
    )
    def test_execute_failure_missing_input_config(self, mock_notebook_hook):
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={},
            output_config={"output_uri": "test_output_uri", "output_format": "ipynb"},
        )

        with pytest.raises(AirflowException, match="input_config is required"):
            operator.execute({})

        mock_notebook_hook.assert_not_called()

    @patch(
        "airflow.providers.amazon.aws.operators.sagemaker_unified_studio.SageMakerNotebookHook", autospec=True
    )
    def test_execute_failure_missing_input_path(self, mock_notebook_hook):
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"invalid_key": "test_input_path"},
            output_config={"output_uri": "test_output_uri", "output_format": "ipynb"},
        )

        with pytest.raises(AirflowException, match="input_path is a required field in the input_config"):
            operator.execute({})

        mock_notebook_hook.assert_not_called()

    @patch(
        "airflow.providers.amazon.aws.operators.sagemaker_unified_studio.SageMakerNotebookHook", autospec=True
    )
    def test_execute_with_wait_for_completion(self, mock_notebook_hook):
        # Mock the execute and job_completion methods of NotebookHook
        mock_hook_instance = mock_notebook_hook.return_value
        mock_hook_instance.start_notebook_execution.return_value = {
            "execution_id": "123456",
            "executionType": "test",
        }
        mock_hook_instance.wait_for_execution_completion.return_value = {"Status": "COMPLETED"}

        # Create the operator with wait_for_completion set to True
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "test_input_path"},
            output_config={"output_uri": "test_output_uri", "output_format": "ipynb"},
            wait_for_completion=True,
        )
        # Execute the operator
        operator.execute({})

        # Verify that execute and wait_for_execution_completion methods are called
        mock_hook_instance.start_notebook_execution.assert_called_once_with()
        mock_hook_instance.wait_for_execution_completion.assert_called_once_with("123456", {})

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    def test_execute_with_deferrable(self, wait_for_completion):
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "test_input_path"},
            output_config={"output_format": "ipynb"},
            wait_for_completion=wait_for_completion,
            deferrable=True,
        )

        hook = Mock(spec=SageMakerNotebookHook)
        hook.start_notebook_execution.return_value = {"execution_id": "123456"}
        operator.notebook_execution_hook = hook

        with expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion):
            with pytest.raises(TaskDeferred) as deferred:
                operator.execute({})

        trigger_call = deferred.value.trigger
        assert isinstance(trigger_call, SageMakerNotebookJobTrigger)
        assert trigger_call.execution_id == "123456"
        assert trigger_call.execution_name == "test_id"
        assert trigger_call.waiter_delay == 10
        event = {"status": "success", "execution_id": "123456", "files": None, "s3_path": None}
        ti = Mock(spec=["xcom_push"])
        assert operator.resume_execution(deferred.value.method_name, {"event": event}, {"ti": ti}) is None
        ti.xcom_push.assert_not_called()
        hook.start_notebook_execution.assert_called_once_with()
        hook.wait_for_execution_completion.assert_not_called()

    def test_resume_with_outputs(self):
        operator = SageMakerNotebookOperator(task_id="test_id", input_config={}, deferrable=True)
        ti = Mock(spec=["xcom_push"])
        event = {
            "status": "success",
            "execution_id": "123456",
            "files": [
                {"display_name": "result", "file_format": "html", "file_path": "s3://bucket/result.html"}
            ],
            "s3_path": "s3://bucket/",
        }

        assert operator.resume_execution("execute_complete", {"event": event}, {"ti": ti}) is None
        assert ti.xcom_push.call_args_list == [
            call(key="result.html", value="s3://bucket/result.html"),
            call(key="s3_path", value="s3://bucket/"),
        ]

    @pytest.mark.parametrize("error", ["Notebook failed", "Execution timed out"])
    def test_resume_failure(self, error):
        operator = SageMakerNotebookOperator(task_id="test_id", input_config={}, deferrable=True)
        event = {"status": "failed", "execution_id": "123456", "error": error}

        with pytest.raises(RuntimeError, match=error):
            operator.resume_execution("execute_complete", {"event": event}, {})

    def test_resume_missing_event(self):
        operator = SageMakerNotebookOperator(task_id="test_id", input_config={}, deferrable=True)
        with pytest.raises(AirflowException, match="event is None"):
            operator.resume_execution("execute_complete", {}, {})

    @patch(
        "airflow.providers.amazon.aws.operators.sagemaker_unified_studio.SageMakerNotebookHook", autospec=True
    )
    def test_execute_without_wait_for_completion(self, mock_notebook_hook):
        # Mock the execute method of NotebookHook
        mock_hook_instance = mock_notebook_hook.return_value
        mock_hook_instance.start_notebook_execution.return_value = {
            "execution_id": "123456",
            "executionType": "test",
        }

        # Create the operator with wait_for_completion set to False
        operator = SageMakerNotebookOperator(
            task_id="test_id",
            input_config={"input_path": "test_input_path"},
            output_config={"output_uri": "test_output_uri", "output_format": "ipynb"},
            wait_for_completion=False,
        )

        # Execute the operator
        operator.execute({})

        # Verify that execute and wait_for_execution_completion methods are called
        mock_hook_instance.start_notebook_execution.assert_called_once_with()
        mock_hook_instance.wait_for_execution_completion.assert_not_called()
