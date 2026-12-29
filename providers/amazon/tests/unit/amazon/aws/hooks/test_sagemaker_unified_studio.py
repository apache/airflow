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

from unittest.mock import ANY, MagicMock, call, patch

import pytest
from sagemaker_studio.models.execution import ExecutionClient
from sagemaker_studio.sagemaker_studio_api import SageMakerStudioAPI

from airflow.models import TaskInstance
from airflow.providers.amazon.aws.hooks.sagemaker_unified_studio import (
    SageMakerNotebookHook,
)
from airflow.providers.common.compat.sdk import AirflowException
from airflow.utils.session import create_session


class TestSageMakerNotebookHook:
    @pytest.fixture(autouse=True)
    def setup(self):
        with patch(
            "airflow.providers.amazon.aws.hooks.sagemaker_unified_studio.SageMakerStudioAPI",
            autospec=True,
        ) as mock_sdk:
            self.execution_name = "test-execution"
            self.waiter_delay = 10
            sdk_instance = mock_sdk.return_value
            sdk_instance.execution_client = MagicMock(spec=ExecutionClient)
            sdk_instance.execution_client.start_execution.return_value = {
                "execution_id": "execution_id",
                "execution_name": "execution_name",
            }
            self.hook = SageMakerNotebookHook(
                input_config={
                    "input_path": "test-data/notebook/test_notebook.ipynb",
                    "input_params": {"key": "value"},
                },
                output_config={"output_formats": ["NOTEBOOK"]},
                execution_name=self.execution_name,
                waiter_delay=self.waiter_delay,
                compute={"instance_type": "ml.c4.2xlarge"},
            )

            self.hook._sagemaker_studio = mock_sdk
            self.files = [
                {"display_name": "file1.txt", "url": "http://example.com/file1.txt"},
                {"display_name": "file2.txt", "url": "http://example.com/file2.txt"},
            ]
            self.context = {
                "ti": MagicMock(spec=TaskInstance),
            }
            self.s3Path = "S3Path"
            yield

    def test_format_input_config(self):
        expected_config = {
            "notebook_config": {
                "input_path": "test-data/notebook/test_notebook.ipynb",
                "input_parameters": {"key": "value"},
            }
        }

        config = self.hook._format_start_execution_input_config()
        assert config == expected_config

    def test_format_output_config(self):
        expected_config = {
            "notebook_config": {
                "output_formats": ["NOTEBOOK"],
            }
        }

        config = self.hook._format_start_execution_output_config()
        assert config == expected_config

    def test_format_output_config_default(self):
        no_output_config_hook = SageMakerNotebookHook(
            input_config={
                "input_path": "test-data/notebook/test_notebook.ipynb",
                "input_params": {"key": "value"},
            },
            execution_name=self.execution_name,
            waiter_delay=self.waiter_delay,
        )

        no_output_config_hook._sagemaker_studio = self.hook._sagemaker_studio
        expected_config = {"notebook_config": {"output_formats": ["NOTEBOOK"]}}

        config = no_output_config_hook._format_start_execution_output_config()
        assert config == expected_config

    def test_start_notebook_execution(self):
        self.hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)
        self.hook._sagemaker_studio.execution_client = MagicMock(spec=ExecutionClient)

        self.hook._sagemaker_studio.execution_client.start_execution.return_value = {"executionId": "123456"}
        result = self.hook.start_notebook_execution()
        assert result == {"executionId": "123456"}
        self.hook._sagemaker_studio.execution_client.start_execution.assert_called_once()

    @patch("time.sleep", return_value=None, autospec=True)  # To avoid actual sleep during tests
    def test_wait_for_execution_completion(self, mock_sleep):
        execution_id = "123456"
        self.hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)
        self.hook._sagemaker_studio.execution_client = MagicMock(spec=ExecutionClient)
        self.hook._sagemaker_studio.execution_client.get_execution.return_value = {"status": "COMPLETED"}

        result = self.hook.wait_for_execution_completion(execution_id, {})
        assert result == {"Status": "COMPLETED", "ExecutionId": execution_id}
        self.hook._sagemaker_studio.execution_client.get_execution.assert_called()
        mock_sleep.assert_called_once()

    @patch("time.sleep", return_value=None, autospec=True)
    def test_wait_for_execution_completion_failed(self, mock_sleep):
        execution_id = "123456"
        self.hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)
        self.hook._sagemaker_studio.execution_client = MagicMock(spec=ExecutionClient)
        self.hook._sagemaker_studio.execution_client.get_execution.return_value = {
            "status": "FAILED",
            "error_details": {"error_message": "Execution failed"},
        }

        with pytest.raises(AirflowException, match="Execution failed"):
            self.hook.wait_for_execution_completion(execution_id, self.context)

    def test_handle_in_progress_state(self):
        execution_id = "123456"
        states = ["IN_PROGRESS", "STOPPING"]

        for status in states:
            result = self.hook._handle_state(execution_id, status, None)
            assert result is None

    def test_handle_finished_state(self):
        execution_id = "123456"
        states = ["COMPLETED"]

        for status in states:
            result = self.hook._handle_state(execution_id, status, None)
            assert result == {"Status": status, "ExecutionId": execution_id}

    def test_handle_failed_state(self):
        execution_id = "123456"
        status = "FAILED"
        error_message = "Execution failed"
        with pytest.raises(AirflowException, match=error_message):
            self.hook._handle_state(execution_id, status, error_message)

        status = "STOPPED"
        error_message = ""
        with pytest.raises(AirflowException, match=f"Execution {execution_id} ended with status {status}"):
            self.hook._handle_state(execution_id, status, error_message)

    def test_handle_unexpected_state(self):
        execution_id = "123456"
        status = "PENDING"
        error_message = f"Execution {execution_id} ended with status {status}"
        with pytest.raises(AirflowException, match=error_message):
            self.hook._handle_state(execution_id, status, error_message)

    @pytest.mark.db_test
    @patch(
        "airflow.providers.amazon.aws.hooks.sagemaker_unified_studio.SageMakerNotebookHook._set_xcom_files",
        autospec=True,
    )
    def test_set_xcom_files(self, mock_set_xcom_files):
        with create_session():
            self.hook._set_xcom_files(self.files, self.context)
        expected_call = call(self.files, self.context)
        mock_set_xcom_files.assert_called_once_with(ANY, *expected_call.args, **expected_call.kwargs)

    def test_set_xcom_files_negative_missing_context(self):
        # When context is empty, _set_xcom_files returns early without raising
        self.hook._set_xcom_files(self.files, {})

    @pytest.mark.db_test
    @patch(
        "airflow.providers.amazon.aws.hooks.sagemaker_unified_studio.SageMakerNotebookHook._set_xcom_s3_path",
        autospec=True,
    )
    def test_set_xcom_s3_path(self, mock_set_xcom_s3_path):
        with create_session():
            self.hook._set_xcom_s3_path(self.s3Path, self.context)
        expected_call = call(self.s3Path, self.context)
        mock_set_xcom_s3_path.assert_called_once_with(ANY, *expected_call.args, **expected_call.kwargs)

    def test_set_xcom_s3_path_negative_missing_context(self):
        # When context is empty, _set_xcom_s3_path returns early without raising
        self.hook._set_xcom_s3_path(self.s3Path, {})

    def test_start_notebook_execution_custom_compute(self):
        """Test that custom compute config is used when provided."""
        custom_compute = {"instance_type": "ml.c5.xlarge", "volume_size_in_gb": 50}
        hook_with_compute = SageMakerNotebookHook(
            input_config={
                "input_path": "test-data/notebook/test_notebook.ipynb",
                "input_params": {"key": "value"},
            },
            output_config={"output_formats": ["NOTEBOOK"]},
            execution_name="test-execution",
            waiter_delay=10,
            compute=custom_compute,
        )
        hook_with_compute._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)
        hook_with_compute._sagemaker_studio.execution_client = MagicMock(spec=ExecutionClient)
        hook_with_compute._sagemaker_studio.execution_client.start_execution.return_value = {
            "executionId": "123456"
        }

        hook_with_compute.start_notebook_execution()

        call_kwargs = hook_with_compute._sagemaker_studio.execution_client.start_execution.call_args[1]
        assert call_kwargs["compute"] == custom_compute

    def test_init_with_domain_id_project_id_domain_region(self):
        """Test that domain_id, project_id, and domain_region are stored on the hook."""
        hook = SageMakerNotebookHook(
            execution_name="test-execution",
            input_config={"input_path": "path/to/notebook.ipynb"},
            domain_id="dzd-example123456",
            project_id="proj-example123456",
            domain_region="us-east-1",
        )
        hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)

        assert hook.domain_id == "dzd-example123456"
        assert hook.project_id == "proj-example123456"
        assert hook.domain_region == "us-east-1"

    def test_init_domain_params_default_to_none(self):
        """When domain params are not provided they default to None so the SDK can resolve them."""
        hook = SageMakerNotebookHook(
            execution_name="test-execution",
            input_config={"input_path": "path/to/notebook.ipynb"},
        )
        hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)

        assert hook.domain_id is None
        assert hook.project_id is None
        assert hook.domain_region is None

    def test_start_notebook_execution_includes_domain_id_and_project_id(self):
        """domain_id and project_id are always forwarded to start_execution."""
        hook = SageMakerNotebookHook(
            execution_name="test-execution",
            input_config={"input_path": "path/to/notebook.ipynb"},
            domain_id="dzd-example123456",
            project_id="proj-example123456",
        )
        hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)
        hook._sagemaker_studio.execution_client = MagicMock(spec=ExecutionClient)
        hook._sagemaker_studio.execution_client.start_execution.return_value = {"execution_id": "abc"}

        hook.start_notebook_execution()

        call_kwargs = hook._sagemaker_studio.execution_client.start_execution.call_args[1]
        assert call_kwargs["domain_id"] == "dzd-example123456"
        assert call_kwargs["project_id"] == "proj-example123456"

    def test_start_notebook_execution_includes_domain_region_when_provided(self):
        """domain_region is conditionally added to start_execution params only when set."""
        hook = SageMakerNotebookHook(
            execution_name="test-execution",
            input_config={"input_path": "path/to/notebook.ipynb"},
            domain_region="eu-west-1",
        )
        hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)
        hook._sagemaker_studio.execution_client = MagicMock(spec=ExecutionClient)
        hook._sagemaker_studio.execution_client.start_execution.return_value = {"execution_id": "abc"}

        hook.start_notebook_execution()

        call_kwargs = hook._sagemaker_studio.execution_client.start_execution.call_args[1]
        assert call_kwargs["domain_region"] == "eu-west-1"

    def test_start_notebook_execution_omits_domain_region_when_not_provided(self):
        """domain_region must NOT appear in start_execution params when it is None."""
        hook = SageMakerNotebookHook(
            execution_name="test-execution",
            input_config={"input_path": "path/to/notebook.ipynb"},
        )
        hook._sagemaker_studio = MagicMock(spec=SageMakerStudioAPI)
        hook._sagemaker_studio.execution_client = MagicMock(spec=ExecutionClient)
        hook._sagemaker_studio.execution_client.start_execution.return_value = {"execution_id": "abc"}

        hook.start_notebook_execution()

        call_kwargs = hook._sagemaker_studio.execution_client.start_execution.call_args[1]
        assert "domain_region" not in call_kwargs
