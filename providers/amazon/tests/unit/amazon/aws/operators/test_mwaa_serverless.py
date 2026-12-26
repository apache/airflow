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
from botocore.exceptions import ClientError

from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.operators.mwaa_serverless import (
    MwaaServerlessCreateWorkflowOperator,
    MwaaServerlessDeleteWorkflowOperator,
    MwaaServerlessStartWorkflowRunOperator,
    MwaaServerlessStopWorkflowRunOperator,
    MwaaServerlessUpdateWorkflowOperator,
)

from unit.amazon.aws.utils.boto_specs import get_client_class
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

WORKFLOW_ARN = "arn:aws:mwaa-serverless:us-east-1:123456789012:workflow/test-workflow"
RUN_ID = "run-abc123"
ENVIRONMENT_VARIABLES = {"ENV": "prod", "LOG_LEVEL": "INFO"}


class TestMwaaServerlessStartWorkflowRunOperator:
    def setup_method(self):
        self.operator = MwaaServerlessStartWorkflowRunOperator(
            task_id="start_workflow",
            workflow_arn=WORKFLOW_ARN,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute(self, mock_conn):
        mock_conn.start_workflow_run.return_value = {
            "RunId": RUN_ID,
            "Status": "STARTING",
        }

        result = self.operator.execute({})

        mock_conn.start_workflow_run.assert_called_once_with(WorkflowArn=WORKFLOW_ARN)
        assert result == RUN_ID

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_overrides(self, mock_conn):
        op = MwaaServerlessStartWorkflowRunOperator(
            task_id="start_workflow",
            workflow_arn=WORKFLOW_ARN,
            override_parameters={"bucket": "my-bucket"},
            workflow_version="2",
        )
        mock_conn.start_workflow_run.return_value = {
            "RunId": RUN_ID,
            "Status": "STARTING",
        }

        result = op.execute({})

        mock_conn.start_workflow_run.assert_called_once_with(
            WorkflowArn=WORKFLOW_ARN,
            OverrideParameters={"bucket": "my-bucket"},
            WorkflowVersion="2",
        )
        assert result == RUN_ID

    def test_template_fields(self):
        validate_template_fields(self.operator)


WORKFLOW_NAME = "test-workflow"
WORKFLOW_ARN = "arn:aws:mwaa-serverless:us-east-1:123456789012:workflow/test-workflow"
S3_LOCATION = {"Bucket": "test-bucket", "ObjectKey": "workflow.yaml"}
CODE = {"S3Location": {"Bucket": "test-bucket", "ObjectKey": "code/my_package.zip"}}
ROLE_ARN = "arn:aws:iam::123456789012:role/test-role"
CREATE_WORKFLOW_KWARGS = {
    "NetworkConfiguration": {
        "SubnetIds": ["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"],
        "SecurityGroupIds": ["sg-0123456789abcdef0"],
    },
    "LoggingConfiguration": {"LogGroupName": "/aws/mwaa-serverless/test-workflow"},
    "EncryptionConfiguration": {"Type": "AWS_MANAGED_KEY"},
    "EngineVersion": 1,
    "TriggerMode": "manual_only",
    "ClientToken": "test-client-token",
}
UPDATE_WORKFLOW_KWARGS = {
    "NetworkConfiguration": {
        "SubnetIds": ["subnet-0123456789abcdef0", "subnet-0fedcba9876543210"],
        "SecurityGroupIds": ["sg-0123456789abcdef0"],
    },
    "LoggingConfiguration": {"LogGroupName": "/aws/mwaa-serverless/test-workflow"},
    "EngineVersion": 1,
    "TriggerMode": "manual_only",
}


class TestMwaaServerlessCreateWorkflowOperator:
    def setup_method(self):
        self.operator = MwaaServerlessCreateWorkflowOperator(
            task_id="create_workflow",
            workflow_name=WORKFLOW_NAME,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute(self, mock_conn):
        mock_conn.create_workflow.return_value = {"WorkflowArn": WORKFLOW_ARN}

        result = self.operator.execute({})

        mock_conn.create_workflow.assert_called_once_with(
            Name=WORKFLOW_NAME,
            DefinitionS3Location=S3_LOCATION,
            RoleArn=ROLE_ARN,
        )
        assert result == WORKFLOW_ARN

    @mock.patch.object(AwsBaseHook, "account_id", "123456789012")
    @mock.patch.object(AwsBaseHook, "conn_region_name", "us-east-1")
    @mock.patch.object(AwsBaseHook, "conn_partition", "aws")
    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_skip_existing(self, mock_conn):
        mock_conn.create_workflow.side_effect = ClientError(
            {
                "Error": {"Code": "ConflictException", "Message": "Already exists"},
                "ResourceId": "test-workflow-aBcDeFgHiJ",
                "ResourceType": "Workflow",
            },
            "CreateWorkflow",
        )

        result = self.operator.execute({})
        assert result == "arn:aws:airflow-serverless:us-east-1:123456789012:workflow/test-workflow-aBcDeFgHiJ"

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_fail_on_conflict(self, mock_conn):
        op = MwaaServerlessCreateWorkflowOperator(
            task_id="create_workflow",
            workflow_name=WORKFLOW_NAME,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
            if_exists="fail",
        )
        mock_conn.create_workflow.side_effect = ClientError(
            {"Error": {"Code": "ConflictException", "Message": "Already exists"}},
            "CreateWorkflow",
        )

        with pytest.raises(ClientError, match="ConflictException"):
            op.execute({})

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_code_version_id(self, mock_conn):
        code = {"S3Location": {**CODE["S3Location"], "VersionId": "abc123"}}
        op = MwaaServerlessCreateWorkflowOperator(
            task_id="create_workflow",
            workflow_name=WORKFLOW_NAME,
            definition_s3_location=S3_LOCATION,
            code=code,
            role_arn=ROLE_ARN,
        )
        mock_conn.create_workflow.return_value = {"WorkflowArn": WORKFLOW_ARN}

        result = op.execute({})

        mock_conn.create_workflow.assert_called_once_with(
            Name=WORKFLOW_NAME, DefinitionS3Location=S3_LOCATION, Code=code, RoleArn=ROLE_ARN
        )
        assert result == WORKFLOW_ARN

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_create_workflow_kwargs(self, mock_conn):
        op = MwaaServerlessCreateWorkflowOperator(
            task_id="create_workflow",
            workflow_name=WORKFLOW_NAME,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
            create_workflow_kwargs=CREATE_WORKFLOW_KWARGS,
        )
        mock_conn.create_workflow.return_value = {"WorkflowArn": WORKFLOW_ARN}

        result = op.execute({})

        mock_conn.create_workflow.assert_called_once_with(
            Name=WORKFLOW_NAME,
            DefinitionS3Location=S3_LOCATION,
            RoleArn=ROLE_ARN,
            **CREATE_WORKFLOW_KWARGS,
        )
        assert result == WORKFLOW_ARN

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_environment_variables(self, mock_conn):
        op = MwaaServerlessCreateWorkflowOperator(
            task_id="create_workflow",
            workflow_name=WORKFLOW_NAME,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
            environment_variables=ENVIRONMENT_VARIABLES,
        )
        mock_conn.create_workflow.return_value = {"WorkflowArn": WORKFLOW_ARN}

        result = op.execute({})

        mock_conn.create_workflow.assert_called_once_with(
            Name=WORKFLOW_NAME,
            DefinitionS3Location=S3_LOCATION,
            RoleArn=ROLE_ARN,
            Environment={"Variables": ENVIRONMENT_VARIABLES},
        )
        assert result == WORKFLOW_ARN

    def test_template_fields(self):
        validate_template_fields(self.operator)


class TestMwaaServerlessUpdateWorkflowOperator:
    def setup_method(self):
        self.operator = MwaaServerlessUpdateWorkflowOperator(
            task_id="update_workflow",
            workflow_arn=WORKFLOW_ARN,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute(self, mock_conn):
        mock_conn.update_workflow.return_value = {
            "WorkflowArn": WORKFLOW_ARN,
            "WorkflowVersion": "abc123",
            "ModifiedAt": "2026-05-12T00:00:00Z",
        }

        result = self.operator.execute({})

        mock_conn.update_workflow.assert_called_once_with(
            WorkflowArn=WORKFLOW_ARN,
            DefinitionS3Location=S3_LOCATION,
            RoleArn=ROLE_ARN,
        )
        assert result == WORKFLOW_ARN

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_description(self, mock_conn):
        op = MwaaServerlessUpdateWorkflowOperator(
            task_id="update_workflow",
            workflow_arn=WORKFLOW_ARN,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
            description="Updated workflow",
        )
        mock_conn.update_workflow.return_value = {
            "WorkflowArn": WORKFLOW_ARN,
            "WorkflowVersion": "def456",
            "ModifiedAt": "2026-05-12T00:00:00Z",
        }

        result = op.execute({})

        mock_conn.update_workflow.assert_called_once_with(
            WorkflowArn=WORKFLOW_ARN,
            DefinitionS3Location=S3_LOCATION,
            RoleArn=ROLE_ARN,
            Description="Updated workflow",
        )
        assert result == WORKFLOW_ARN

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    @pytest.mark.parametrize("environment_variables", [ENVIRONMENT_VARIABLES, {}])
    def test_execute_with_environment_variables(self, mock_conn, environment_variables):
        op = MwaaServerlessUpdateWorkflowOperator(
            task_id="update_workflow",
            workflow_arn=WORKFLOW_ARN,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
            environment_variables=environment_variables,
        )
        mock_conn.update_workflow.return_value = {
            "WorkflowArn": WORKFLOW_ARN,
            "WorkflowVersion": "ghi789",
            "ModifiedAt": "2026-05-12T00:00:00Z",
        }

        result = op.execute({})

        mock_conn.update_workflow.assert_called_once_with(
            WorkflowArn=WORKFLOW_ARN,
            DefinitionS3Location=S3_LOCATION,
            RoleArn=ROLE_ARN,
            Environment={"Variables": environment_variables},
        )
        assert result == WORKFLOW_ARN

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_not_found(self, mock_conn):
        mock_conn.update_workflow.side_effect = ClientError(
            {"Error": {"Code": "ResourceNotFoundException", "Message": "not found"}}, "UpdateWorkflow"
        )

        with pytest.raises(ClientError):
            self.operator.execute({})

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_code(self, mock_conn):
        op = MwaaServerlessUpdateWorkflowOperator(
            task_id="update_workflow",
            workflow_arn=WORKFLOW_ARN,
            definition_s3_location=S3_LOCATION,
            code=CODE,
            role_arn=ROLE_ARN,
        )
        mock_conn.update_workflow.return_value = {
            "WorkflowArn": WORKFLOW_ARN,
            "WorkflowVersion": "abc123",
            "ModifiedAt": "2026-05-12T00:00:00Z",
        }

        result = op.execute({})

        mock_conn.update_workflow.assert_called_once_with(
            WorkflowArn=WORKFLOW_ARN,
            DefinitionS3Location=S3_LOCATION,
            Code=CODE,
            RoleArn=ROLE_ARN,
        )
        assert result == WORKFLOW_ARN

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_update_workflow_kwargs(self, mock_conn):
        op = MwaaServerlessUpdateWorkflowOperator(
            task_id="update_workflow",
            workflow_arn=WORKFLOW_ARN,
            definition_s3_location=S3_LOCATION,
            role_arn=ROLE_ARN,
            update_workflow_kwargs=UPDATE_WORKFLOW_KWARGS,
        )
        mock_conn.update_workflow.return_value = {
            "WorkflowArn": WORKFLOW_ARN,
            "WorkflowVersion": "abc123",
            "ModifiedAt": "2026-05-12T00:00:00Z",
        }

        result = op.execute({})

        mock_conn.update_workflow.assert_called_once_with(
            WorkflowArn=WORKFLOW_ARN,
            DefinitionS3Location=S3_LOCATION,
            RoleArn=ROLE_ARN,
            **UPDATE_WORKFLOW_KWARGS,
        )
        assert result == WORKFLOW_ARN

    def test_template_fields(self):
        validate_template_fields(self.operator)


class TestMwaaServerlessDeleteWorkflowOperator:
    def setup_method(self):
        self.operator = MwaaServerlessDeleteWorkflowOperator(
            task_id="delete_workflow",
            workflow_arn=WORKFLOW_ARN,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute(self, mock_conn):
        mock_conn.delete_workflow.return_value = {"WorkflowArn": WORKFLOW_ARN}

        result = self.operator.execute({})

        mock_conn.delete_workflow.assert_called_once_with(WorkflowArn=WORKFLOW_ARN)
        assert result is None

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_with_version(self, mock_conn):
        op = MwaaServerlessDeleteWorkflowOperator(
            task_id="delete_workflow",
            workflow_arn=WORKFLOW_ARN,
            workflow_version="abc123def456abc123def456abc123de",
        )
        mock_conn.delete_workflow.return_value = {
            "WorkflowArn": WORKFLOW_ARN,
            "WorkflowVersion": "abc123def456abc123def456abc123de",
        }

        result = op.execute({})

        mock_conn.delete_workflow.assert_called_once_with(
            WorkflowArn=WORKFLOW_ARN,
            WorkflowVersion="abc123def456abc123def456abc123de",
        )
        assert result is None

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_not_found(self, mock_conn):
        mock_conn.delete_workflow.side_effect = ClientError(
            {"Error": {"Code": "ResourceNotFoundException", "Message": "not found"}}, "DeleteWorkflow"
        )

        with pytest.raises(ClientError, match="ResourceNotFoundException"):
            self.operator.execute({})

    def test_template_fields(self):
        validate_template_fields(self.operator)


class TestMwaaServerlessStopWorkflowRunOperator:
    def setup_method(self):
        self.operator = MwaaServerlessStopWorkflowRunOperator(
            task_id="stop_run",
            workflow_arn=WORKFLOW_ARN,
            run_id=RUN_ID,
        )

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute(self, mock_conn):
        mock_conn.stop_workflow_run.return_value = {
            "WorkflowArn": WORKFLOW_ARN,
            "RunId": RUN_ID,
            "Status": "STOPPING",
        }

        result = self.operator.execute({})

        mock_conn.stop_workflow_run.assert_called_once_with(WorkflowArn=WORKFLOW_ARN, RunId=RUN_ID)
        assert result == "STOPPING"

    @mock.patch.object(AwsBaseHook, "conn", spec=get_client_class("mwaa-serverless"))
    def test_execute_not_found(self, mock_conn):
        from botocore.exceptions import ClientError

        mock_conn.stop_workflow_run.side_effect = ClientError(
            {"Error": {"Code": "ResourceNotFoundException", "Message": "not found"}}, "StopWorkflowRun"
        )

        with pytest.raises(ClientError):
            self.operator.execute({})

    def test_template_fields(self):
        validate_template_fields(self.operator)
