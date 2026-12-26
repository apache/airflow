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

import datetime
from unittest import mock
from unittest.mock import ANY

import pytest
from botocore.exceptions import ClientError

from airflow.providers.amazon.aws.hooks.sagemaker import SageMakerHook
from airflow.providers.amazon.aws.operators import sagemaker
from airflow.providers.amazon.aws.operators.sagemaker import SageMakerEndpointOperator
from airflow.providers.amazon.aws.triggers.sagemaker import SageMakerTrigger
from airflow.providers.common.compat.sdk import AirflowException, TaskDeferred

from unit.amazon.aws.utils.test_deferral import expect_deferral_warning
from unit.amazon.aws.utils.test_template_fields import validate_template_fields

CREATE_MODEL_PARAMS: dict = {
    "ModelName": "model_name",
    "PrimaryContainer": {"Image": "image_name", "ModelDataUrl": "output_path"},
    "ExecutionRoleArn": "arn:aws:iam:role/test-role",
}
CREATE_ENDPOINT_CONFIG_PARAMS: dict = {
    "EndpointConfigName": "config_name",
    "ProductionVariants": [
        {
            "VariantName": "AllTraffic",
            "ModelName": "model_name",
            "InitialInstanceCount": "1",
            "InstanceType": "ml.c6g.xlarge",
        }
    ],
}
CREATE_ENDPOINT_PARAMS: dict = {"EndpointName": "endpoint_name", "EndpointConfigName": "config_name"}

CONFIG: dict = {
    "Model": CREATE_MODEL_PARAMS,
    "EndpointConfig": CREATE_ENDPOINT_CONFIG_PARAMS,
    "Endpoint": CREATE_ENDPOINT_PARAMS,
}

EXPECTED_INTEGER_FIELDS: list[list[str]] = [["EndpointConfig", "ProductionVariants", "InitialInstanceCount"]]


REGION_NAME = "eu-west-2"
VERIFY = False
BOTOCORE_CONFIG = {"read_timeout": 42}

MAX_INGESTION_TIME_CASES = [
    pytest.param(600, 30, 21, id="multiple-of-interval"),
    pytest.param(100, 30, 5, id="rounded-up"),
    pytest.param(20, 60, 2, id="shorter-than-interval"),
    pytest.param(60, 0, 61, id="no-delay"),
    pytest.param(None, 30, 1201, id="default-limit"),
]


class TestSageMakerEndpointOperator:
    def setup_method(self):
        self.sagemaker = SageMakerEndpointOperator(
            task_id="test_sagemaker_operator",
            config=CONFIG,
            wait_for_completion=False,
            check_interval=5,
            operation="create",
        )

    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "create_model", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint_config", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_integer_fields(self, serialize, mock_endpoint, mock_endpoint_config, mock_model, mock_client):
        mock_endpoint.return_value = {"EndpointArn": "test_arn", "ResponseMetadata": {"HTTPStatusCode": 200}}
        self.sagemaker.execute(None)
        assert self.sagemaker.integer_fields == EXPECTED_INTEGER_FIELDS
        for variant in self.sagemaker.config["EndpointConfig"]["ProductionVariants"]:
            assert variant["InitialInstanceCount"] == int(variant["InitialInstanceCount"])

    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "create_model", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint_config", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_execute(self, serialize, mock_endpoint, mock_endpoint_config, mock_model, mock_client):
        mock_endpoint.return_value = {"EndpointArn": "test_arn", "ResponseMetadata": {"HTTPStatusCode": 200}}

        self.sagemaker.execute(None)

        mock_model.assert_called_once_with(ANY, CREATE_MODEL_PARAMS)
        mock_endpoint_config.assert_called_once_with(ANY, CREATE_ENDPOINT_CONFIG_PARAMS)
        mock_endpoint.assert_called_once_with(ANY, CREATE_ENDPOINT_PARAMS, wait_for_completion=False)
        assert self.sagemaker.integer_fields == EXPECTED_INTEGER_FIELDS
        for variant in self.sagemaker.config["EndpointConfig"]["ProductionVariants"]:
            assert variant["InitialInstanceCount"] == int(variant["InitialInstanceCount"])

    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "create_model", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint_config", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    def test_execute_with_failure(self, mock_endpoint, mock_endpoint_config, mock_model, mock_client):
        mock_endpoint.return_value = {"EndpointArn": "test_arn", "ResponseMetadata": {"HTTPStatusCode": 404}}
        with pytest.raises(AirflowException):
            self.sagemaker.execute(None)

    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "create_model", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint_config", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    @mock.patch.object(SageMakerHook, "update_endpoint", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_execute_with_duplicate_endpoint_creation(
        self, serialize, mock_endpoint_update, mock_endpoint, mock_endpoint_config, mock_model, mock_client
    ):
        response = {
            "Error": {"Code": "ValidationException", "Message": "Cannot create already existing endpoint."}
        }
        mock_endpoint.side_effect = ClientError(error_response=response, operation_name="CreateEndpoint")
        mock_endpoint_update.return_value = {
            "EndpointArn": "test_arn",
            "ResponseMetadata": {"HTTPStatusCode": 200},
        }
        self.sagemaker.execute(None)

    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "create_model", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint_config", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    @mock.patch.object(SageMakerHook, "update_endpoint", autospec=True)
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    def test_execute_with_duplicate_endpoint_removes_tags(
        self,
        serialize,
        mock_endpoint_update,
        mock_endpoint_create,
        mock_endpoint_config,
        mock_model,
        mock_client,
    ):
        mock_endpoint_create.side_effect = ClientError(
            error_response={
                "Error": {
                    "Code": "ValidationException",
                    "Message": "Cannot create already existing endpoint.",
                }
            },
            operation_name="CreateEndpoint",
        )

        def _check_no_tags(_self, config, wait_for_completion):
            assert "Tags" not in config
            return {
                "EndpointArn": "test_arn",
                "ResponseMetadata": {"HTTPStatusCode": 200},
            }

        mock_endpoint_update.side_effect = _check_no_tags

        self.sagemaker.config["Endpoint"]["Tags"] = {"Key": "k", "Value": "v"}
        self.sagemaker.execute(None)

    @pytest.mark.parametrize("wait_for_completion", [True, False])
    @mock.patch.object(SageMakerHook, "create_model", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint_config", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    def test_deferred(self, mock_create_endpoint, _, __, wait_for_completion):
        self.sagemaker.deferrable = True
        self.sagemaker.wait_for_completion = wait_for_completion

        mock_create_endpoint.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

        with (
            expect_deferral_warning(deferrable=True, wait_for_completion=wait_for_completion),
            pytest.raises(TaskDeferred) as defer,
        ):
            self.sagemaker.execute(None)

        assert isinstance(defer.value.trigger, SageMakerTrigger)
        assert defer.value.trigger.job_name == "endpoint_name"
        assert defer.value.trigger.job_type == "endpoint"

    @mock.patch.object(SageMakerHook, "create_model", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint_config", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    def test_deferred_trigger_receives_hook_configuration(self, mock_create_endpoint, _, __):
        mock_create_endpoint.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}
        self.sagemaker.deferrable = True
        self.sagemaker.wait_for_completion = True
        self.sagemaker.region_name = REGION_NAME
        self.sagemaker.verify = VERIFY
        self.sagemaker.botocore_config = BOTOCORE_CONFIG

        with pytest.raises(TaskDeferred) as exc:
            self.sagemaker.execute(None)

        assert exc.value.trigger.region_name == REGION_NAME
        assert exc.value.trigger.verify == VERIFY
        assert exc.value.trigger.botocore_config == BOTOCORE_CONFIG

    @pytest.mark.parametrize(
        ("max_ingestion_time", "check_interval", "expected_attempts"), MAX_INGESTION_TIME_CASES
    )
    @mock.patch.object(sagemaker, "serialize", return_value="", autospec=True)
    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "get_waiter", autospec=True)
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    def test_wait_is_limited_by_max_ingestion_time(
        self,
        mock_create_endpoint,
        mock_get_waiter,
        _,
        __,
        max_ingestion_time,
        check_interval,
        expected_attempts,
    ):
        mock_create_endpoint.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

        SageMakerEndpointOperator(
            task_id="test_sagemaker_operator",
            config=CREATE_ENDPOINT_PARAMS,
            check_interval=check_interval,
            max_ingestion_time=max_ingestion_time,
            deferrable=False,
        ).execute(None)

        mock_get_waiter.assert_called_once_with(ANY, "endpoint_in_service")
        mock_get_waiter.return_value.wait.assert_called_once_with(
            EndpointName="endpoint_name",
            WaiterConfig={"Delay": check_interval, "MaxAttempts": expected_attempts},
        )

    @pytest.mark.parametrize(
        ("max_ingestion_time", "check_interval", "expected_attempts"), MAX_INGESTION_TIME_CASES
    )
    @mock.patch.object(SageMakerHook, "create_endpoint", autospec=True)
    def test_deferred_wait_is_limited_by_max_ingestion_time(
        self, mock_create_endpoint, max_ingestion_time, check_interval, expected_attempts
    ):
        mock_create_endpoint.return_value = {"ResponseMetadata": {"HTTPStatusCode": 200}}

        with pytest.raises(TaskDeferred) as exc:
            SageMakerEndpointOperator(
                task_id="test_sagemaker_operator",
                config=CREATE_ENDPOINT_PARAMS,
                check_interval=check_interval,
                max_ingestion_time=max_ingestion_time,
                deferrable=True,
            ).execute(None)

        assert exc.value.trigger.waiter_delay == check_interval
        assert exc.value.trigger.attempts == expected_attempts
        assert exc.value.timeout == datetime.timedelta(seconds=max_ingestion_time or 36000)

    def test_template_fields(self):
        validate_template_fields(self.sagemaker)
