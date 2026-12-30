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
from unittest.mock import ANY

import pytest

from airflow.providers.amazon.aws.hooks.sagemaker import SageMakerHook
from airflow.providers.amazon.aws.sensors.sagemaker import SageMakerEndpointSensor
from airflow.providers.common.compat.sdk import AirflowException

DESCRIBE_ENDPOINT_CREATING_RESPONSE = {
    "EndpointStatus": "Creating",
    "ResponseMetadata": {
        "HTTPStatusCode": 200,
    },
}
DESCRIBE_ENDPOINT_INSERVICE_RESPONSE = {
    "EndpointStatus": "InService",
    "ResponseMetadata": {
        "HTTPStatusCode": 200,
    },
}

DESCRIBE_ENDPOINT_FAILED_RESPONSE = {
    "EndpointStatus": "Failed",
    "ResponseMetadata": {
        "HTTPStatusCode": 200,
    },
    "FailureReason": "Unknown",
}

DESCRIBE_ENDPOINT_UPDATING_RESPONSE = {
    "EndpointStatus": "Updating",
    "ResponseMetadata": {
        "HTTPStatusCode": 200,
    },
}


class TestSageMakerEndpointSensor:
    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_endpoint", autospec=True)
    def test_sensor_with_failure(self, mock_describe, mock_get_conn):
        mock_describe.side_effect = [DESCRIBE_ENDPOINT_FAILED_RESPONSE]
        sensor = SageMakerEndpointSensor(
            task_id="test_task", poke_interval=1, aws_conn_id="aws_test", endpoint_name="test_job_name"
        )
        with pytest.raises(AirflowException):
            sensor.execute(None)
        mock_describe.assert_called_once_with(ANY, "test_job_name")

    @mock.patch.object(SageMakerHook, "get_conn", autospec=True)
    @mock.patch.object(SageMakerHook, "__init__", autospec=True)
    @mock.patch.object(SageMakerHook, "describe_endpoint", autospec=True)
    def test_sensor(self, mock_describe, hook_init, mock_get_conn):
        hook_init.return_value = None

        mock_describe.side_effect = [
            DESCRIBE_ENDPOINT_CREATING_RESPONSE,
            DESCRIBE_ENDPOINT_UPDATING_RESPONSE,
            DESCRIBE_ENDPOINT_INSERVICE_RESPONSE,
        ]
        sensor = SageMakerEndpointSensor(
            task_id="test_task", poke_interval=0, aws_conn_id="aws_test", endpoint_name="test_job_name"
        )

        sensor.execute(None)

        # make sure we called 3 times(terminated when its completed)
        assert mock_describe.call_count == 3

        # make sure the hook was initialized with the specific params
        calls = [mock.call(ANY, aws_conn_id="aws_test", config=None, verify=None, region_name=None)]
        hook_init.assert_has_calls(calls)
