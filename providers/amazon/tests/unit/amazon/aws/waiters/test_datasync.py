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

import boto3
import botocore
import pytest

from airflow.providers.amazon.aws.hooks.datasync import DataSyncHook

TASK_EXECUTION_ARN = "arn:aws:datasync:us-east-1:123456789012:task/task-1/execution/exec-1"
NON_TERMINAL_STATES = ["QUEUED", "LAUNCHING", "PREPARING", "TRANSFERRING", "VERIFYING", "CANCELLING"]


class TestCustomDataSyncWaiters:
    """Test waiters from ``amazon/aws/waiters/datasync.json``."""

    @pytest.fixture(autouse=True)
    def _setup_test_cases(self, monkeypatch):
        self.client = boto3.client("datasync", region_name="us-east-1")
        monkeypatch.setattr(DataSyncHook, "conn", self.client)

    @pytest.fixture
    def mock_describe_task_execution(self):
        with mock.patch.object(self.client, "describe_task_execution", autospec=True) as m:
            yield m

    def test_service_waiters(self):
        assert "task_execution_complete" in DataSyncHook(aws_conn_id=None).list_waiters()

    @pytest.mark.parametrize("state", NON_TERMINAL_STATES)
    def test_task_execution_complete_success(self, state, mock_describe_task_execution):
        mock_describe_task_execution.side_effect = [{"Status": state}, {"Status": "SUCCESS"}]
        waiter = DataSyncHook(aws_conn_id=None).get_waiter("task_execution_complete")

        waiter.wait(TaskExecutionArn=TASK_EXECUTION_ARN, WaiterConfig={"Delay": 0.01, "MaxAttempts": 2})

        assert mock_describe_task_execution.call_count == 2

    def test_task_execution_complete_failure(self, mock_describe_task_execution):
        mock_describe_task_execution.side_effect = [{"Status": "TRANSFERRING"}, {"Status": "ERROR"}]
        waiter = DataSyncHook(aws_conn_id=None).get_waiter("task_execution_complete")

        with pytest.raises(botocore.exceptions.WaiterError, match="terminal failure"):
            waiter.wait(TaskExecutionArn=TASK_EXECUTION_ARN, WaiterConfig={"Delay": 0.01, "MaxAttempts": 3})
