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
import pytest

from airflow.providers.amazon.aws.hooks.emr import EmrServerlessHook

NON_TERMINAL_STATES = ["SUBMITTED", "PENDING", "SCHEDULED", "QUEUED", "RUNNING"]
TERMINAL_STATES = ["SUCCESS", "FAILED", "CANCELLING", "CANCELLED"]


class TestCustomEmrServerlessWaiters:
    """Test waiters from ``amazon/aws/waiters/emr-serverless.json``."""

    @pytest.fixture(autouse=True)
    def _setup_test_cases(self, monkeypatch):
        self.client = boto3.client("emr-serverless", region_name="eu-west-3")
        monkeypatch.setattr(EmrServerlessHook, "conn", self.client)

    @pytest.fixture
    def mock_get_job_run(self):
        with mock.patch.object(self.client, "get_job_run", autospec=True) as m:
            yield m

    def test_service_waiters(self):
        assert "serverless_job_terminal" in EmrServerlessHook(aws_conn_id=None).list_waiters()

    @pytest.mark.parametrize("terminal_state", TERMINAL_STATES)
    @pytest.mark.parametrize("state", NON_TERMINAL_STATES)
    def test_job_terminal_success(self, state, terminal_state, mock_get_job_run):
        mock_get_job_run.side_effect = [{"jobRun": {"state": state}}, {"jobRun": {"state": terminal_state}}]
        waiter = EmrServerlessHook(aws_conn_id=None).get_waiter("serverless_job_terminal")

        waiter.wait(applicationId="app", jobRunId="run", WaiterConfig={"Delay": 0.01, "MaxAttempts": 2})

        assert mock_get_job_run.call_count == 2
