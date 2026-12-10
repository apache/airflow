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

import boto3
import pytest
from botocore.exceptions import WaiterError
from botocore.stub import Stubber

from airflow.providers.amazon.aws.hooks.rds import RdsHook


class TestCustomRdsWaiters:
    @pytest.fixture
    def hook(self, monkeypatch):
        client = boto3.client(
            "rds", region_name="us-east-1", aws_access_key_id="test", aws_secret_access_key="test"
        )
        monkeypatch.setattr(RdsHook, "conn", client)
        return RdsHook(aws_conn_id=None)

    def test_service_waiters(self, hook):
        assert "integration_resynced" in hook.list_waiters()

    @pytest.fixture
    def resync_waiter(self, hook):
        with Stubber(hook.conn) as stub:
            yield hook.get_waiter("integration_resynced"), stub
            stub.assert_no_pending_responses()

    def test_wait_for_integration_to_become_active(self, resync_waiter):
        waiter, stub = resync_waiter
        params = {"IntegrationIdentifier": "integration-id"}
        for status in ["syncing", "active"]:
            stub.add_response("describe_integrations", {"Integrations": [{"Status": status}]}, params)
        waiter.wait(**params, WaiterConfig={"Delay": 0, "MaxAttempts": 2})

    @pytest.mark.parametrize("status", ["failed", "needs_attention", "deleting", "creating", "modifying"])
    def test_resync_failure(self, resync_waiter, status):
        waiter, stub = resync_waiter
        stub.add_response("describe_integrations", {"Integrations": [{"Status": status}]})
        with pytest.raises(WaiterError, match="terminal failure state"):
            waiter.wait(IntegrationIdentifier="id", WaiterConfig={"Delay": 0, "MaxAttempts": 2})

    def test_resync_timeout(self, resync_waiter):
        waiter, stub = resync_waiter
        stub.add_response("describe_integrations", {"Integrations": [{"Status": "syncing"}]})
        with pytest.raises(WaiterError, match="Max attempts exceeded"):
            waiter.wait(IntegrationIdentifier="id", WaiterConfig={"MaxAttempts": 1})
