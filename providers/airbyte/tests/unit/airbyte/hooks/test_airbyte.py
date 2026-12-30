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

import httpx
import pytest
from airbyte_api.api import (
    CancelJobRequest,
    CancelJobResponse,
    CreateJobResponse,
    GetHealthCheckResponse,
    GetJobRequest,
    GetJobResponse,
)
from airbyte_api.models import JobResponse, JobStatusEnum, JobTypeEnum

from airflow.models import Connection
from airflow.providers.airbyte.hooks.airbyte import AirbyteHook
from airflow.providers.common.compat.sdk import AirflowException


class TestAirbyteHook:
    """
    Test all functions from Airbyte Hook
    """

    conn_type = "airbyte"
    airbyte_conn_id = "airbyte_conn_id_test"
    airbyte_conn_id_with_proxy = "airbyte_conn_id_test_with_proxy"
    airbyte_conn_id_with_credentials = "airbyte_conn_id_test_with_credentials"
    connection_id = "conn_test_sync"
    job_id = 1
    host = "http://test-airbyte:8000/public/v1/api/"
    port = 8001
    sync_connection_endpoint = "http://test-airbyte:8001/api/v1/connections/sync"
    get_job_endpoint = "http://test-airbyte:8001/api/v1/jobs/get"
    cancel_job_endpoint = "http://test-airbyte:8001/api/v1/jobs/cancel"

    health_endpoint = "http://test-airbyte:8001/api/v1/health"
    _mock_proxy = {"proxies": {"http": "http://proxy:8080", "https": "https://proxy:8080"}}
    _mock_sync_conn_success_response_body = {"job": {"id": 1}}
    _mock_reset_conn_success_response_body = {"job": {"id": 2}}
    _mock_job_status_success_response_body = {"job": {"status": "succeeded"}}
    _mock_job_cancel_status = "cancelled"

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id=self.airbyte_conn_id,
                conn_type=self.conn_type,
                host=self.host,
                port=self.port,
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.airbyte_conn_id_with_proxy,
                conn_type=self.conn_type,
                host=self.host,
                port=self.port,
                extra=self._mock_proxy,
            )
        )
        create_connection_without_db(
            Connection(
                conn_id=self.airbyte_conn_id_with_credentials,
                conn_type=self.conn_type,
                host=self.host,
                port=self.port,
                login="test-client-id",
                password="test-client-secret",
            )
        )
        self.hook = AirbyteHook(airbyte_conn_id=self.airbyte_conn_id)
        self.hook_with_proxy = AirbyteHook(airbyte_conn_id=self.airbyte_conn_id_with_proxy)

    def return_value_get_job(self, status):
        response = mock.Mock(spec=GetJobResponse)
        response.job_response = JobResponse.model_construct(
            connection_id="connection-mock",
            job_id=self.job_id,
            start_time="today",
            job_type=JobTypeEnum.SYNC,
            status=status,
        )
        return response

    @mock.patch("airbyte_api.jobs.Jobs.create_job", autospec=True)
    def test_submit_sync_connection(self, create_job_mock):
        mock_response = mock.Mock(spec=CreateJobResponse)
        mock_response.job_response = self._mock_sync_conn_success_response_body
        create_job_mock.return_value = mock_response

        resp = self.hook.submit_sync_connection(connection_id=self.connection_id)
        assert resp == self._mock_sync_conn_success_response_body

    @mock.patch("airbyte_api.jobs.Jobs.create_job", autospec=True)
    def test_submit_reset_connection(self, create_job_mock):
        mock_response = mock.Mock(spec=CreateJobResponse)
        mock_response.job_response = self._mock_reset_conn_success_response_body
        create_job_mock.return_value = mock_response

        resp = self.hook.submit_reset_connection(connection_id=self.connection_id)
        assert resp == self._mock_reset_conn_success_response_body

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_get_job_status(self, get_job_mock):
        mock_response = mock.Mock(spec=GetJobResponse)
        mock_response.job_response = JobResponse(
            connection_id="connection-mock",
            job_id=1,
            start_time="today",
            job_type=JobTypeEnum.SYNC,
            status=JobStatusEnum.RUNNING,
        )
        get_job_mock.return_value = mock_response
        resp = self.hook.get_job_status(job_id=self.job_id)
        assert resp == JobStatusEnum.RUNNING

    @mock.patch("airbyte_api.jobs.Jobs.cancel_job", autospec=True)
    def test_cancel_job(self, cancel_job_mock):
        mock_response = mock.Mock(spec=CancelJobResponse)
        mock_response.job_response = JobResponse(
            connection_id="connection-mock",
            job_id=1,
            start_time="today",
            job_type=JobTypeEnum.SYNC,
            status=JobStatusEnum.CANCELLED,
        )
        cancel_job_mock.return_value = mock_response

        resp = self.hook.cancel_job(job_id=self.job_id)
        assert resp.status == JobStatusEnum.CANCELLED

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_wait_for_job_succeeded(self, mock_get_job):
        mock_get_job.side_effect = [self.return_value_get_job(JobStatusEnum.SUCCEEDED)]
        self.hook.wait_for_job(job_id=self.job_id, wait_seconds=0)
        mock_get_job.assert_called_once_with(mock.ANY, request=GetJobRequest(job_id=self.job_id))

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_wait_for_job_error(self, mock_get_job):
        mock_get_job.side_effect = [
            self.return_value_get_job(JobStatusEnum.RUNNING),
            self.return_value_get_job(JobStatusEnum.FAILED),
        ]
        with pytest.raises(AirflowException, match="Job failed"):
            self.hook.wait_for_job(job_id=self.job_id, wait_seconds=0)

        calls = [
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
        ]
        mock_get_job.assert_has_calls(calls)

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_wait_for_job_incomplete_succeeded(self, mock_get_job):
        mock_get_job.side_effect = [
            self.return_value_get_job(JobStatusEnum.INCOMPLETE),
            self.return_value_get_job(JobStatusEnum.SUCCEEDED),
        ]
        self.hook.wait_for_job(job_id=self.job_id, wait_seconds=0)

        calls = [
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
        ]
        mock_get_job.assert_has_calls(calls)

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    @mock.patch("airbyte_api.jobs.Jobs.cancel_job", autospec=True)
    def test_wait_for_job_timeout(self, mock_cancel_job, mock_get_job):
        mock_get_job.side_effect = [
            self.return_value_get_job(JobStatusEnum.PENDING),
            self.return_value_get_job(JobStatusEnum.RUNNING),
        ]
        with pytest.raises(AirflowException, match="Timeout"):
            self.hook.wait_for_job(job_id=self.job_id, wait_seconds=2, timeout=1)

        get_calls = [
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
        ]
        cancel_calls = [mock.call(mock.ANY, request=CancelJobRequest(job_id=self.job_id))]
        mock_get_job.assert_has_calls(get_calls)
        mock_cancel_job.assert_has_calls(cancel_calls)
        assert mock_get_job.mock_calls == get_calls
        assert mock_cancel_job.mock_calls == cancel_calls

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_wait_for_job_state_unrecognized(self, mock_get_job):
        mock_get_job.side_effect = [
            self.return_value_get_job(JobStatusEnum.RUNNING),
            self.return_value_get_job("UNRECOGNIZED"),
        ]
        with pytest.raises(AirflowException, match="unexpected state"):
            self.hook.wait_for_job(job_id=self.job_id, wait_seconds=0)

        calls = [
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
        ]
        mock_get_job.assert_has_calls(calls)

    @mock.patch("airbyte_api.jobs.Jobs.get_job", autospec=True)
    def test_wait_for_job_cancelled(self, mock_get_job):
        mock_get_job.side_effect = [
            self.return_value_get_job(JobStatusEnum.RUNNING),
            self.return_value_get_job(JobStatusEnum.CANCELLED),
        ]
        with pytest.raises(AirflowException, match="Job was cancelled"):
            self.hook.wait_for_job(job_id=self.job_id, wait_seconds=0)

        calls = [
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
            mock.call(mock.ANY, request=GetJobRequest(job_id=self.job_id)),
        ]
        mock_get_job.assert_has_calls(calls)

    @mock.patch("airbyte_api.health.Health.get_health_check", autospec=True)
    def test_connection_success(self, mock_get_health_check):
        mock_response = mock.Mock(spec=GetHealthCheckResponse)
        mock_response.status_code = 200
        mock_get_health_check.return_value = mock_response

        status, msg = self.hook.test_connection()
        assert status is True
        assert msg == "Connection successfully tested"

    @mock.patch("airbyte_api.health.Health.get_health_check", autospec=True)
    def test_connection_failure(self, mock_get_health_check):
        mock_response = mock.Mock(spec=GetHealthCheckResponse)
        mock_response.status_code = 502
        mock_response.raw_response = '{"message": "internal server error"}'
        mock_get_health_check.return_value = mock_response

        status, msg = self.hook.test_connection()
        assert status is False
        assert msg == '{"message": "internal server error"}'

    def test_create_api_session_with_proxy(self):
        """Test that proxy settings produce an httpx.Client with per-scheme transport mounts."""
        hook = AirbyteHook(airbyte_conn_id=self.airbyte_conn_id_with_proxy)

        assert hook.airbyte_api is not None
        client = hook.airbyte_api.sdk_configuration.client
        assert isinstance(client, httpx.Client)

        default_transport = client._transport
        for scheme in self._mock_proxy["proxies"]:
            url = httpx.URL(f"{scheme}://example.com")
            transport = client._transport_for_url(url)
            assert transport is not default_transport, f"Expected proxy transport for {scheme}"

    @pytest.mark.parametrize(
        ("hook_timeout", "extra_timeout", "expected_timeout"),
        [
            pytest.param(None, None, 5.0, id="default-unchanged"),
            pytest.param(300, None, 300.0, id="hook-parameter"),
            pytest.param(None, 120, 120.0, id="connection-extra"),
            pytest.param(None, "60", 60.0, id="connection-extra-string"),
            pytest.param(30.5, 120, 30.5, id="hook-parameter-overrides-extra"),
        ],
    )
    def test_create_api_session_timeout(
        self, create_connection_without_db, hook_timeout, extra_timeout, expected_timeout
    ):
        create_connection_without_db(
            Connection(
                conn_id="airbyte_conn_id_test_timeout",
                conn_type=self.conn_type,
                host=self.host,
                port=self.port,
                extra={"timeout": extra_timeout} if extra_timeout is not None else None,
            )
        )
        hook = AirbyteHook(airbyte_conn_id="airbyte_conn_id_test_timeout", timeout=hook_timeout)
        # The timeout is set on the httpx client (not the SDK's timeout_ms) so that it
        # also covers the OAuth token request sent directly through the client.
        client = hook.airbyte_api.sdk_configuration.client
        assert client.timeout == httpx.Timeout(expected_timeout)
        assert client.follow_redirects is True

    def test_create_api_session_timeout_with_proxy(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="airbyte_conn_id_test_timeout_proxy",
                conn_type=self.conn_type,
                host=self.host,
                port=self.port,
                extra={**self._mock_proxy, "timeout": 90},
            )
        )
        hook = AirbyteHook(airbyte_conn_id="airbyte_conn_id_test_timeout_proxy")
        client = hook.airbyte_api.sdk_configuration.client
        assert client.timeout == httpx.Timeout(90.0)
        default_transport = client._transport
        for scheme in self._mock_proxy["proxies"]:
            url = httpx.URL(f"{scheme}://example.com")
            assert client._transport_for_url(url) is not default_transport

    @pytest.mark.parametrize("bad_timeout", ["6o", 0, -5, {"connect": 5}])
    def test_create_api_session_invalid_timeout_extra(self, create_connection_without_db, bad_timeout):
        create_connection_without_db(
            Connection(
                conn_id="airbyte_conn_id_test_bad_timeout",
                conn_type=self.conn_type,
                host=self.host,
                port=self.port,
                extra={"timeout": bad_timeout},
            )
        )
        with pytest.raises(ValueError, match="Invalid Airbyte API request timeout"):
            AirbyteHook(airbyte_conn_id="airbyte_conn_id_test_bad_timeout")

    def test_create_api_session_without_credentials(self):
        """Test that a session without OAuth credentials creates an unauthenticated client."""
        # The default connection (self.airbyte_conn_id) has no login/password
        hook = AirbyteHook(airbyte_conn_id=self.airbyte_conn_id)
        assert hook.airbyte_api is not None
        # SDK should have been created with security=None
        assert hook.airbyte_api.sdk_configuration.security is None

    def test_create_api_session_with_credentials(self):
        """Test that a session with OAuth credentials uses client_credentials auth."""
        hook = AirbyteHook(airbyte_conn_id=self.airbyte_conn_id_with_credentials)
        assert hook.airbyte_api is not None
        security = hook.airbyte_api.sdk_configuration.security
        assert security is not None
        assert security.client_credentials is not None
        assert security.client_credentials.client_id == "test-client-id"
        assert security.client_credentials.client_secret == "test-client-secret"

    @mock.patch("airbyte_api.jobs.Jobs.create_job", autospec=True)
    def test_submit_sync_connection_without_credentials(self, create_job_mock):
        """Test that sync submission works without OAuth credentials."""
        mock_response = mock.Mock(spec=CreateJobResponse)
        mock_response.job_response = self._mock_sync_conn_success_response_body
        create_job_mock.return_value = mock_response

        # Use the default hook which has no credentials
        resp = self.hook.submit_sync_connection(connection_id=self.connection_id)
        assert resp == self._mock_sync_conn_success_response_body

    def test_get_ui_field_behaviour(self):
        """
        Test the UI field behavior configuration for Airbyte connections.
        """
        assert AirbyteHook.get_ui_field_behaviour() == {
            "hidden_fields": ["extra", "port"],
            "relabeling": {
                "host": "Server URL",
                "login": "Client ID (optional)",
                "password": "Client Secret (optional)",
                "schema": "Token URL",
            },
            "placeholders": {},
        }
