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
from unittest.mock import ANY, AsyncMock, MagicMock, PropertyMock, patch

import pytest
from azure.synapse.artifacts import ArtifactsClient
from azure.synapse.artifacts.aio import ArtifactsClient as AsyncArtifactsClient

from airflow.models.connection import Connection
from airflow.providers.microsoft.azure.hooks.synapse import (
    AzureSynapsePipelineAsyncHook,
    AzureSynapsePipelineHook,
    AzureSynapsePipelineRunException,
    AzureSynapsePipelineRunStatus,
)

DEFAULT_CONNECTION_CLIENT_SECRET = "azure_synapse_test_client_secret"
DEFAULT_CONNECTION_DEFAULT_CREDENTIAL = "azure_synapse_test_default_credential"

SYNAPSE_WORKSPACE_URL = "synapse_workspace_url"
AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT = "azure_synapse_workspace_dev_endpoint"
PIPELINE_NAME = "pipeline_name"
RUN_ID = "run_id"
MODULE = "airflow.providers.microsoft.azure.hooks.synapse"


class TestAzureSynapsePipelineHook:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_mock_connections):
        create_mock_connections(
            # connection_client_secret
            Connection(
                conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
                conn_type="azure_synapse",
                host=SYNAPSE_WORKSPACE_URL,
                login="clientId",
                password="clientSecret",
                extra={"tenantId": "tenantId"},
            ),
            # connection_default_credential
            Connection(
                conn_id=DEFAULT_CONNECTION_DEFAULT_CREDENTIAL,
                conn_type="azure_synapse",
                host=SYNAPSE_WORKSPACE_URL,
                extra={},
            ),
            # connection_missing_tenant_id
            Connection(
                conn_id="azure_synapse_missing_tenant_id",
                conn_type="azure_synapse",
                host=SYNAPSE_WORKSPACE_URL,
                login="clientId",
                password="clientSecret",
                extra={},
            ),
        )

    @pytest.fixture
    def hook(self):
        client = AzureSynapsePipelineHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_DEFAULT_CREDENTIAL,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )
        client._conn = MagicMock(spec=["pipeline_run", "pipeline"])

        return client

    @patch(f"{MODULE}.ClientSecretCredential", autospec=True)
    def test_get_connection_by_credential_client_secret(self, mock_credential):
        hook = AzureSynapsePipelineHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        with patch.object(hook, "_create_client", autospec=True) as mock_create_client:
            connection = hook.get_conn()
            assert connection is not None
            mock_create_client.assert_called_with(
                mock_credential.return_value,
                AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
            )

    @patch(f"{MODULE}.get_sync_default_azure_credential", autospec=True)
    def test_get_conn_by_default_azure_credential(self, mock_default_azure_credential):
        hook = AzureSynapsePipelineHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_DEFAULT_CREDENTIAL,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        with patch.object(hook, "_create_client", autospec=True) as mock_create_client:
            connection = hook.get_conn()
            assert connection is not None
            mock_default_azure_credential.assert_called_with(
                managed_identity_client_id=None, workload_identity_tenant_id=None
            )
            mock_create_client.assert_called_with(
                mock_default_azure_credential.return_value,
                AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
            )

    def test_run_pipeline(self, hook: AzureSynapsePipelineHook):
        hook.run_pipeline(PIPELINE_NAME)

        if hook._conn is not None and isinstance(hook._conn, ArtifactsClient):
            hook._conn.pipeline.create_pipeline_run.assert_called_with(PIPELINE_NAME)  # type: ignore[attr-defined]

    def test_get_pipeline_run(self, hook: AzureSynapsePipelineHook):
        hook.get_pipeline_run(run_id=RUN_ID)

        if hook._conn is not None and isinstance(hook._conn, ArtifactsClient):
            hook._conn.pipeline_run.get_pipeline_run.assert_called_with(run_id=RUN_ID)  # type: ignore[attr-defined]

    def test_cancel_run_pipeline(self, hook: AzureSynapsePipelineHook):
        hook.cancel_run_pipeline(RUN_ID)

        if hook._conn is not None and isinstance(hook._conn, ArtifactsClient):
            hook._conn.pipeline_run.cancel_pipeline_run.assert_called_with(RUN_ID)  # type: ignore[attr-defined]

    _wait_for_pipeline_run_status_test_args = [
        (AzureSynapsePipelineRunStatus.SUCCEEDED, AzureSynapsePipelineRunStatus.SUCCEEDED, True),
        (AzureSynapsePipelineRunStatus.FAILED, AzureSynapsePipelineRunStatus.SUCCEEDED, False),
        (AzureSynapsePipelineRunStatus.CANCELLED, AzureSynapsePipelineRunStatus.SUCCEEDED, False),
        (AzureSynapsePipelineRunStatus.IN_PROGRESS, AzureSynapsePipelineRunStatus.SUCCEEDED, "timeout"),
        (AzureSynapsePipelineRunStatus.QUEUED, AzureSynapsePipelineRunStatus.SUCCEEDED, "timeout"),
        (AzureSynapsePipelineRunStatus.CANCELING, AzureSynapsePipelineRunStatus.SUCCEEDED, "timeout"),
        (AzureSynapsePipelineRunStatus.SUCCEEDED, AzureSynapsePipelineRunStatus.TERMINAL_STATUSES, True),
        (AzureSynapsePipelineRunStatus.FAILED, AzureSynapsePipelineRunStatus.TERMINAL_STATUSES, True),
        (AzureSynapsePipelineRunStatus.CANCELLED, AzureSynapsePipelineRunStatus.TERMINAL_STATUSES, True),
    ]

    @pytest.mark.parametrize(
        argnames=("pipeline_run_status", "expected_status", "expected_output"),
        argvalues=_wait_for_pipeline_run_status_test_args,
        ids=[
            f"run_status_{argval[0]}_expected_{argval[1]}"
            if isinstance(argval[1], str)
            else f"run_status_{argval[0]}_expected_AnyTerminalStatus"
            for argval in _wait_for_pipeline_run_status_test_args
        ],
    )
    def test_wait_for_pipeline_run_status(self, hook, pipeline_run_status, expected_status, expected_output):
        config = {"run_id": RUN_ID, "timeout": 3, "check_interval": 1, "expected_statuses": expected_status}

        with patch.object(AzureSynapsePipelineHook, "get_pipeline_run", autospec=True) as mock_pipeline_run:
            mock_pipeline_run.return_value.status = pipeline_run_status

            if expected_output != "timeout":
                assert hook.wait_for_pipeline_run_status(**config) == expected_output
            else:
                with pytest.raises(AzureSynapsePipelineRunException):
                    hook.wait_for_pipeline_run_status(**config)


class TestAzureSynapsePipelineAsyncHook:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_mock_connections):
        create_mock_connections(
            # connection_client_secret
            Connection(
                conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
                conn_type="azure_synapse",
                host=SYNAPSE_WORKSPACE_URL,
                login="clientId",
                password="clientSecret",
                extra={"tenantId": "tenantId"},
            ),
            # connection_default_credential
            Connection(
                conn_id=DEFAULT_CONNECTION_DEFAULT_CREDENTIAL,
                conn_type="azure_synapse",
                host=SYNAPSE_WORKSPACE_URL,
            ),
            # connection_missing_tenant_id
            Connection(
                conn_id="azure_synapse_missing_tenant_id",
                conn_type="azure_synapse",
                host=SYNAPSE_WORKSPACE_URL,
                login="clientId",
                password="clientSecret",
            ),
        )

    @pytest.fixture
    def hook(self):
        return AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

    @pytest.mark.asyncio
    @patch(f"{MODULE}.AzureSynapsePipelineAsyncHook.get_pipeline_run", autospec=True)
    async def test_get_pipeline_run_status(self, mock_get_pipeline_run):
        mock_pipeline = MagicMock(spec=["status"])
        mock_pipeline.status = "InProgress"
        mock_get_pipeline_run.return_value = mock_pipeline

        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        result = await hook.get_pipeline_run_status(RUN_ID)

        mock_get_pipeline_run.assert_called_once_with(ANY, RUN_ID)
        assert result == "InProgress"

    @pytest.mark.asyncio
    @patch(f"{MODULE}.AsyncArtifactsClient", autospec=True)
    @patch(f"{MODULE}.AsyncClientSecretCredential", autospec=True)
    async def test_get_async_conn_client_secret(self, mock_credential, mock_client):
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        conn = await hook.get_async_conn()

        assert conn is not None

        mock_credential.assert_called_with(
            client_id="clientId",
            client_secret="clientSecret",
            tenant_id="tenantId",
        )

        mock_client.assert_called_once_with(
            endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
            credential=mock_credential.return_value,
        )

    @pytest.mark.asyncio
    @patch(f"{MODULE}.AsyncArtifactsClient", autospec=True)
    @patch(f"{MODULE}.AsyncClientSecretCredential", autospec=True)
    async def test_get_async_conn_does_not_touch_extra_dejson(self, mock_credential, mock_client):
        conn = MagicMock(spec=["login", "password", "extra"])
        conn.login = "clientId"
        conn.password = "clientSecret"
        conn.extra = json.dumps({"tenantId": "tenantId"})
        type(conn).extra_dejson = PropertyMock(
            side_effect=RuntimeError("You cannot use AsyncToSync in the same thread as an async event loop")
        )
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )
        with patch(f"{MODULE}.get_async_connection", autospec=True, return_value=conn):
            result = await hook.get_async_conn()
        assert result is mock_client.return_value
        mock_credential.assert_called_with(
            client_id="clientId",
            client_secret="clientSecret",
            tenant_id="tenantId",
        )

    @pytest.mark.asyncio
    @patch(f"{MODULE}.AsyncArtifactsClient", autospec=True)
    @patch(f"{MODULE}.AsyncClientSecretCredential", autospec=True)
    async def test_get_async_conn_uses_get_async_connection(self, mock_credential, mock_client):
        conn = MagicMock(spec=["login", "password", "extra"])
        conn.login = "clientId"
        conn.password = "clientSecret"
        conn.extra = json.dumps({"tenantId": "tenantId"})
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )
        with patch(f"{MODULE}.get_async_connection", autospec=True, return_value=conn) as mock_get:
            await hook.get_async_conn()
        mock_get.assert_awaited_once_with(DEFAULT_CONNECTION_CLIENT_SECRET)

    @pytest.mark.asyncio
    @patch(f"{MODULE}.AsyncArtifactsClient", autospec=True)
    @patch(f"{MODULE}.AsyncDefaultAzureCredential", autospec=True)
    async def test_get_async_conn_default_credential(self, mock_default_credential, mock_client):
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_DEFAULT_CREDENTIAL,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        conn = await hook.get_async_conn()

        assert conn is not None

        mock_default_credential.assert_called_with(
            managed_identity_client_id=None,
            workload_identity_tenant_id=None,
        )

        mock_client.assert_called_once_with(
            endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
            credential=mock_default_credential.return_value,
        )

    @pytest.mark.asyncio
    async def test_get_async_conn_missing_tenant_id(self):
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id="azure_synapse_missing_tenant_id",
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        with pytest.raises(ValueError, match="Tenant ID"):
            await hook.get_async_conn()

    @pytest.mark.asyncio
    @patch(f"{MODULE}.AzureSynapsePipelineAsyncHook.get_async_conn", autospec=True)
    async def test_refresh_conn(self, mock_get_async_conn):
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        await hook.refresh_conn()

        assert mock_get_async_conn.called

    @pytest.mark.asyncio
    async def test_close(self):
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        mock_conn = AsyncMock(spec=AsyncArtifactsClient)
        hook._async_conn = mock_conn

        await hook.close()

        mock_conn.close.assert_called_once()
        assert hook._async_conn is None

    @pytest.mark.asyncio
    async def test_async_context_manager_calls_close(self):
        hook = AzureSynapsePipelineAsyncHook(
            azure_synapse_conn_id=DEFAULT_CONNECTION_CLIENT_SECRET,
            azure_synapse_workspace_dev_endpoint=AZURE_SYNAPSE_WORKSPACE_DEV_ENDPOINT,
        )

        mock_conn = AsyncMock(spec=AsyncArtifactsClient)
        hook._async_conn = mock_conn

        async with hook:
            pass

        mock_conn.close.assert_called_once()
        assert hook._async_conn is None
