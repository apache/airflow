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

import json
from unittest import mock
from unittest.mock import AsyncMock

import pytest
from aiohttp import ClientSession, ClientTimeout
from google.api_core.gapic_v1.method import DEFAULT
from google.cloud.orchestration.airflow.service_v1 import EnvironmentsAsyncClient
from requests import Response

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.google.cloud.hooks.cloud_composer import CloudComposerAsyncHook, CloudComposerHook

TEST_GCP_REGION = "global"
TEST_GCP_PROJECT = "test-project"
TEST_GCP_CONN_ID = "test-gcp-conn-id"
TEST_ENVIRONMENT_ID = "testenvname"
TEST_ENVIRONMENT = {
    "name": TEST_ENVIRONMENT_ID,
    "config": {
        "node_count": 3,
        "software_config": {"image_version": "composer-1.17.7-airflow-2.1.4"},
    },
}
TEST_COMMAND = "dags"
TEST_SUBCOMMAND = "list"
TEST_PARAMETERS = ["--verbose", "-o", "json"]
TEST_EXECUTION_ID = "test-execution-id"
TEST_POD = "test-pod"
TEST_POD_NAMESPACE = "test-namespace"

TEST_UPDATE_MASK = {"paths": ["labels.label1"]}
TEST_UPDATED_ENVIRONMENT = {
    "labels": {
        "label1": "testing",
    }
}
TEST_RETRY = DEFAULT
TEST_TIMEOUT = None
TEST_METADATA = [("key", "value")]
TEST_PARENT = "test-parent"
TEST_NAME = "test-name"

TEST_COMPOSER_AIRFLOW_URI = "test-composer-airflow-uri"
TEST_COMPOSER_DAG_ID = "test-composer-dag-id"
TEST_COMPOSER_DAG_CONF = {"test-key": "test-value"}

BASE_STRING = "airflow.providers.google.common.hooks.base_google.{}"
COMPOSER_STRING = "airflow.providers.google.cloud.hooks.cloud_composer.{}"


def mock_init(*args, **kwargs):
    pass


class TestCloudComposerHook:
    def setup_method(self):
        with mock.patch(BASE_STRING.format("GoogleBaseHook.__init__"), new=mock_init):
            self.hook = CloudComposerHook(gcp_conn_id="test")

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_environment_client"))
    def test_create_environment(self, mock_client) -> None:
        self.hook.create_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment=TEST_ENVIRONMENT,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.create_environment.assert_called_once_with(
            request={
                "parent": self.hook.get_parent(TEST_GCP_PROJECT, TEST_GCP_REGION),
                "environment": TEST_ENVIRONMENT,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_environment_client"))
    def test_delete_environment(self, mock_client) -> None:
        self.hook.delete_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.delete_environment.assert_called_once_with(
            request={
                "name": self.hook.get_environment_name(TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID)
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_environment_client"))
    def test_get_environment(self, mock_client) -> None:
        self.hook.get_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.get_environment.assert_called_once_with(
            request={
                "name": self.hook.get_environment_name(TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID)
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_environment_client"))
    def test_list_environments(self, mock_client) -> None:
        self.hook.list_environments(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.list_environments.assert_called_once_with(
            request={
                "parent": self.hook.get_parent(TEST_GCP_PROJECT, TEST_GCP_REGION),
                "page_size": None,
                "page_token": None,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_environment_client"))
    def test_update_environment(self, mock_client) -> None:
        self.hook.update_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            environment=TEST_UPDATED_ENVIRONMENT,
            update_mask=TEST_UPDATE_MASK,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.update_environment.assert_called_once_with(
            request={
                "name": self.hook.get_environment_name(
                    TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID
                ),
                "environment": TEST_UPDATED_ENVIRONMENT,
                "update_mask": TEST_UPDATE_MASK,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_image_versions_client"))
    def test_list_image_versions(self, mock_client) -> None:
        self.hook.list_image_versions(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.list_image_versions.assert_called_once_with(
            request={
                "parent": self.hook.get_parent(TEST_GCP_PROJECT, TEST_GCP_REGION),
                "page_size": None,
                "page_token": None,
                "include_past_releases": False,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_environment_client"))
    def test_execute_airflow_command(self, mock_client) -> None:
        self.hook.execute_airflow_command(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            command=TEST_COMMAND,
            subcommand=TEST_SUBCOMMAND,
            parameters=TEST_PARAMETERS,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.execute_airflow_command.assert_called_once_with(
            request={
                "environment": self.hook.get_environment_name(
                    TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID
                ),
                "command": TEST_COMMAND,
                "subcommand": TEST_SUBCOMMAND,
                "parameters": TEST_PARAMETERS,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.get_environment_client"))
    def test_poll_airflow_command(self, mock_client) -> None:
        self.hook.poll_airflow_command(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            execution_id=TEST_EXECUTION_ID,
            pod=TEST_POD,
            pod_namespace=TEST_POD_NAMESPACE,
            next_line_number=1,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.poll_airflow_command.assert_called_once_with(
            request={
                "environment": self.hook.get_environment_name(
                    TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID
                ),
                "execution_id": TEST_EXECUTION_ID,
                "pod": TEST_POD,
                "pod_namespace": TEST_POD_NAMESPACE,
                "next_line_number": 1,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.make_composer_airflow_api_request"))
    def test_trigger_dag_run(self, mock_composer_airflow_api_request, composer_airflow_version) -> None:
        if composer_airflow_version == 3:
            expected_path = f"/api/v2/dags/{TEST_COMPOSER_DAG_ID}/dagRuns"
        else:
            expected_path = f"/api/v1/dags/{TEST_COMPOSER_DAG_ID}/dagRuns"
        self.hook.get_credentials = mock.MagicMock()
        self.hook.trigger_dag_run(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            composer_dag_conf=TEST_COMPOSER_DAG_CONF,
            composer_airflow_version=composer_airflow_version,
            timeout=TEST_TIMEOUT,
        )
        mock_composer_airflow_api_request.assert_called_once_with(
            method="POST",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path=expected_path,
            data=json.dumps(
                {
                    "conf": TEST_COMPOSER_DAG_CONF,
                }
            ),
            timeout=TEST_TIMEOUT,
        )

    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.make_composer_airflow_api_request"))
    def test_get_dag_runs(self, mock_composer_airflow_api_request, composer_airflow_version) -> None:
        if composer_airflow_version == 3:
            expected_path = f"/api/v2/dags/{TEST_COMPOSER_DAG_ID}/dagRuns"
        else:
            expected_path = f"/api/v1/dags/{TEST_COMPOSER_DAG_ID}/dagRuns"

        self.hook.get_credentials = mock.MagicMock()
        mock_composer_airflow_api_request.return_value.status_code = 200
        mock_composer_airflow_api_request.return_value.json.return_value = {
            "dag_runs": [],
            "total_entries": 0,
        }
        self.hook.get_dag_runs(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            composer_airflow_version=composer_airflow_version,
            timeout=TEST_TIMEOUT,
        )

        mock_composer_airflow_api_request.assert_called_once_with(
            method="GET",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path=expected_path,
            timeout=TEST_TIMEOUT,
        )

    @pytest.mark.parametrize(("composer_airflow_version", "api_version"), [(2, "v1"), (3, "v2")])
    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.make_composer_airflow_api_request"), autospec=True)
    def test_get_dag_runs_requests_all_pages(
        self, mock_request, composer_airflow_version, api_version
    ) -> None:
        mock_request.side_effect = [
            mock.MagicMock(
                spec=Response,
                status_code=200,
                **{
                    "json.return_value": {
                        "dag_runs": [{"dag_run_id": "1"}, {"dag_run_id": "2"}],
                        "total_entries": 3,
                    }
                },
            ),
            mock.MagicMock(
                spec=Response,
                status_code=200,
                **{"json.return_value": {"dag_runs": [{"dag_run_id": "3"}], "total_entries": 3}},
            ),
        ]
        query_parameters = {"test_key": "test_value"}
        result = self.hook.get_dag_runs(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            composer_airflow_version=composer_airflow_version,
            query_parameters=query_parameters,
            timeout=TEST_TIMEOUT,
        )

        assert [dag_run["dag_run_id"] for dag_run in result["dag_runs"]] == ["1", "2", "3"]
        path = f"/api/{api_version}/dags/{TEST_COMPOSER_DAG_ID}/dagRuns?test_key=test_value"
        assert [call.kwargs["path"] for call in mock_request.call_args_list] == [path, f"{path}&offset=2"]
        assert query_parameters == {"test_key": "test_value"}

    @pytest.mark.parametrize(("composer_airflow_version", "api_version"), [(2, "v1"), (3, "v2")])
    @pytest.mark.parametrize(
        ("status_code", "expected_result"), [(200, {"dag_run_id": "a/b+00:00"}), (404, None)]
    )
    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.make_composer_airflow_api_request"), autospec=True)
    def test_get_dag_run(
        self, mock_request, status_code, expected_result, composer_airflow_version, api_version
    ) -> None:
        mock_request.return_value = mock.MagicMock(
            spec=Response, status_code=status_code, **{"json.return_value": {"dag_run_id": "a/b+00:00"}}
        )
        result = self.hook.get_dag_run(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            composer_dag_run_id="a/b+00:00",
            composer_airflow_version=composer_airflow_version,
            timeout=TEST_TIMEOUT,
        )

        assert result == expected_result
        mock_request.assert_called_once_with(
            self.hook,
            method="GET",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path=f"/api/{api_version}/dags/{TEST_COMPOSER_DAG_ID}/dagRuns/a%2Fb%2B00%3A00",
            timeout=TEST_TIMEOUT,
        )

    @pytest.mark.parametrize("query_parameters", [None, {"test_key": "test_value"}])
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch(COMPOSER_STRING.format("CloudComposerHook.make_composer_airflow_api_request"))
    def test_get_task_instances(
        self, mock_composer_airflow_api_request, query_parameters, composer_airflow_version
    ) -> None:
        query_string = "?test_key=test_value" if query_parameters else ""
        if composer_airflow_version == 3:
            expected_path = f"/api/v2/dags/{TEST_COMPOSER_DAG_ID}/dagRuns/~/taskInstances{query_string}"
        else:
            expected_path = f"/api/v1/dags/{TEST_COMPOSER_DAG_ID}/dagRuns/~/taskInstances{query_string}"
        self.hook.get_credentials = mock.MagicMock()
        self.hook.get_task_instances(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            composer_airflow_version=composer_airflow_version,
            query_parameters=query_parameters,
            timeout=TEST_TIMEOUT,
        )
        mock_composer_airflow_api_request.assert_called_once_with(
            method="GET",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path=expected_path,
            timeout=TEST_TIMEOUT,
        )


class TestCloudComposerAsyncHook:
    def setup_method(self, method):
        with mock.patch(BASE_STRING.format("GoogleBaseAsyncHook.__init__"), new=mock_init):
            self.hook = CloudComposerAsyncHook(gcp_conn_id="test")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("timeout", [30.0, None])
    @mock.patch(COMPOSER_STRING.format("ClientSession"), spec=True)
    async def test_make_composer_airflow_api_request_passes_client_timeout(
        self, mock_client_session, timeout
    ) -> None:
        self.hook._credentials = mock.MagicMock(valid=True, token="test-token")
        session = mock.MagicMock(spec=ClientSession)
        mock_client_session.return_value.__aenter__.return_value = session
        response = session.request.return_value.__aenter__.return_value
        response.json = AsyncMock(return_value={"key": "value"})
        response.status = 200

        result = await self.hook.make_composer_airflow_api_request(
            method="GET",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path="/api/v1/dags",
            timeout=timeout,
        )

        assert result == ({"key": "value"}, 200)
        assert session.request.call_args.kwargs["timeout"] == ClientTimeout(total=timeout)

    @pytest.mark.asyncio
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_environment_client"))
    async def test_create_environment(self, mock_client) -> None:
        mock_env_client = AsyncMock(EnvironmentsAsyncClient)
        mock_client.return_value = mock_env_client
        await self.hook.create_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment=TEST_ENVIRONMENT,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.create_environment.assert_called_once_with(
            request={
                "parent": self.hook.get_parent(TEST_GCP_PROJECT, TEST_GCP_REGION),
                "environment": TEST_ENVIRONMENT,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @pytest.mark.asyncio
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_environment_client"))
    async def test_delete_environment(self, mock_client) -> None:
        mock_env_client = AsyncMock(EnvironmentsAsyncClient)
        mock_client.return_value = mock_env_client
        await self.hook.delete_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.delete_environment.assert_called_once_with(
            request={
                "name": self.hook.get_environment_name(TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID)
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @pytest.mark.asyncio
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_environment_client"))
    async def test_update_environment(self, mock_client) -> None:
        mock_env_client = AsyncMock(EnvironmentsAsyncClient)
        mock_client.return_value = mock_env_client
        await self.hook.update_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            environment=TEST_UPDATED_ENVIRONMENT,
            update_mask=TEST_UPDATE_MASK,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.update_environment.assert_called_once_with(
            request={
                "name": self.hook.get_environment_name(
                    TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID
                ),
                "environment": TEST_UPDATED_ENVIRONMENT,
                "update_mask": TEST_UPDATE_MASK,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @pytest.mark.asyncio
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_environment_client"))
    async def test_get_environment(self, mock_client) -> None:
        mock_env_client = AsyncMock(EnvironmentsAsyncClient)
        mock_client.return_value = mock_env_client
        await self.hook.get_environment(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.get_environment.assert_called_once_with(
            request={
                "name": self.hook.get_environment_name(
                    TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID
                ),
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @pytest.mark.asyncio
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_environment_client"))
    async def test_execute_airflow_command(self, mock_client) -> None:
        mock_env_client = AsyncMock(EnvironmentsAsyncClient)
        mock_client.return_value = mock_env_client
        await self.hook.execute_airflow_command(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            command=TEST_COMMAND,
            subcommand=TEST_SUBCOMMAND,
            parameters=TEST_PARAMETERS,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.execute_airflow_command.assert_called_once_with(
            request={
                "environment": self.hook.get_environment_name(
                    TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID
                ),
                "command": TEST_COMMAND,
                "subcommand": TEST_SUBCOMMAND,
                "parameters": TEST_PARAMETERS,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @pytest.mark.asyncio
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_environment_client"))
    async def test_poll_airflow_command(self, mock_client) -> None:
        mock_env_client = AsyncMock(EnvironmentsAsyncClient)
        mock_client.return_value = mock_env_client
        await self.hook.poll_airflow_command(
            project_id=TEST_GCP_PROJECT,
            region=TEST_GCP_REGION,
            environment_id=TEST_ENVIRONMENT_ID,
            execution_id=TEST_EXECUTION_ID,
            pod=TEST_POD,
            pod_namespace=TEST_POD_NAMESPACE,
            next_line_number=1,
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )
        mock_client.assert_called_once()
        mock_client.return_value.poll_airflow_command.assert_called_once_with(
            request={
                "environment": self.hook.get_environment_name(
                    TEST_GCP_PROJECT, TEST_GCP_REGION, TEST_ENVIRONMENT_ID
                ),
                "execution_id": TEST_EXECUTION_ID,
                "pod": TEST_POD,
                "pod_namespace": TEST_POD_NAMESPACE,
                "next_line_number": 1,
            },
            retry=TEST_RETRY,
            timeout=TEST_TIMEOUT,
            metadata=TEST_METADATA,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_sync_hook"))
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.make_composer_airflow_api_request"))
    async def test_get_dag_runs(
        self, mock_composer_airflow_api_request, mock_sync_hook, composer_airflow_version
    ) -> None:
        if composer_airflow_version == 3:
            expected_path = f"/api/v2/dags/{TEST_COMPOSER_DAG_ID}/dagRuns"
            mock_sync_hook.return_value.get_airflow_rest_api_version = mock.MagicMock(return_value="v2")
        else:
            expected_path = f"/api/v1/dags/{TEST_COMPOSER_DAG_ID}/dagRuns"
            mock_sync_hook.return_value.get_airflow_rest_api_version = mock.MagicMock(return_value="v1")
        mock_composer_airflow_api_request.return_value = ({"dag_runs": [], "total_entries": 0}, 200)
        await self.hook.get_dag_runs(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            timeout=TEST_TIMEOUT,
            composer_airflow_version=composer_airflow_version,
        )
        mock_composer_airflow_api_request.assert_called_once_with(
            method="GET",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path=expected_path,
            timeout=TEST_TIMEOUT,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("composer_airflow_version", "api_version"), [(2, "v1"), (3, "v2")])
    @mock.patch(
        COMPOSER_STRING.format("CloudComposerAsyncHook.make_composer_airflow_api_request"), autospec=True
    )
    async def test_get_dag_runs_requests_all_pages(
        self, mock_request, composer_airflow_version, api_version
    ) -> None:
        mock_request.side_effect = [
            ({"dag_runs": [{"dag_run_id": "1"}, {"dag_run_id": "2"}], "total_entries": 3}, 200),
            ({"dag_runs": [{"dag_run_id": "3"}], "total_entries": 3}, 200),
        ]
        query_parameters = {"test_key": "test_value"}
        result = await self.hook.get_dag_runs(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            composer_airflow_version=composer_airflow_version,
            query_parameters=query_parameters,
            timeout=TEST_TIMEOUT,
        )

        assert [dag_run["dag_run_id"] for dag_run in result["dag_runs"]] == ["1", "2", "3"]
        path = f"/api/{api_version}/dags/{TEST_COMPOSER_DAG_ID}/dagRuns?test_key=test_value"
        assert [call.kwargs["path"] for call in mock_request.call_args_list] == [path, f"{path}&offset=2"]
        assert query_parameters == {"test_key": "test_value"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(("composer_airflow_version", "api_version"), [(2, "v1"), (3, "v2")])
    @pytest.mark.parametrize(
        ("status_code", "expected_result"), [(200, {"dag_run_id": "a/b+00:00"}), (404, None)]
    )
    @mock.patch(
        COMPOSER_STRING.format("CloudComposerAsyncHook.make_composer_airflow_api_request"), autospec=True
    )
    async def test_get_dag_run(
        self, mock_request, status_code, expected_result, composer_airflow_version, api_version
    ) -> None:
        mock_request.return_value = ({"dag_run_id": "a/b+00:00"}, status_code)
        result = await self.hook.get_dag_run(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            composer_dag_run_id="a/b+00:00",
            composer_airflow_version=composer_airflow_version,
            timeout=TEST_TIMEOUT,
        )

        assert result == expected_result
        mock_request.assert_called_once_with(
            self.hook,
            method="GET",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path=f"/api/{api_version}/dags/{TEST_COMPOSER_DAG_ID}/dagRuns/a%2Fb%2B00%3A00",
            timeout=TEST_TIMEOUT,
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error_key", ["title", "detail"])
    @pytest.mark.parametrize("method", ["get_dag_run", "get_dag_runs"])
    @mock.patch(
        COMPOSER_STRING.format("CloudComposerAsyncHook.make_composer_airflow_api_request"), autospec=True
    )
    async def test_get_dag_runs_error(self, mock_request, method, error_key) -> None:
        mock_request.return_value = ({error_key: "Forbidden"}, 403)
        run_id = {"composer_dag_run_id": "test_run_id"} if method == "get_dag_run" else {}

        with pytest.raises(AirflowException, match="Forbidden"):
            await getattr(self.hook, method)(
                composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
                composer_dag_id=TEST_COMPOSER_DAG_ID,
                composer_airflow_version=3,
                **run_id,
            )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("composer_airflow_version", [2, 3])
    @pytest.mark.parametrize("query_parameters", [None, {"test_key": "test_value"}])
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.get_sync_hook"))
    @mock.patch(COMPOSER_STRING.format("CloudComposerAsyncHook.make_composer_airflow_api_request"))
    async def test_get_task_instances(
        self,
        mock_composer_airflow_api_request,
        mock_sync_hook,
        query_parameters,
        composer_airflow_version,
    ) -> None:
        query_string = "?test_key=test_value" if query_parameters else ""
        if composer_airflow_version == 3:
            expected_path = f"/api/v2/dags/{TEST_COMPOSER_DAG_ID}/dagRuns/~/taskInstances{query_string}"
            mock_sync_hook.return_value.get_airflow_rest_api_version = mock.MagicMock(return_value="v2")
        else:
            expected_path = f"/api/v1/dags/{TEST_COMPOSER_DAG_ID}/dagRuns/~/taskInstances{query_string}"
            mock_sync_hook.return_value.get_airflow_rest_api_version = mock.MagicMock(return_value="v1")

        mock_composer_airflow_api_request.return_value = ({}, 200)
        await self.hook.get_task_instances(
            composer_airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            composer_dag_id=TEST_COMPOSER_DAG_ID,
            query_parameters=query_parameters,
            composer_airflow_version=composer_airflow_version,
            timeout=TEST_TIMEOUT,
        )
        mock_composer_airflow_api_request.assert_called_once_with(
            method="GET",
            airflow_uri=TEST_COMPOSER_AIRFLOW_URI,
            path=expected_path,
            timeout=TEST_TIMEOUT,
        )
