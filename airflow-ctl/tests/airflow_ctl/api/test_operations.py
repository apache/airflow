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
import json
import uuid
from math import ceil
from typing import TYPE_CHECKING
from unittest.mock import Mock, patch

import httpx
import pytest
import structlog
from pydantic import BaseModel, RootModel, ValidationError

import airflowctl.api.datamodels.generated as generated_datamodels
from airflowctl.api.client import Client, ClientKind
from airflowctl.api.datamodels.auth_generated import LoginBody, LoginResponse
from airflowctl.api.datamodels.generated import (
    AssetAliasCollectionResponse,
    AssetAliasResponse,
    AssetCollectionResponse,
    AssetEventResponse,
    AssetResponse,
    AssetStateStoreCollectionResponse,
    AssetStateStoreResponse,
    BackfillCollectionResponse,
    BackfillPostBody,
    BackfillResponse,
    BulkActionOnExistence,
    BulkActionResponse,
    BulkBodyConnectionBody,
    BulkBodyPoolBody,
    BulkBodyVariableBody,
    BulkCreateActionConnectionBody,
    BulkCreateActionPoolBody,
    BulkCreateActionVariableBody,
    BulkResponse,
    ClearTaskInstancesBody,
    Config,
    ConfigOption,
    ConfigSection,
    ConnectionBody,
    ConnectionCollectionResponse,
    ConnectionResponse,
    ConnectionTestBody,
    ConnectionTestResponse,
    CreateAssetEventsBody,
    DAGCollectionResponse,
    DAGDetailsResponse,
    DAGPatchBody,
    DAGResponse,
    DagRunAssetReference,
    DAGRunCollectionResponse,
    DAGRunResponse,
    DagRunState,
    DagRunTriggeredByType,
    DagRunType,
    DagScheduleAssetReference,
    DagStatsCollectionResponse,
    DagStatsResponse,
    DagStatsStateResponse,
    DAGTagCollectionResponse,
    DAGVersionCollectionResponse,
    DagVersionResponse,
    DAGWarningCollectionResponse,
    DAGWarningResponse,
    DagWarningType,
    DryRunBackfillCollectionResponse,
    DryRunBackfillResponse,
    ImportErrorCollectionResponse,
    ImportErrorResponse,
    JobCollectionResponse,
    JobResponse,
    PluginCollectionResponse,
    PluginImportErrorCollectionResponse,
    PluginImportErrorResponse,
    PluginResponse,
    PoolBody,
    PoolCollectionResponse,
    PoolPatchBody,
    PoolResponse,
    Port,
    ProviderCollectionResponse,
    ProviderDetailsResponse,
    ProviderInfoResponse,
    ProviderResponse,
    QueuedEventCollectionResponse,
    QueuedEventResponse,
    ReprocessBehavior,
    TaskCollectionResponse,
    TaskDependencyCollectionResponse,
    TaskDependencyResponse,
    TaskInletAssetReference,
    TaskInstanceCollectionResponse,
    TaskInstanceResponse,
    TaskInstancesLogResponse,
    TaskInstanceState,
    TaskOutletAssetReference,
    TaskResponse,
    TaskStateStoreCollectionResponse,
    TaskStateStoreResponse,
    TeamName,
    TriggerDAGRunPostBody,
    VariableBody,
    VariableCollectionResponse,
    VariableResponse,
    VersionInfo,
    XComCollectionResponse,
    XComResponse,
    XComResponseNative,
)
from airflowctl.api.operations import (
    BaseOperations,
    ServerResponseError,
    _build_query_params,
    _tolerant_model,
)
from airflowctl.exceptions import AirflowCtlConnectionException, AirflowCtlException

if TYPE_CHECKING:
    from pydantic import NonNegativeInt


def make_api_client(
    transport: httpx.MockTransport | None = None,
    base_url: str = "test://server",
    token: str = "",
    kind: ClientKind = ClientKind.CLI,
) -> Client:
    """Get a client with a custom transport"""
    return Client(base_url=base_url, transport=transport, token=token, kind=kind)


class HelloResponse(BaseModel):
    name: str


class HelloCollectionResponse(BaseModel):
    hellos: list[HelloResponse]
    total_entries: int


class TestBaseOperations:
    def test_build_query_params_skips_none_and_serializes_datetime(self):
        logical_date = datetime.datetime(2025, 1, 1, 12, 30, tzinfo=datetime.UTC)

        assert _build_query_params(
            logical_date=logical_date,
            state=None,
            limit=10,
            order_by="-id",
        ) == {
            "logical_date": logical_date.isoformat(),
            "limit": 10,
            "order_by": "-id",
        }

    @pytest.mark.parametrize(
        ("operations", "args", "expected_path"),
        [
            ("variables", ("a#b",), "/api/v2/variables/a%23b"),
            ("variables", ("..",), "/api/v2/variables/%2E%2E"),
            ("connections", ("a?b",), "/api/v2/connections/a%3Fb"),
            ("pools", ("../variables/key",), "/api/v2/pools/..%2Fvariables%2Fkey"),
            ("dag_runs", ("dag_id", "run#1"), "/api/v2/dags/dag_id/dagRuns/run%231"),
        ],
    )
    def test_delete_encodes_path_params(self, operations, args, expected_path):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.raw_path.decode() == expected_path
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        getattr(client, operations).delete(*args)

    def test_server_connection_refused(self):
        # A real connect to localhost depends on the machine: a local web server answers, and WSL2
        # mirrored networking turns a closed loopback port into a timeout instead of a refusal.
        def handle_request(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectError("[Errno 111] Connection refused", request=request)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        with pytest.raises(
            AirflowCtlConnectionException, match="Connection refused. Is the API server running?"
        ):
            client.connections.get("1")

    def test_server_connection_timed_out(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            raise httpx.ConnectTimeout("Connection timed out", request=request)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        with pytest.raises(
            AirflowCtlConnectionException, match="Connection timed out. Is the API server running?"
        ):
            client.connections.get("1")

    def test_execute_list_raises_validation_error_for_non_json_response(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, headers={"content-type": "text/html"}, content=b"<html>login</html>")

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        with pytest.raises(ValidationError):
            client.pools.list()

    @pytest.mark.parametrize(
        ("total_entries", "limit", "expected_response"),
        [
            (1, 50, (HelloCollectionResponse(hellos=[HelloResponse(name="hello")], total_entries=1))),
            (
                150,
                50,
                (
                    HelloCollectionResponse(
                        hellos=[
                            HelloResponse(name="hello"),
                        ]
                        * 150,
                        total_entries=150,
                    )
                ),
            ),
            (
                90,
                50,
                (HelloCollectionResponse(hellos=[HelloResponse(name="hello")] * 90, total_entries=90)),
            ),
        ],
    )
    def test_execute_list(self, total_entries, limit, expected_response):
        get_response_mock = []

        mock_client = Mock()
        mock_client.get.side_effect = get_response_mock
        base_operation = BaseOperations(client=mock_client)

        nb_of_pages = ceil(total_entries / limit)
        for page in range(nb_of_pages):
            if page == nb_of_pages - 1 and (remaining_entries := total_entries % limit) > 0:
                # partial page
                get_response_mock.append(
                    Mock(
                        content=json.dumps(
                            {
                                "hellos": [{"name": "hello"}] * remaining_entries,
                                "total_entries": total_entries,
                            }
                        )
                    )
                )
                continue
            # page is full
            get_response_mock.append(
                Mock(
                    content=json.dumps(
                        {
                            "hellos": [{"name": "hello"}] * limit,
                            "total_entries": total_entries,
                        }
                    )
                )
            )

        response = base_operation.execute_list(
            path="some_fake_path", data_model=HelloCollectionResponse, limit=limit
        )

        assert expected_response == response

    def test_execute_list_sends_limit_to_server(self):
        """``limit`` must be included in request params so the server returns
        the expected page size.  Without it the server uses its own default
        (e.g. 100) which causes duplicate entries when ``limit`` differs."""
        mock_client = Mock()
        mock_client.get.return_value = Mock(
            content=json.dumps({"hellos": [{"name": "hello"}] * 3, "total_entries": 3})
        )
        base_operation = BaseOperations(client=mock_client)

        base_operation.execute_list(path="hello", data_model=HelloCollectionResponse, limit=50)

        call_params = mock_client.get.call_args_list[0]
        assert call_params.kwargs["params"]["limit"] == 50

    def test_execute_list_sends_limit_on_subsequent_pages(self):
        """Every paginated request must include ``limit`` so that offset
        arithmetic stays consistent with the actual page size returned."""
        mock_client = Mock()
        mock_client.get.side_effect = [
            Mock(content=json.dumps({"hellos": [{"name": "a"}, {"name": "b"}], "total_entries": 3})),
            Mock(content=json.dumps({"hellos": [{"name": "c"}], "total_entries": 3})),
        ]
        base_operation = BaseOperations(client=mock_client)

        response = base_operation.execute_list(path="hello", data_model=HelloCollectionResponse, limit=2)

        assert len(response.hellos) == 3
        # Verify limit is sent on both the first and second request
        for call in mock_client.get.call_args_list:
            assert call.kwargs["params"]["limit"] == 2

    def test_execute_list_advances_by_entries_received_when_server_caps_limit(self):
        """A server with a lower ``api.maximum_page_limit`` returns fewer entries than requested;
        paging must continue from what was received or the entries in between are skipped."""
        mock_client = Mock(spec=Client)
        mock_client.get.side_effect = [
            Mock(content=json.dumps({"hellos": [{"name": "a"}, {"name": "b"}], "total_entries": 5})),
            Mock(content=json.dumps({"hellos": [{"name": "c"}, {"name": "d"}], "total_entries": 5})),
            Mock(content=json.dumps({"hellos": [{"name": "e"}], "total_entries": 5})),
        ]
        base_operation = BaseOperations(client=mock_client)

        response = base_operation.execute_list(path="hello", data_model=HelloCollectionResponse, limit=50)

        assert [hello.name for hello in response.hellos] == ["a", "b", "c", "d", "e"]
        assert [call.kwargs["params"]["offset"] for call in mock_client.get.call_args_list] == [0, 2, 4]

    def test_execute_list_stops_when_server_returns_an_empty_page(self):
        mock_client = Mock()
        mock_client.get.side_effect = [
            Mock(content=json.dumps({"hellos": [{"name": "a"}], "total_entries": 3})),
            Mock(content=json.dumps({"hellos": [], "total_entries": 3})),
        ]
        base_operation = BaseOperations(client=mock_client)

        response = base_operation.execute_list(path="hello", data_model=HelloCollectionResponse, limit=50)

        assert [hello.name for hello in response.hellos] == ["a"]
        assert mock_client.get.call_count == 2

    def test_execute_list_returns_first_page_when_response_has_no_entries_list(self):
        class _CountOnlyResponse(BaseModel):
            total_entries: int

        mock_client = Mock()
        mock_client.get.return_value = Mock(content=json.dumps({"total_entries": 5}))
        base_operation = BaseOperations(client=mock_client)

        response = base_operation.execute_list(path="hello", data_model=_CountOnlyResponse, limit=2)

        assert response == _CountOnlyResponse(total_entries=5)
        assert mock_client.get.call_count == 1

    def test_execute_list_sends_offset_to_server(self):
        """``offset`` must reach the server on the first request, not only on subsequent pages."""
        rows = [{"name": name} for name in "abcdef"]

        def paged(path, params):
            # An absent ``offset`` is what the server would see as its own default of 0.
            start = params.get("offset", 0)
            return Mock(
                content=json.dumps(
                    {"hellos": rows[start : start + params["limit"]], "total_entries": len(rows)}
                )
            )

        mock_client = Mock()
        mock_client.get.side_effect = paged
        base_operation = BaseOperations(client=mock_client)

        response = base_operation.execute_list(
            path="hello", data_model=HelloCollectionResponse, offset=2, limit=2
        )

        assert [hello.name for hello in response.hellos] == ["c", "d", "e", "f"]

    @pytest.mark.parametrize("limit", [0, -1])
    def test_execute_list_rejects_non_positive_limit(self, limit):
        mock_client = Mock()
        base_operation = BaseOperations(client=mock_client)

        with pytest.raises(ValueError, match="limit must be a positive integer"):
            base_operation.execute_list(path="hello", data_model=HelloCollectionResponse, limit=limit)

        mock_client.get.assert_not_called()


class TestAssetsOperations:
    asset_id: int = 1
    asset_alias_id: int = 2
    dag_id: str = "dag_id"
    before: str = "2024-12-31T23:59:59+00:00"
    asset_response = AssetResponse(
        id=asset_id,
        name="asset",
        uri="asset_uri",
        extra={"extra": "extra"},  # type: ignore[dict-item]
        created_at=datetime.datetime(2024, 12, 31, 23, 59, 59),
        updated_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        scheduled_dags=[],
        producing_tasks=[],
        consuming_tasks=[],
        aliases=[],
        watchers=[],
        group="group",
    )
    asset_alias_response = AssetAliasResponse(
        id=asset_alias_id,
        name="asset",
        group="group",
    )

    asset_queued_event_response = QueuedEventResponse(
        dag_id=dag_id,
        asset_id=asset_id,
        created_at=datetime.datetime(2024, 12, 31, 23, 59, 59),
        dag_display_name=dag_id,
    )

    asset_queued_event_collection_response = QueuedEventCollectionResponse(
        queued_events=[asset_queued_event_response],
        total_entries=1,
    )
    asset_state_store_response = AssetStateStoreResponse(
        key="my_key",
        value={"my_val": 0},  # type: ignore[arg-type]
        updated_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
    )
    dag_run_response = DAGRunResponse(
        dag_display_name=dag_id,
        dag_run_id=dag_id,
        dag_id=dag_id,
        logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        queued_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        start_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        end_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        last_scheduling_decision=datetime.datetime(2025, 1, 1, 0, 0, 0),
        run_type=DagRunType.MANUAL,
        run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        state=DagRunState.RUNNING,
        triggered_by=DagRunTriggeredByType.UI,
        conf=None,
        note=None,
        dag_versions=[
            DagVersionResponse(
                id=uuid.uuid4(),
                version_number=1,
                dag_id=dag_id,
                bundle_name="bundle_name",
                bundle_version="1",
                created_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
                dag_display_name=dag_id,
                bundle_url=None,
            )
        ],
        duration=None,
        triggering_user_name=None,
        bundle_version=None,
        partition_key=None,
        partition_date=None,
    )

    asset_create_event_body = CreateAssetEventsBody(asset_id=asset_id, extra=None)

    assets_dag_reference = DagRunAssetReference(
        run_id="manual__2025-01-01T00:00:00+00:00",
        dag_id=dag_id,
        logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        start_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        end_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        state="RUNNING",
        data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        partition_key=None,
        triggering=True,
    )

    asset_event_response = AssetEventResponse(
        id=asset_id,
        asset_id=asset_id,
        uri="uri",
        name="asset",
        group="group",
        extra=None,
        source_task_id="task_id",
        source_dag_id=dag_id,
        source_run_id="manual__2025-01-01T00:00:00+00:00",
        source_map_index=1,
        created_dagruns=[assets_dag_reference],
        timestamp=datetime.datetime(2025, 1, 1, 0, 0, 0),
    )

    def test_get_asset(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/assets/{self.asset_id}"
            return httpx.Response(200, json=json.loads(self.asset_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.get(self.asset_id)
        assert response == self.asset_response

    def test_get_asset_ignores_fields_added_by_newer_servers(self):
        created_at = datetime.datetime(2024, 12, 31, 23, 59, 59)
        updated_at = datetime.datetime(2025, 1, 1, 0, 0, 0)
        expected = self.asset_response.model_copy(
            update={
                "scheduled_dags": [
                    DagScheduleAssetReference(
                        dag_id=self.dag_id, created_at=created_at, updated_at=updated_at
                    )
                ],
                "producing_tasks": [
                    TaskOutletAssetReference(
                        dag_id=self.dag_id, task_id="task_id", created_at=created_at, updated_at=updated_at
                    )
                ],
                "consuming_tasks": [
                    TaskInletAssetReference(
                        dag_id=self.dag_id, task_id="task_id", created_at=created_at, updated_at=updated_at
                    )
                ],
            }
        )
        asset_json = json.loads(expected.model_dump_json())
        for field in ("scheduled_dags", "producing_tasks", "consuming_tasks"):
            asset_json[field][0]["field_from_newer_server"] = "value"

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=asset_json)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        assert client.assets.get(self.asset_id) == expected

    def test_get_alias(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/assets/aliases/{self.asset_alias_id}"
            return httpx.Response(200, json=json.loads(self.asset_alias_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.get_alias(self.asset_alias_id)
        assert response == self.asset_alias_response

    def test_list(self):
        assets_collection_response = AssetCollectionResponse(
            assets=[self.asset_response],
            total_entries=1,
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/assets"
            return httpx.Response(200, json=json.loads(assets_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.list()
        assert response == assets_collection_response

    def test_list_aliases(self):
        assets_collection_response = AssetAliasCollectionResponse(
            asset_aliases=[self.asset_alias_response],
            total_entries=1,
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/assets/aliases"
            return httpx.Response(200, json=json.loads(assets_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.list_aliases()
        assert response == assets_collection_response

    @pytest.mark.parametrize(
        "created_dagrun",
        [
            pytest.param(assets_dag_reference, id="running"),
            pytest.param(
                assets_dag_reference.model_copy(
                    update={"start_date": None, "end_date": None, "state": "queued"}
                ),
                id="queued-without-start-date",
            ),
        ],
    )
    def test_create_event(self, created_dagrun):
        asset_event_response = self.asset_event_response.model_copy(
            update={"created_dagruns": [created_dagrun]}
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/assets/events"
            return httpx.Response(200, json=json.loads(asset_event_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.create_event(asset_event_body=self.asset_create_event_body)
        assert response == asset_event_response

    def test_create_event_ignores_fields_added_by_newer_servers(self):
        event_json = json.loads(self.asset_event_response.model_dump_json())
        event_json["created_dagruns"][0]["field_from_newer_server"] = "value"

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=event_json)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.create_event(asset_event_body=self.asset_create_event_body)
        assert response == self.asset_event_response

    def test_materialize(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/materialize"
            # The endpoint requires a request body, so the client must send one.
            assert json.loads(request.content) == {}
            return httpx.Response(200, json=json.loads(self.dag_run_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.materialize(asset_id=self.asset_id)
        assert response == self.dag_run_response

    def test_get_queued_events(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/queuedEvents"
            return httpx.Response(
                200, json=json.loads(self.asset_queued_event_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.get_queued_events(asset_id=self.asset_id)
        assert response == self.asset_queued_event_collection_response

    def test_get_dag_queued_events(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/assets/queuedEvents"
            return httpx.Response(
                200, json=json.loads(self.asset_queued_event_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.get_dag_queued_events(dag_id=self.dag_id, before=self.before)
        assert response == self.asset_queued_event_collection_response

    def test_get_dag_queued_event(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/assets/{self.asset_id}/queuedEvents"
            return httpx.Response(200, json=json.loads(self.asset_queued_event_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.get_dag_queued_event(dag_id=self.dag_id, asset_id=self.asset_id)
        assert response == self.asset_queued_event_response

    def test_delete_queued_events(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "DELETE"
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/queuedEvents"
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.delete_queued_events(asset_id=self.asset_id)
        assert response == self.asset_id

    def test_delete_dag_queued_events(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "DELETE"
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/assets/queuedEvents"
            assert request.url.params["before"] == self.before
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.delete_dag_queued_events(dag_id=self.dag_id, before=self.before)
        assert response == self.dag_id

    def test_delete_queued_event(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "DELETE"
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/assets/{self.asset_id}/queuedEvents"
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.delete_queued_event(dag_id=self.dag_id, asset_id=self.asset_id)
        assert response == self.asset_id

    def test_list_state_store(self):
        collection_response = AssetStateStoreCollectionResponse(
            asset_state_store=[self.asset_state_store_response],
            total_entries=1,
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/state-store"
            return httpx.Response(200, json=json.loads(collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.list_state_store(self.asset_id)
        assert response == collection_response

    def test_get_state_store(self):
        key = self.asset_state_store_response.key

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/state-store/{key}"
            return httpx.Response(200, json=json.loads(self.asset_state_store_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.get_state_store(self.asset_id, key)
        assert response == self.asset_state_store_response

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ('{"index": 0}', {"index": 0}),
            ("hello", "hello"),
        ],
    )
    def test_set_state_store(self, value, expected):
        key = self.asset_state_store_response.key

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "PUT"
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/state-store/{key}"
            assert json.loads(request.content) == {"value": expected}
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.set_state_store(self.asset_id, key, value)
        assert response == key

    def test_delete_state_store(self):
        key = self.asset_state_store_response.key

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "DELETE"
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/state-store/{key}"
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.delete_state_store(self.asset_id, key)
        assert response == key

    def test_clear_state_store(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "DELETE"
            assert request.url.path == f"/api/v2/assets/{self.asset_id}/state-store"
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.assets.clear_state_store(self.asset_id)
        assert response == self.asset_id


class TestBackfillOperations:
    backfill_id: NonNegativeInt = 1
    backfill_body = BackfillPostBody(
        dag_id="dag_id",
        from_date=datetime.datetime(2024, 12, 31, 23, 59, 59),
        to_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        run_backwards=False,
        dag_run_conf={},
        reprocess_behavior=ReprocessBehavior.COMPLETED,
        max_active_runs=1,
    )
    backfill_response = BackfillResponse(
        id=backfill_id,
        dag_id="dag_id",
        from_date=datetime.datetime(2024, 12, 31, 23, 59, 59),
        to_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        dag_run_conf={},
        is_paused=False,
        reprocess_behavior=ReprocessBehavior.COMPLETED,
        max_active_runs=1,
        created_at=datetime.datetime(2024, 12, 31, 23, 59, 59),
        completed_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        updated_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        dag_display_name="TEST_DAG_1",
    )
    backfills_collection_response = BackfillCollectionResponse(
        backfills=[backfill_response],
        total_entries=1,
    )
    dry_run_response = DryRunBackfillCollectionResponse(
        backfills=[
            DryRunBackfillResponse(
                logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
                partition_key=None,
                partition_date=None,
            )
        ],
        total_entries=1,
    )

    @pytest.mark.parametrize(
        ("operation", "path", "server_response"),
        [
            ("create", "backfills", backfill_response),
            ("create_dry_run", "backfills/dry_run", dry_run_response),
        ],
    )
    @pytest.mark.parametrize(
        ("request_fields", "expected_fields"),
        [({}, {}), ({"drain_dag": False}, {}), ({"drain_dag": True}, {"drain_dag": True})],
    )
    def test_create(self, operation, path, server_response, request_fields, expected_fields):
        expected_body = {
            "dag_id": "dag_id",
            "from_date": "2024-12-31T23:59:59",
            "to_date": "2025-01-01T00:00:00",
            "dag_run_conf": {},
            "reprocess_behavior": "completed",
            "max_active_runs": 1,
            **expected_fields,
        }

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/{path}"
            assert request.headers.get("content-type", "").startswith("application/json")
            assert json.loads(request.content.decode()) == expected_body
            return httpx.Response(200, json=json.loads(server_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = getattr(client.backfills, operation)(
            backfill=self.backfill_body.model_copy(update=request_fields)
        )
        assert response == server_response

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/backfills/{self.backfill_id}"
            return httpx.Response(200, json=json.loads(self.backfill_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.backfills.get(self.backfill_id)
        assert response == self.backfill_response

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/backfills"
            return httpx.Response(200, json=json.loads(self.backfills_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.backfills.list(dag_id="dag_id")
        assert response == self.backfills_collection_response

    def test_pause(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "PUT"
            assert request.url.path == f"/api/v2/backfills/{self.backfill_id}/pause"
            return httpx.Response(200, json=json.loads(self.backfill_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.backfills.pause(self.backfill_id)
        assert response == self.backfill_response

    def test_unpause(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "PUT"
            assert request.url.path == f"/api/v2/backfills/{self.backfill_id}/unpause"
            return httpx.Response(200, json=json.loads(self.backfill_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.backfills.unpause(self.backfill_id)
        assert response == self.backfill_response

    def test_cancel(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "PUT"
            assert request.url.path == f"/api/v2/backfills/{self.backfill_id}/cancel"
            return httpx.Response(200, json=json.loads(self.backfill_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.backfills.cancel(self.backfill_id)
        assert response == self.backfill_response


class TestConfigOperations:
    section: str = "core"
    option: str = "config"

    def test_get(self):
        response_config = Config(
            sections=[
                ConfigSection(
                    name=self.section,
                    options=[
                        ConfigOption(
                            key=self.option,
                            value="config",
                        )
                    ],
                )
            ]
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/config/section/{self.section}/option/{self.option}"
            return httpx.Response(200, json=response_config.model_dump())

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.configs.get(section=self.section, option=self.option)
        assert response == response_config

    def test_list(self):
        response_config = Config(
            sections=[
                ConfigSection(name="section-1", options=[ConfigOption(key="option-1", value="value-1")]),
                ConfigSection(name="section-2", options=[ConfigOption(key="option-2", value="value-2")]),
            ]
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/config"
            return httpx.Response(200, json=response_config.model_dump())

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.configs.list()
        assert response == response_config

    def test_get_ignores_fields_added_by_newer_servers(self):
        response_config = Config(
            sections=[
                ConfigSection(name=self.section, options=[ConfigOption(key=self.option, value="config")])
            ]
        )
        config_json = response_config.model_dump()
        config_json["field_from_newer_server"] = "value"
        config_json["sections"][0]["field_from_newer_server"] = "value"
        config_json["sections"][0]["options"][0]["field_from_newer_server"] = "value"

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=config_json)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        assert client.configs.get(section=self.section, option=self.option) == response_config

    def test_get_masked_value(self):
        """Verify that masked values from API are preserved in get() operation."""
        response_config = Config(
            sections=[
                ConfigSection(
                    name=self.section,
                    options=[
                        ConfigOption(
                            key="sensitive_key",
                            value="< hidden >",
                        )
                    ],
                )
            ]
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/config/section/{self.section}/option/sensitive_key"
            return httpx.Response(200, json=response_config.model_dump())

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.configs.get(section=self.section, option="sensitive_key")

        assert response == response_config
        assert response.sections[0].options[0].value == "< hidden >"


class TestConnectionsOperations:
    connection_id: str = "test_connection"
    conn_type: str = "conn_type"
    host: str = "host"
    schema_: str = "schema"
    login: str = "login"
    password: str = "password"
    port: int = 1
    extra: str = json.dumps({"extra": "extra"})
    connection = ConnectionBody(
        connection_id=connection_id,
        conn_type=conn_type,
        host=host,
        login=login,
        password=password,
        port=Port(port),
        extra=extra,
    )

    connection_response = ConnectionResponse(
        connection_id=connection_id,
        conn_type=conn_type,
        host=host,
        schema=schema_,
        login=login,
        password=password,
        port=port,
        extra=extra,
        description=None,
        team_name=None,
    )  # type: ignore[call-arg]

    connections_response = ConnectionCollectionResponse(
        connections=[connection_response],
        total_entries=1,
    )

    connection_bulk_body = BulkBodyConnectionBody(
        actions=[
            BulkCreateActionConnectionBody(
                action="create",
                entities=[connection],
                action_on_existence=BulkActionOnExistence.FAIL,
            )
        ]
    )

    connection_bulk_response = BulkResponse(
        create=BulkActionResponse(success=[connection_id], errors=[]),
        update=None,
        delete=None,
    )

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/connections/{self.connection_id}"
            return httpx.Response(
                200, json=json.loads(self.connection_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.get(self.connection_id)
        assert response == self.connection_response

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections"
            return httpx.Response(
                200, json=json.loads(self.connections_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.list()
        assert response == self.connections_response

    def test_create(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections"
            return httpx.Response(
                200, json=json.loads(self.connection_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.create(
            connection=self.connection,
        )
        assert response == self.connection_response

    def test_create_uses_schema_alias_in_request_body(self):
        connection = ConnectionBody(
            connection_id=self.connection_id,
            conn_type=self.conn_type,
            schema=self.schema_,
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections"
            request_body = json.loads(request.content.decode())
            assert request_body == {
                "connection_id": self.connection_id,
                "conn_type": self.conn_type,
                "schema": self.schema_,
            }
            assert "schema_" not in request_body
            return httpx.Response(
                200, json=json.loads(self.connection_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.create(
            connection=connection,
        )
        assert response == self.connection_response

    def test_bulk(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections"
            return httpx.Response(200, json=json.loads(self.connection_bulk_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.bulk(connections=self.connection_bulk_body)
        assert response == self.connection_bulk_response

    def test_bulk_uses_schema_alias_in_request_body(self):
        connection = ConnectionBody(
            connection_id=self.connection_id,
            conn_type=self.conn_type,
            schema=self.schema_,
        )
        connection_bulk_body = BulkBodyConnectionBody(
            actions=[
                BulkCreateActionConnectionBody(
                    action="create",
                    entities=[connection],
                    action_on_existence=BulkActionOnExistence.FAIL,
                )
            ]
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections"
            request_body = json.loads(request.content.decode())
            entity = request_body["actions"][0]["entities"][0]
            assert entity["schema"] == self.schema_
            assert "schema_" not in entity
            return httpx.Response(200, json=json.loads(self.connection_bulk_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.bulk(connections=connection_bulk_body)
        assert response == self.connection_bulk_response

    def test_create_defaults(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections/defaults"
            assert request.method == "POST"
            return httpx.Response(200, json={})

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.create_defaults()
        assert response is None

    def test_delete(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/connections/{self.connection_id}"
            return httpx.Response(
                200, json=json.loads(self.connection_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.delete(self.connection_id)
        assert response == self.connection_id

    def test_update(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/connections/{self.connection_id}"
            return httpx.Response(
                200, json=json.loads(self.connection_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.update(connection=self.connection)
        assert response == self.connection_response

    def test_update_uses_schema_alias_in_request_body(self):
        connection = ConnectionBody(
            connection_id=self.connection_id,
            conn_type=self.conn_type,
            schema=self.schema_,
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/connections/{self.connection_id}"
            request_body = json.loads(request.content.decode())
            assert request_body == {
                "connection_id": self.connection_id,
                "conn_type": self.conn_type,
                "schema": self.schema_,
            }
            assert "schema_" not in request_body
            return httpx.Response(
                200, json=json.loads(self.connection_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.update(connection=connection)
        assert response == self.connection_response

    def test_update_omits_unset_fields_from_request_body(self):
        # The API treats every key present in a PATCH body as an intentional value, so sending
        # unset fields as null clears the stored login, port, schema and description.
        connection = ConnectionBody(
            connection_id=self.connection_id,
            conn_type=self.conn_type,
            host="new-host",
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/connections/{self.connection_id}"
            assert json.loads(request.content.decode()) == {
                "connection_id": self.connection_id,
                "conn_type": self.conn_type,
                "host": "new-host",
            }
            return httpx.Response(
                200, json=json.loads(self.connection_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.update(connection=connection)
        assert response == self.connection_response

    def test_test(self):
        connection_test_response = ConnectionTestResponse(
            status=True,
            message="message",
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections/test"
            return httpx.Response(200, json=json.loads(connection_test_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.test(connection=ConnectionTestBody(connection_id=self.connection_id))
        assert response == connection_test_response

    @pytest.mark.parametrize(
        ("connection", "expected_body"),
        [
            pytest.param(
                ConnectionTestBody(connection_id="conn_id"), {"connection_id": "conn_id"}, id="stored"
            ),
            pytest.param(
                ConnectionTestBody(connection_id="conn_id", team_name=TeamName("team_a")),
                {"connection_id": "conn_id", "team_name": "team_a"},
                id="stored-in-a-team",
            ),
            pytest.param(
                ConnectionTestBody.model_validate(
                    {"connection_id": "conn_id", "conn_type": "http", "schema": "https"}
                ),
                {
                    "connection_id": "conn_id",
                    "conn_type": "http",
                    "description": None,
                    "host": None,
                    "login": None,
                    "schema": "https",
                    "port": None,
                    "password": None,
                    "extra": None,
                    "team_name": None,
                },
                id="complete-with-unset-fields-as-null",
            ),
        ],
    )
    def test_test_request_body(self, connection, expected_body):
        connection_test_response = ConnectionTestResponse(
            status=True,
            message="message",
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/connections/test"
            assert json.loads(request.content.decode()) == expected_body
            return httpx.Response(200, json=json.loads(connection_test_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.connections.test(connection=connection)
        assert response == connection_test_response

    @pytest.mark.parametrize("team_name", [None, TeamName("team_a")], ids=["no-team", "team"])
    def test_test_rejects_conn_type_without_the_rest_of_the_connection(self, team_name):
        def handle_request(request: httpx.Request) -> httpx.Response:
            raise AssertionError("No request should be sent")

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        with pytest.raises(
            AirflowCtlException, match="Send only connection_id to test the stored connection"
        ):
            client.connections.test(
                connection=ConnectionTestBody(
                    connection_id=self.connection_id, conn_type=self.conn_type, team_name=team_name
                )
            )


class TestDagOperations:
    dag_id = "dag_id"
    dag_display_name = "dag_display_name"
    dag_response = DAGResponse(
        dag_id=dag_id,
        dag_display_name=dag_display_name,
        is_paused=False,
        last_parsed_time=datetime.datetime(2024, 12, 31, 23, 59, 59),
        last_expired=datetime.datetime(2025, 1, 1, 0, 0, 0),
        fileloc="fileloc",
        relative_fileloc="relative_fileloc",
        description="description",
        timetable_summary="timetable_summary",
        timetable_description="timetable_description",
        timetable_partitioned=False,
        timetable_periodic=True,
        tags=[],
        max_active_tasks=1,
        max_active_runs=1,
        max_consecutive_failed_dag_runs=1,
        has_task_concurrency_limits=True,
        has_import_errors=True,
        next_dagrun_logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        owners=["apache-airflow"],
        is_backfillable=True,
        file_token="file_token",
        bundle_name="bundle_name",
        is_stale=False,
        last_parse_duration=None,
        bundle_version=None,
        allowed_run_types=None,
    )

    dag_details_response = DAGDetailsResponse(
        dag_id=dag_id,
        dag_display_name="dag_display_name",
        is_paused=False,
        last_parsed_time=datetime.datetime(2024, 12, 31, 23, 59, 59),
        last_expired=datetime.datetime(2025, 1, 1, 0, 0, 0),
        fileloc="fileloc",
        relative_fileloc="relative_fileloc",
        description="description",
        timetable_summary="timetable_summary",
        timetable_description="timetable_description",
        timetable_partitioned=False,
        timetable_periodic=True,
        tags=[],
        max_active_tasks=1,
        max_active_runs=1,
        max_consecutive_failed_dag_runs=1,
        has_task_concurrency_limits=True,
        has_import_errors=True,
        next_dagrun_logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        next_dagrun_run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        owners=["apache-airflow"],
        is_backfillable=True,
        catchup=False,
        dag_run_timeout=datetime.timedelta(days=1),
        asset_expression=None,
        doc_md=None,
        start_date=datetime.datetime(2024, 12, 31, 23, 59, 59),
        end_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        is_paused_upon_creation=False,
        params={},
        render_template_as_native_obj=True,
        template_search_path=[],
        timezone="timezone",
        last_parsed=datetime.datetime(2024, 12, 31, 23, 59, 59),
        file_token="file_token",
        concurrency=1,
        bundle_name="bundle_name",
        is_stale=False,
        last_parse_duration=None,
        bundle_version=None,
        allowed_run_types=None,
        default_args=None,
        latest_dag_version=None,
    )

    dag_tag_collection_response = DAGTagCollectionResponse(
        tags=["tag"],
        total_entries=1,
    )

    dag_collection_response = DAGCollectionResponse(
        dags=[dag_response],
        total_entries=1,
    )

    import_error_response = ImportErrorResponse(
        import_error_id=0,
        timestamp=datetime.datetime(2025, 1, 1, 0, 0, 0),
        filename="filename",
        source_reference=None,
        bundle_name="bundle_name",
        stack_trace="stack_trace",
        file_token="file_token",
    )

    import_error_collection_response = ImportErrorCollectionResponse(
        import_errors=[import_error_response],
        total_entries=1,
    )

    dag_stats_collection_response = DagStatsCollectionResponse(
        dags=[
            DagStatsResponse(
                dag_id=dag_id,
                dag_display_name=dag_id,
                stats=[DagStatsStateResponse(state=DagRunState.RUNNING, count=1)],
            )
        ],
        total_entries=1,
    )

    dag_version_response = DagVersionResponse(
        id=uuid.uuid4(),
        version_number=1,
        dag_id=dag_id,
        bundle_name="bundle_name",
        bundle_version="1",
        created_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        dag_display_name=dag_id,
        bundle_url=None,
    )

    dag_version_collection_response = DAGVersionCollectionResponse(
        dag_versions=[dag_version_response],
        total_entries=1,
    )

    dag_warning_collection_response = DAGWarningCollectionResponse(
        dag_warnings=[
            DAGWarningResponse(
                dag_id=dag_id,
                warning_type=DagWarningType.NON_EXISTENT_POOL,
                message="message",
                timestamp=datetime.datetime(2025, 1, 1, 0, 0, 0),
                dag_display_name=dag_display_name,
            )
        ],
        total_entries=1,
    )

    dag_patch_body = DAGPatchBody(
        is_paused=True,
    )

    # DagRun related
    trigger_dag_run = TriggerDAGRunPostBody(conf=None, note=None, logical_date=None)

    dag_id = "dag_id"
    dag_run_id = "dag_run_id"
    dag_run_response = DAGRunResponse(
        dag_display_name=dag_run_id,
        dag_run_id=dag_run_id,
        dag_id=dag_id,
        logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        queued_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        start_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        end_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        last_scheduling_decision=datetime.datetime(2025, 1, 1, 0, 0, 0),
        run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        run_type=DagRunType.MANUAL,
        state=DagRunState.RUNNING,
        triggered_by=DagRunTriggeredByType.UI,
        conf={},
        note=None,
        dag_versions=[
            DagVersionResponse(
                id=uuid.uuid4(),
                version_number=1,
                dag_id=dag_id,
                bundle_name="bundle_name",
                bundle_version="1",
                created_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
                dag_display_name=dag_id,
                bundle_url=None,
            )
        ],
        duration=None,
        triggering_user_name=None,
        bundle_version=None,
        partition_key=None,
        partition_date=None,
    )

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id"
            return httpx.Response(200, json=json.loads(self.dag_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.get("dag_id")
        assert response == self.dag_response

    def test_get_details(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id/details"
            return httpx.Response(200, json=json.loads(self.dag_details_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.get_details("dag_id")
        assert response == self.dag_details_response

    @pytest.mark.parametrize(
        ("operation", "path", "payload_attr"),
        [
            (lambda dags, patch_body: dags.get("dag_id"), "/api/v2/dags/dag_id", "dag_response"),
            (
                lambda dags, patch_body: dags.get_details("dag_id"),
                "/api/v2/dags/dag_id/details",
                "dag_details_response",
            ),
            (
                lambda dags, patch_body: dags.update(dag_id="dag_id", dag_body=patch_body),
                "/api/v2/dags/dag_id",
                "dag_response",
            ),
        ],
        ids=["get", "get_details", "update"],
    )
    @pytest.mark.parametrize(
        "omitted_field",
        ["is_backfillable", "timetable_periodic", "owners", "tags"],
    )
    def test_single_object_response_tolerates_field_an_older_server_omits(
        self, operation, path, payload_attr, omitted_field
    ):
        """A server on an older Airflow line omits fields the generated models declare as required.

        The omitted field must be left honestly ``None`` rather than filled with a
        synthesized type default that would be indistinguishable from a real value.
        """
        payload = json.loads(getattr(self, payload_attr).model_dump_json())
        del payload[omitted_field]

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == path
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = operation(client.dags, self.dag_patch_body)

        assert response.dag_id == self.dag_id
        assert getattr(response, omitted_field) is None

    def test_collection_response_tolerates_field_an_older_server_omits_from_an_item(self):
        payload = json.loads(self.dag_collection_response.model_dump_json())
        del payload["dags"][0]["owners"]

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags"
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.list()

        assert response.dags[0].owners is None

    def test_single_object_response_warns_on_stderr_about_the_fields_it_leaves_unset(self, capsys):
        payload = json.loads(self.dag_response.model_dump_json())
        del payload["is_backfillable"]

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        client.dags.get("dag_id")

        captured = capsys.readouterr()
        assert captured.out == ""
        assert "DAGResponse" in captured.err
        assert "is_backfillable" in captured.err

    def test_single_object_response_raises_when_a_present_field_mismatches(self):
        payload = json.loads(self.dag_response.model_dump_json())
        del payload["is_backfillable"]
        payload["max_active_tasks"] = "not-an-int"

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        with pytest.raises(ValidationError) as exc_info:
            client.dags.get("dag_id")

        assert {error["loc"] for error in exc_info.value.errors()} == {
            ("is_backfillable",),
            ("max_active_tasks",),
        }

    def test_get_tags(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dagTags"
            return httpx.Response(200, json=json.loads(self.dag_tag_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.get_tags()
        assert response == self.dag_tag_collection_response

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags"
            return httpx.Response(200, json=json.loads(self.dag_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.list()
        assert response == self.dag_collection_response

    def test_update(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id"
            return httpx.Response(200, json=json.loads(self.dag_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.update(dag_id="dag_id", dag_body=self.dag_patch_body)
        assert response == self.dag_response

    def test_update_omits_none_fields_from_request_body(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert json.loads(request.content.decode()) == {"is_paused": True}
            return httpx.Response(200, json=json.loads(self.dag_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.update(dag_id="dag_id", dag_body=self.dag_patch_body)
        assert response == self.dag_response

    def test_delete(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id"
            return httpx.Response(200, json=json.loads(self.dag_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.delete(dag_id="dag_id")
        assert response == self.dag_id

    def test_get_import_error(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/importErrors/0"
            return httpx.Response(200, json=json.loads(self.import_error_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.get_import_error(import_error_id=0)
        assert response == self.import_error_response

    def test_list_import_errors(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/importErrors"
            return httpx.Response(
                200, json=json.loads(self.import_error_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.list_import_errors()
        assert response == self.import_error_collection_response

    def test_get_stats(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dagStats"
            return httpx.Response(200, json=json.loads(self.dag_stats_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.get_stats(dag_ids=["dag_id"])
        assert response == self.dag_stats_collection_response

    def test_get_version(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id/dagVersions/0"
            return httpx.Response(200, json=json.loads(self.dag_version_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.get_version(dag_id="dag_id", version_number="0")
        assert response == self.dag_version_response

    def test_list_version(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id/dagVersions"
            return httpx.Response(
                200, json=json.loads(self.dag_version_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.list_version(dag_id="dag_id")
        assert response == self.dag_version_collection_response

    def test_list_warning(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dagWarnings"
            return httpx.Response(
                200, json=json.loads(self.dag_warning_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.list_warning()
        assert response == self.dag_warning_collection_response

    @pytest.mark.parametrize(
        ("request_fields", "expected_fields"),
        [
            ({}, {}),
            ({"drain_dag": False, "bundle_version": None}, {}),
            ({"drain_dag": True}, {"drain_dag": True}),
            ({"bundle_version": "version-1"}, {"bundle_version": "version-1"}),
        ],
    )
    def test_trigger(self, request_fields, expected_fields):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/dagRuns"
            assert json.loads(request.content) == {"logical_date": None, "conf": {}, **expected_fields}
            return httpx.Response(200, json=json.loads(self.dag_run_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dags.trigger(
            dag_id=self.dag_id, trigger_dag_run=TriggerDAGRunPostBody(logical_date=None, **request_fields)
        )
        assert response == self.dag_run_response


class TestDagRunOperations:
    dag_id = "dag_id"
    dag_run_id = "dag_run_id"
    dag_run_response = DAGRunResponse(
        dag_display_name=dag_run_id,
        dag_run_id=dag_run_id,
        dag_id=dag_id,
        logical_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        queued_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        start_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        end_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        data_interval_start=datetime.datetime(2025, 1, 1, 0, 0, 0),
        data_interval_end=datetime.datetime(2025, 1, 1, 0, 0, 0),
        last_scheduling_decision=datetime.datetime(2025, 1, 1, 0, 0, 0),
        run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        run_type=DagRunType.MANUAL,
        state=DagRunState.RUNNING,
        triggered_by=DagRunTriggeredByType.UI,
        conf={},
        note=None,
        dag_versions=[
            DagVersionResponse(
                id=uuid.uuid4(),
                version_number=1,
                dag_id=dag_id,
                bundle_name="bundle_name",
                bundle_version="1",
                created_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
                dag_display_name=dag_id,
                bundle_url=None,
            )
        ],
        duration=None,
        triggering_user_name=None,
        bundle_version=None,
        partition_key=None,
        partition_date=None,
    )

    dag_run_collection_response = DAGRunCollectionResponse(
        dag_runs=[dag_run_response],
        total_entries=1,
    )

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}"
            return httpx.Response(200, json=json.loads(self.dag_run_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.get(dag_id=self.dag_id, dag_run_id=self.dag_run_id)
        assert response == self.dag_run_response

    @pytest.mark.parametrize("suppress_error_log", [False, True])
    def test_get_passes_error_log_suppression_extension(self, suppress_error_log):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.extensions["airflowctl_suppress_error_log"] is suppress_error_log
            return httpx.Response(200, json=json.loads(self.dag_run_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.get(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            suppress_error_log=suppress_error_log,
        )
        assert response == self.dag_run_response

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/dagRuns"
            assert {key: value for key, value in request.url.params.items() if "date" in key} == {
                "start_date_gte": "2025-01-01T00:00:00",
                "end_date_lte": "2025-01-02T00:00:00",
            }
            return httpx.Response(200, json=json.loads(self.dag_run_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.list(
            dag_id=self.dag_id,
            start_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
            end_date=datetime.datetime(2025, 1, 2, 0, 0, 0),
            state=DagRunState.RUNNING,
            limit=1,
        )
        assert response == self.dag_run_collection_response

    @pytest.mark.parametrize("suppress_error_log", [False, True])
    def test_list_passes_error_log_suppression_extension(self, suppress_error_log):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.extensions["airflowctl_suppress_error_log"] is suppress_error_log
            return httpx.Response(200, json=json.loads(self.dag_run_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.list(
            dag_id=self.dag_id,
            limit=1,
            suppress_error_log=suppress_error_log,
        )
        assert response == self.dag_run_collection_response

    def test_list_with_logical_date_filters_and_order(self):
        logical_date = datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC)

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert dict(request.url.params) == {
                "limit": "1",
                "logical_date_gte": logical_date.isoformat(),
                "logical_date_lte": logical_date.isoformat(),
                "order_by": "-id",
            }
            return httpx.Response(200, json=json.loads(self.dag_run_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.list(
            dag_id=self.dag_id,
            logical_date_gte=logical_date,
            logical_date_lte=logical_date,
            order_by="-id",
            limit=1,
        )
        assert response == self.dag_run_collection_response

    def test_list_with_clear_filters(self):
        logical_date_start = datetime.datetime(2025, 1, 1, 0, 0, 0, tzinfo=datetime.UTC)
        logical_date_end = datetime.datetime(2025, 1, 2, 23, 59, 59, tzinfo=datetime.UTC)
        partition_day_start = datetime.date(2025, 2, 1)
        partition_day_end = datetime.date(2025, 2, 4)

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/dagRuns"
            # Asserted exactly: a name the endpoint does not declare is silently ignored by
            # FastAPI, so an unfiltered list would come back and the caller would act on it.
            assert dict(request.url.params) == {
                "limit": "50",
                "offset": "100",
                "logical_date_gte": logical_date_start.isoformat(),
                "logical_date_lte": logical_date_end.isoformat(),
                "partition_date_gte": partition_day_start.isoformat(),
                "partition_date_lte": partition_day_end.isoformat(),
                "order_by": "logical_date",
                "partition_key_pattern": "2025-01-01",
            }
            return httpx.Response(200, json=json.loads(self.dag_run_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.list(
            dag_id=self.dag_id,
            limit=50,
            offset=100,
            logical_date_gte=logical_date_start,
            logical_date_lte=logical_date_end,
            partition_date_gte=partition_day_start,
            partition_date_lte=partition_day_end,
            order_by="logical_date",
            partition_key_pattern="2025-01-01",
        )

        assert response == self.dag_run_collection_response

    @pytest.mark.parametrize(
        (
            "dag_id_input",
            "state",
            "limit",
            "start_date",
            "end_date",
            "expected_path_suffix",
            "expected_params_subset",
        ),
        [
            # Test --limit with various values and configurations (covers CLI --limit flag)
            ("dag1", "queued", 5, None, None, "dag1", {"state": "queued", "limit": "5"}),
            (None, "running", 1, None, None, "~", {"state": "running", "limit": "1"}),
            (
                "example_dag",
                "success",
                10,
                None,
                None,
                "example_dag",
                {"state": "success", "limit": "10"},
            ),
            ("dag2", "failed", 0, None, None, "dag2", {"state": "failed", "limit": "0"}),
        ],
        ids=["limit-5", "all-dags-limit-1", "string-state-limit-10", "limit-zero"],
    )
    def test_list_with_various_limits(
        self,
        dag_id_input: str | None,
        state: str | DagRunState,
        limit: int,
        start_date: datetime.datetime | None,
        end_date: datetime.datetime | None,
        expected_path_suffix: str,
        expected_params_subset: dict,
    ) -> None:
        """Test listing dag runs with various limit values (especially --limit flag)."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path.endswith(f"/dags/{expected_path_suffix}/dagRuns")
            params = dict(request.url.params)
            for key, value in expected_params_subset.items():
                assert key in params
                assert str(params[key]) == str(value)
            return httpx.Response(200, json=json.loads(self.dag_run_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.list(
            state=state,
            limit=limit,
            start_date=start_date,
            end_date=end_date,
            dag_id=dag_id_input,
        )
        assert response == self.dag_run_collection_response

    def test_list_without_state_does_not_send_state_param(self):
        """`state` is optional: omitting it must not send ``state=None`` to the API."""
        captured_params: dict[str, str] = {}

        def handle_request(request: httpx.Request) -> httpx.Response:
            captured_params.update(dict(request.url.params))
            return httpx.Response(200, json=json.loads(self.dag_run_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.list(limit=5)
        assert response == self.dag_run_collection_response
        assert "state" not in captured_params
        assert captured_params["limit"] == "5"

    def test_delete(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}"
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.delete(dag_id=self.dag_id, dag_run_id=self.dag_run_id)
        assert response == self.dag_run_id


class TestValidateResponseTolerance:
    """
    Cross-cutting coverage for ``validate_response``'s tolerant-twin fallback.

    These target failure modes the old type-defaults implementation could not handle at
    all: it had no default for a required enum or datetime field, so it produced ``None``
    for them anyway, and the second (real) ``model_validate`` call then raised because
    ``None`` is not a valid enum member or datetime -- the very omission the fallback was
    supposed to tolerate blew up one call later instead.
    """

    dag_id = "dag_id"
    dag_run_id = "dag_run_id"

    def _dag_run_payload(self, dag_run_id: str | None = None) -> dict:
        return json.loads(
            DAGRunResponse(
                dag_display_name=dag_run_id or self.dag_run_id,
                dag_run_id=dag_run_id or self.dag_run_id,
                dag_id=self.dag_id,
                logical_date=datetime.datetime(2025, 1, 1),
                queued_at=datetime.datetime(2025, 1, 1),
                start_date=datetime.datetime(2025, 1, 1),
                end_date=datetime.datetime(2025, 1, 1),
                data_interval_start=datetime.datetime(2025, 1, 1),
                data_interval_end=datetime.datetime(2025, 1, 1),
                last_scheduling_decision=datetime.datetime(2025, 1, 1),
                run_after=datetime.datetime(2025, 1, 1),
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
                triggered_by=DagRunTriggeredByType.UI,
                conf={},
                note=None,
                dag_versions=[],
                duration=None,
                triggering_user_name=None,
                bundle_version=None,
                partition_key=None,
                partition_date=None,
            ).model_dump_json()
        )

    def test_missing_required_enum_field_is_left_none(self):
        """``DAGRunResponse.state`` is a required enum with no default -- the old
        type-defaults fallback had no entry for it at all and produced ``None``, which the
        second ``model_validate`` call then rejected as not being a valid enum member."""
        payload = self._dag_run_payload()
        del payload["state"]

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.get(dag_id=self.dag_id, dag_run_id=self.dag_run_id)

        assert response.state is None

    def test_missing_required_datetime_field_is_left_none(self):
        """``DAGRunResponse.run_after`` is a required datetime with no default."""
        payload = self._dag_run_payload()
        del payload["run_after"]

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.get(dag_id=self.dag_id, dag_run_id=self.dag_run_id)

        assert response.run_after is None

    def test_tolerant_twin_instance_is_still_isinstance_of_the_original_model(self):
        payload = self._dag_run_payload()
        del payload["state"]

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.dag_runs.get(dag_id=self.dag_id, dag_run_id=self.dag_run_id)

        assert isinstance(response, DAGRunResponse)

    def _dag_details_payload(self) -> dict:
        return json.loads(
            DAGDetailsResponse(
                dag_id=self.dag_id,
                dag_display_name=self.dag_id,
                is_paused=False,
                is_stale=False,
                last_parsed_time=None,
                last_parse_duration=None,
                last_expired=None,
                bundle_name=None,
                bundle_version=None,
                relative_fileloc=None,
                fileloc=None,
                description=None,
                timetable_summary=None,
                timetable_description=None,
                timetable_partitioned=False,
                timetable_periodic=True,
                tags=[],
                max_active_tasks=1,
                max_active_runs=None,
                max_consecutive_failed_dag_runs=1,
                has_task_concurrency_limits=True,
                has_import_errors=False,
                next_dagrun_logical_date=None,
                next_dagrun_data_interval_start=None,
                next_dagrun_data_interval_end=None,
                next_dagrun_run_after=None,
                allowed_run_types=None,
                owners=[],
                catchup=False,
                dag_run_timeout=None,
                asset_expression=None,
                doc_md=None,
                start_date=None,
                end_date=None,
                is_paused_upon_creation=False,
                params={},
                render_template_as_native_obj=True,
                template_search_path=None,
                timezone=None,
                last_parsed=None,
                default_args=None,
                is_backfillable=True,
                file_token="file_token",
                concurrency=1,
                latest_dag_version=None,
            ).model_dump_json()
        )

    def test_polymorphic_union_member_missing_a_required_field_still_raises(self, capsys):
        """
        Regression test for a real defect a prior version of the tolerant-twin builder had:
        rewriting every member of a model-valued union (here
        ``DAGDetailsResponse.asset_expression``) to its all-optional twin let pydantic's
        smart-union match a payload shaped for one member -- but missing that member's
        required subfields -- anyway, silently validating to an empty node instead of
        raising. A polymorphic union (two or more non-``None`` model members) must never be
        rewritten, so no member can swallow a malformed payload this way; only the field
        being missing entirely may still fall back to ``None``.
        """
        payload = self._dag_details_payload()
        del payload["timetable_periodic"]  # an unrelated field an older server omits
        # Shaped like an AssetExpressionAsset leaf but missing its required "uri" and
        # "group" -- no union member actually matches this payload.
        payload["asset_expression"] = {"asset": {"name": "n"}}

        def handle_request(request: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json=payload)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        with pytest.raises(ValidationError):
            client.dags.get_details(dag_id=self.dag_id)

        assert capsys.readouterr().err == ""

    def test_execute_list_reassembly_tolerates_a_later_page_missing_a_field(self):
        """
        ``BaseOperations.execute_list`` reassembles pages by constructing a fresh
        ``data_model`` and re-validating it. If a later page's item needed the tolerant
        fallback for a required, non-Optional field (e.g. a missing ``bool``), that
        reassembly must not re-raise on the very field it just tolerated.
        """

        class _StrictItem(BaseModel):
            name: str
            is_special: bool

        class _StrictItemCollection(BaseModel):
            items: list[_StrictItem]
            total_entries: int

        first_page = {"items": [{"name": "a", "is_special": True}], "total_entries": 2}
        second_page_item = {"name": "b"}  # is_special omitted, as an older server would.

        pages = [
            Mock(spec=httpx.Response, content=json.dumps(first_page)),
            Mock(spec=httpx.Response, content=json.dumps({"items": [second_page_item], "total_entries": 2})),
        ]
        mock_client = Mock(spec=Client)
        mock_client.get.side_effect = pages
        base_operation = BaseOperations(client=mock_client)

        response = base_operation.execute_list(path="items", data_model=_StrictItemCollection, limit=1)

        assert [item.name for item in response.items] == ["a", "b"]
        assert response.items[0].is_special is True
        assert response.items[1].is_special is None

    def test_execute_list_returns_the_first_page_when_total_entries_is_omitted(self):
        class _Item(BaseModel):
            name: str

        class _ItemCollection(BaseModel):
            items: list[_Item]
            total_entries: int

        mock_client = Mock(spec=Client)
        mock_client.get.return_value = Mock(
            spec=httpx.Response, content=json.dumps({"items": [{"name": "a"}]})
        )
        base_operation = BaseOperations(client=mock_client)

        response = base_operation.execute_list(path="items", data_model=_ItemCollection, limit=1)

        assert [item.name for item in response.items] == ["a"]
        assert response.total_entries is None
        mock_client.get.assert_called_once()


class TestTolerantModelBuilderCoversAllGeneratedModels:
    """
    Structural smoke test for the tolerant-twin builder itself.

    Every non-``RootModel`` model in the generated datamodels must produce a tolerant twin
    that validates an empty payload, proving the builder neither explodes nor infinitely
    recurses on any of them -- including the two that are mutually self-referential
    (``AssetExpressionAll`` <-> ``AssetExpressionAny``), which no longer needs a cycle guard
    now that a polymorphic union (the only path back into either model) is never rewritten.
    """

    def test_every_generated_model_builds_a_tolerant_twin_that_validates_an_empty_payload(self):
        models = [
            obj
            for obj in vars(generated_datamodels).values()
            if isinstance(obj, type)
            and issubclass(obj, BaseModel)
            and not issubclass(obj, RootModel)
            and obj.__module__ == generated_datamodels.__name__
        ]
        # A generous floor, not the exact count: guards against a filter bug (e.g. the
        # RootModel exclusion swallowing everything) making this loop -- and the assertion
        # below -- vacuously pass over zero models.
        assert len(models) > 150

        failures: dict[str, str] = {}
        for model in models:
            try:
                twin = _tolerant_model(model)
                twin.model_validate({})
            except Exception as exc:
                failures[model.__name__] = repr(exc)

        assert failures == {}

    def test_tolerant_twin_preserves_the_original_field_alias(self):
        """
        ``FieldInfo.merge_field_infos`` is a semi-public pydantic API; if a future pydantic
        release changes how it copies metadata, this must fail loudly here rather than
        silently drop the alias and only surface when a real server payload keyed by the
        alias (``ConnectionsOperations`` reads/writes ``schema`` on the wire, see
        ``ConnectionResponse.schema_``) fails to bind to the tolerant twin.
        """
        twin = _tolerant_model(ConnectionResponse)

        assert twin.model_fields["schema_"].alias == "schema"


class TestJobsOperations:
    job_response = JobResponse(
        id=1,
        dag_id="dag_id",
        state="state",
        job_type="job_type",
        start_date=datetime.datetime(2024, 12, 31, 23, 59, 59),
        end_date=datetime.datetime(2025, 1, 1, 0, 0, 0),
        latest_heartbeat=datetime.datetime(2025, 1, 1, 0, 0, 0),
        executor_class="LocalExecutor",
        hostname="hostname",
        unixname="unixname",
    )

    job_collection_response = JobCollectionResponse(
        jobs=[job_response],
        total_entries=1,
    )

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/jobs"
            params = dict(request.url.params)
            assert params["job_type"] == "job_type"
            assert params["hostname"] == "hostname"
            assert params["is_alive"] == "true"
            assert params["dag_id"] == "dag_id"
            assert params["job_state"] == "success"
            assert params["order_by"] == "-start_date"
            assert params["limit"] == "50"
            return httpx.Response(200, json=json.loads(self.job_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.jobs.list(
            job_type="job_type",
            hostname="hostname",
            is_alive=True,
            dag_id="dag_id",
            state="success",
            order_by="-start_date",
        )
        assert response == self.job_collection_response

    def test_list_with_limit_returns_single_page(self):
        requests = []

        def handle_request(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            assert request.url.path == "/api/v2/jobs"
            params = dict(request.url.params)
            assert params["limit"] == "1"
            assert params["order_by"] == "-start_date"
            return httpx.Response(
                200,
                json={
                    **json.loads(self.job_collection_response.model_dump_json()),
                    "total_entries": 2,
                },
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.jobs.list(limit=1)

        assert response.jobs == self.job_collection_response.jobs
        assert response.total_entries == 2
        assert len(requests) == 1

    def test_list_with_limit_preserves_explicit_order_by(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/jobs"
            params = dict(request.url.params)
            assert params["limit"] == "1"
            assert params["order_by"] == "id"
            return httpx.Response(200, json=json.loads(self.job_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.jobs.list(limit=1, order_by="id")

        assert response == self.job_collection_response

    @pytest.mark.parametrize(
        ("job_type", "hostname", "is_alive", "dag_id", "state", "expected_subset"),
        [
            (None, None, None, None, None, {}),
            ("scheduler", None, None, None, None, {"job_type": "scheduler"}),
            (None, "host-a", None, None, None, {"hostname": "host-a"}),
            (None, None, False, None, None, {"is_alive": "false"}),
            (None, None, None, "dag_a", None, {"dag_id": "dag_a"}),
            (None, None, None, None, "running", {"job_state": "running"}),
        ],
    )
    def test_list_omits_empty_filters(self, job_type, hostname, is_alive, dag_id, state, expected_subset):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/jobs"
            params = dict(request.url.params)
            assert params["limit"] == "50"
            assert params["order_by"] == "-start_date"
            for key, value in expected_subset.items():
                assert params[key] == value

            assert ("job_type" in params) is ("job_type" in expected_subset)
            assert ("hostname" in params) is ("hostname" in expected_subset)
            assert ("is_alive" in params) is ("is_alive" in expected_subset)
            assert ("dag_id" in params) is ("dag_id" in expected_subset)
            assert ("job_state" in params) is ("job_state" in expected_subset)
            return httpx.Response(200, json=json.loads(self.job_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.jobs.list(
            job_type=job_type,
            hostname=hostname,
            is_alive=is_alive,
            dag_id=dag_id,
            state=state,
        )
        assert response == self.job_collection_response


class TestPoolsOperations:
    pool_name = "pool_name"
    pool = PoolBody(
        name=pool_name,
        slots=1,
        description="description",
        include_deferred=True,
    )
    pools_bulk_body = BulkBodyPoolBody(
        actions=[
            BulkCreateActionPoolBody(
                action="create",
                entities=[pool],
                action_on_existence=BulkActionOnExistence.FAIL,
            )
        ]
    )
    pool_response = PoolResponse(
        name=pool_name,
        slots=1,
        description="description",
        include_deferred=True,
        occupied_slots=1,
        running_slots=1,
        queued_slots=1,
        scheduled_slots=1,
        open_slots=1,
        deferred_slots=1,
        team_name=None,
    )
    pool_response_collection = PoolCollectionResponse(
        pools=[pool_response],
        total_entries=1,
    )
    pool_patch_body = PoolPatchBody(pool=pool_name, description="description")
    pool_bulk_response = BulkResponse(
        create=BulkActionResponse(success=[pool_name], errors=[]),
        update=None,
        delete=None,
    )

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/pools/{self.pool_name}"
            return httpx.Response(200, json=json.loads(self.pool_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.pools.get(self.pool_name)
        assert response == self.pool_response

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/pools"
            return httpx.Response(200, json=json.loads(self.pool_response_collection.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.pools.list()
        assert response == self.pool_response_collection

    def test_create(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/pools"
            return httpx.Response(200, json=json.loads(self.pool_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.pools.create(pool=self.pool)
        assert response == self.pool_response

    def test_bulk(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/pools"
            return httpx.Response(200, json=json.loads(self.pool_bulk_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.pools.bulk(pools=self.pools_bulk_body)
        assert response == self.pool_bulk_response

    def test_delete(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/pools/{self.pool_name}"
            return httpx.Response(200, json=json.loads(self.pool_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.pools.delete(self.pool_name)
        assert response == self.pool_name

    def test_update(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/pools/{self.pool_name}"
            assert request.method == "PATCH"
            return httpx.Response(200, json=json.loads(self.pool_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.pools.update(pool_body=self.pool_patch_body)
        assert response == self.pool_response

    def test_update_omits_unset_fields_from_request_body(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/pools/{self.pool_name}"
            assert json.loads(request.content.decode()) == {
                "pool": self.pool_name,
                "description": "description",
            }
            return httpx.Response(200, json=json.loads(self.pool_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.pools.update(pool_body=self.pool_patch_body)
        assert response == self.pool_response


class TestProvidersOperations:
    provider_response = ProviderResponse(
        package_name="package_name", version="version", description="description", documentation_url=None
    )
    provider_collection_response = ProviderCollectionResponse(
        providers=[provider_response],
        total_entries=1,
    )
    provider_details_response = ProviderDetailsResponse(
        package_name="package_name",
        version="version",
        description="description",
        documentation_url=None,
        provider_info=ProviderInfoResponse.model_validate(
            {"name": "Provider", "extra_links": ["airflow.providers.package.links.Link"]}
        ),
    )

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/providers/package_name"
            return httpx.Response(
                200, json=json.loads(self.provider_details_response.model_dump_json(by_alias=True))
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.providers.get("package_name")
        assert response == self.provider_details_response

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/providers"
            return httpx.Response(200, json=json.loads(self.provider_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.providers.list()
        assert response == self.provider_collection_response


class TestTaskInstancesOperations:
    task_instance_response = TaskInstanceResponse(
        id=uuid.UUID("4d828a62-a417-4936-a7a6-2b3fabacecab"),
        task_id="task_id",
        dag_id="dag_id",
        dag_run_id="dag_run_id",
        map_index=-1,
        in_loop=False,
        run_after=datetime.datetime(2025, 1, 1, tzinfo=datetime.UTC),
        state=TaskInstanceState.SUCCESS,
        try_number=1,
        max_tries=0,
        task_display_name="task_id",
        dag_display_name="dag_id",
        pool="default_pool",
        pool_slots=1,
        executor_config="{}",
        logical_date=None,
        start_date=None,
        end_date=None,
        duration=None,
        hostname=None,
        unixname=None,
        queue=None,
        priority_weight=None,
        operator=None,
        operator_name=None,
        queued_when=None,
        scheduled_when=None,
        pid=None,
        executor=None,
        note=None,
        rendered_map_index=None,
        trigger=None,
        triggerer_job=None,
        dag_version=None,
    )
    task_instance_collection_response = TaskInstanceCollectionResponse(
        task_instances=[task_instance_response],
        total_entries=1,
    )
    task_dependency_collection_response = TaskDependencyCollectionResponse(
        dependencies=[TaskDependencyResponse(name="Trigger Rule", reason="upstream tasks not done")],
    )
    task_state_store_response = TaskStateStoreResponse(
        key="my_key",
        value={"my_val": 0},  # type: ignore[arg-type]
        updated_at=datetime.datetime(2025, 1, 1, 0, 0, 0),
        expires_at=None,
    )

    def _make_client_asserting_path(self, expected_path: str, response_model) -> Client:
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == expected_path
            return httpx.Response(200, json=json.loads(response_model.model_dump_json()))

        return make_api_client(transport=httpx.MockTransport(handle_request))

    @pytest.mark.parametrize("map_index", [None, -1])
    def test_get(self, map_index):
        client = self._make_client_asserting_path(
            "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id", self.task_instance_response
        )
        response = client.task_instances.get(
            dag_id="dag_id", dag_run_id="dag_run_id", task_id="task_id", map_index=map_index
        )
        assert response == self.task_instance_response

    def test_get_with_map_index(self):
        client = self._make_client_asserting_path(
            "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/3", self.task_instance_response
        )
        response = client.task_instances.get(
            dag_id="dag_id", dag_run_id="dag_run_id", task_id="task_id", map_index=3
        )
        assert response == self.task_instance_response

    @pytest.mark.parametrize("map_index", [None, -1])
    def test_get_dependencies(self, map_index):
        client = self._make_client_asserting_path(
            "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/dependencies",
            self.task_dependency_collection_response,
        )
        response = client.task_instances.get_dependencies(
            dag_id="dag_id", dag_run_id="dag_run_id", task_id="task_id", map_index=map_index
        )
        assert response == self.task_dependency_collection_response

    @pytest.mark.parametrize(
        ("map_index", "expected_params"),
        [
            pytest.param(None, {"full_content": "true"}, id="unmapped"),
            pytest.param(2, {"full_content": "true", "map_index": "2"}, id="mapped"),
        ],
    )
    def test_logs_requests_full_content(self, map_index, expected_params):
        log_response = TaskInstancesLogResponse(content=["line"], continuation_token=None)

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/logs/1"
            assert dict(request.url.params) == expected_params
            return httpx.Response(200, json=json.loads(log_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.logs(
            dag_id="dag_id", dag_run_id="dag_run_id", task_id="task_id", try_number=1, map_index=map_index
        )
        assert response == log_response

    def test_get_dependencies_with_map_index(self):
        client = self._make_client_asserting_path(
            "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/3/dependencies",
            self.task_dependency_collection_response,
        )
        response = client.task_instances.get_dependencies(
            dag_id="dag_id", dag_run_id="dag_run_id", task_id="task_id", map_index=3
        )
        assert response == self.task_dependency_collection_response

    @pytest.mark.parametrize(
        ("method", "path_suffix", "response_model_attr"),
        [
            # The unmapped endpoint refuses a mapped task instance, which the region alone may select.
            pytest.param("get", "/-1", "task_instance_response", id="get"),
            pytest.param(
                "get_dependencies", "/dependencies", "task_dependency_collection_response", id="dependencies"
            ),
        ],
    )
    def test_selects_task_instance_by_region(self, method, path_suffix, response_model_attr):
        response_model = getattr(self, response_model_attr)
        region_id = "0199a4c1-2b3c-7d4e-8f50-6a7b8c9d0e1f"

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id{path_suffix}"
            )
            assert dict(request.url.params) == {"region_id": region_id, "region_index": "2"}
            return httpx.Response(200, json=json.loads(response_model.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = getattr(client.task_instances, method)(
            dag_id="dag_id",
            dag_run_id="dag_run_id",
            task_id="task_id",
            region_id=region_id,
            region_index=2,
        )
        assert response == response_model

    def test_get_selects_task_instance_by_region_and_map_index(self):
        region_id = "0199a4c1-2b3c-7d4e-8f50-6a7b8c9d0e1f"

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/2"
            assert dict(request.url.params) == {"region_id": region_id, "region_index": "2"}
            return httpx.Response(200, json=json.loads(self.task_instance_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.get(
            dag_id="dag_id",
            dag_run_id="dag_run_id",
            task_id="task_id",
            map_index=2,
            region_id=region_id,
            region_index=2,
        )
        assert response == self.task_instance_response

    def test_logs_selects_task_instance_by_region(self):
        log_response = TaskInstancesLogResponse(content=["line"], continuation_token=None)
        region_id = "0199a4c1-2b3c-7d4e-8f50-6a7b8c9d0e1f"

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/logs/1"
            assert dict(request.url.params) == {
                "full_content": "true",
                "region_id": region_id,
                "region_index": "2",
            }
            return httpx.Response(200, json=json.loads(log_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.logs(
            dag_id="dag_id",
            dag_run_id="dag_run_id",
            task_id="task_id",
            try_number=1,
            region_id=region_id,
            region_index=2,
        )
        assert response == log_response

    def test_list(self):
        client = self._make_client_asserting_path(
            "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances", self.task_instance_collection_response
        )
        response = client.task_instances.list(dag_id="dag_id", dag_run_id="dag_run_id")
        assert response == self.task_instance_collection_response

    @pytest.mark.parametrize("map_index", [None, 2])
    def test_list_state_store(self, map_index):
        collection_response = TaskStateStoreCollectionResponse(
            task_state_store=[self.task_state_store_response],
            total_entries=1,
        )

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/state-store"
            )
            if map_index is None:
                assert "map_index" not in request.url.params
            else:
                assert request.url.params["map_index"] == str(map_index)
            return httpx.Response(200, json=json.loads(collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.list_state_store(
            "dag_id", "dag_run_id", "task_id", map_index=map_index
        )
        assert response == collection_response

    @pytest.mark.parametrize("map_index", [None, 2])
    def test_get_state_store(self, map_index):
        key = self.task_state_store_response.key

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/state-store/{key}"
            )
            if map_index is None:
                assert "map_index" not in request.url.params
            else:
                assert request.url.params["map_index"] == str(map_index)
            return httpx.Response(200, json=json.loads(self.task_state_store_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.get_state_store(
            "dag_id", "dag_run_id", "task_id", key, map_index=map_index
        )
        assert response == self.task_state_store_response

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ('{"index": 0}', {"index": 0}),
            ("hello", "hello"),
        ],
    )
    def test_set_state_store(self, value, expected):
        key = self.task_state_store_response.key

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "PUT"
            assert request.url.path == (
                f"/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/state-store/{key}"
            )
            assert json.loads(request.content) == {"value": expected, "expires_at": "default"}
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.set_state_store("dag_id", "dag_run_id", "task_id", key, value)
        assert response == key

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            ('{"index": 0}', {"index": 0}),
            ("hello", "hello"),
        ],
    )
    def test_update_state_store(self, value, expected):
        key = self.task_state_store_response.key

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "PATCH"
            assert request.url.path == (
                f"/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/state-store/{key}"
            )
            assert json.loads(request.content) == {"value": expected}
            return httpx.Response(200)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.update_state_store("dag_id", "dag_run_id", "task_id", key, value)
        assert response == key

    @pytest.mark.parametrize("map_index", [None, 2])
    def test_delete_state_store(self, map_index):
        key = self.task_state_store_response.key

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "DELETE"
            assert request.url.path == (
                f"/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/state-store/{key}"
            )
            if map_index is None:
                assert "map_index" not in request.url.params
            else:
                assert request.url.params["map_index"] == str(map_index)
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.delete_state_store(
            "dag_id", "dag_run_id", "task_id", key, map_index=map_index
        )
        assert response == key

    @pytest.mark.parametrize(
        ("map_index", "all_map_indices", "expected_params"),
        [
            (None, False, {}),
            (2, False, {"map_index": "2"}),
            (None, True, {"all_map_indices": "true"}),
        ],
    )
    def test_clear_state_store(self, map_index, all_map_indices, expected_params):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "DELETE"
            assert request.url.path == (
                "/api/v2/dags/dag_id/dagRuns/dag_run_id/taskInstances/task_id/state-store"
            )
            assert dict(request.url.params) == expected_params
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.task_instances.clear_state_store(
            "dag_id",
            "dag_run_id",
            "task_id",
            map_index=map_index,
            all_map_indices=all_map_indices,
        )
        assert response == "task_id"


class TestTasksOperations:
    dag_id = "dag_id"
    clear_task_instances = ClearTaskInstancesBody(
        dry_run=True,
        task_ids=["task_1"],
        dag_run_id="dag_run_id",
    )
    task_instance_response = TaskInstanceResponse(
        id=uuid.UUID("0195c8b0-8bb5-7fc1-9ac9-04c286c47b7f"),
        task_id="task_1",
        dag_id=dag_id,
        dag_run_id="dag_run_id",
        map_index=-1,
        in_loop=False,
        run_after=datetime.datetime(2025, 1, 1, 0, 0, 0),
        try_number=1,
        max_tries=2,
        task_display_name="task_1",
        dag_display_name="dag_display_name",
        pool="default_pool",
        pool_slots=1,
        executor_config="{}",
        logical_date=None,
        start_date=None,
        end_date=None,
        duration=None,
        state=None,
        hostname=None,
        unixname=None,
        queue=None,
        priority_weight=None,
        operator=None,
        operator_name=None,
        queued_when=None,
        scheduled_when=None,
        pid=None,
        executor=None,
        note=None,
        rendered_map_index=None,
        trigger=None,
        triggerer_job=None,
        dag_version=None,
    )
    task_instance_collection_response = TaskInstanceCollectionResponse(
        task_instances=[task_instance_response],
        total_entries=1,
    )
    task_response = TaskResponse(
        task_id="task_1",
        task_display_name="task_1",
        owner="airflow",
        start_date=None,
        end_date=None,
        trigger_rule="all_success",
        depends_on_past=False,
        wait_for_downstream=False,
        retries=0,
        queue=None,
        pool=None,
        pool_slots=None,
        execution_timeout=None,
        retry_delay=None,
        retry_exponential_backoff=1.0,
        priority_weight=None,
        weight_rule=None,
        ui_color=None,
        ui_fgcolor=None,
        template_fields=None,
        downstream_task_ids=None,
        doc_md=None,
        operator_name="BashOperator",
        params=None,
        class_ref=None,
        is_mapped=False,
        extra_links=[],
    )
    task_collection_response = TaskCollectionResponse(
        tasks=[task_response],
        total_entries=1,
    )

    @pytest.mark.parametrize("version_number", [None, 2])
    def test_get(self, version_number):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/tasks/task_1"
            if version_number is None:
                assert "version_number" not in request.url.params
            else:
                assert request.url.params["version_number"] == str(version_number)
            return httpx.Response(200, json=json.loads(self.task_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.tasks.get(self.dag_id, "task_1", version_number=version_number)
        assert response == self.task_response

    @pytest.mark.parametrize("order_by", [None, "-task_id"])
    def test_list(self, order_by):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/tasks"
            if order_by is None:
                assert "order_by" not in request.url.params
            else:
                assert request.url.params["order_by"] == order_by
            return httpx.Response(200, json=json.loads(self.task_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.tasks.list(self.dag_id, order_by=order_by)
        assert response == self.task_collection_response

    @pytest.mark.parametrize(
        ("method", "args", "expected_path", "response"),
        [
            ("get", ("a#b", ".."), "/api/v2/dags/a%23b/tasks/%2E%2E", "task_response"),
            ("list", ("a#b",), "/api/v2/dags/a%23b/tasks", "task_collection_response"),
        ],
    )
    def test_encodes_path_params(self, method, args, expected_path, response):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.raw_path.decode().split("?")[0] == expected_path
            return httpx.Response(200, json=json.loads(getattr(self, response).model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        assert getattr(client.tasks, method)(*args) == getattr(self, response)

    def test_clear(self):
        expected_body = self.clear_task_instances.model_dump(mode="json", exclude_defaults=True)

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/dags/{self.dag_id}/clearTaskInstances"
            assert request.headers.get("content-type", "").startswith("application/json")
            assert json.loads(request.content.decode()) == expected_body
            return httpx.Response(
                200, json=json.loads(self.task_instance_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.tasks.clear(self.dag_id, self.clear_task_instances)
        assert response == self.task_instance_collection_response

    def test_clear_omits_default_valued_fields(self):
        """A payload built entirely from field defaults must not send keep_task_state.

        This covers cases like a server with 3.3.2 and earlier doesn't have this field and rejects unknown keys,
        so sending it unconditionally would break every clear against those servers.
        """

        def handle_request(request: httpx.Request) -> httpx.Response:
            body = json.loads(request.content.decode())
            assert "keep_task_state" not in body
            return httpx.Response(
                200, json=json.loads(self.task_instance_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        client.tasks.clear(self.dag_id, ClearTaskInstancesBody())


class TestVariablesOperations:
    key = "key"
    value = "val"
    description = "description"
    variable = VariableBody.model_validate(
        {
            "key": key,
            "value": value,
            "description": description,
        }
    )
    variable_response = VariableResponse(
        key=key, value=value, description=description, is_encrypted=False, team_name=None
    )
    variable_collection_response = VariableCollectionResponse(
        variables=[variable_response],
        total_entries=1,
    )
    variable_bulk = BulkBodyVariableBody(
        actions=[
            BulkCreateActionVariableBody(
                action="create",
                entities=[variable],
                action_on_existence=BulkActionOnExistence.FAIL,
            )
        ]
    )
    variable_bulk_response = BulkResponse(
        create=BulkActionResponse(success=[key], errors=[]),
        update=None,
        delete=None,
    )

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/variables/{self.key}"
            return httpx.Response(200, json=json.loads(self.variable_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.variables.get(self.key)
        assert response == self.variable_response

    def test_list(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/variables"
            return httpx.Response(200, json=json.loads(self.variable_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.variables.list()
        assert response == self.variable_collection_response

    def test_create(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/variables"
            return httpx.Response(200, json=json.loads(self.variable_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.variables.create(variable=self.variable)
        assert response == self.variable_response

    def test_bulk(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/variables"
            return httpx.Response(200, json=json.loads(self.variable_bulk_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.variables.bulk(variables=self.variable_bulk)
        assert response == self.variable_bulk_response

    def test_delete(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/variables/{self.key}"
            return httpx.Response(200, json=json.loads(self.variable_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.variables.delete(self.key)
        assert response == self.key

    def test_update(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/variables/{self.key}"
            return httpx.Response(200, json=json.loads(self.variable_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.variables.update(variable=self.variable)
        assert response == self.variable_response

    def test_update_omits_unset_fields_from_request_body(self):
        variable = VariableBody.model_validate({"key": self.key, "value": "new-value"})

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == f"/api/v2/variables/{self.key}"
            assert json.loads(request.content.decode()) == {"key": self.key, "value": "new-value"}
            return httpx.Response(200, json=json.loads(self.variable_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.variables.update(variable=variable)
        assert response == self.variable_response


class TestVersionOperations:
    version_info = VersionInfo(
        version="version",
        git_version="git_version",
    )

    def test_get(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/version"
            return httpx.Response(200, json=json.loads(self.version_info.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.version.get()
        assert response == self.version_info


class TestAuthOperations:
    login_response = LoginResponse(
        access_token="NO_TOKEN",
    )

    def test_login(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/auth/token/cli"
            return httpx.Response(200, json=json.loads(self.login_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)
        response = client.login.login_with_username_and_password(
            LoginBody(
                username="username",
                password="password",
            )
        )
        assert response.access_token == "NO_TOKEN"

    def test_get_cli_login_metadata(self):
        metadata = {
            "grant_types_supported": ["password", "authorization_code"],
            "code_challenge_methods_supported": ["S256"],
            "authorization_endpoint": "/auth/login/cli",
            "device_authorization_endpoint": None,
            "token_endpoint": "/auth/token/cli",
        }

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/prefix/api/v2/auth/cli/metadata"
            return httpx.Response(200, json=metadata)

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)

        response = client.login.get_cli_login_metadata("http://server/prefix/")

        assert response.model_dump() == metadata

    @pytest.mark.parametrize(
        "response",
        [
            pytest.param(httpx.Response(404, json={"detail": "Not Found"}), id="json"),
            pytest.param(httpx.Response(404, text="Not Found"), id="text"),
        ],
    )
    def test_get_cli_login_metadata_without_discovery(self, response):
        client = make_api_client(
            transport=httpx.MockTransport(lambda request: response), kind=ClientKind.AUTH
        )

        metadata = client.login.get_cli_login_metadata("http://server")

        assert metadata.grant_types_supported == []
        assert metadata.token_endpoint is None

    def test_get_cli_login_metadata_server_error(self):
        client = make_api_client(
            transport=httpx.MockTransport(lambda request: httpx.Response(403, json={"detail": "Forbidden"})),
            kind=ClientKind.AUTH,
        )

        with pytest.raises(ServerResponseError):
            client.login.get_cli_login_metadata("http://server")

    def test_login_with_authorization_code(self):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert str(request.url) == "http://server/auth/token/cli"
            assert json.loads(request.content) == {
                "grant_type": "authorization_code",
                "code": "code",
                "code_verifier": "verifier",
                "redirect_uri": "http://127.0.0.1:1234/callback",
            }
            return httpx.Response(201, json={"access_token": "TOKEN"})

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)

        response = client.login.login_with_authorization_code(
            "http://server/auth/token/cli",
            code="code",
            code_verifier="verifier",
            redirect_uri="http://127.0.0.1:1234/callback",
        )

        assert response.access_token == "TOKEN"

    @patch("airflowctl.api.client.Client.request.retry.sleep", autospec=True)
    def test_login_with_authorization_code_retries_connect_error(self, mock_sleep):
        outcomes: list[httpx.Response | httpx.ConnectError] = [
            httpx.ConnectError("Connection refused"),
            httpx.Response(201, json={"access_token": "TOKEN"}),
        ]

        def handle_request(request: httpx.Request) -> httpx.Response:
            outcome = outcomes.pop(0)
            if isinstance(outcome, httpx.ConnectError):
                raise outcome
            return outcome

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)

        response = client.login.login_with_authorization_code(
            "http://server/auth/token/cli",
            code="code",
            code_verifier="verifier",
            redirect_uri="http://127.0.0.1:1234/callback",
        )

        assert response.access_token == "TOKEN"
        assert outcomes == []

    def test_start_device_authorization(self):
        authorization = {
            "device_code": "device-code",
            "user_code": "WDJB-MJHT",
            "verification_uri": "https://idp.example.com/device",
            "verification_uri_complete": None,
            "expires_in": 600,
            "interval": 5,
        }

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.method == "POST"
            assert str(request.url) == "http://server/auth/token/cli/device"
            return httpx.Response(200, json=authorization)

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)

        response = client.login.start_device_authorization("http://server/auth/token/cli/device")

        assert response.model_dump() == authorization

    @pytest.mark.parametrize(
        ("timeout", "expected_timeouts"),
        [
            pytest.param(12, {"connect": 5.0, "read": 12, "write": 12, "pool": 12}, id="read-capped"),
            pytest.param(2, {"connect": 2, "read": 2, "write": 2, "pool": 2}, id="all-capped"),
            pytest.param(300, {"connect": 5.0, "read": 30, "write": 30, "pool": 30}, id="client-defaults"),
        ],
    )
    def test_login_with_device_code(self, timeout, expected_timeouts):
        def handle_request(request: httpx.Request) -> httpx.Response:
            assert str(request.url) == "http://server/auth/token/cli"
            assert json.loads(request.content) == {
                "grant_type": "urn:ietf:params:oauth:grant-type:device_code",
                "device_code": "device-code",
            }
            assert request.extensions["timeout"] == expected_timeouts
            return httpx.Response(201, json={"access_token": "TOKEN"})

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)

        response = client.login.login_with_device_code(
            "http://server/auth/token/cli", "device-code", timeout=timeout
        )

        assert response.access_token == "TOKEN"

    def test_login_with_device_code_is_not_retried(self):
        requests = []

        def handle_request(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            raise httpx.ConnectError("connection refused", request=request)

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)

        with pytest.raises(httpx.ConnectError):
            client.login.login_with_device_code("http://server/auth/token/cli", "device-code", timeout=12)

        assert len(requests) == 1

    @patch("airflowctl.api.client.log", spec=structlog.stdlib.BoundLogger)
    def test_login_with_device_code_pending_is_not_logged(self, mock_log):
        client = make_api_client(
            transport=httpx.MockTransport(
                lambda request: httpx.Response(400, json={"detail": "authorization_pending"})
            ),
            kind=ClientKind.AUTH,
        )

        with pytest.raises(ServerResponseError):
            client.login.login_with_device_code("http://server/auth/token/cli", "device-code", timeout=12)

        mock_log.warning.assert_not_called()

    def test_login_with_authorization_code_is_not_retried(self):
        requests = []

        def handle_request(request: httpx.Request) -> httpx.Response:
            requests.append(request)
            return httpx.Response(503, json={"detail": "Unavailable"})

        client = make_api_client(transport=httpx.MockTransport(handle_request), kind=ClientKind.AUTH)

        with pytest.raises(ServerResponseError):
            client.login.login_with_authorization_code(
                "http://server/auth/token/cli",
                code="code",
                code_verifier="verifier",
                redirect_uri="http://127.0.0.1:1234/callback",
            )

        assert len(requests) == 1


class TestXComOperations:
    """Test suite for XCom operations."""

    dag_id: str = "test_dag"
    dag_run_id: str = "manual__2025-01-24T00:00:00+00:00"
    task_id: str = "test_task"
    key: str = "test_key"
    map_index: int = 0

    xcom_response_native = XComResponseNative(
        key=key,
        timestamp=datetime.datetime(2025, 1, 24, 0, 0, 0),
        logical_date=datetime.datetime(2025, 1, 24, 0, 0, 0),
        map_index=-1,
        task_id=task_id,
        dag_id=dag_id,
        run_id=dag_run_id,
        run_after=datetime.datetime(2025, 1, 24, 0, 0, 0),
        dag_display_name=dag_id,
        task_display_name=task_id,
        value={"result": "success"},
    )

    xcom_response = XComResponse(
        key=key,
        timestamp=datetime.datetime(2025, 1, 24, 0, 0, 0),
        logical_date=datetime.datetime(2025, 1, 24, 0, 0, 0),
        map_index=-1,
        task_id=task_id,
        dag_id=dag_id,
        run_id=dag_run_id,
        run_after=datetime.datetime(2025, 1, 24, 0, 0, 0),
        dag_display_name=dag_id,
        task_display_name=task_id,
    )

    xcom_collection_response = XComCollectionResponse(
        xcom_entries=[xcom_response],
        total_entries=1,
    )

    def test_get(self):
        """Test fetching a single XCom entry without map_index."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries/{self.key}"
            )
            # Verify map_index is not in query params when not provided
            assert "map_index" not in str(request.url.query)
            return httpx.Response(200, json=json.loads(self.xcom_response_native.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.get(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
        )
        assert response == self.xcom_response_native

    def test_get_with_map_index(self):
        """Test fetching XCom entry for a mapped task with map_index."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries/{self.key}"
            )
            # Verify map_index is included in query params
            assert f"map_index={self.map_index}" in str(request.url.query)
            return httpx.Response(200, json=json.loads(self.xcom_response_native.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.get(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
            map_index=self.map_index,
        )
        assert response == self.xcom_response_native

    def test_list(self):
        """Test listing all XCom entries for a task instance without filters."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries"
            )
            # Verify no filters in query params
            assert "map_index" not in str(request.url.query)
            assert "xcom_key" not in str(request.url.query)
            return httpx.Response(200, json=json.loads(self.xcom_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.list(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
        )
        assert response == self.xcom_collection_response

    def test_list_with_map_index_filter(self):
        """Test listing XCom entries filtered by map_index."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries"
            )
            # Verify map_index filter is included
            assert f"map_index={self.map_index}" in str(request.url.query)
            return httpx.Response(200, json=json.loads(self.xcom_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.list(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            map_index=self.map_index,
        )
        assert response == self.xcom_collection_response

    def test_list_with_key_filter(self):
        """Test listing XCom entries filtered by key."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries"
            )
            # Verify xcom_key filter is included
            assert f"xcom_key={self.key}" in str(request.url.query)
            return httpx.Response(200, json=json.loads(self.xcom_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.list(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
        )
        assert response == self.xcom_collection_response

    def test_list_with_both_filters(self):
        """Test listing XCom entries with both map_index and key filters."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries"
            )
            # Verify both filters are included
            assert f"map_index={self.map_index}" in str(request.url.query)
            assert f"xcom_key={self.key}" in str(request.url.query)
            return httpx.Response(200, json=json.loads(self.xcom_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.list(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            map_index=self.map_index,
            key=self.key,
        )
        assert response == self.xcom_collection_response

    def test_add_with_json_value(self):
        """Test adding a new XCom entry with JSON value."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries"
            )
            # Verify request body
            request_body = json.loads(request.content)
            assert request_body["key"] == self.key
            assert request_body["value"] == {"result": "success"}
            # Verify map_index is NOT in body when not provided
            assert "map_index" not in request_body
            return httpx.Response(200, json=json.loads(self.xcom_response_native.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.add(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
            value='{"result": "success"}',
        )
        assert response == self.xcom_response_native

    def test_add_with_string_value(self):
        """Test adding XCom entry with non-JSON string value."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries"
            )
            # Verify plain string is stored as-is
            request_body = json.loads(request.content)
            assert request_body["value"] == "plain string value"
            return httpx.Response(200, json=json.loads(self.xcom_response_native.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.add(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
            value="plain string value",
        )
        assert response == self.xcom_response_native

    def test_add_with_map_index(self):
        """Test adding XCom entry for a mapped task with map_index."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries"
            )
            # Verify map_index is included in request body
            request_body = json.loads(request.content)
            assert request_body["map_index"] == self.map_index
            return httpx.Response(200, json=json.loads(self.xcom_response_native.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.add(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
            value='{"result": "success"}',
            map_index=self.map_index,
        )
        assert response == self.xcom_response_native

    def test_edit_with_json_value(self):
        """Test editing an existing XCom entry with JSON value."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries/{self.key}"
            )
            # Verify request body
            request_body = json.loads(request.content)
            assert request_body["value"] == {"updated": "value"}
            # Verify map_index is NOT in body when not provided
            assert "map_index" not in request_body
            return httpx.Response(200, json=json.loads(self.xcom_response_native.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.edit(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
            value='{"updated": "value"}',
        )
        assert response == self.xcom_response_native

    def test_edit_with_map_index(self):
        """Test editing XCom entry for a mapped task with map_index."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries/{self.key}"
            )
            # Verify map_index is included in request body
            request_body = json.loads(request.content)
            assert request_body["map_index"] == self.map_index
            return httpx.Response(200, json=json.loads(self.xcom_response_native.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.edit(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
            value='{"updated": "value"}',
            map_index=self.map_index,
        )
        assert response == self.xcom_response_native

    def test_delete(self):
        """Test deleting an XCom entry without map_index."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries/{self.key}"
            )
            # Verify map_index is NOT in query params when not provided
            assert "map_index" not in str(request.url.query)
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.delete(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
        )
        assert response == self.key

    def test_delete_with_map_index(self):
        """Test deleting XCom entry for a mapped task with map_index."""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == (
                f"/api/v2/dags/{self.dag_id}/dagRuns/{self.dag_run_id}/"
                f"taskInstances/{self.task_id}/xcomEntries/{self.key}"
            )
            # Verify map_index is included in query params
            assert f"map_index={self.map_index}" in str(request.url.query)
            return httpx.Response(204)

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.xcom.delete(
            dag_id=self.dag_id,
            dag_run_id=self.dag_run_id,
            task_id=self.task_id,
            key=self.key,
            map_index=self.map_index,
        )
        assert response == self.key


class TestPluginsOperations:
    plugin_response = PluginResponse(
        name="test-plugin",
        macros=[],
        flask_blueprints=[],
        fastapi_apps=[],
        fastapi_root_middlewares=[],
        external_views=[],
        react_apps=[],
        appbuilder_views=[],
        appbuilder_menu_items=[],
        global_operator_extra_links=[],
        operator_extra_links=[],
        source="test-source",
        listeners=[],
        timetables=[],
    )
    plugin_collection_response = PluginCollectionResponse(plugins=[plugin_response], total_entries=1)
    plugin_import_error_response = PluginImportErrorResponse(
        source="plugins/test_plugin.py", error="something went wrong"
    )
    plugin_import_error_collection_response = PluginImportErrorCollectionResponse(
        import_errors=[plugin_import_error_response], total_entries=1
    )

    def test_list(self):
        """Test listing plugins"""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == ("/api/v2/plugins")
            return httpx.Response(200, json=json.loads(self.plugin_collection_response.model_dump_json()))

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.plugins.list()
        assert response == self.plugin_collection_response

    def test_list_import_errors(self):
        """Test listing plugin import errors"""

        def handle_request(request: httpx.Request) -> httpx.Response:
            assert request.url.path == "/api/v2/plugins/importErrors"
            return httpx.Response(
                200, json=json.loads(self.plugin_import_error_collection_response.model_dump_json())
            )

        client = make_api_client(transport=httpx.MockTransport(handle_request))
        response = client.plugins.list_import_errors()
        assert response == self.plugin_import_error_collection_response
