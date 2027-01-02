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

import contextlib
from datetime import datetime
from unittest import mock

import httpx2
import pytest
from sqlalchemy import delete, event as sa_event, text
from sqlalchemy.exc import OperationalError
from sqlalchemy.ext.asyncio import AsyncSession

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.routes.asset_events import _get_asset_events_through_sql_clauses
from airflow.models.asset import AssetActive, AssetAliasModel, AssetEvent, AssetModel, AssetWatcherModel
from airflow.models.dagrun import DagRun
from airflow.models.trigger import Trigger
from airflow.sdk.api.client import Client as ExecutionAPIClient
from airflow.triggers.base import AssetTriggerEvent
from airflow.utils.sqlalchemy import apply_regex_query_timeout_async
from airflow.utils.state import DagRunState
from airflow.utils.types import DagRunType

from tests_common.test_utils.config import conf_vars

DEFAULT_DATE = timezone.parse("2021-01-01T00:00:00")

pytestmark = pytest.mark.db_test


@pytest.fixture
def test_asset_events(session):
    def make_timestamp(day):
        return datetime(2021, 1, day, tzinfo=timezone.utc)

    common = {
        "asset_id": 1,
        "extra": {"foo": "bar"},
        "source_dag_id": "foo",
        "source_task_id": "bar",
        "source_run_id": "custom",
        "source_map_index": -1,
        "partition_key": None,
    }

    events = [AssetEvent(id=i, timestamp=make_timestamp(i), **common) for i in (1, 2, 3)]
    session.add_all(events)
    session.commit()
    yield events

    for event in events:
        session.delete(event)
    session.commit()


@pytest.fixture
def test_asset(session):
    asset = AssetModel(
        id=1,
        name="test_get_asset_by_name",
        uri="s3://bucket/key",
        group="asset",
        extra={"foo": "bar"},
        description="One row per order",
        created_at=DEFAULT_DATE,
        updated_at=DEFAULT_DATE,
    )
    asset_active = AssetActive.for_asset(asset)
    session.add_all([asset, asset_active])
    session.commit()

    yield asset

    session.delete(asset)
    session.delete(asset_active)
    session.commit()


@pytest.fixture
def test_asset_alias(session, test_asset_events, test_asset):
    alias = AssetAliasModel(id=1, name="test_alias")
    alias.asset_events = test_asset_events
    alias.assets.append(test_asset)
    session.add(alias)
    session.commit()

    yield alias

    session.delete(alias)
    session.commit()


@pytest.fixture
def test_asset_event_created_dagrun(session, test_asset_events):
    created_dagrun = DagRun(
        dag_id="created_dag",
        run_id="queued_run",
        logical_date=DEFAULT_DATE,
        state=DagRunState.QUEUED,
        run_type=DagRunType.ASSET_TRIGGERED,
        data_interval=(DEFAULT_DATE, DEFAULT_DATE),
    )
    test_asset_events[0].created_dagruns.append(created_dagrun)
    session.commit()
    yield created_dagrun
    session.delete(created_dagrun)
    session.commit()


@pytest.mark.parametrize("by_alias", [False, True], ids=["asset", "alias"])
@pytest.mark.parametrize(("ascending", "limit"), [(True, 1), (True, None), (False, 2)])
@pytest.mark.usefixtures("test_asset_alias", "test_asset_event_created_dagrun")
def test_get_asset_events_loads_response_relationships(client, async_db_engine, by_alias, ascending, limit):
    statements: list[str] = []

    def record(conn, cursor, statement, parameters, context, executemany):
        statements.append(statement)

    async def read():
        async with AsyncSession(async_db_engine) as read_session:
            return await _get_asset_events_through_sql_clauses(
                join_clause=AssetEvent.source_aliases if by_alias else None,
                where_clause=AssetAliasModel.id == 1 if by_alias else AssetModel.id == 1,
                session=read_session,
                ascending=ascending,
                limit=limit,
            )

    sa_event.listen(async_db_engine.sync_engine, "before_cursor_execute", record)
    try:
        response = client.portal.call(read)
    finally:
        sa_event.remove(async_db_engine.sync_engine, "before_cursor_execute", record)

    # One query for the events and their asset, one for the Dag runs they created.
    assert len(statements) == 2
    expected_ids = sorted([1, 2, 3], reverse=not ascending)[:limit]
    assert [event.id for event in response.asset_events] == expected_ids
    for event in response.asset_events:
        assert event.asset.name == "test_get_asset_by_name"
        if event.id == 1:
            assert [run.run_id for run in event.created_dagruns] == ["queued_run"]
            assert event.created_dagruns[0].start_date is None
        else:
            assert event.created_dagruns == []


class TestGetAssetEventByAsset:
    @pytest.mark.parametrize("partition_key", [None, "2026-10-16"])
    def test_get_watcher_event_through_task_sdk(self, client, session, test_asset, partition_key, request):
        trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
        session.add(trigger)
        session.flush()

        def cleanup():
            session.execute(delete(AssetEvent).where(AssetEvent.asset_id == test_asset.id))
            session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
            session.execute(delete(Trigger).where(Trigger.id == trigger.id))
            session.commit()

        request.addfinalizer(cleanup)
        test_asset.add_trigger(trigger, "partition_watcher")
        session.flush()
        payload = {"partition_key": "payload-only", "changed": True}
        event = AssetTriggerEvent(payload, partition_key=partition_key)
        Trigger.submit_event(trigger.id, event, session=session)
        session.commit()
        session.expire_all()

        def read_event(request: httpx2.Request) -> httpx2.Response:
            response = client.get(
                request.url.path,
                params=list(request.url.params.multi_items()),
                headers=dict(request.headers),
            )
            return httpx2.Response(response.status_code, headers=response.headers, content=response.content)

        with ExecutionAPIClient(
            base_url="http://testserver/execution/",
            token="fake",
            transport=httpx2.MockTransport(read_event),
        ) as sdk_client:
            result = sdk_client.asset_events.get(name=test_asset.name)

        assert len(result.asset_events) == 1
        returned_event = result.asset_events[0]
        assert returned_event.partition_key == partition_key
        assert returned_event.extra == {"from_trigger": True, "payload": payload}
        assert isinstance(returned_event.timestamp, datetime)

    @pytest.mark.usefixtures("test_asset")
    def test_get_by_asset_with_created_dagrun_without_start_date(self, client, session, test_asset_events):
        created_dagrun = DagRun(
            dag_id="created_dag",
            run_id="queued_run",
            logical_date=DEFAULT_DATE,
            state=DagRunState.QUEUED,
            run_type=DagRunType.ASSET_TRIGGERED,
            data_interval=(DEFAULT_DATE, DEFAULT_DATE),
        )
        test_asset_events[0].created_dagruns.append(created_dagrun)
        session.commit()

        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": "test_get_asset_by_name", "uri": None},
        )

        assert response.status_code == 200
        assert response.json()["asset_events"][0]["created_dagruns"][0]["start_date"] is None

    @pytest.mark.parametrize(
        ("uri", "name"),
        [
            (None, "test_get_asset_by_name"),
            ("s3://bucket/key", None),
            ("s3://bucket/key", "test_get_asset_by_name"),
        ],
    )
    @pytest.mark.usefixtures("test_asset", "test_asset_events")
    def test_get_by_asset(self, uri, name, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": name, "uri": uri},
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 1,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "created_dagruns": [],
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "timestamp": "2021-01-01T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 2,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-02T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 3,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-03T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }

    @pytest.mark.parametrize(
        ("uri", "name"),
        [
            (None, "test_get_asset_by_name"),
            ("s3://bucket/key", None),
            ("s3://bucket/key", "test_get_asset_by_name"),
        ],
    )
    @pytest.mark.usefixtures("test_asset", "test_asset_events")
    def test_get_by_asset_with_after_filter(self, uri, name, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": name, "uri": uri, "after": "2021-01-02T00:00:00Z"},
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 2,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-02T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 3,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-03T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }

    @pytest.mark.parametrize(
        ("uri", "name"),
        [
            (None, "test_get_asset_by_name"),
            ("s3://bucket/key", None),
            ("s3://bucket/key", "test_get_asset_by_name"),
        ],
    )
    @pytest.mark.usefixtures("test_asset", "test_asset_events")
    def test_get_by_asset_with_before_filter(self, uri, name, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": name, "uri": uri, "before": "2021-01-02T00:00:00Z"},
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 1,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-01T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 2,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-02T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }

    @pytest.mark.parametrize(
        ("uri", "name"),
        [
            (None, "test_get_asset_by_name"),
            ("s3://bucket/key", None),
            ("s3://bucket/key", "test_get_asset_by_name"),
        ],
    )
    @pytest.mark.usefixtures("test_asset", "test_asset_events")
    def test_get_by_asset_with_before_and_after_filters(self, uri, name, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": name,
                "uri": uri,
                "before": "2021-01-02T12:00:00Z",
                "after": "2021-01-01T12:00:00Z",
            },
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 2,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-02T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }

    @pytest.mark.parametrize(
        ("uri", "name"),
        [
            (None, "test_get_asset_by_name"),
            ("s3://bucket/key", None),
            ("s3://bucket/key", "test_get_asset_by_name"),
        ],
    )
    @pytest.mark.usefixtures("test_asset", "test_asset_events")
    def test_get_by_asset_with_descending_order(self, uri, name, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": name, "uri": uri, "ascending": False},
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 3,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-03T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 2,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-02T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 1,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-01T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }

    @pytest.mark.parametrize(
        ("uri", "name"),
        [
            (None, "test_get_asset_by_name"),
            ("s3://bucket/key", None),
            ("s3://bucket/key", "test_get_asset_by_name"),
        ],
    )
    @pytest.mark.usefixtures("test_asset", "test_asset_events")
    def test_get_by_asset_get_first(self, uri, name, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": name, "uri": uri, "limit": 1},
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 1,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-01T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }

    @pytest.mark.parametrize(
        ("uri", "name"),
        [
            (None, "test_get_asset_by_name"),
            ("s3://bucket/key", None),
            ("s3://bucket/key", "test_get_asset_by_name"),
        ],
    )
    @pytest.mark.usefixtures("test_asset", "test_asset_events")
    def test_get_by_asset_get_last(self, uri, name, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": name, "uri": uri, "limit": 1, "ascending": False},
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 3,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-03T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }


class TestGetAssetEventByAssetAlias:
    @pytest.mark.usefixtures("test_asset_alias")
    def test_get_by_asset(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "test_alias"},
        )
        assert response.status_code == 200
        assert response.json() == {
            "asset_events": [
                {
                    "id": 1,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-01T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 2,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-02T00:00:00Z",
                    "partition_key": None,
                },
                {
                    "id": 3,
                    "extra": {"foo": "bar"},
                    "source_task_id": "bar",
                    "source_dag_id": "foo",
                    "source_run_id": "custom",
                    "source_map_index": -1,
                    "asset": {
                        "extra": {"foo": "bar"},
                        "description": "One row per order",
                        "group": "asset",
                        "name": "test_get_asset_by_name",
                        "uri": "s3://bucket/key",
                    },
                    "created_dagruns": [],
                    "timestamp": "2021-01-03T00:00:00Z",
                    "partition_key": None,
                },
            ]
        }


class TestGetAssetEventByAssetPartitionKey:
    """Tests for partition_key_regexp_pattern regex filter on execution API.

    Patterns are written to work consistently across PostgreSQL (~),
    MySQL (REGEXP), and SQLite (re.match). They are not necessarily
    ^-anchored; some cases use explicit prefixes such as ``.*`` to
    achieve SQLite ``re.match``-compatible behavior.
    """

    @pytest.fixture(autouse=True)
    def _enable_regexp_query_filters(self):
        with conf_vars({("api", "regexp_query_timeout"): "30"}):
            yield

    @pytest.fixture
    def test_partitioned_events(self, session, test_asset):
        def make_timestamp(day):
            return datetime(2021, 1, day, tzinfo=timezone.utc)

        common = {
            "asset_id": 1,
            "extra": {"foo": "bar"},
            "source_dag_id": "foo",
            "source_task_id": "bar",
            "source_run_id": "custom",
            "source_map_index": -1,
        }

        events = [
            AssetEvent(id=10, timestamp=make_timestamp(1), partition_key="2024-01-01", **common),
            AssetEvent(id=11, timestamp=make_timestamp(2), partition_key="2024-01-02", **common),
            AssetEvent(id=12, timestamp=make_timestamp(3), partition_key="us|2024-01-01", **common),
            AssetEvent(id=13, timestamp=make_timestamp(4), partition_key="eu|2024-01-01", **common),
            AssetEvent(id=14, timestamp=make_timestamp(5), partition_key="apac|2024-03-20", **common),
            AssetEvent(id=15, timestamp=make_timestamp(6), partition_key=None, **common),
        ]
        session.add_all(events)
        session.commit()
        yield events

        for event in events:
            session.delete(event)
        session.commit()

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_with_exact_partition_key(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key_regexp_pattern": "^2024-01-01$",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 1
        assert data["asset_events"][0]["partition_key"] == "2024-01-01"

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_with_prefix_partition_key(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key_regexp_pattern": "^2024-01-",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 2

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_with_composite_partition_key_multiple_regions(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key_regexp_pattern": r"^(us|eu)\|2024-01-.*",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 2
        keys = {e["partition_key"] for e in data["asset_events"]}
        assert keys == {"us|2024-01-01", "eu|2024-01-01"}

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_with_composite_partition_key_date_across_regions(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key_regexp_pattern": r".*\|2024-01-01$",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 2
        keys = {e["partition_key"] for e in data["asset_events"]}
        assert keys == {"us|2024-01-01", "eu|2024-01-01"}

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_with_partition_key_no_match(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key_regexp_pattern": "^2025-",
            },
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 0

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_without_partition_key_returns_all(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": "test_get_asset_by_name", "uri": None},
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 6

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_with_partition_key_and_time_range(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key_regexp_pattern": "^2024-01-",
                "after": "2021-01-01T12:00:00Z",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 1
        assert data["asset_events"][0]["partition_key"] == "2024-01-02"

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_with_invalid_regex_returns_400(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key_regexp_pattern": "[invalid(regex",
            },
        )
        assert response.status_code == 400
        assert "Invalid regular expression" in response.json()["detail"]

    def test_get_by_asset_with_pattern_disabled_returns_400(self, client):
        with conf_vars({("api", "regexp_query_timeout"): "0"}):
            response = client.get(
                "/execution/asset-events/by-asset",
                params={
                    "name": "test_get_asset_by_name",
                    "uri": None,
                    "partition_key_regexp_pattern": "^2021-",
                },
            )
        assert response.status_code == 400
        assert "disabled" in response.json()["detail"]

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    @pytest.mark.parametrize(
        ("partition_key", "expected_keys"),
        [
            ("2024-01-01", ["2024-01-01"]),
            ("us|2024-01-01", ["us|2024-01-01"]),
            ("nonexistent", []),
        ],
    )
    def test_get_by_asset_exact_partition_key(self, client, partition_key, expected_keys):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key": partition_key,
            },
        )
        assert response.status_code == 200
        keys = [event["partition_key"] for event in response.json()["asset_events"]]
        assert keys == expected_keys

    @pytest.mark.usefixtures("test_asset", "test_partitioned_events")
    def test_get_by_asset_partition_key_and_pattern_combined(self, client):
        # Both filters are allowed and combine with AND: a disjoint pair yields no results.
        response = client.get(
            "/execution/asset-events/by-asset",
            params={
                "name": "test_get_asset_by_name",
                "uri": None,
                "partition_key": "2024-01-01",
                "partition_key_regexp_pattern": "^2025-",
            },
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 0


class TestGetAssetEventByAssetAliasPartitionKey:
    """Tests for partition_key_regexp_pattern regex filter on by-asset-alias endpoint.

    All patterns use ^-anchored regex so they work consistently across
    PostgreSQL (~), MySQL (REGEXP), and SQLite (re.match).
    """

    @pytest.fixture(autouse=True)
    def _enable_regexp_query_filters(self):
        with conf_vars({("api", "regexp_query_timeout"): "30"}):
            yield

    @pytest.fixture
    def test_partitioned_alias_events(self, session, test_asset):
        def make_timestamp(day):
            return datetime(2021, 1, day, tzinfo=timezone.utc)

        common = {
            "asset_id": 1,
            "extra": {"foo": "bar"},
            "source_dag_id": "foo",
            "source_task_id": "bar",
            "source_run_id": "custom",
            "source_map_index": -1,
        }

        events = [
            AssetEvent(id=20, timestamp=make_timestamp(1), partition_key="us|2024-01-01", **common),
            AssetEvent(id=21, timestamp=make_timestamp(2), partition_key="eu|2024-01-01", **common),
            AssetEvent(id=22, timestamp=make_timestamp(3), partition_key=None, **common),
        ]
        session.add_all(events)
        session.commit()

        alias = AssetAliasModel(id=10, name="partitioned_alias")
        alias.asset_events = events
        alias.assets.append(test_asset)
        session.add(alias)
        session.commit()

        yield events, alias

        session.delete(alias)
        for event in events:
            session.delete(event)
        session.commit()

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_with_partition_key_region(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "partitioned_alias", "partition_key_regexp_pattern": r"^us\|.*"},
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 1
        assert data["asset_events"][0]["partition_key"] == "us|2024-01-01"

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_with_partition_key_all_regions(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "partitioned_alias", "partition_key_regexp_pattern": r".*\|2024-01-01$"},
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 2

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_without_partition_key_returns_all(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "partitioned_alias"},
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 3

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_with_invalid_regex_returns_400(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "partitioned_alias", "partition_key_regexp_pattern": "[invalid(regex"},
        )
        assert response.status_code == 400
        assert "Invalid regular expression" in response.json()["detail"]

    def test_get_by_alias_with_pattern_disabled_returns_400(self, client):
        with conf_vars({("api", "regexp_query_timeout"): "0"}):
            response = client.get(
                "/execution/asset-events/by-asset-alias",
                params={"name": "partitioned_alias", "partition_key_regexp_pattern": "^us"},
            )
        assert response.status_code == 400
        assert "disabled" in response.json()["detail"]

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_with_exact_partition_key_regex(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "partitioned_alias", "partition_key_regexp_pattern": r"^us\|2024-01-01$"},
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 1
        assert data["asset_events"][0]["partition_key"] == "us|2024-01-01"

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_exact_partition_key(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "partitioned_alias", "partition_key": "us|2024-01-01"},
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 1
        assert data["asset_events"][0]["partition_key"] == "us|2024-01-01"

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_exact_partition_key_no_match(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "partitioned_alias", "partition_key": "nonexistent"},
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 0

    @pytest.mark.usefixtures("test_asset", "test_partitioned_alias_events")
    def test_get_by_alias_partition_key_and_pattern_combined(self, client):
        # Both filters are allowed and combine with AND.
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={
                "name": "partitioned_alias",
                "partition_key": "us|2024-01-01",
                "partition_key_regexp_pattern": r"^us\|",
            },
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 1
        assert data["asset_events"][0]["partition_key"] == "us|2024-01-01"


class TestGetAssetEventByAssetExtraFilter:
    @pytest.fixture
    def test_events_with_extra(self, session):
        asset = AssetModel(
            id=1,
            name="test_asset",
            uri="s3://bucket/key",
            group="asset",
            extra={},
            created_at=DEFAULT_DATE,
            updated_at=DEFAULT_DATE,
        )
        asset_active = AssetActive.for_asset(asset)
        session.add_all([asset, asset_active])
        session.flush()

        events = [
            AssetEvent(
                id=1,
                asset_id=1,
                extra={"region": "us", "env": "prod"},
                source_dag_id="d1",
                source_task_id="t1",
                source_run_id="r1",
                source_map_index=-1,
                timestamp=DEFAULT_DATE,
            ),
            AssetEvent(
                id=2,
                asset_id=1,
                extra={"region": "eu", "env": "prod"},
                source_dag_id="d1",
                source_task_id="t1",
                source_run_id="r2",
                source_map_index=-1,
                timestamp=DEFAULT_DATE,
            ),
            AssetEvent(
                id=3,
                asset_id=1,
                extra={"region": "us", "env": "staging"},
                source_dag_id="d1",
                source_task_id="t1",
                source_run_id="r3",
                source_map_index=-1,
                timestamp=DEFAULT_DATE,
            ),
        ]
        session.add_all(events)
        session.commit()
        yield events
        for e in events:
            session.delete(e)
        session.delete(asset_active)
        session.delete(asset)
        session.commit()

    @pytest.mark.usefixtures("test_events_with_extra")
    def test_filter_by_extra_key_value(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params=[("name", "test_asset"), ("uri", "s3://bucket/key"), ("extra", "region=us")],
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 2
        assert all(e["extra"]["region"] == "us" for e in data["asset_events"])

    @pytest.mark.usefixtures("test_events_with_extra")
    def test_filter_by_extra_env(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params=[("name", "test_asset"), ("uri", "s3://bucket/key"), ("extra", "env=prod")],
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 2

    @pytest.mark.usefixtures("test_events_with_extra")
    def test_no_extra_filter_returns_all(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params={"name": "test_asset", "uri": "s3://bucket/key"},
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 3

    @pytest.mark.usefixtures("test_events_with_extra")
    def test_filter_nonexistent_key(self, client):
        response = client.get(
            "/execution/asset-events/by-asset",
            params=[("name", "test_asset"), ("uri", "s3://bucket/key"), ("extra", "missing=val")],
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 0

    @pytest.mark.usefixtures("test_events_with_extra")
    @pytest.mark.parametrize(
        ("extra_params", "expected_count"),
        [
            ([("extra", "region=us"), ("extra", "env=prod")], 1),
            ([("extra", "region=eu"), ("extra", "env=prod")], 1),
            ([("extra", "region=us"), ("extra", "env=staging")], 1),
            ([("extra", "region=eu"), ("extra", "env=staging")], 0),
        ],
    )
    def test_filter_multiple_extra_keys(self, client, extra_params, expected_count):
        response = client.get(
            "/execution/asset-events/by-asset",
            params=[("name", "test_asset"), ("uri", "s3://bucket/key"), *extra_params],
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == expected_count


class TestGetAssetEventByAssetAliasExtraFilter:
    @pytest.fixture
    def test_alias_events_with_extra(self, session):
        asset = AssetModel(
            id=1,
            name="test_asset",
            uri="s3://bucket/key",
            group="asset",
            extra={},
            created_at=DEFAULT_DATE,
            updated_at=DEFAULT_DATE,
        )
        asset_active = AssetActive.for_asset(asset)
        session.add_all([asset, asset_active])
        session.flush()

        events = [
            AssetEvent(
                id=1,
                asset_id=1,
                extra={"tier": "gold", "region": "us"},
                source_dag_id="d1",
                source_task_id="t1",
                source_run_id="r1",
                source_map_index=-1,
                timestamp=DEFAULT_DATE,
            ),
            AssetEvent(
                id=2,
                asset_id=1,
                extra={"tier": "silver", "region": "eu"},
                source_dag_id="d1",
                source_task_id="t1",
                source_run_id="r2",
                source_map_index=-1,
                timestamp=DEFAULT_DATE,
            ),
        ]
        session.add_all(events)
        session.flush()

        alias = AssetAliasModel(id=1, name="test_alias")
        alias.asset_events = events
        alias.assets.append(asset)
        session.add(alias)
        session.commit()
        yield events
        session.delete(alias)
        for e in events:
            session.delete(e)
        session.delete(asset_active)
        session.delete(asset)
        session.commit()

    @pytest.mark.usefixtures("test_alias_events_with_extra")
    def test_filter_by_extra_key_value(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params=[("name", "test_alias"), ("extra", "tier=gold")],
        )
        assert response.status_code == 200
        data = response.json()
        assert len(data["asset_events"]) == 1
        assert data["asset_events"][0]["extra"]["tier"] == "gold"

    @pytest.mark.usefixtures("test_alias_events_with_extra")
    def test_no_extra_filter_returns_all(self, client):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params={"name": "test_alias"},
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == 2

    @pytest.mark.usefixtures("test_alias_events_with_extra")
    @pytest.mark.parametrize(
        ("extra_params", "expected_count"),
        [
            ([("extra", "tier=gold"), ("extra", "region=us")], 1),
            ([("extra", "tier=gold"), ("extra", "region=eu")], 0),
            ([("extra", "tier=silver"), ("extra", "region=eu")], 1),
        ],
    )
    def test_filter_multiple_extra_keys(self, client, extra_params, expected_count):
        response = client.get(
            "/execution/asset-events/by-asset-alias",
            params=[("name", "test_alias"), *extra_params],
        )
        assert response.status_code == 200
        assert len(response.json()["asset_events"]) == expected_count


_ASSET_ROUTE = "/execution/asset-events/by-asset"
_ALIAS_ROUTE = "/execution/asset-events/by-asset-alias"
_ASSET_PARAMS = {"name": "test_get_asset_by_name", "uri": None}
_ALIAS_PARAMS = {"name": "test_alias"}
_REGEX_PARAMS = {"partition_key_regexp_pattern": "^2024-"}

_ASYNC_REGEX_CASES = [
    pytest.param(_ASSET_ROUTE, {**_ASSET_PARAMS, **_REGEX_PARAMS}, id="asset-regex"),
    pytest.param(_ALIAS_ROUTE, {**_ALIAS_PARAMS, **_REGEX_PARAMS}, id="alias-regex"),
]

_ASYNC_ROUTE_CASES = [
    pytest.param(_ASSET_ROUTE, _ASSET_PARAMS, id="asset"),
    _ASYNC_REGEX_CASES[0],
    pytest.param(_ALIAS_ROUTE, _ALIAS_PARAMS, id="alias"),
    _ASYNC_REGEX_CASES[1],
]


@pytest.fixture
def created_dag_run_event(session, test_asset_alias):
    """An event on the alias whose partition key the regex cases match, with a Dag run it created."""
    event = AssetEvent(
        id=4,
        asset_id=1,
        timestamp=datetime(2021, 1, 4, tzinfo=timezone.utc),
        extra={"foo": "bar"},
        source_dag_id="foo",
        source_task_id="bar",
        source_run_id="custom",
        source_map_index=-1,
        partition_key="2024-01-01",
    )
    dag_run = DagRun(
        dag_id="regex_created_dag",
        run_id="created_run",
        logical_date=None,
        state=DagRunState.QUEUED,
        run_type=DagRunType.ASSET_TRIGGERED,
        data_interval=None,
    )
    event.created_dagruns.append(dag_run)
    event.source_aliases.append(test_asset_alias)
    session.add(event)
    session.commit()

    yield event

    session.delete(event)
    session.commit()
    session.delete(dag_run)
    session.commit()


@pytest.mark.usefixtures("created_dag_run_event")
class TestAsyncSessionUsage:
    @pytest.fixture(autouse=True)
    def _enable_regexp_query_filters(self):
        with conf_vars({("api", "regexp_query_timeout"): "30"}):
            yield

    @pytest.mark.parametrize(("path", "params"), _ASYNC_ROUTE_CASES)
    def test_should_not_query_on_event_loop(self, client, event_loop_queries, path, params):
        loaded = []

        def record_load(entity, _context):
            loaded.append(type(entity).__name__)

        # The response only needs a few columns, so no ORM entity may be hydrated for it.
        with contextlib.ExitStack() as stack:
            for model in (AssetEvent, AssetModel, DagRun):
                sa_event.listen(model, "load", record_load)
                stack.callback(sa_event.remove, model, "load", record_load)
            response = client.get(path, params=params)

        assert loaded == []

        assert response.status_code == 200
        assert event_loop_queries == []
        events = {event["id"]: event for event in response.json()["asset_events"]}
        # The regex cases only match the seeded event, so they load its asset and Dag run too.
        assert events.keys() == ({4} if "partition_key_regexp_pattern" in params else {1, 2, 3, 4})
        assert events[4]["partition_key"] == "2024-01-01"
        assert events[4]["asset"] == {
            "name": "test_get_asset_by_name",
            "uri": "s3://bucket/key",
            "group": "asset",
            "extra": {"foo": "bar"},
            "description": "One row per order",
        }
        created_dag_runs = events[4]["created_dagruns"]
        assert [(run["dag_id"], run["run_id"], run["state"]) for run in created_dag_runs] == [
            ("regex_created_dag", "created_run", "queued")
        ]
        assert created_dag_runs[0]["start_date"] is None
        assert created_dag_runs[0]["logical_date"] is None

    @pytest.mark.parametrize(("path", "params"), _ASYNC_ROUTE_CASES)
    def test_request_checks_out_one_connection(self, client, async_db_engine, path, params):
        checked_out = []

        def on_checkout(dbapi_connection, connection_record, connection_proxy):
            checked_out.append(dbapi_connection)

        sa_event.listen(async_db_engine.sync_engine, "checkout", on_checkout)
        try:
            response = client.get(path, params=params)
        finally:
            sa_event.remove(async_db_engine.sync_engine, "checkout", on_checkout)

        assert response.status_code == 200
        assert len(checked_out) == 1

    @pytest.mark.parametrize(("path", "params"), _ASYNC_ROUTE_CASES)
    def test_timeout_wraps_only_the_regex_query(self, client, path, params):
        regex = "partition_key_regexp_pattern" in params
        real_helper = apply_regex_query_timeout_async
        with mock.patch(
            "airflow.api_fastapi.execution_api.routes.asset_events.apply_regex_query_timeout_async",
            autospec=True,
            side_effect=real_helper,
        ) as apply_timeout:
            response = client.get(path, params=params)

        assert response.status_code == 200
        if regex:
            apply_timeout.assert_called_once()
            assert apply_timeout.call_args.args == ()
            assert isinstance(apply_timeout.call_args.kwargs["session"], AsyncSession)
        else:
            apply_timeout.assert_not_called()

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.parametrize(("path", "params"), _ASYNC_REGEX_CASES)
    def test_regex_timeout_is_set_before_the_query_and_restored_after(
        self, client, async_db_engine, path, params
    ):
        statements: list[str] = []

        def record(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement)

        sa_event.listen(async_db_engine.sync_engine, "before_cursor_execute", record)
        try:
            response = client.get(path, params=params)
        finally:
            sa_event.remove(async_db_engine.sync_engine, "before_cursor_execute", record)

        assert response.status_code == 200
        query_idxs = [i for i, sql in enumerate(statements) if "FROM asset_event" in sql]
        timeout_idxs = [
            i
            for i, sql in enumerate(statements)
            if "set_config('statement_timeout'" in sql or "SET SESSION max_execution_time" in sql
        ]
        assert len(query_idxs) == 1, statements
        assert len(timeout_idxs) == 2, statements
        assert timeout_idxs[0] < query_idxs[0] < timeout_idxs[1], statements
        # Only the regex query is bounded: the follow-up reads by id come after the restore.
        assert all(i > timeout_idxs[1] for i, sql in enumerate(statements) if "dagrun_asset_event" in sql)

    @pytest.mark.backend("mysql")
    def test_mysql_connection_is_invalidated_when_the_restore_fails(self, client, async_db_engine):
        path, params = _ASSET_ROUTE, {**_ASSET_PARAMS, **_REGEX_PARAMS}
        checked_out = []
        invalidated = []
        injected = []

        def inject_failure(conn, cursor, statement, parameters, context, executemany):
            # The set statement carries the configured 30000 ms; the restore puts the previous value back.
            if statement.startswith("SET SESSION max_execution_time") and not statement.endswith("30000"):
                injected.append(statement)
                raise OperationalError(statement, {}, Exception("injected restore failure"))

        def on_checkout(dbapi_conn, *_):
            checked_out.append(dbapi_conn)

        def on_invalidate(dbapi_conn, *_):
            invalidated.append(dbapi_conn)

        engine = async_db_engine.sync_engine
        sa_event.listen(engine, "before_cursor_execute", inject_failure)
        sa_event.listen(engine, "checkout", on_checkout)
        sa_event.listen(engine, "invalidate", on_invalidate)
        try:
            # The app may turn the error into a 500 or let it propagate, either way the restore failed.
            with contextlib.suppress(OperationalError):
                client.get(path, params=params)
        finally:
            sa_event.remove(engine, "before_cursor_execute", inject_failure)
            sa_event.remove(engine, "checkout", on_checkout)
            sa_event.remove(engine, "invalidate", on_invalidate)

        assert len(injected) == 1, injected
        assert len(checked_out) == 1
        assert invalidated == checked_out

        async def read_timeout():
            async with async_db_engine.connect() as conn:
                return (await conn.execute(text("SELECT @@SESSION.max_execution_time"))).scalar()

        # The next checkout does not get a connection that still carries the 30 s timeout.
        assert client.portal.call(read_timeout) == 0
