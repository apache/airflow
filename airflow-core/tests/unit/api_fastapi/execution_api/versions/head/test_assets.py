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

import pytest
from pydantic import ValidationError
from sqlalchemy import event as sa_event, select
from sqlalchemy.ext.asyncio import AsyncResult

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.routes import assets as assets_routes
from airflow.models.asset import AssetActive, AssetAliasModel, AssetModel

DEFAULT_DATE = timezone.parse("2021-01-01T00:00:00")

pytestmark = pytest.mark.db_test


class TestGetAssetByName:
    def test_get_asset_by_name(self, client, session):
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

        response = client.get("/execution/assets/by-name", params={"name": "test_get_asset_by_name"})

        assert response.status_code == 200
        assert response.json() == {
            "name": "test_get_asset_by_name",
            "uri": "s3://bucket/key",
            "group": "asset",
            "extra": {"foo": "bar"},
            "description": "One row per order",
        }

        session.delete(asset)
        session.delete(asset_active)
        session.commit()

    def test_asset_name_not_found(self, client):
        response = client.get("/execution/assets/by-name", params={"name": "non_existent"})

        assert response.status_code == 404
        assert response.json() == {
            "detail": {
                "message": "Asset with name non_existent not found",
                "reason": "not_found",
            }
        }


class TestGetAssetByUri:
    def test_get_asset_by_uri(self, client, session):
        asset = AssetModel(
            name="test_get_asset_by_uri",
            uri="s3://bucket/key",
            group="asset",
            extra={"foo": "bar"},
        )

        asset_active = AssetActive.for_asset(asset)

        session.add_all([asset, asset_active])
        session.commit()

        response = client.get("/execution/assets/by-uri", params={"uri": "s3://bucket/key"})

        assert response.status_code == 200
        assert response.json() == {
            "name": "test_get_asset_by_uri",
            "uri": "s3://bucket/key",
            "group": "asset",
            "extra": {"foo": "bar"},
            "description": None,
        }

        session.delete(asset)
        session.delete(asset_active)
        session.commit()

    def test_asset_uri_not_found(self, client):
        response = client.get("/execution/assets/by-uri", params={"uri": "non_existent"})

        assert response.status_code == 404
        assert response.json() == {
            "detail": {
                "message": "Asset with URI non_existent not found",
                "reason": "not_found",
            }
        }


class TestGetAssetsByAlias:
    @pytest.fixture(autouse=True)
    def _clean_up(self, session):
        yield
        session.rollback()
        for model in (AssetAliasModel, AssetModel):
            for row in session.scalars(select(model)).all():
                session.delete(row)
        session.commit()

    @staticmethod
    def _asset(name, **kwargs):
        return AssetModel(
            name=name,
            uri=f"s3://bucket/{name}",
            group="asset",
            created_at=DEFAULT_DATE,
            updated_at=DEFAULT_DATE,
            **kwargs,
        )

    _EXPECTED_BY_ALIAS = [
        {
            "name": "b_second",
            "uri": "s3://bucket/b_second",
            "group": "asset",
            "extra": {},
            "description": None,
        },
        {
            "name": "a_first",
            "uri": "s3://bucket/a_first",
            "group": "asset",
            "extra": {"foo": "bar"},
            "description": "One row per order",
        },
    ]

    def _create_alias_with_assets(self, session):
        # The ids are the reverse of both the creation order and the name order, so only the
        # ORDER BY on the asset id gives the response order in ``_EXPECTED_BY_ALIAS``.
        first = self._asset("a_first", id=20, extra={"foo": "bar"}, description="One row per order")
        second = self._asset("b_second", id=10)
        other = self._asset("other", id=30)
        alias = AssetAliasModel(name="the_alias", group="asset")
        alias.assets = [first, second]
        other_alias = AssetAliasModel(name="other_alias", group="asset")
        other_alias.assets = [other]
        session.add_all([alias, other_alias])
        session.commit()

    def test_get_assets_by_alias(self, client, session):
        self._create_alias_with_assets(session)

        response = client.get("/execution/assets/by-alias", params={"alias_name": "the_alias"})

        assert response.status_code == 200
        assert response.json() == self._EXPECTED_BY_ALIAS

    def test_get_assets_by_alias_with_the_version_that_introduced_it(self, client, session):
        self._create_alias_with_assets(session)
        client.headers["Airflow-API-Version"] = "2026-06-30"

        response = client.get("/execution/assets/by-alias", params={"alias_name": "the_alias"})

        assert response.status_code == 200
        # ``description`` was added to the asset response in a later version, so it is dropped for this one.
        assert response.json() == [
            {key: value for key, value in asset.items() if key != "description"}
            for asset in self._EXPECTED_BY_ALIAS
        ]

    def test_get_assets_by_alias_across_several_batches(self, client, session, monkeypatch):
        monkeypatch.setattr(assets_routes, "_BY_ALIAS_BATCH_SIZE", 2)
        make_asset_response = assets_routes.AssetResponse
        partitions = AsyncResult.partitions
        assets_built = 0
        batch_starts = []

        def record_asset_response(**fields):
            nonlocal assets_built
            asset = make_asset_response(**fields)
            assets_built += 1
            return asset

        async def record_partitions(result, size=None):
            async for rows in partitions(result, size):
                batch_starts.append(assets_built)
                yield rows

        monkeypatch.setattr(assets_routes, "AssetResponse", record_asset_response)
        monkeypatch.setattr(AsyncResult, "partitions", record_partitions)

        alias = AssetAliasModel(name="big_alias", group="asset")
        # Created in reverse so that only the ORDER BY gives the id order in the response.
        alias.assets = [self._asset(f"asset_{i}", id=100 + i) for i in reversed(range(5))]
        session.add(alias)
        session.commit()

        response = client.get("/execution/assets/by-alias", params={"alias_name": "big_alias"})

        assert response.status_code == 200
        assert [asset["name"] for asset in response.json()] == [f"asset_{i}" for i in range(5)]
        # Every batch's models are built before the next batch is fetched.
        assert batch_starts == [0, 2, 4]

    def test_closes_cursor_before_rollback_on_validation_error(
        self, client, session, async_db_engine, monkeypatch
    ):
        monkeypatch.setattr(assets_routes, "_BY_ALIAS_BATCH_SIZE", 2)
        alias = AssetAliasModel(name="bad_alias", group="asset")
        alias.assets = [
            self._asset("invalid_extra", id=10, extra=[]),
            self._asset("valid", id=20),
            self._asset("unread", id=30),
        ]
        session.add(alias)
        session.commit()
        events = []
        close_result = AsyncResult.close

        async def record_close(result):
            await close_result(result)
            events.append("close")

        def record_rollback(_connection):
            events.append("rollback")

        monkeypatch.setattr(AsyncResult, "close", record_close)
        sa_event.listen(async_db_engine.sync_engine, "rollback", record_rollback)
        try:
            with pytest.raises(ValidationError, match="extra"):
                client.get("/execution/assets/by-alias", params={"alias_name": "bad_alias"})
        finally:
            sa_event.remove(async_db_engine.sync_engine, "rollback", record_rollback)

        assert events == ["close", "rollback"]

    def test_alias_without_assets(self, client, session):
        session.add(AssetAliasModel(name="empty_alias", group="asset"))
        session.commit()

        response = client.get("/execution/assets/by-alias", params={"alias_name": "empty_alias"})

        assert response.status_code == 200
        assert response.json() == []

    def test_unknown_alias(self, client):
        response = client.get("/execution/assets/by-alias", params={"alias_name": "non_existent"})

        assert response.status_code == 200
        assert response.json() == []

    def test_does_not_query_on_the_event_loop_or_load_entities(
        self, client, session, async_db_engine, event_loop_queries
    ):
        asset = self._asset("loop_asset")
        alias = AssetAliasModel(name="loop_alias", group="asset")
        alias.assets = [asset]
        session.add(alias)
        session.commit()
        loaded = []
        statements = []

        def record_load(entity, _context):
            loaded.append(type(entity).__name__)

        def record_statement(conn, cursor, statement, parameters, context, executemany):
            statements.append(statement)

        # The response only needs a few columns, so no ORM entity may be hydrated for it.
        with contextlib.ExitStack() as stack:
            for model in (AssetAliasModel, AssetModel):
                sa_event.listen(model, "load", record_load)
                stack.callback(sa_event.remove, model, "load", record_load)
            sa_event.listen(async_db_engine.sync_engine, "before_cursor_execute", record_statement)
            stack.callback(
                sa_event.remove, async_db_engine.sync_engine, "before_cursor_execute", record_statement
            )
            response = client.get("/execution/assets/by-alias", params={"alias_name": "loop_alias"})

        assert response.status_code == 200
        assert [item["name"] for item in response.json()] == ["loop_asset"]
        assert loaded == []
        assert len(statements) == 1
        assert event_loop_queries == []
