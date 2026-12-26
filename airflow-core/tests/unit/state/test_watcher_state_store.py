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

import pytest
from sqlalchemy import create_engine, insert
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine
from sqlalchemy.orm import Session

from airflow._shared.state import AssetScope, WatcherScope
from airflow.models.asset import AssetModel
from airflow.models.asset_state_store import AssetStateStoreModel
from airflow.models.watcher_state_store import WatcherStateStoreModel
from airflow.state.metastore import MetastoreBackend


@pytest.fixture
def watcher_session():
    engine = create_engine("sqlite:///:memory:")
    WatcherStateStoreModel.__table__.create(engine)
    try:
        with Session(engine) as session:
            yield session
    finally:
        engine.dispose()


@pytest.fixture
def backend():
    return MetastoreBackend()


def test_watcher_missing_key(backend, watcher_session):
    scope = WatcherScope("a" * 64)
    assert backend.get_watcher_state(scope, "watermark", session=watcher_session) is None


def test_watcher_state_upsert(backend, watcher_session):
    scope = WatcherScope("a" * 64)

    backend.set_watcher_state(scope, "watermark", "100", session=watcher_session)
    backend.set_watcher_state(scope, "watermark", "150", session=watcher_session)

    assert backend.get_watcher_state(scope, "watermark", session=watcher_session) == "150"


def test_watchers_with_same_key_are_isolated(backend, watcher_session):
    first = WatcherScope("a" * 64)
    second = WatcherScope("b" * 64)

    backend.set_watcher_state(first, "watermark", "100", session=watcher_session)
    backend.set_watcher_state(second, "watermark", "200", session=watcher_session)

    assert backend.get_watcher_state(first, "watermark", session=watcher_session) == "100"

    assert backend.get_watcher_state(second, "watermark", session=watcher_session) == "200"


def test_watcher_delete_isolation(backend, watcher_session):
    first = WatcherScope("a" * 64)
    second = WatcherScope("b" * 64)

    for scope in (first, second):
        backend.set_watcher_state(scope, "watermark", "100", session=watcher_session)

    backend.delete_watcher_state(first, "watermark", session=watcher_session)

    assert backend.get_watcher_state(first, "watermark", session=watcher_session) is None

    assert backend.get_watcher_state(second, "watermark", session=watcher_session) == "100"


def test_watcher_clear_isolation(backend, watcher_session):
    first = WatcherScope("a" * 64)
    second = WatcherScope("b" * 64)

    for scope in (first, second):
        for key in ("watermark", "offset"):
            backend.set_watcher_state(scope, key, "100", session=watcher_session)

    backend.clear_watcher_state(first, session=watcher_session)

    for key in ("watermark", "offset"):
        assert backend.get_watcher_state(first, key, session=watcher_session) is None

        assert backend.get_watcher_state(second, key, session=watcher_session) == "100"


@pytest.mark.parametrize(
    "fingerprint",
    ["", "abc", "g" * 64, "a" * 63, "a" * 65],
)
def test_invalid_watcher_fingerprint(fingerprint):
    with pytest.raises(ValueError, match="Invalid watcher state fingerprint"):
        WatcherScope(fingerprint)


def test_asset_and_watcher_state_are_isolated(backend):
    engine = create_engine("sqlite:///:memory:")

    try:
        AssetModel.__table__.create(engine)
        AssetStateStoreModel.__table__.create(engine)
        WatcherStateStoreModel.__table__.create(engine)

        watcher = WatcherScope("a" * 64)

        with Session(engine) as session:
            result = session.execute(
                insert(AssetModel.__table__).values(
                    name="test_asset",
                    uri="s3://test-bucket/data",
                    group="test",
                )
            )

            asset = AssetScope(asset_id=result.inserted_primary_key[0])

            backend.set_watcher_state(watcher, "watermark", "100", session=session)

            backend.set(asset, "watermark", "50", session=session)

            assert backend.get_watcher_state(watcher, "watermark", session=session) == "100"

            assert backend.get(asset, "watermark", session=session) == "50"

            backend.set_watcher_state(watcher, "watermark", "150", session=session)

            assert backend.get(asset, "watermark", session=session) == "50"

            backend.clear(asset, session=session)

            assert backend.get_watcher_state(watcher, "watermark", session=session) == "150"

            backend.set(asset, "watermark", "75", session=session)

            backend.clear_watcher_state(watcher, session=session)

            assert backend.get(asset, "watermark", session=session) == "75"

            assert backend.get_watcher_state(watcher, "watermark", session=session) is None

    finally:
        engine.dispose()


@pytest.mark.asyncio
async def test_async_watcher_state_isolation(backend):
    engine = create_async_engine("sqlite+aiosqlite:///:memory:")

    first = WatcherScope("a" * 64)
    second = WatcherScope("b" * 64)

    try:
        async with engine.begin() as conn:
            await conn.run_sync(WatcherStateStoreModel.__table__.create)

        async with AsyncSession(engine) as session:
            assert await backend.aget_watcher_state(first, "watermark", session=session) is None

            await backend.aset_watcher_state(first, "watermark", "100", session=session)

            await backend.aset_watcher_state(first, "watermark", "150", session=session)

            await backend.aset_watcher_state(second, "watermark", "200", session=session)

            assert await backend.aget_watcher_state(first, "watermark", session=session) == "150"

            assert await backend.aget_watcher_state(second, "watermark", session=session) == "200"

            await backend.adelete_watcher_state(first, "watermark", session=session)

            assert await backend.aget_watcher_state(first, "watermark", session=session) is None

            await backend.aset_watcher_state(first, "offset", "300", session=session)

            await backend.aclear_watcher_state(first, session=session)

            assert await backend.aget_watcher_state(first, "offset", session=session) is None

            assert await backend.aget_watcher_state(second, "watermark", session=session) == "200"

            await session.commit()

        async with AsyncSession(engine) as session:
            assert await backend.aget_watcher_state(second, "watermark", session=session) == "200"

    finally:
        await engine.dispose()
