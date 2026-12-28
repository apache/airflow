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

from airflow.models.asset import AssetActive, AssetEvent, AssetModel

from tests_common.test_utils.db import clear_db_assets

pytestmark = pytest.mark.db_test

PREVIOUS_VERSION = "2026-12-01"


@pytest.fixture(autouse=True)
def setup_method():
    clear_db_assets()
    yield
    clear_db_assets()


@pytest.fixture
def old_client(client, session):
    """A client on the version before ``description``, with a described asset that has one event."""
    asset = AssetModel(
        name="orders", uri="s3://bucket/orders", group="asset", description="One row per order"
    )
    session.add_all([asset, AssetActive.for_asset(asset)])
    session.flush()
    session.add(AssetEvent(asset_id=asset.id))
    session.commit()
    client.headers["Airflow-API-Version"] = PREVIOUS_VERSION
    return client


OLD_ASSET = {"name": "orders", "uri": "s3://bucket/orders", "group": "asset", "extra": {}}


def test_old_version_asset_has_no_description_key(old_client):
    response = old_client.get("/execution/assets/by-name", params={"name": "orders"})

    assert response.status_code == 200
    assert response.json() == OLD_ASSET


def test_old_version_asset_event_has_no_description_key(old_client):
    response = old_client.get(
        "/execution/asset-events/by-asset", params={"name": "orders", "uri": "s3://bucket/orders"}
    )

    assert response.status_code == 200
    assert [event["asset"] for event in response.json()["asset_events"]] == [OLD_ASSET]
