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

from uuid import UUID

import pytest

from airflow.models.callback import CallbackFetchMethod, CallbackState, ExecutorCallback
from airflow.sdk.definitions.callback import SyncCallback

from tests_common.test_utils.db import clear_db_callbacks

pytestmark = pytest.mark.db_test

MISSING_CALLBACK_URL = "/execution/callbacks/00000000-0000-0000-0000-000000000000/state"
MISSING_START_CALLBACK_URL = "/execution/callbacks/00000000-0000-0000-0000-000000000000/start"


def _sync_callback():
    pass


@pytest.fixture
def queued_callback(session):
    clear_db_callbacks()
    callback = ExecutorCallback(
        callback_def=SyncCallback(_sync_callback, kwargs={}),
        fetch_method=CallbackFetchMethod.IMPORT_PATH,
    )
    callback.data["dag_id"] = "test_dag"
    callback.state = CallbackState.QUEUED
    session.add(callback)
    session.commit()
    yield callback
    clear_db_callbacks()


class TestUpdateCallbackStateEndpointVersioning:
    """The callbacks/{callback_id}/state endpoint didn't exist before the 2027-02-28 API version."""

    def test_old_version_returns_404(self, client):
        """Before 2027-02-28 the route is absent, so routing itself 404s (no endpoint-shaped detail)."""
        client.headers["Airflow-API-Version"] = "2026-10-30"

        response = client.patch(MISSING_CALLBACK_URL, json={"state": "success"})

        assert response.status_code == 404
        assert response.json() == {"detail": "Not Found"}

    def test_head_version_routes_to_endpoint(self, client):
        """At head the route exists: the same request reaches the endpoint's own 404 handling."""
        response = client.patch(MISSING_CALLBACK_URL, json={"state": "success"})

        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"


class TestCallbackAttemptTrackingVersioning:
    """Attempt tracking (/start and /run body) was added in the 2027-02-28 API version."""

    def test_old_version_run_returns_204_without_reports_start(self, client, session, queued_callback):
        client.headers["Airflow-API-Version"] = "2026-12-01"

        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")

        assert response.status_code == 204
        assert response.content == b""
        assert "Refreshed-API-Token" in response.headers
        session.expire_all()
        session.refresh(queued_callback)
        assert queued_callback.state == CallbackState.RUNNING
        assert queued_callback.reports_start is False

    def test_old_version_run_preserves_error_responses(self, client, session, queued_callback):
        """Error responses on older versions must not be rewritten to 204."""
        client.headers["Airflow-API-Version"] = "2026-12-01"

        not_found = client.patch("/execution/callbacks/00000000-0000-0000-0000-000000000000/run")
        assert not_found.status_code == 404
        assert not_found.json()["detail"]["reason"] == "not_found"

        queued_callback.state = CallbackState.RUNNING
        session.commit()
        conflict = client.patch(f"/execution/callbacks/{queued_callback.id}/run")
        assert conflict.status_code == 409
        assert conflict.json()["detail"]["reason"] == "invalid_state"

    def test_new_version_run_returns_attempt_id_with_reports_start(self, client, session, queued_callback):
        client.headers["Airflow-API-Version"] = "2027-02-28"

        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")

        assert response.status_code == 200
        attempt_id = UUID(response.json()["attempt_id"])
        session.expire_all()
        session.refresh(queued_callback)
        assert queued_callback.state == CallbackState.RUNNING
        assert queued_callback.attempt_id == attempt_id
        assert queued_callback.reports_start is True

    def test_old_version_start_returns_404(self, client):
        client.headers["Airflow-API-Version"] = "2026-12-01"

        response = client.patch(MISSING_START_CALLBACK_URL)

        assert response.status_code == 404
        assert response.json() == {"detail": "Not Found"}

    def test_new_version_start_routes_to_endpoint(self, client):
        client.headers["Airflow-API-Version"] = "2027-02-28"

        response = client.patch(MISSING_START_CALLBACK_URL)

        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "missing_attempt_id"
