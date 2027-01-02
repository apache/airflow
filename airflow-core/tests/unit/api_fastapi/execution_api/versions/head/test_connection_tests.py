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

import pytest
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from airflow.api_fastapi.auth.tokens import JWTValidator
from airflow.api_fastapi.execution_api.app import lifespan
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.models.connection import Connection
from airflow.models.connection_test import ConnectionTestRequest, ConnectionTestState
from airflow.models.team import Team

from tests_common.test_utils.db import clear_db_connection_tests, clear_db_connections, clear_db_teams

pytestmark = pytest.mark.db_test


class TestPatchConnectionTest:
    @pytest.fixture(autouse=True)
    def setup_teardown(self):
        clear_db_connection_tests()
        yield
        clear_db_connection_tests()

    def test_patch_updates_result(self, client, session):
        """PATCH sets the state and result fields."""
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        ct.state = ConnectionTestState.RUNNING
        session.add(ct)
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={
                "state": "success",
                "result_message": "Connection successfully tested",
            },
        )
        assert response.status_code == 204

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == "success"
        assert ct.result_message == "Connection successfully tested"

    def test_patch_returns_404_for_nonexistent(self, client):
        """PATCH with unknown id returns 404."""
        response = client.patch(
            "/execution/connection-tests/00000000-0000-0000-0000-000000000000",
            json={"state": "success", "result_message": "ok"},
        )
        assert response.status_code == 404

    def test_patch_returns_422_for_invalid_uuid(self, client):
        """PATCH with invalid uuid returns 422."""
        response = client.patch(
            "/execution/connection-tests/not-a-uuid",
            json={"state": "success", "result_message": "ok"},
        )
        assert response.status_code == 422

    def test_patch_returns_409_for_terminal_state(self, client, session):
        """PATCH on a test already in terminal state returns 409."""
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        ct.state = ConnectionTestState.SUCCESS
        ct.result_message = "Already done"
        session.add(ct)
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={"state": "failed", "result_message": "retry"},
        )
        assert response.status_code == 409
        assert "terminal state" in response.json()["detail"]["message"]


@pytest.fixture
def _clean_db():
    clear_db_connections(add_default_connections_back=False)
    clear_db_connection_tests()
    yield
    clear_db_connections(add_default_connections_back=False)
    clear_db_connection_tests()
    clear_db_teams()


@pytest.mark.usefixtures("_clean_db")
class TestPatchConnectionTestCommitOnSuccess:
    """Tests for the commit_on_success behavior in the execution API."""

    def test_success_with_commit_creates_connection(self, client, session):
        """PATCH with state=success and commit_on_success creates a new connection."""
        ct = ConnectionTestRequest(
            connection_id="new_conn",
            conn_type="postgres",
            host="db.example.com",
            login="user",
            password="secret",
            commit_on_success=True,
        )
        ct.state = ConnectionTestState.RUNNING
        session.add(ct)
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={"state": "success", "result_message": "Connection OK"},
        )
        assert response.status_code == 204

        conn = session.scalar(select(Connection).filter_by(conn_id="new_conn"))
        assert conn is not None
        assert conn.conn_type == "postgres"
        assert conn.host == "db.example.com"

    def test_success_with_commit_updates_existing(self, client, session):
        """PATCH with state=success and commit_on_success updates an existing connection."""
        conn = Connection(conn_id="existing_conn", conn_type="http", host="old-host.example.com")
        session.add(conn)
        session.flush()

        ct = ConnectionTestRequest(
            connection_id="existing_conn",
            conn_type="postgres",
            host="new-host.example.com",
            login="new_user",
            commit_on_success=True,
            commit_allows_update=True,
        )
        ct.state = ConnectionTestState.RUNNING
        session.add(ct)
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={"state": "success", "result_message": "Connection OK"},
        )
        assert response.status_code == 204

        session.expire_all()
        conn = session.scalar(select(Connection).filter_by(conn_id="existing_conn"))
        assert conn.conn_type == "postgres"
        assert conn.host == "new-host.example.com"

    def test_success_after_team_transfer_does_not_update_existing(self, client, session):
        session.add_all([Team(name="team_a"), Team(name="team_b")])
        session.flush()
        conn = Connection(
            conn_id="existing_conn",
            conn_type="http",
            host="original.example.com",
            port=8000,
            team_name="team_a",
        )
        session.add(conn)
        session.flush()
        ct = ConnectionTestRequest(
            connection_id="existing_conn",
            conn_type="http",
            host="tested.example.com",
            port=9000,
            commit_on_success=True,
            commit_allows_update=True,
            team_name="team_a",
        )
        ct.state = ConnectionTestState.RUNNING
        session.add(ct)
        session.commit()

        conn.team_name = "team_b"
        conn.host = "destination.example.com"
        conn.port = 8001
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={"state": "success", "result_message": "Connection OK"},
        )
        assert response.status_code == 204

        session.expire_all()
        stored = session.scalar(select(Connection).filter_by(conn_id="existing_conn"))
        assert stored.team_name == "team_b"
        assert stored.host == "destination.example.com"
        assert stored.port == 8001
        result = session.get(ConnectionTestRequest, ct.id)
        assert result.state == ConnectionTestState.FAILED
        assert "were not saved" in result.result_message

    def test_success_with_create_only_commit_does_not_overwrite_existing(self, client, session):
        """A create-only commit does not overwrite a connection created after the test was enqueued."""
        ct = ConnectionTestRequest(
            connection_id="raced_conn",
            conn_type="postgres",
            host="tested-host.example.com",
            login="tested_user",
            password="tested_secret",
            commit_on_success=True,
        )
        ct.state = ConnectionTestState.RUNNING
        session.add(ct)
        session.add(Connection(conn_id="raced_conn", conn_type="http", host="other-host.example.com"))
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={"state": "success", "result_message": "Connection OK"},
        )
        assert response.status_code == 204

        session.expire_all()
        conn = session.scalar(select(Connection).filter_by(conn_id="raced_conn"))
        assert conn.conn_type == "http"
        assert conn.host == "other-host.example.com"
        assert conn.login is None
        assert conn.password is None

        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.FAILED
        assert "were not saved" in ct.result_message

    def test_success_without_commit_does_not_create(self, client, session):
        """PATCH with state=success but commit_on_success=False does not create a connection."""
        ct = ConnectionTestRequest(
            connection_id="no_commit_conn",
            conn_type="postgres",
            host="db.example.com",
            commit_on_success=False,
        )
        ct.state = ConnectionTestState.RUNNING
        session.add(ct)
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={"state": "success", "result_message": "Connection OK"},
        )
        assert response.status_code == 204

        conn = session.scalar(select(Connection).filter_by(conn_id="no_commit_conn"))
        assert conn is None

    def test_failed_with_commit_does_not_create(self, client, session):
        """PATCH with state=failed and commit_on_success=True does NOT create a connection."""
        ct = ConnectionTestRequest(
            connection_id="fail_conn",
            conn_type="postgres",
            host="db.example.com",
            commit_on_success=True,
        )
        ct.state = ConnectionTestState.RUNNING
        session.add(ct)
        session.commit()

        response = client.patch(
            f"/execution/connection-tests/{ct.id}",
            json={"state": "failed", "result_message": "Connection refused"},
        )
        assert response.status_code == 204

        conn = session.scalar(select(Connection).filter_by(conn_id="fail_conn"))
        assert conn is None


class TestGetConnectionTestConnection:
    """Tests for the GET /{connection_test_id}/connection endpoint."""

    @pytest.fixture(autouse=True)
    def setup_teardown(self):
        clear_db_connection_tests()
        yield
        clear_db_connection_tests()

    def test_get_connection_returns_data(self, client, session):
        """GET returns decrypted connection data from the test request."""
        ct = ConnectionTestRequest(
            connection_id="test_conn",
            conn_type="postgres",
            host="db.example.com",
            login="user",
            password="secret",
            schema="mydb",
            port=5432,
            extra='{"key": "value"}',
        )
        session.add(ct)
        session.commit()

        response = client.get(f"/execution/connection-tests/{ct.id}/connection")
        assert response.status_code == 200

        data = response.json()
        assert data["conn_id"] == "test_conn"
        assert data["conn_type"] == "postgres"
        assert data["host"] == "db.example.com"
        assert data["login"] == "user"
        assert data["password"] == "secret"
        assert data["schema"] == "mydb"
        assert data["port"] == 5432
        assert data["extra"] == '{"key": "value"}'

        session.expire_all()
        ct = session.get(ConnectionTestRequest, ct.id)
        assert ct.state == ConnectionTestState.RUNNING

    def test_get_connection_returns_404_for_nonexistent(self, client):
        """GET with unknown id returns 404."""
        response = client.get("/execution/connection-tests/00000000-0000-0000-0000-000000000000/connection")
        assert response.status_code == 404


@pytest.fixture
def _use_real_jwt_bearer(exec_app):
    """Remove the mock require_auth override so the real JWT validation runs end-to-end."""
    exec_app.dependency_overrides.pop(require_auth, None)


@pytest.mark.usefixtures("_use_real_jwt_bearer")
def test_id_matches_sub_claim(client, session):
    """Test that scope validation (ct:self) is enforced at the router level."""
    clear_db_connection_tests()
    ct = ConnectionTestRequest(connection_id="x", conn_type="postgres")
    ct.state = ConnectionTestState.RUNNING
    session.add(ct)
    session.commit()

    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": str(ct.id),
        "scope": "workload",
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    body = {"state": "success", "result_message": "ok"}

    resp = client.patch("/execution/connection-tests/00000000-0000-0000-0000-000000000000", json=body)
    assert resp.status_code == 403
    validator.avalidated_claims.reset_mock()

    resp = client.patch(f"/execution/connection-tests/{ct.id}", json=body)
    assert resp.status_code == 204, resp.json()
    validator.avalidated_claims.assert_awaited()
    clear_db_connection_tests()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
def test_get_and_patch_accept_workload_token(client, session):
    """Both endpoints accept the workload-scope JWT the supervisor arrives with."""
    clear_db_connection_tests()
    ct = ConnectionTestRequest(connection_id="x_workload", conn_type="postgres")
    session.add(ct)
    session.commit()

    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": str(ct.id),
        "scope": "workload",
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    resp = client.get(f"/execution/connection-tests/{ct.id}/connection")
    assert resp.status_code == 200, resp.json()

    resp = client.patch(
        f"/execution/connection-tests/{ct.id}",
        json={"state": "success", "result_message": "ok"},
    )
    assert resp.status_code == 204, resp.json()
    clear_db_connection_tests()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
def test_execution_scope_token_rejected(client, session):
    """Endpoints reject execution-scope JWTs; only workload-scope is accepted."""
    clear_db_connection_tests()
    ct = ConnectionTestRequest(connection_id="x_execution", conn_type="postgres")
    session.add(ct)
    session.commit()

    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": str(ct.id),
        "scope": "execution",
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    resp = client.get(f"/execution/connection-tests/{ct.id}/connection")
    assert resp.status_code == 403, resp.json()
    clear_db_connection_tests()


@pytest.mark.usefixtures("_clean_db")
def test_connection_test_routes_run_no_sync_sql_on_event_loop(client, session, event_loop_queries, mocker):
    """Both GET /connection and PATCH must execute via AsyncSession with zero sync SQL on the event loop."""
    ct = ConnectionTestRequest(
        connection_id="async_loop_conn",
        conn_type="postgres",
        host="https://example.com",
        commit_on_success=True,
    )
    session.add(ct)
    session.commit()

    mock_get = mocker.patch.object(AsyncSession, "get", autospec=True, wraps=AsyncSession.get)

    get_resp = client.get(f"/execution/connection-tests/{ct.id}/connection")
    assert get_resp.status_code == 200
    assert [query.site for query in event_loop_queries] == []
    assert mock_get.await_count == 1

    patch_resp = client.patch(
        f"/execution/connection-tests/{ct.id}",
        json={"state": "success", "result_message": "ok"},
    )
    assert patch_resp.status_code == 204
    assert [query.site for query in event_loop_queries] == []
    assert mock_get.await_count == 2
