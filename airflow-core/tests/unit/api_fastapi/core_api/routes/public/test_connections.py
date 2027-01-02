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
import os
from importlib.metadata import PackageNotFoundError, metadata
from unittest import mock

import pytest
import time_machine
from sqlalchemy import select, update
from sqlalchemy.orm import Session

from airflow.api_fastapi.auth.managers.base_auth_manager import BaseAuthManager
from airflow.api_fastapi.core_api.datamodels.common import BulkActionResponse, BulkBody
from airflow.api_fastapi.core_api.datamodels.connections import ConnectionBody
from airflow.api_fastapi.core_api.services.public.connections import BulkConnectionService
from airflow.executors.executor_loader import ExecutorLoader
from airflow.models import Connection
from airflow.models.connection_test import ConnectionTestRequest, ConnectionTestState
from airflow.secrets.environment_variables import CONN_ENV_PREFIX
from airflow.utils.session import NEW_SESSION, provide_session

from tests_common.test_utils.api_fastapi import _check_last_log
from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_connection_tests,
    clear_db_connections,
    clear_db_logs,
    clear_test_connections,
)
from tests_common.test_utils.markers import skip_if_force_lowest_dependencies_marker

pytestmark = pytest.mark.db_test

TEST_CONN_ID = "test_connection_id"
TEST_CONN_TYPE = "test_type"
TEST_CONN_DESCRIPTION = "some_description_a"
TEST_CONN_HOST = "some_host_a"
TEST_CONN_PORT = 8080
TEST_CONN_LOGIN = "some_login"
TEST_CONN_SCHEMA = "https"
TEST_CONN_EXTRA = '{"extra_key": "extra_value"}'


TEST_CONN_ID_2 = "test_connection_id_2"
TEST_CONN_TYPE_2 = "test_type_2"
TEST_CONN_DESCRIPTION_2 = "some_description_b"
TEST_CONN_HOST_2 = "some_host_b"
TEST_CONN_PORT_2 = 8081
TEST_CONN_LOGIN_2 = "some_login_b"


TEST_CONN_ID_3 = "test_connection_id_3"
TEST_CONN_TYPE_3 = "test_type_3"


def _build_test_body(**fields) -> dict:
    """Return a complete ``POST /connections/test`` body: every connection field, null unless given."""
    return {
        "connection_id": TEST_CONN_ID,
        "conn_type": "sqlite",
        "host": None,
        "login": None,
        "schema": None,
        "port": None,
        "password": None,
        "extra": None,
        **fields,
    }


@provide_session
def _create_connection(team_name: str | None = None, *, session: Session = NEW_SESSION) -> None:
    connection_model = Connection(
        conn_id=TEST_CONN_ID,
        conn_type=TEST_CONN_TYPE,
        description=TEST_CONN_DESCRIPTION,
        host=TEST_CONN_HOST,
        port=TEST_CONN_PORT,
        login=TEST_CONN_LOGIN,
        team_name=team_name,
    )
    session.add(connection_model)


@provide_session
def _create_connections(*, session: Session = NEW_SESSION) -> None:
    _create_connection(session=session)
    connection_model_2 = Connection(
        conn_id=TEST_CONN_ID_2,
        conn_type=TEST_CONN_TYPE_2,
        description=TEST_CONN_DESCRIPTION_2,
        host=TEST_CONN_HOST_2,
        port=TEST_CONN_PORT_2,
        login=TEST_CONN_LOGIN_2,
    )
    session.add(connection_model_2)


class TestConnectionEndpoint:
    @pytest.fixture(autouse=True)
    def setup(self) -> None:
        clear_test_connections(False)
        clear_db_connections(False)
        clear_db_connection_tests()
        clear_db_logs()

    def teardown_method(self) -> None:
        clear_db_connections()
        clear_db_connection_tests()

    def create_connection(self, team_name: str | None = None):
        _create_connection(team_name=team_name)

    def create_connections(self):
        _create_connections()


class TestDeleteConnection(TestConnectionEndpoint):
    def test_delete_should_respond_204(self, test_client, session):
        self.create_connection()
        conns = session.scalars(select(Connection)).all()
        assert len(conns) == 1
        response = test_client.delete(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 204
        connection = session.scalars(select(Connection)).all()
        assert len(connection) == 0
        _check_last_log(session, dag_id=None, event="delete_connection", logical_date=None)

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.delete(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.delete(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 403

    def test_delete_should_respond_404(self, test_client):
        response = test_client.delete(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 404
        body = response.json()
        assert f"The Connection with connection_id: `{TEST_CONN_ID}` was not found" == body["detail"]


class TestGetConnection(TestConnectionEndpoint):
    def test_get_should_respond_200(self, test_client, testing_team, session):
        self.create_connection(team_name=testing_team.name)
        response = test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 200
        body = response.json()
        assert body["connection_id"] == TEST_CONN_ID
        assert body["conn_type"] == TEST_CONN_TYPE
        assert body["team_name"] == testing_team.name

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 403

    def test_get_should_respond_404(self, test_client):
        response = test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 404
        body = response.json()
        assert f"The Connection with connection_id: `{TEST_CONN_ID}` was not found" == body["detail"]

    def test_get_should_respond_200_with_extra(self, test_client, session):
        self.create_connection()
        connection = session.scalars(select(Connection)).first()
        connection.extra = '{"extra_key": "extra_value"}'
        session.commit()
        response = test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 200
        body = response.json()
        assert body["connection_id"] == TEST_CONN_ID
        assert body["conn_type"] == TEST_CONN_TYPE
        assert body["extra"] == '{"extra_key": "extra_value"}'

    @pytest.mark.parametrize("extra_value", [None, ""])
    def test_get_should_respond_200_with_empty_extra(self, test_client, session, extra_value):
        """Empty string or NULL extra should not break serialization (regression test for #64950)."""
        self.create_connection()
        connection = session.scalars(select(Connection)).first()
        connection.extra = extra_value
        session.commit()
        response = test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 200
        body = response.json()
        assert body["connection_id"] == TEST_CONN_ID
        assert body["extra"] == extra_value

    @pytest.mark.enable_redact
    def test_get_should_respond_200_with_extra_redacted(self, test_client, session):
        self.create_connection()
        connection = session.scalars(select(Connection)).first()
        connection.extra = '{"password": "test-password"}'
        session.commit()
        response = test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 200
        body = response.json()
        assert body["connection_id"] == TEST_CONN_ID
        assert body["conn_type"] == TEST_CONN_TYPE
        assert body["extra"] == '{"password": "***"}'

    @pytest.mark.enable_redact
    def test_get_should_not_overmask_short_password_value_in_extra(self, test_client, session):
        connection = Connection(
            conn_id=TEST_CONN_ID, conn_type="generic", login="a", password="a", extra='{"key": "value"}'
        )
        session.add(connection)
        session.commit()

        response = test_client.get(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 200
        body = response.json()
        assert body["connection_id"] == TEST_CONN_ID
        assert body["conn_type"] == "generic"
        assert body["login"] == "a"
        assert body["extra"] == '{"key": "value"}'


class TestGetConnections(TestConnectionEndpoint):
    @pytest.mark.parametrize(
        ("query_params", "expected_total_entries", "expected_ids"),
        [
            # Filters
            ({}, 2, [TEST_CONN_ID, TEST_CONN_ID_2]),
            ({"limit": 1}, 2, [TEST_CONN_ID]),
            ({"limit": 1, "offset": 1}, 2, [TEST_CONN_ID_2]),
            # Sort
            ({"order_by": "-connection_id"}, 2, [TEST_CONN_ID_2, TEST_CONN_ID]),
            ({"order_by": "conn_type"}, 2, [TEST_CONN_ID, TEST_CONN_ID_2]),
            ({"order_by": "-conn_type"}, 2, [TEST_CONN_ID_2, TEST_CONN_ID]),
            ({"order_by": "description"}, 2, [TEST_CONN_ID, TEST_CONN_ID_2]),
            ({"order_by": "-description"}, 2, [TEST_CONN_ID_2, TEST_CONN_ID]),
            ({"order_by": "host"}, 2, [TEST_CONN_ID, TEST_CONN_ID_2]),
            ({"order_by": "-host"}, 2, [TEST_CONN_ID_2, TEST_CONN_ID]),
            ({"order_by": "port"}, 2, [TEST_CONN_ID, TEST_CONN_ID_2]),
            ({"order_by": "-port"}, 2, [TEST_CONN_ID_2, TEST_CONN_ID]),
            ({"order_by": "id"}, 2, [TEST_CONN_ID, TEST_CONN_ID_2]),
            ({"order_by": "-id"}, 2, [TEST_CONN_ID_2, TEST_CONN_ID]),
            # Search
            ({"connection_id_pattern": "n_id_2"}, 1, [TEST_CONN_ID_2]),
            ({"connection_id_prefix_pattern": "test_connection_id_2"}, 1, [TEST_CONN_ID_2]),
        ],
    )
    def test_should_respond_200(
        self, test_client, session, query_params, expected_total_entries, expected_ids
    ):
        self.create_connections()

        with assert_queries_count(3):
            response = test_client.get("/connections", params=query_params)

        assert response.status_code == 200

        body = response.json()
        assert body["total_entries"] == expected_total_entries
        assert [connection["connection_id"] for connection in body["connections"]] == expected_ids

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/connections", params={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/connections", params={})
        assert response.status_code == 403

    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_connections"
    )
    def test_should_call_get_authorized_connections(self, mock_get_authorized_connections, test_client):
        self.create_connections()
        mock_get_authorized_connections.return_value = {TEST_CONN_ID}
        response = test_client.get("/connections")
        mock_get_authorized_connections.assert_called_once_with(user=mock.ANY, method="GET")
        assert response.status_code == 200
        body = response.json()

        assert body["total_entries"] == 1
        assert [connection["connection_id"] for connection in body["connections"]] == [TEST_CONN_ID]


class TestPostConnection(TestConnectionEndpoint):
    @pytest.mark.parametrize(
        "body",
        [
            {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE},
            {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "extra": None},
            {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "extra": "{}"},
            {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "extra": '{"key": "value"}'},
            {
                "connection_id": TEST_CONN_ID,
                "conn_type": TEST_CONN_TYPE,
                "description": "test_description",
                "host": "test_host",
                "login": "test_login",
                "schema": "test_schema",
                "port": 8080,
                "extra": '{"key": "value"}',
            },
        ],
    )
    def test_post_should_respond_201(self, test_client, session, body):
        response = test_client.post("/connections", json=body)
        assert response.status_code == 201
        connection = session.scalars(select(Connection)).all()
        assert len(connection) == 1
        _check_last_log(session, dag_id=None, event="post_connection", logical_date=None)

    @conf_vars({("core", "multi_team"): "True"})
    def test_post_should_respond_201_with_team(self, test_client, session, testing_team):
        response = test_client.post(
            "/connections",
            json={
                "connection_id": TEST_CONN_ID,
                "conn_type": TEST_CONN_TYPE,
                "team_name": testing_team.name,
            },
        )
        assert response.status_code == 201
        assert response.json() == {
            "connection_id": TEST_CONN_ID,
            "conn_type": TEST_CONN_TYPE,
            "description": None,
            "extra": None,
            "host": None,
            "login": None,
            "password": None,
            "port": None,
            "schema": None,
            "team_name": testing_team.name,
            "updated_at": mock.ANY,
            "used_at": None,
        }

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post("/connections", json={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post("/connections", json={})
        assert response.status_code == 403

    @pytest.mark.parametrize(
        "body",
        [
            {"connection_id": "****", "conn_type": TEST_CONN_TYPE},
            {"connection_id": "test()", "conn_type": TEST_CONN_TYPE},
            {"connection_id": "this_^$#is_invalid", "conn_type": TEST_CONN_TYPE},
            {"connection_id": "iam_not@#$_connection_id", "conn_type": TEST_CONN_TYPE},
        ],
    )
    def test_post_should_respond_422_for_invalid_conn_id(self, test_client, body):
        response = test_client.post("/connections", json=body)
        assert response.status_code == 422
        # This regex is used for validation in ConnectionBody
        assert response.json() == {
            "detail": [
                {
                    "ctx": {"pattern": r"^[\w.-]+$"},
                    "input": f"{body['connection_id']}",
                    "loc": ["body", "connection_id"],
                    "msg": "String should match pattern '^[\\w.-]+$'",
                    "type": "string_pattern_mismatch",
                }
            ]
        }

    @pytest.mark.parametrize("port", [-1, 65536, 99999999])
    def test_post_should_respond_422_for_invalid_port(self, test_client, port):
        response = test_client.post(
            "/connections", json={"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "port": port}
        )
        assert response.status_code == 422

    @pytest.mark.parametrize(
        "body",
        [
            [{"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE}],
            '{"connection_id": "a"}',
            42,
        ],
        ids=["list", "string", "number"],
    )
    def test_post_should_respond_422_for_non_dict_json_body(self, test_client, session, body):
        """The audit-log dependency reads the body before validation, so a non-object body still gets a 422."""
        response = test_client.post("/connections", json=body)
        assert response.status_code == 422
        assert response.json()["detail"][0]["loc"] == ["body"]
        _check_last_log(
            session,
            dag_id=None,
            event="post_connection",
            logical_date=None,
            expected_extra={"method": "POST"},
        )

    @conf_vars({("core", "multi_team"): "False"})
    def test_post_rejects_team_name_when_multi_team_disabled(self, test_client):
        response = test_client.post(
            "/connections",
            json={
                "connection_id": TEST_CONN_ID_2,
                "conn_type": TEST_CONN_TYPE_2,
                "team_name": "test_team",
            },
        )
        assert response.status_code == 422
        assert (
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in response.json()["detail"][0]["msg"]
        )

    @pytest.mark.parametrize(
        "body",
        [
            {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE},
        ],
    )
    def test_post_should_respond_already_exist(self, test_client, body):
        response = test_client.post("/connections", json=body)
        assert response.status_code == 201
        # Another request
        response = test_client.post("/connections", json=body)
        assert response.status_code == 409
        response_json = response.json()
        assert "detail" in response_json
        assert list(response_json["detail"].keys()) == ["reason", "statement", "orig_error", "message"]

    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("body", "expected_response"),
        [
            (
                {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "password": "test-password"},
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "description": None,
                    "extra": None,
                    "host": None,
                    "login": None,
                    "password": "***",
                    "port": None,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "password": "?>@#+!_%()#"},
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "description": None,
                    "extra": None,
                    "host": None,
                    "login": None,
                    "password": "***",
                    "port": None,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "password": "A!rF|0wi$aw3s0m3",
                    "extra": '{"password": "test-password"}',
                },
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "description": None,
                    "extra": '{"password": "***"}',
                    "host": None,
                    "login": None,
                    "password": "***",
                    "port": None,
                    "schema": None,
                    "team_name": None,
                },
            ),
        ],
    )
    def test_post_should_response_201_redacted_password(self, test_client, body, expected_response, session):
        response = test_client.post("/connections", json=body)
        assert response.status_code == 201
        assert response.json() == {**expected_response, "updated_at": mock.ANY, "used_at": None}
        _check_last_log(session, dag_id=None, event="post_connection", logical_date=None, check_masked=True)


class TestPatchConnection(TestConnectionEndpoint):
    @pytest.mark.parametrize(
        ("body", "expected_result"),
        [
            (
                {"connection_id": TEST_CONN_ID, "conn_type": "new_type", "extra": '{"key": "var"}'},
                {
                    "conn_type": "new_type",
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": '{"key": "var"}',
                    "host": TEST_CONN_HOST,
                    "login": TEST_CONN_LOGIN,
                    "password": None,
                    "port": TEST_CONN_PORT,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {"connection_id": TEST_CONN_ID, "conn_type": "type_patch", "host": "test_host_patch"},
                {
                    "conn_type": "type_patch",
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": None,
                    "host": "test_host_patch",
                    "login": TEST_CONN_LOGIN,
                    "password": None,
                    "port": TEST_CONN_PORT,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": "surprise",
                    "host": "test_host_patch",
                    "port": 80,
                },
                {
                    "conn_type": "surprise",
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": None,
                    "host": "test_host_patch",
                    "login": TEST_CONN_LOGIN,
                    "password": None,
                    "port": 80,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {"connection_id": TEST_CONN_ID, "conn_type": "really_new_type", "login": "test_login_patch"},
                {
                    "conn_type": "really_new_type",
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": "test_login_patch",
                    "password": None,
                    "port": TEST_CONN_PORT,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "port": 80},
                {
                    "conn_type": TEST_CONN_TYPE,
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": TEST_CONN_LOGIN,
                    "password": None,
                    "port": 80,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "port": 80,
                    "login": "test_login_patch",
                    "password": "test_password_patch",
                },
                {
                    "conn_type": TEST_CONN_TYPE,
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": "test_login_patch",
                    "password": "test_password_patch",
                    "port": 80,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                # Sensitive "***" should be ignored.
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "port": 80,
                    "login": "test_login_patch",
                    "password": "***",
                },
                {
                    "conn_type": TEST_CONN_TYPE,
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": "test_login_patch",
                    "password": None,
                    "port": 80,
                    "schema": None,
                    "team_name": None,
                },
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "schema": "http_patch",
                    "extra": '{"extra_key_patch": "extra_value_patch"}',
                },
                {
                    "conn_type": TEST_CONN_TYPE,
                    "connection_id": TEST_CONN_ID,
                    "description": TEST_CONN_DESCRIPTION,
                    "extra": '{"extra_key_patch": "extra_value_patch"}',
                    "host": TEST_CONN_HOST,
                    "login": TEST_CONN_LOGIN,
                    "password": None,
                    "port": TEST_CONN_PORT,
                    "schema": "http_patch",
                    "team_name": None,
                },
            ),
            (
                {  # Explicitly test that None is applied compared to if not provided
                    "conn_type": TEST_CONN_TYPE,
                    "connection_id": TEST_CONN_ID,
                    "description": None,
                    "extra": None,
                    "host": None,
                    "login": None,
                    "password": None,
                    "port": None,
                    "schema": None,
                },
                {
                    "conn_type": TEST_CONN_TYPE,
                    "connection_id": TEST_CONN_ID,
                    "description": None,
                    "extra": None,
                    "host": None,
                    "login": None,
                    "password": None,
                    "port": None,
                    "schema": None,
                    "team_name": None,
                },
            ),
        ],
    )
    def test_patch_should_respond_200(
        self, test_client, body: dict[str, str], expected_result: dict[str, str], session
    ):
        self.create_connection()

        response = test_client.patch(f"/connections/{TEST_CONN_ID}", json=body)
        assert response.status_code == 200
        _check_last_log(session, dag_id=None, event="patch_connection", logical_date=None)

        assert response.json() == {**expected_result, "updated_at": mock.ANY, "used_at": None}

    @conf_vars({("core", "multi_team"): "True"})
    def test_patch_with_team_should_respond_200(self, test_client, testing_team, session):
        self.create_connection()

        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={"connection_id": TEST_CONN_ID, "conn_type": "new_type", "team_name": testing_team.name},
        )
        assert response.status_code == 200
        _check_last_log(session, dag_id=None, event="patch_connection", logical_date=None)

        assert response.json() == {
            "conn_type": "new_type",
            "connection_id": TEST_CONN_ID,
            "description": TEST_CONN_DESCRIPTION,
            "extra": None,
            "host": TEST_CONN_HOST,
            "login": TEST_CONN_LOGIN,
            "password": None,
            "port": TEST_CONN_PORT,
            "schema": None,
            "team_name": testing_team.name,
            "updated_at": mock.ANY,
            "used_at": None,
        }

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch(f"/connections/{TEST_CONN_ID}", json={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(f"/connections/{TEST_CONN_ID}", json={})
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("body", "updated_connection", "update_mask"),
        [
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": '{"key": "var"}',
                    "login": TEST_CONN_LOGIN,
                    "port": TEST_CONN_PORT,
                },
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": TEST_CONN_LOGIN,
                    "port": TEST_CONN_PORT,
                    "schema": None,
                    "password": None,
                    "description": TEST_CONN_DESCRIPTION,
                    "team_name": None,
                },
                {"update_mask": ["login", "port"]},
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": '{"key": "var"}',
                    "login": None,
                    "port": None,
                },
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": None,
                    "port": None,
                    "schema": None,
                    "password": None,
                    "description": TEST_CONN_DESCRIPTION,
                    "team_name": None,
                },
                {"update_mask": ["login", "port"]},
            ),
            (
                {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "host": "test_host_patch"},
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": None,
                    "host": "test_host_patch",
                    "login": TEST_CONN_LOGIN,
                    "port": TEST_CONN_PORT,
                    "schema": None,
                    "password": None,
                    "description": TEST_CONN_DESCRIPTION,
                    "team_name": None,
                },
                {"update_mask": ["host"]},
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "host": "test_host_patch",
                    "port": 80,
                },
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": None,
                    "host": "test_host_patch",
                    "login": TEST_CONN_LOGIN,
                    "port": 80,
                    "schema": None,
                    "password": None,
                    "description": TEST_CONN_DESCRIPTION,
                    "team_name": None,
                },
                {"update_mask": ["host", "port"]},
            ),
            (
                {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "login": "test_login_patch"},
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": "test_login_patch",
                    "port": TEST_CONN_PORT,
                    "schema": None,
                    "password": None,
                    "description": TEST_CONN_DESCRIPTION,
                    "team_name": None,
                },
                {"update_mask": ["login"]},
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "host": TEST_CONN_HOST,
                    "port": 80,
                },
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": None,
                    "host": TEST_CONN_HOST,
                    "login": TEST_CONN_LOGIN,
                    "port": TEST_CONN_PORT,
                    "password": None,
                    "schema": None,
                    "description": TEST_CONN_DESCRIPTION,
                    "team_name": None,
                },
                {"update_mask": ["host"]},
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": '{"new_extra_key": "new_extra_value"}',
                    "host": TEST_CONN_HOST,
                    "schema": "new_schema",
                    "port": 80,
                },
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "extra": '{"new_extra_key": "new_extra_value"}',
                    "host": TEST_CONN_HOST,
                    "login": TEST_CONN_LOGIN,
                    "port": TEST_CONN_PORT,
                    "password": None,
                    "schema": "new_schema",
                    "description": TEST_CONN_DESCRIPTION,
                    "team_name": None,
                },
                {"update_mask": ["schema", "extra"]},
            ),
        ],
    )
    def test_patch_should_respond_200_with_update_mask(
        self, test_client, session, body, updated_connection, update_mask
    ):
        self.create_connection()
        response = test_client.patch(f"/connections/{TEST_CONN_ID}", json=body, params=update_mask)
        assert response.status_code == 200
        connection = session.scalars(select(Connection).where(Connection.conn_id == TEST_CONN_ID)).first()
        assert connection.password is None
        assert response.json() == {**updated_connection, "updated_at": mock.ANY, "used_at": None}

    @pytest.mark.parametrize(
        "body",
        [
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "extra": '{"key": "var"}',
            },
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "host": "test_host_patch",
            },
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "host": "test_host_patch",
                "port": 80,
            },
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "login": "test_login_patch",
            },
            {"connection_id": "i_am_not_a_connection", "conn_type": TEST_CONN_TYPE, "port": 80},
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "port": 80,
                "login": "test_login_patch",
            },
        ],
    )
    def test_patch_should_respond_400(self, test_client, body):
        self.create_connection()
        response = test_client.patch(f"/connections/{TEST_CONN_ID}", json=body)
        assert response.status_code == 400
        assert response.json() == {
            "detail": "The connection_id in the request body does not match the URL parameter",
        }

    @pytest.mark.parametrize(
        "body",
        [
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "extra": '{"key": "var"}',
            },
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "host": "test_host_patch",
            },
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "host": "test_host_patch",
                "port": 80,
            },
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "login": "test_login_patch",
            },
            {"connection_id": "i_am_not_a_connection", "conn_type": TEST_CONN_TYPE, "port": 80},
            {
                "connection_id": "i_am_not_a_connection",
                "conn_type": TEST_CONN_TYPE,
                "port": 80,
                "login": "test_login_patch",
            },
        ],
    )
    def test_patch_should_respond_404(self, test_client, body):
        response = test_client.patch(f"/connections/{body['connection_id']}", json=body)
        assert response.status_code == 404
        assert response.json() == {
            "detail": f"The Connection with connection_id: `{body['connection_id']}` was not found",
        }

    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        ("body", "expected_response", "update_mask"),
        [
            (
                {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "password": "test-password"},
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "description": "some_description_a",
                    "extra": None,
                    "host": "some_host_a",
                    "login": "some_login",
                    "password": "***",
                    "port": 8080,
                    "schema": None,
                    "team_name": None,
                },
                {"update_mask": ["password"]},
            ),
            (
                {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "password": "?>@#+!_%()#"},
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "description": "some_description_a",
                    "extra": None,
                    "host": "some_host_a",
                    "login": "some_login",
                    "password": "***",
                    "port": 8080,
                    "schema": None,
                    "team_name": None,
                },
                {"update_mask": ["password"]},
            ),
            (
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "password": "A!rF|0wi$aw3s0m3",
                    "extra": '{"password": "test-password"}',
                },
                {
                    "connection_id": TEST_CONN_ID,
                    "conn_type": TEST_CONN_TYPE,
                    "description": "some_description_a",
                    "extra": '{"password": "***"}',
                    "host": "some_host_a",
                    "login": "some_login",
                    "password": "***",
                    "port": 8080,
                    "schema": None,
                    "team_name": None,
                },
                {"update_mask": ["password", "extra"]},
            ),
        ],
    )
    def test_patch_should_response_200_redacted_password(
        self, test_client, session, body, expected_response, update_mask
    ):
        self.create_connections()
        response = test_client.patch(f"/connections/{TEST_CONN_ID}", json=body, params=update_mask)
        assert response.status_code == 200
        assert response.json() == {**expected_response, "updated_at": mock.ANY, "used_at": None}
        _check_last_log(session, dag_id=None, event="patch_connection", logical_date=None, check_masked=True)

    @mock.patch(
        "airflow.api_fastapi.core_api.datamodels.connections._sensitive_extra_keys",
        autospec=True,
        return_value=frozenset({"config", "extra__apprise__config"}),
    )
    @pytest.mark.parametrize("key", ["config", "extra__apprise__config"])
    def test_patch_keeps_masked_provider_sensitive_extra(self, _, test_client, session, key):
        session.add(
            Connection(
                conn_id=TEST_CONN_ID,
                conn_type="apprise",
                extra=json.dumps({key: "secret-config", "tag": "alerts"}),
            )
        )
        session.commit()
        masked_extra = test_client.get(f"/connections/{TEST_CONN_ID}").json()["extra"]
        assert json.loads(masked_extra) == {key: "***", "tag": "alerts"}

        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={
                "connection_id": TEST_CONN_ID,
                "conn_type": "apprise",
                "extra": json.dumps({key: "***", "tag": "updated"}),
            },
        )

        assert response.status_code == 200
        session.expire_all()
        db_conn = session.scalar(select(Connection).filter_by(conn_id=TEST_CONN_ID))
        assert json.loads(db_conn.extra) == {key: "secret-config", "tag": "updated"}

    @mock.patch(
        "airflow.api_fastapi.core_api.datamodels.connections._sensitive_extra_keys",
        autospec=True,
        return_value=frozenset({"extra_credential", "extra__trino__extra_credential"}),
    )
    @pytest.mark.parametrize(
        "stored_value",
        [
            pytest.param([["a.username", "user"], ["a.password", "secret"]], id="list"),
            pytest.param('[["a.username", "user"], ["a.password", "secret"]]', id="json-string"),
        ],
    )
    def test_patch_keeps_masked_provider_sensitive_extra_of_any_type(
        self, _, test_client, session, stored_value
    ):
        session.add(
            Connection(
                conn_id=TEST_CONN_ID,
                conn_type="trino",
                extra=json.dumps({"extra_credential": stored_value, "catalog": "hive"}),
            )
        )
        session.commit()
        masked_extra = test_client.get(f"/connections/{TEST_CONN_ID}").json()["extra"]
        assert json.loads(masked_extra) == {"extra_credential": "***", "catalog": "hive"}

        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={"connection_id": TEST_CONN_ID, "conn_type": "trino", "extra": masked_extra},
        )

        assert response.status_code == 200
        assert json.loads(response.json()["extra"]) == {"extra_credential": "***", "catalog": "hive"}
        session.expire_all()
        db_conn = session.scalar(select(Connection).filter_by(conn_id=TEST_CONN_ID))
        assert json.loads(db_conn.extra) == {"extra_credential": stored_value, "catalog": "hive"}

    @mock.patch(
        "airflow.api_fastapi.core_api.datamodels.connections._sensitive_extra_keys",
        autospec=True,
        return_value=frozenset({"config", "extra__apprise__config"}),
    )
    def test_patch_does_not_carry_provider_sensitive_extra_to_another_type(self, _, test_client, session):
        session.add(
            Connection(conn_id=TEST_CONN_ID, conn_type="apprise", extra='{"config": "secret-config"}')
        )
        session.commit()

        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={"connection_id": TEST_CONN_ID, "conn_type": "http", "extra": '{"config": "***"}'},
        )

        assert response.status_code == 200
        session.expire_all()
        db_conn = session.scalar(select(Connection).filter_by(conn_id=TEST_CONN_ID))
        assert json.loads(db_conn.extra) == {"config": "***"}

    @mock.patch(
        "airflow.api_fastapi.core_api.datamodels.connections._sensitive_extra_keys",
        autospec=True,
        return_value=frozenset({"config", "extra__apprise__config"}),
    )
    @pytest.mark.parametrize(
        ("extra", "params"),
        [
            pytest.param({}, {}, id="extra-omitted"),
            pytest.param(
                {"extra": '{"config": "new"}'}, {"update_mask": ["conn_type"]}, id="extra-masked-out"
            ),
        ],
    )
    def test_patch_type_change_keeps_stored_provider_sensitive_extra_masked(
        self, _, test_client, session, extra, params
    ):
        session.add(
            Connection(conn_id=TEST_CONN_ID, conn_type="apprise", extra='{"config": "secret-config"}')
        )
        session.commit()

        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={"connection_id": TEST_CONN_ID, "conn_type": "http", **extra},
            params=params,
        )

        assert response.status_code == 200
        assert response.json()["conn_type"] == "http"
        assert json.loads(response.json()["extra"]) == {"config": "***"}
        get_response = test_client.get(f"/connections/{TEST_CONN_ID}")
        assert json.loads(get_response.json()["extra"]) == {"config": "***"}

    def test_patch_with_update_mask_validates_extra_as_json(self, test_client):
        """When update_mask includes 'extra', the extra field validator should still reject invalid JSON."""
        self.create_connection()
        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={
                "connection_id": TEST_CONN_ID,
                "conn_type": TEST_CONN_TYPE,
                "extra": "not valid json",
            },
            params={"update_mask": ["extra"]},
        )
        assert response.status_code == 422

    def test_patch_with_update_mask_rejects_extra_fields(self, test_client):
        """Partial model should still forbid unknown fields."""
        self.create_connection()
        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={
                "connection_id": TEST_CONN_ID,
                "conn_type": TEST_CONN_TYPE,
                "unknown_field": "value",
            },
            params={"update_mask": ["host"]},
        )
        assert response.status_code == 422

    @conf_vars({("core", "multi_team"): "False"})
    def test_patch_rejects_team_name_when_multi_team_disabled(self, test_client):
        self.create_connection()
        response = test_client.patch(
            f"/connections/{TEST_CONN_ID_2}",
            json={
                "connection_id": TEST_CONN_ID_2,
                "conn_type": "new_type",
                "team_name": "test_team",
            },
        )
        assert response.status_code == 422
        assert (
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in response.json()["detail"][0]["msg"]
        )


class TestConnection(TestConnectionEndpoint):
    def setup_method(self):
        try:
            metadata("apache-airflow-providers-sqlite")
        except PackageNotFoundError:
            pytest.skip("The SQlite distribution package is not installed.")

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    @pytest.mark.parametrize(
        ("body", "message"),
        [
            (_build_test_body(), "Connection successfully tested"),
            (_build_test_body(conn_type="fs", extra='{"path": "/"}'), "Path / is existing."),
        ],
    )
    def test_should_respond_200(self, test_client, body, message):
        response = test_client.post("/connections/test", json=body)
        assert response.status_code == 200
        assert response.json() == {
            "status": True,
            "message": message,
        }

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post("/connections/test", json=_build_test_body())
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post("/connections/test", json=_build_test_body())
        assert response.status_code == 403

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_unreadable_existing_connection_indistinguishable_from_missing(self, test_client):
        """Route-level POST authorization is not enough on its own — when the
        request references an existing connection_id, the caller must also be
        authorized to read that specific connection before it is tested.
        A caller lacking read access must
        get the same response shape as for a non-existent connection_id, so
        the route cannot be used to enumerate protected connection ids."""
        self.create_connection()

        from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager

        real_method = SimpleAuthManager.is_authorized_connection

        def gated_authz(self, *, method, details=None, user=None):
            if method == "GET":
                return False
            return real_method(self, method=method, details=details, user=user)

        with mock.patch.object(SimpleAuthManager, "is_authorized_connection", gated_authz):
            existing_response = test_client.post("/connections/test", json={"connection_id": TEST_CONN_ID})
            missing_response = test_client.post(
                "/connections/test", json={"connection_id": "this_connection_does_not_exist"}
            )

        # The unreadable existing connection is treated as if it did not exist, so
        # status + body shape must be identical — no existence oracle for protected ids.
        assert existing_response.status_code == missing_response.status_code == 404
        assert set(existing_response.json().keys()) == set(missing_response.json().keys())

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_unreadable_existing_connection_does_not_trigger_secrets_lookup(self, test_client):
        """The route must gate the secrets-backend lookup on the GET
        authorization check, not perform the lookup and then suppress the
        result. Otherwise an unauthorized caller can still force
        ``Connection.get_connection_from_secrets`` to query every configured
        secrets backend for arbitrary connection ids — leaking timing /
        existence signals, generating access-log entries in audited
        backends, and imposing backend load."""
        self.create_connection()

        from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager

        real_method = SimpleAuthManager.is_authorized_connection

        def gated_authz(self, *, method, details=None, user=None):
            if method == "GET":
                return False
            return real_method(self, method=method, details=details, user=user)

        with (
            mock.patch.object(SimpleAuthManager, "is_authorized_connection", gated_authz),
            mock.patch.object(
                Connection,
                "get_connection_from_secrets",
                wraps=Connection.get_connection_from_secrets,
            ) as spy_secrets,
        ):
            response = test_client.post("/connections/test", json={"connection_id": TEST_CONN_ID})

        assert response.status_code == 404
        spy_secrets.assert_not_called()

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    @conf_vars({("core", "multi_team"): "true"})
    def test_existing_connection_lookup_preserves_team_scope(self, test_client, testing_team, session):
        """The secrets-backend lookup must propagate the authorized
        ``team_name`` to ``Connection.get_connection_from_secrets``.
        Otherwise the call falls back to global / wrong-team paths in
        team-aware backends (Vault, Akeyless, …) and can return a
        cross-scope secret with the same ``conn_id`` — exactly what the
        team-scoped authorization check above is supposed to prevent."""
        self.create_connection(team_name=testing_team.name)
        session.commit()

        with mock.patch.object(
            Connection,
            "get_connection_from_secrets",
            wraps=Connection.get_connection_from_secrets,
        ) as spy_secrets:
            response = test_client.post(
                "/connections/test",
                json={"connection_id": TEST_CONN_ID},
            )

        assert response.status_code == 200
        spy_secrets.assert_called_once_with(TEST_CONN_ID, team_name=testing_team.name)

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    @conf_vars({("core", "multi_team"): "true"})
    def test_secrets_only_team_connection_uses_body_team_scope(self, test_client, testing_team):
        """A connection kept only in a team-aware secrets backend has no metadata DB row to
        give its team, so the stored connection is authorized and looked up in the body's team."""
        with (
            mock.patch.object(
                Connection,
                "get_connection_from_secrets",
                autospec=True,
                return_value=Connection(conn_id=TEST_CONN_ID, conn_type="sqlite"),
            ) as mock_secrets,
            mock.patch.object(Connection, "test_connection", autospec=True, return_value=(True, "mocked")),
        ):
            response = test_client.post(
                "/connections/test",
                json={"connection_id": TEST_CONN_ID, "team_name": testing_team.name},
            )

        assert response.status_code == 200
        mock_secrets.assert_called_once_with(TEST_CONN_ID, team_name=testing_team.name)

    @skip_if_force_lowest_dependencies_marker
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    @pytest.mark.parametrize(
        "body",
        [
            _build_test_body(),
            _build_test_body(conn_type="ftp"),
        ],
    )
    def test_connection_env_is_cleaned_after_run(self, test_client, body):
        test_client.post("/connections/test", json=body)
        assert not any([key.startswith(CONN_ENV_PREFIX) for key in os.environ.keys()])

    @pytest.mark.parametrize(
        "body",
        [
            _build_test_body(),
            _build_test_body(conn_type="ftp"),
        ],
    )
    def test_should_respond_403_by_default(self, test_client, body):
        response = test_client.post("/connections/test", json=body)
        assert response.status_code == 403
        assert response.json() == {
            "detail": "Testing connections is disabled in Airflow configuration. "
            "Contact your deployment admin to enable it."
        }

    @staticmethod
    def _add_stored_connection(session):
        session.add(
            Connection(
                conn_id=TEST_CONN_ID,
                conn_type="fs",
                host="stored_host",
                port=1234,
                login="stored_login",
                password="existing_password",
                extra=json.dumps({"api_key": "existing_key", "path": "/secret"}),
            )
        )
        session.commit()

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_should_test_the_stored_connection_when_only_its_id_is_sent(self, test_client, session):
        self._add_stored_connection(session)

        with mock.patch.object(Connection, "test_connection", autospec=True) as mock_test:
            mock_test.return_value = (True, "mocked")
            response = test_client.post("/connections/test", json={"connection_id": TEST_CONN_ID})

        assert response.status_code == 200
        tested_connection = mock_test.call_args.args[0]
        assert tested_connection.host == "stored_host"
        assert tested_connection.password == "existing_password"
        assert tested_connection.extra_dejson == {"api_key": "existing_key", "path": "/secret"}

        session.expire_all()
        db_conn = session.scalar(select(Connection).filter_by(conn_id=TEST_CONN_ID))
        assert db_conn.password == "existing_password"

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_should_test_exactly_the_complete_connection_sent(self, test_client, session):
        self._add_stored_connection(session)
        body = _build_test_body(
            conn_type="fs",
            host="other_host",
            login="other_login",
            password="supplied_password",
            extra=json.dumps({"path": "/supplied"}),
        )

        with mock.patch.object(Connection, "test_connection", autospec=True) as mock_test:
            mock_test.return_value = (True, "mocked")
            response = test_client.post("/connections/test", json=body)

        assert response.status_code == 200
        tested_connection = mock_test.call_args.args[0]
        assert tested_connection.host == "other_host"
        assert tested_connection.port is None
        assert tested_connection.login == "other_login"
        assert tested_connection.password == "supplied_password"
        assert tested_connection.extra_dejson == {"path": "/supplied"}

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    @pytest.mark.parametrize(
        "body",
        [
            pytest.param({"connection_id": TEST_CONN_ID, "conn_type": "fs"}, id="conn-type-only"),
            pytest.param({"connection_id": TEST_CONN_ID, "host": "other_host"}, id="host-only"),
            pytest.param(
                {"connection_id": TEST_CONN_ID, "conn_type": "http", "schema": "http://other_host:8080/path"},
                id="schema-only",
            ),
            pytest.param(
                {k: v for k, v in _build_test_body(conn_type="fs").items() if k != "password"},
                id="password-left-out",
            ),
            pytest.param(_build_test_body(conn_type=None), id="null-conn-type"),
            pytest.param(_build_test_body(conn_type="fs", password="***"), id="masked-password"),
            pytest.param(
                _build_test_body(conn_type="fs", password="pw", extra=json.dumps({"api_key": "***"})),
                id="masked-extra",
            ),
            pytest.param(
                _build_test_body(conn_type="fs", password="pw", extra=json.dumps({"auth": {"token": "***"}})),
                id="masked-nested-extra",
            ),
            pytest.param(
                _build_test_body(conn_type="fs", password="Bearer ***"), id="partly-masked-password"
            ),
            pytest.param(
                _build_test_body(conn_type="fs", password="pw", extra=json.dumps({"headers": "Bearer ***"})),
                id="partly-masked-extra",
            ),
        ],
    )
    def test_should_reject_a_partial_or_masked_connection(self, test_client, session, body):
        self._add_stored_connection(session)

        with mock.patch.object(Connection, "test_connection", autospec=True) as mock_test:
            response = test_client.post("/connections/test", json=body)

        assert response.status_code == 422
        mock_test.assert_not_called()

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_should_test_new_connection_without_existing(self, test_client):
        response = test_client.post(
            "/connections/test", json=_build_test_body(connection_id="non_existent_conn")
        )
        assert response.status_code == 200
        assert response.json()["status"] is True


class TestAsyncConnectionTest(TestConnectionEndpoint):
    """Tests for the async connection test endpoints (POST + GET polling)."""

    TEST_REQUEST_BODY = {
        "connection_id": TEST_CONN_ID,
        "conn_type": TEST_CONN_TYPE,
        "host": TEST_CONN_HOST,
    }

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_should_respond_202(self, test_client, session):
        """POST /connections/enqueue-test returns 202 + token."""
        response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert response.status_code == 202
        body = response.json()
        assert "token" in body
        assert body["connection_id"] == TEST_CONN_ID
        assert body["state"] == "pending"
        assert len(body["token"]) > 0

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert response.status_code == 403

    def test_should_respond_403_by_default(self, test_client):
        """Connection testing is disabled by default."""
        response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert response.status_code == 403

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_creates_connection_test_request_row(self, test_client, session):
        """POST creates a ConnectionTestRequest row in PENDING state with connection fields."""
        response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert response.status_code == 202
        token = response.json()["token"]

        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=token))
        assert ct is not None
        assert ct.connection_id == TEST_CONN_ID
        assert ct.conn_type == TEST_CONN_TYPE
        assert ct.host == TEST_CONN_HOST
        assert ct.state == "pending"

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_passes_queue_parameter(self, test_client, session):
        """POST /connections/enqueue-test passes the queue parameter."""
        body = {**self.TEST_REQUEST_BODY, "queue": "gpu_workers"}
        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 202
        token = response.json()["token"]

        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=token))
        assert ct is not None
        assert ct.queue == "gpu_workers"

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_stores_commit_on_success(self, test_client, session):
        """POST /connections/enqueue-test stores the commit_on_success flag."""
        body = {**self.TEST_REQUEST_BODY, "commit_on_success": True}
        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 202
        token = response.json()["token"]

        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=token))
        assert ct is not None
        assert ct.commit_on_success is True

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_commit_on_success_new_connection_is_create_only(self, test_client, session):
        """A commit_on_success test for a connection that does not exist yet may only create it."""
        body = {**self.TEST_REQUEST_BODY, "commit_on_success": True}
        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 202

        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=response.json()["token"]))
        assert ct.commit_allows_update is False

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_commit_on_success_existing_connection_allows_update(self, test_client, session):
        """A commit_on_success test for an existing connection, authorized for edit, may update it."""
        self.create_connection()
        body = {**self.TEST_REQUEST_BODY, "commit_on_success": True}
        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 202

        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=response.json()["token"]))
        assert ct.commit_allows_update is True

    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_records_existing_connection_team_for_update(self, test_client, session, testing_team):
        self.create_connection(team_name=testing_team.name)
        body = {**self.TEST_REQUEST_BODY, "commit_on_success": True}

        response = test_client.post("/connections/enqueue-test", json=body)

        assert response.status_code == 202
        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=response.json()["token"]))
        assert ct.commit_allows_update is True
        assert ct.team_name == testing_team.name

    @mock.patch("airflow.api_fastapi.core_api.routes.public.connections.get_auth_manager", autospec=True)
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_commit_on_success_existing_connection_requires_edit_permission(
        self, mock_get_auth_manager, test_client, session
    ):
        """POST /connections/enqueue-test requires edit permission when it can update a connection."""
        self.create_connection()
        mock_auth_manager = mock.create_autospec(BaseAuthManager, instance=True)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.is_authorized_connection.side_effect = lambda *, method, details, user: (
            method == "POST"
        )
        body = {**self.TEST_REQUEST_BODY, "commit_on_success": True}

        response = test_client.post("/connections/enqueue-test", json=body)

        assert response.status_code == 403
        mock_auth_manager.is_authorized_connection.assert_called_once()
        assert mock_auth_manager.is_authorized_connection.call_args.kwargs["method"] == "PUT"
        assert session.scalar(select(ConnectionTestRequest)) is None

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_returns_409_for_duplicate_active_test(self, test_client, session):
        """POST returns 409 when there's already an active test for the same connection_id."""
        response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert response.status_code == 202

        response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert response.status_code == 409
        assert "active connection test already exists" in response.json()["detail"].lower()

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_rejects_unknown_executor_with_422(self, test_client, session):
        """POST returns 422 when the requested executor is not configured."""
        body = {**self.TEST_REQUEST_BODY, "executor": "no_such_executor"}
        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 422
        assert "no_such_executor" in response.text

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_accepts_configured_executor(self, test_client, session):
        """POST accepts an executor name that matches a configured executor."""
        configured = ExecutorLoader.get_executor_names(validate_teams=False)
        executor_name = configured[0].alias or configured[0].module_path
        body = {**self.TEST_REQUEST_BODY, "executor": executor_name}
        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 202

    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_rejects_team_name_mismatch_with_existing_connection(
        self, test_client, session, testing_team
    ):
        """A test claiming a different team than the connection's owner is rejected (no cross-team write)."""
        self.create_connection(team_name=testing_team.name)
        body = {**self.TEST_REQUEST_BODY, "team_name": "some_other_team", "commit_on_success": True}

        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 403
        assert "does not match the team" in response.json()["detail"]
        assert session.scalar(select(ConnectionTestRequest)) is None

    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_accepts_matching_team_for_existing_connection(self, test_client, session, testing_team):
        """A test for an existing connection is authorized against that connection's team."""
        self.create_connection(team_name=testing_team.name)
        body = {**self.TEST_REQUEST_BODY, "team_name": testing_team.name}

        response = test_client.post("/connections/enqueue-test", json=body)
        assert response.status_code == 202

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_tests_the_stored_connection_when_only_its_id_is_sent(self, test_client, session):
        stored = {
            "conn_type": "postgres",
            "host": TEST_CONN_HOST,
            "login": TEST_CONN_LOGIN,
            "password": "stored-password",
            "schema": TEST_CONN_SCHEMA,
            "port": TEST_CONN_PORT,
            "extra": '{"api_key": "stored-key"}',
        }
        session.add(Connection(conn_id=TEST_CONN_ID, **stored))
        session.commit()

        response = test_client.post(
            "/connections/enqueue-test", json={"connection_id": TEST_CONN_ID, "queue": "gpu_workers"}
        )

        assert response.status_code == 202
        assert response.json().keys() == {"token", "connection_id", "state"}
        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=response.json()["token"]))
        assert {name: getattr(ct, name) for name in stored} == stored
        assert ct.queue == "gpu_workers"
        assert ct.commit_on_success is False

    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    @pytest.mark.parametrize("send_team", [True, False])
    def test_post_tests_the_stored_connection_of_a_team(self, test_client, session, testing_team, send_team):
        self.create_connection(team_name=testing_team.name)
        body = {"connection_id": TEST_CONN_ID, **({"team_name": testing_team.name} if send_team else {})}

        response = test_client.post("/connections/enqueue-test", json=body)

        assert response.status_code == 202
        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=response.json()["token"]))
        assert ct.host == TEST_CONN_HOST
        assert ct.team_name == testing_team.name

    @mock.patch("airflow.api_fastapi.core_api.routes.public.connections.get_auth_manager", autospec=True)
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_unreadable_stored_connection_is_indistinguishable_from_missing(
        self, mock_get_auth_manager, test_client, session
    ):
        mock_auth_manager = mock.create_autospec(BaseAuthManager, instance=True)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.is_authorized_connection.side_effect = lambda *, method, details, user: (
            method == "POST"
        )

        missing_response = test_client.post("/connections/enqueue-test", json={"connection_id": TEST_CONN_ID})
        self.create_connection()
        unreadable_response = test_client.post(
            "/connections/enqueue-test", json={"connection_id": TEST_CONN_ID}
        )

        assert missing_response.status_code == unreadable_response.status_code == 404
        assert missing_response.json() == unreadable_response.json()
        assert session.scalar(select(ConnectionTestRequest)) is None

    @mock.patch("airflow.api_fastapi.core_api.routes.public.connections.get_auth_manager", autospec=True)
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_reading_a_stored_connection_does_not_allow_testing_it(
        self, mock_get_auth_manager, test_client, session
    ):
        self.create_connection()
        mock_auth_manager = mock.create_autospec(BaseAuthManager, instance=True)
        mock_get_auth_manager.return_value = mock_auth_manager
        mock_auth_manager.is_authorized_connection.side_effect = lambda *, method, details, user: (
            method == "GET"
        )

        response = test_client.post("/connections/enqueue-test", json={"connection_id": TEST_CONN_ID})

        assert response.status_code == 403
        assert session.scalar(select(ConnectionTestRequest)) is None

    @pytest.mark.parametrize(
        ("body", "message"),
        [
            pytest.param({"commit_on_success": True}, "`commit_on_success` needs", id="commit-stored"),
            pytest.param({"host": TEST_CONN_HOST}, "`conn_type` is required", id="no-conn-type"),
            pytest.param({"conn_type": None}, "`conn_type` is required", id="null-conn-type"),
            pytest.param({"conn_type": "fs", "password": "***"}, "masked values", id="masked-password"),
            pytest.param(
                {"conn_type": "fs", "extra": json.dumps({"auth": {"token": "Bearer ***"}})},
                "masked values",
                id="masked-extra",
            ),
            pytest.param(
                {"conn_type": "fs", "password": "***", "commit_on_success": True},
                "masked values",
                id="masked-password-commit",
            ),
        ],
    )
    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_post_rejects_an_incomplete_or_masked_connection(self, test_client, session, body, message):
        self.create_connection()

        response = test_client.post("/connections/enqueue-test", json={"connection_id": TEST_CONN_ID, **body})

        assert response.status_code == 422
        assert message in response.text
        assert session.scalar(select(ConnectionTestRequest)) is None

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_get_status_returns_pending(self, test_client, session):
        """GET /connections/enqueue-test/{token} returns current status."""
        post_response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        token = post_response.json()["token"]

        response = test_client.get(
            "/connections/enqueue-test", headers={"Airflow-Connection-Test-Token": token}
        )
        assert response.status_code == 200
        body = response.json()
        assert body["token"] == token
        assert body["connection_id"] == TEST_CONN_ID
        assert body["state"] == "pending"
        assert body["result_message"] is None
        assert "created_at" in body
        assert "reverted" not in body

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_get_status_returns_completed_result(self, test_client, session):
        """GET returns result after the worker has updated the test."""
        post_response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        token = post_response.json()["token"]

        ct = session.scalar(select(ConnectionTestRequest).filter_by(token=token))
        ct.state = ConnectionTestState.SUCCESS
        ct.result_message = "Connection successfully tested"
        session.commit()

        response = test_client.get(
            "/connections/enqueue-test", headers={"Airflow-Connection-Test-Token": token}
        )
        assert response.status_code == 200
        body = response.json()
        assert body["state"] == "success"
        assert body["result_message"] == "Connection successfully tested"

    def test_get_status_returns_404_for_invalid_token(self, test_client):
        """GET with an unknown token returns 404."""
        response = test_client.get(
            "/connections/enqueue-test", headers={"Airflow-Connection-Test-Token": "nonexistent-token"}
        )
        assert response.status_code == 404

    def test_get_status_requires_token_header(self, test_client):
        """GET without the token header is rejected (422), so the token is never in the URL."""
        response = test_client.get("/connections/enqueue-test")
        assert response.status_code == 422

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_get_status_unauthorized_user_does_not_leak_row(self, test_client, unauthorized_headers, session):
        """A user without rights on the conn_id never sees the row payload via GET-by-token."""
        post_response = test_client.post("/connections/enqueue-test", json=self.TEST_REQUEST_BODY)
        assert post_response.status_code == 202
        token = post_response.json()["token"]

        response = test_client.get(
            "/connections/enqueue-test",
            headers={**unauthorized_headers, "Airflow-Connection-Test-Token": token},
        )
        assert response.status_code in (401, 403, 404)
        body = (
            response.json() if response.headers.get("content-type", "").startswith("application/json") else {}
        )
        assert "result_message" not in body
        assert "connection_id" not in body


class TestEditDeleteWithActiveAsyncTest(TestConnectionEndpoint):
    """PATCH/DELETE on a connection are not blocked by an in-flight async test."""

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_patch_succeeds_with_active_test(self, test_client, session):
        self.create_connection()
        test_client.post(
            "/connections/enqueue-test",
            json={
                "connection_id": TEST_CONN_ID,
                "conn_type": TEST_CONN_TYPE,
                "host": TEST_CONN_HOST,
            },
        )

        response = test_client.patch(
            f"/connections/{TEST_CONN_ID}",
            json={
                "connection_id": TEST_CONN_ID,
                "conn_type": TEST_CONN_TYPE,
                "host": "updated-host.example.com",
            },
        )
        assert response.status_code == 200

    @mock.patch.dict(os.environ, {"AIRFLOW__CORE__TEST_CONNECTION": "Enabled"})
    def test_delete_succeeds_with_active_test(self, test_client, session):
        self.create_connection()
        test_client.post(
            "/connections/enqueue-test",
            json={
                "connection_id": TEST_CONN_ID,
                "conn_type": TEST_CONN_TYPE,
                "host": TEST_CONN_HOST,
            },
        )

        response = test_client.delete(f"/connections/{TEST_CONN_ID}")
        assert response.status_code == 204


class TestCreateDefaultConnections(TestConnectionEndpoint):
    def test_should_respond_204(self, test_client, session):
        response = test_client.post("/connections/defaults")
        assert response.status_code == 204
        assert response.content == b""
        _check_last_log(session, dag_id=None, event="create_default_connections", logical_date=None)

    @conf_vars({("core", "multi_team"): "True"})
    def test_should_respond_204_in_multi_team_mode(self, test_client, session):
        """The route declares no body model, so the team-scoping dependency's read is the only
        parse of the body: a correct bodyless request must not be rejected as unparsable."""
        response = test_client.post("/connections/defaults")
        assert response.status_code == 204
        assert response.content == b""

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post("/connections/defaults")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post("/connections/defaults")
        assert response.status_code == 403

    @mock.patch("airflow.api_fastapi.core_api.routes.public.connections.db_create_default_connections")
    def test_should_call_db_create_default_connections(self, mock_db_create_default_connections, test_client):
        response = test_client.post("/connections/defaults")
        assert response.status_code == 204
        mock_db_create_default_connections.assert_called_once()


class TestBulkConnections(TestConnectionEndpoint):
    @pytest.mark.parametrize(
        ("actions", "expected_results"),
        [
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "connection_id": "NOT_EXISTING_CONN_ID",
                                    "conn_type": "NOT_EXISTING_CONN_TYPE",
                                }
                            ],
                            "action_on_existence": "skip",
                        }
                    ]
                },
                {
                    "create": {
                        "success": ["NOT_EXISTING_CONN_ID"],
                        "errors": [],
                    }
                },
                id="test_successful_create",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "connection_id": TEST_CONN_ID,
                                    "conn_type": TEST_CONN_TYPE,
                                },
                                {
                                    "connection_id": "NOT_EXISTING_CONN_ID",
                                    "conn_type": "NOT_EXISTING_CONN_TYPE",
                                },
                            ],
                            "action_on_existence": "skip",
                        }
                    ]
                },
                {
                    "create": {
                        "success": ["NOT_EXISTING_CONN_ID"],
                        "errors": [],
                    }
                },
                id="test_successful_create_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "connection_id": TEST_CONN_ID,
                                    "conn_type": TEST_CONN_TYPE,
                                    "description": "new_description",
                                }
                            ],
                            "action_on_existence": "overwrite",
                        }
                    ]
                },
                {
                    "create": {
                        "success": [TEST_CONN_ID],
                        "errors": [],
                    }
                },
                id="test_create_with_overwrite",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "connection_id": TEST_CONN_ID,
                                    "conn_type": TEST_CONN_TYPE,
                                    "description": TEST_CONN_DESCRIPTION,
                                    "host": TEST_CONN_HOST,
                                    "port": TEST_CONN_PORT,
                                    "login": TEST_CONN_LOGIN,
                                },
                            ],
                            "action_on_existence": "fail",
                        }
                    ]
                },
                {
                    "create": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The connections with these connection_ids: {'test_connection_id'} already exist.",
                                "status_code": 409,
                            },
                        ],
                    }
                },
                id="test_create_conflict",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "connection_id": TEST_CONN_ID,
                                    "conn_type": TEST_CONN_TYPE,
                                    "description": "new_description",
                                }
                            ],
                            "action_on_non_existence": "skip",
                        }
                    ]
                },
                {
                    "update": {
                        "success": [TEST_CONN_ID],
                        "errors": [],
                    }
                },
                id="test_successful_update",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "connection_id": "NOT_EXISTING_CONN_ID",
                                    "conn_type": "NOT_EXISTING_CONN_TYPE",
                                }
                            ],
                            "action_on_non_existence": "skip",
                        }
                    ]
                },
                {
                    "update": {
                        "success": [],
                        "errors": [],
                    }
                },
                id="test_update_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "connection_id": "NOT_EXISTING_CONN_ID",
                                    "conn_type": "NOT_EXISTING_CONN_TYPE",
                                }
                            ],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "update": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The connections with these connection_ids: {'NOT_EXISTING_CONN_ID'} were not found.",
                                "status_code": 404,
                            }
                        ],
                    }
                },
                id="test_update_with_fail",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "connection_id": TEST_CONN_ID,
                                    "conn_type": TEST_CONN_TYPE,
                                    "description": "updated_description",
                                }
                            ],
                            "update_mask": ["description"],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {"update": {"success": [TEST_CONN_ID], "errors": []}},
                id="test_connection_update_with_valid_update_mask",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "delete",
                            "entities": [TEST_CONN_ID],
                        }
                    ]
                },
                {
                    "delete": {
                        "success": [TEST_CONN_ID],
                        "errors": [],
                    }
                },
                id="test_successful_delete",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "delete",
                            "entities": ["NOT_EXISTING_CONN_ID"],
                            "action_on_non_existence": "skip",
                        }
                    ]
                },
                {
                    "delete": {
                        "success": [],
                        "errors": [],
                    }
                },
                id="test_delete_with_skip",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "delete",
                            "entities": ["NOT_EXISTING_CONN_ID"],
                            "action_on_non_existence": "fail",
                        }
                    ]
                },
                {
                    "delete": {
                        "success": [],
                        "errors": [
                            {
                                "error": "The connections with these connection_ids: {'NOT_EXISTING_CONN_ID'} were not found.",
                                "status_code": 404,
                            }
                        ],
                    }
                },
                id="test_delete_not_found",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "create",
                            "entities": [
                                {
                                    "connection_id": "NOT_EXISTING_CONN_ID",
                                    "conn_type": "NOT_EXISTING_CONN_TYPE",
                                }
                            ],
                            "action_on_existence": "skip",
                        },
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "connection_id": TEST_CONN_ID,
                                    "conn_type": TEST_CONN_TYPE,
                                    "description": "new_description",
                                }
                            ],
                            "action_on_non_existence": "skip",
                        },
                        {
                            "action": "delete",
                            "entities": [TEST_CONN_ID],
                            "action_on_non_existence": "skip",
                        },
                    ]
                },
                {
                    "create": {
                        "success": ["NOT_EXISTING_CONN_ID"],
                        "errors": [],
                    },
                    "update": {
                        "success": [TEST_CONN_ID],
                        "errors": [],
                    },
                    "delete": {
                        "success": [TEST_CONN_ID],
                        "errors": [],
                    },
                },
                id="test_create_update_delete",
            ),
            pytest.param(
                {
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {
                                    "connection_id": TEST_CONN_ID,
                                    "conn_type": TEST_CONN_TYPE,
                                    "description": "updated_description",
                                }
                            ],
                            "update_mask": ["description"],
                            "action_on_non_existence": "fail",
                        },
                        {
                            "action": "delete",
                            "entities": [TEST_CONN_ID],
                            "action_on_non_existence": "fail",
                        },
                    ]
                },
                {
                    "update": {"success": [TEST_CONN_ID], "errors": []},
                    "delete": {"success": [TEST_CONN_ID], "errors": []},
                },
                id="test_connection_create_update_delete_with_update_mask",
            ),
        ],
    )
    def test_bulk_connections(self, test_client, actions, expected_results, session):
        self.create_connections()
        response = test_client.patch("/connections", json=actions)
        response_data = response.json()
        for connection_id, value in expected_results.items():
            assert response_data[connection_id] == value
        _check_last_log(session, dag_id=None, event="bulk_connections", logical_date=None)

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch("/connections", json={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(
            "/connections",
            json={
                "actions": [
                    {
                        "action": "create",
                        "entities": [
                            {"connection_id": "test1", "conn_type": "test1"},
                        ],
                    },
                ]
            },
        )
        assert response.status_code == 403

    def test_bulk_update_only_changes_fields_in_update_mask(self, test_client, session):
        self.create_connection()
        connection = session.scalar(select(Connection).where(Connection.conn_id == TEST_CONN_ID))
        connection.password = "stored_password"
        connection.extra = TEST_CONN_EXTRA
        session.commit()

        response = test_client.patch(
            "/connections",
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {
                                "connection_id": TEST_CONN_ID,
                                "conn_type": "new_type",
                                "description": "updated",
                                "host": "new_host",
                                "password": "new_password",
                                "extra": '{"new_key": "new_value"}',
                            }
                        ],
                        "update_mask": ["description"],
                    }
                ]
            },
        )

        assert response.status_code == 200
        assert response.json()["update"] == {"success": [TEST_CONN_ID], "errors": []}
        session.expire_all()
        connection = session.scalar(select(Connection).where(Connection.conn_id == TEST_CONN_ID))
        assert connection.description == "updated"
        assert connection.conn_type == TEST_CONN_TYPE
        assert connection.host == TEST_CONN_HOST
        assert connection.password == "stored_password"
        assert connection.extra == TEST_CONN_EXTRA

    @pytest.mark.parametrize(
        ("masked_fields", "expected_description"),
        [
            pytest.param({"description": "updated"}, "updated", id="some-masked-fields"),
            pytest.param({}, TEST_CONN_DESCRIPTION_2, id="no-masked-fields"),
        ],
    )
    def test_bulk_update_mask_keeps_fields_omitted_by_one_entity(
        self, test_client, session, masked_fields, expected_description
    ):
        self.create_connections()
        for connection in session.scalars(select(Connection)):
            connection.extra = TEST_CONN_EXTRA
        session.commit()

        response = test_client.patch(
            "/connections",
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "extra": None},
                            {
                                "connection_id": TEST_CONN_ID_2,
                                "conn_type": TEST_CONN_TYPE_2,
                                "host": "new_host",
                                **masked_fields,
                            },
                        ],
                        "update_mask": ["description", "extra"],
                    }
                ]
            },
        )

        assert response.status_code == 200
        assert response.json()["update"] == {"success": [TEST_CONN_ID, TEST_CONN_ID_2], "errors": []}
        session.expire_all()
        connections = {connection.conn_id: connection for connection in session.scalars(select(Connection))}
        assert connections[TEST_CONN_ID].extra is None
        assert connections[TEST_CONN_ID].description == TEST_CONN_DESCRIPTION
        assert connections[TEST_CONN_ID_2].extra == TEST_CONN_EXTRA
        assert connections[TEST_CONN_ID_2].description == expected_description
        assert connections[TEST_CONN_ID_2].host == TEST_CONN_HOST_2

    def test_bulk_update_avoids_n_plus_one_queries(self, session):
        self.create_connections()
        session.expire_all()

        request = BulkBody[ConnectionBody].model_validate(
            {
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {
                                "connection_id": TEST_CONN_ID,
                                "conn_type": TEST_CONN_TYPE,
                                "description": "updated_description",
                            },
                            {
                                "connection_id": TEST_CONN_ID_2,
                                "conn_type": TEST_CONN_TYPE_2,
                                "description": "updated_description_2",
                            },
                        ],
                        "update_mask": ["description"],
                        "action_on_non_existence": "fail",
                    }
                ]
            }
        )
        service = BulkConnectionService(session=session, request=request)
        results = BulkActionResponse()

        with assert_queries_count(1, session=session):
            service.handle_bulk_update(request.actions[0], results)

        assert sorted(results.success) == [TEST_CONN_ID, TEST_CONN_ID_2]

    def test_bulk_delete_avoids_n_plus_one_queries(self, session):
        self.create_connections()
        session.expire_all()

        request = BulkBody[ConnectionBody].model_validate(
            {
                "actions": [
                    {
                        "action": "delete",
                        "entities": [TEST_CONN_ID, TEST_CONN_ID_2],
                        "action_on_non_existence": "fail",
                    }
                ]
            }
        )
        service = BulkConnectionService(session=session, request=request)
        results = BulkActionResponse()

        with assert_queries_count(1, session=session):
            service.handle_bulk_delete(request.actions[0], results)

        assert sorted(results.success) == [TEST_CONN_ID, TEST_CONN_ID_2]

    @conf_vars({("core", "multi_team"): "False"})
    def test_bulk_rejects_team_name_when_multi_team_is_disabled(self, test_client):
        actions = {
            "actions": [
                {
                    "action": "create",
                    "entities": [
                        {
                            "connection_id": "test_conn_id_1",
                            "conn_type": TEST_CONN_TYPE,
                            "description": "description",
                        },
                        {
                            "connection_id": "test_conn_id_2",
                            "conn_type": TEST_CONN_TYPE_2,
                            "description": "description_2",
                            "team_name": "test_team",
                        },
                    ],
                },
                {
                    "action": "update",
                    "entities": [
                        {
                            "connection_id": "test_conn_id_3",
                            "conn_type": TEST_CONN_TYPE,
                            "description": "updated_description",
                            "team_name": "test_team",
                        },
                        {
                            "connection_id": "test_conn_id_4",
                            "conn_type": TEST_CONN_TYPE_2,
                            "description": "updated_description_2",
                        },
                    ],
                },
            ]
        }
        response = test_client.patch("/connections", json=actions)
        assert response.status_code == 422
        detail = response.json()["detail"]

        assert all(
            "team_name cannot be set when multi_team mode is disabled. Please contact your administrator."
            in err["msg"]
            for err in detail
        ), f"Unexpected errors in detail: {detail}"

        expected_error_conn_ids = {err["input"]["connection_id"] for err in detail}
        assert sorted(expected_error_conn_ids) == ["test_conn_id_2", "test_conn_id_3"]

    @conf_vars({("core", "multi_team"): "True"})
    def test_bulk_create_overwrite_preserves_unset_team_name(self, test_client, testing_team, session):
        """A bulk create+overwrite that omits ``team_name`` must NOT reset an existing connection's
        ``team_name`` to ``None`` (parity with the pools fix). Overwriting with only ``conn_type``
        previously clobbered every unset field via ``model_dump(by_alias=True)`` — silently nulling
        the connection's multi-team ownership. ``exclude_unset=True`` preserves omitted fields.
        """
        self.create_connection(team_name=testing_team.name)
        before = session.scalar(select(Connection).where(Connection.conn_id == TEST_CONN_ID))
        assert before.team_name == testing_team.name

        response = test_client.patch(
            "/connections",
            json={
                "actions": [
                    {
                        "action": "create",
                        "action_on_existence": "overwrite",
                        "entities": [{"connection_id": TEST_CONN_ID, "conn_type": "new_type"}],
                    }
                ]
            },
        )
        assert response.status_code == 200
        assert response.json()["create"]["success"] == [TEST_CONN_ID]

        session.expire_all()
        after = session.scalar(select(Connection).where(Connection.conn_id == TEST_CONN_ID))
        assert after.conn_type == "new_type"  # provided field is applied
        assert after.team_name == testing_team.name, (
            "bulk overwrite that omitted team_name must preserve existing ownership, "
            f"got team_name={after.team_name!r}"
        )


class TestPostConnectionExtraBackwardCompatibility(TestConnectionEndpoint):
    def test_post_should_accept_empty_string_as_extra(self, test_client, session):
        body = {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "extra": ""}

        response = test_client.post("/connections", json=body)
        assert response.status_code == 201

        connection = session.scalars(select(Connection).where(Connection.conn_id == TEST_CONN_ID)).first()
        assert connection is not None
        assert connection.extra == "{}"  # Backward compatibility: treat "" as empty JSON object

    @pytest.mark.parametrize(
        ("extra", "expected_error_message"),
        [
            ("[1,2,3]", "Expected JSON object in `extra` field, got non-dict JSON"),
            ("some_string", "Encountered non-JSON in `extra` field"),
        ],
    )
    def test_post_should_fail_with_non_json_object_as_extra(
        self, test_client, extra, expected_error_message, session
    ):
        """JSON primitives are a valid JSON and should raise 422 validation error."""
        body = {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "extra": extra}

        response = test_client.post("/connections", json=body)
        assert response.status_code == 422
        assert (
            "Value error, The `extra` field must be a valid JSON object (e.g., {'key': 'value'})"
            in response.json()["detail"][0]["msg"]
        )

        _check_last_log(
            session,
            dag_id=None,
            event="post_connection",
            logical_date=None,
            expected_extra={
                "connection_id": "test_connection_id",
                "conn_type": "test_type",
                "extra": expected_error_message,
                "method": "POST",
            },
        )


T0 = datetime.datetime(2026, 12, 1, 9, 0, tzinfo=datetime.UTC)
T1 = T0 + datetime.timedelta(hours=1)


class TestConnectionTimestamps(TestConnectionEndpoint):
    def test_post_sets_updated_at_and_leaves_used_at_empty(self, test_client):
        with time_machine.travel(T0, tick=False):
            response = test_client.post(
                "/connections", json={"connection_id": "new_conn", "conn_type": "http"}
            )

        assert response.status_code == 201
        body = response.json()
        assert datetime.datetime.fromisoformat(body["updated_at"]) == T0
        assert body["used_at"] is None

    def test_patch_bumps_updated_at_and_keeps_used_at(self, test_client, session):
        with time_machine.travel(T0, tick=False):
            self.create_connection()
        session.execute(update(Connection).where(Connection.conn_id == TEST_CONN_ID).values(used_at=T0))
        session.commit()

        with time_machine.travel(T1, tick=False):
            response = test_client.patch(
                f"/connections/{TEST_CONN_ID}",
                json={"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "description": "changed"},
            )

        body = response.json()
        assert datetime.datetime.fromisoformat(body["updated_at"]) == T1
        assert datetime.datetime.fromisoformat(body["used_at"]) == T0

    def test_bulk_update_bumps_updated_at(self, test_client, session):
        with time_machine.travel(T0, tick=False):
            self.create_connection()
        actions = {
            "actions": [
                {
                    "action": "update",
                    "entities": [
                        {"connection_id": TEST_CONN_ID, "conn_type": TEST_CONN_TYPE, "description": "changed"}
                    ],
                }
            ]
        }

        with time_machine.travel(T1, tick=False):
            assert test_client.patch("/connections", json=actions).status_code == 200

        session.expire_all()
        row = session.scalar(select(Connection).where(Connection.conn_id == TEST_CONN_ID))
        assert row.updated_at == T1

    def test_get_exposes_used_at(self, test_client, session):
        self.create_connection()
        session.execute(update(Connection).where(Connection.conn_id == TEST_CONN_ID).values(used_at=T0))
        session.commit()

        body = test_client.get(f"/connections/{TEST_CONN_ID}").json()

        assert datetime.datetime.fromisoformat(body["used_at"]) == T0

    @pytest.mark.parametrize(
        ("order_by", "expected_ids"),
        [
            ("used_at", [TEST_CONN_ID, TEST_CONN_ID_2]),
            ("-used_at", [TEST_CONN_ID_2, TEST_CONN_ID]),
            ("updated_at", [TEST_CONN_ID, TEST_CONN_ID_2]),
            ("-updated_at", [TEST_CONN_ID_2, TEST_CONN_ID]),
        ],
    )
    def test_list_sorts_by_updated_at_and_used_at(self, test_client, session, order_by, expected_ids):
        self.create_connections()
        # TEST_CONN_ID is always the older of the two, so the descending cases expect the reverse.
        for conn_id, moment in ((TEST_CONN_ID, T0), (TEST_CONN_ID_2, T1)):
            session.execute(
                update(Connection)
                .where(Connection.conn_id == conn_id)
                .values(used_at=moment, updated_at=moment)
            )
        session.commit()

        response = test_client.get("/connections", params={"order_by": order_by})

        assert response.status_code == 200
        assert [c["connection_id"] for c in response.json()["connections"]] == expected_ids
