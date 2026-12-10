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

import dataclasses

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from airflow.models.connection import Connection
from airflow.models.connection_test import (
    ConnectionTestKey,
    ConnectionTestRequest,
    ConnectionTestState,
)
from airflow.models.team import Team

from tests_common.test_utils.db import clear_db_connection_tests, clear_db_connections, clear_db_teams

pytestmark = pytest.mark.db_test


class TestConnectionTestKey:
    def test_equality_by_id(self):
        assert ConnectionTestKey(id="abc") == ConnectionTestKey(id="abc")

    def test_inequality(self):
        assert ConnectionTestKey(id="abc") != ConnectionTestKey(id="def")

    def test_hash_equal_for_equal_ids(self):
        assert hash(ConnectionTestKey(id="abc")) == hash(ConnectionTestKey(id="abc"))

    def test_usable_as_dict_key(self):
        d: dict[ConnectionTestKey, int] = {ConnectionTestKey(id="abc"): 1}
        assert d[ConnectionTestKey(id="abc")] == 1

    def test_str_returns_id(self):
        assert str(ConnectionTestKey(id="abc")) == "abc"

    def test_is_frozen(self):
        key = ConnectionTestKey(id="abc")
        with pytest.raises(dataclasses.FrozenInstanceError):
            key.id = "xyz"

    def test_not_a_str_instance(self):
        assert not isinstance(ConnectionTestKey(id="abc"), str)


class TestConnectionTestRequestModel:
    def test_token_is_generated(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        assert ct.token is not None
        assert len(ct.token) > 0

    def test_initial_state_is_pending(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        assert ct.state == ConnectionTestState.PENDING

    def test_tokens_are_unique(self):
        ct1 = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        ct2 = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        assert ct1.token != ct2.token

    def test_repr(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        r = repr(ct)
        assert "test_conn" in r
        assert "pending" in r

    def test_executor_parameter(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres", executor="my_executor")
        assert ct.executor == "my_executor"

    def test_executor_defaults_to_none(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        assert ct.executor is None

    def test_queue_parameter(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres", queue="my_queue")
        assert ct.queue == "my_queue"

    def test_queue_defaults_to_none(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        assert ct.queue is None

    def test_connection_fields_stored(self):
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
        assert ct.conn_type == "postgres"
        assert ct.host == "db.example.com"
        assert ct.login == "user"
        assert ct.password == "secret"
        assert ct.schema == "mydb"
        assert ct.port == 5432
        assert ct.extra == '{"key": "value"}'

    def test_password_is_encrypted(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres", password="secret")
        assert ct._password is not None
        assert ct._password != "secret"
        assert ct.password == "secret"

    def test_extra_is_encrypted(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres", extra='{"key": "val"}')
        assert ct._extra is not None
        assert ct._extra != '{"key": "val"}'
        assert ct.extra == '{"key": "val"}'

    def test_null_password_and_extra(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="http")
        assert ct._password is None
        assert ct._extra is None

    def test_commit_on_success_default(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres")
        assert ct.commit_on_success is False

    def test_commit_on_success_true(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres", commit_on_success=True)
        assert ct.commit_on_success is True


class TestActiveConnectionUniqueConstraint:
    """The DB rejects two simultaneously-active tests for the same connection_id."""

    def setup_method(self):
        clear_db_connection_tests()

    def teardown_method(self):
        clear_db_connection_tests()

    def test_duplicate_active_connection_id_raises_integrity_error(self, session):
        first = ConnectionTestRequest(connection_id="dupe", conn_type="postgres")
        second = ConnectionTestRequest(connection_id="dupe", conn_type="postgres")
        session.add(first)
        session.flush()
        session.add(second)
        with pytest.raises(IntegrityError):
            session.flush()
        session.rollback()

    def test_terminal_state_does_not_block_new_active_test(self, session):
        first = ConnectionTestRequest(connection_id="dupe", conn_type="postgres")
        first.state = ConnectionTestState.SUCCESS
        session.add(first)
        session.flush()

        second = ConnectionTestRequest(connection_id="dupe", conn_type="postgres")
        session.add(second)
        session.flush()


class TestToConnection:
    def test_to_connection_returns_transient_connection(self):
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
        conn = ct.to_connection()
        assert isinstance(conn, Connection)
        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "postgres"
        assert conn.host == "db.example.com"
        assert conn.login == "user"
        assert conn.password == "secret"
        assert conn.schema == "mydb"
        assert conn.port == 5432
        assert conn.extra == '{"key": "value"}'


class TestCommitToConnectionTable:
    @pytest.fixture(autouse=True)
    def setup_teardown(self):
        clear_db_connections(add_default_connections_back=False)
        clear_db_connection_tests()
        yield
        clear_db_connections(add_default_connections_back=False)
        clear_db_connection_tests()
        clear_db_teams()

    def test_creates_new_connection(self, session):
        ct = ConnectionTestRequest(
            connection_id="new_conn",
            conn_type="postgres",
            host="db.example.com",
            login="user",
            password="secret",
            schema="mydb",
            port=5432,
        )
        session.add(ct)
        session.flush()

        ct.commit_to_connection_table(session=session)
        session.flush()

        conn = session.scalar(select(Connection).filter_by(conn_id="new_conn"))
        assert conn is not None
        assert conn.conn_type == "postgres"
        assert conn.host == "db.example.com"
        assert conn.password == "secret"

    def test_creates_new_connection_preserves_team(self, session):
        """A commit_on_success test for a new connection persists it under the request's team."""
        session.add(Team(name="team_a"))
        session.flush()

        ct = ConnectionTestRequest(
            connection_id="team_conn",
            conn_type="postgres",
            host="db.example.com",
            team_name="team_a",
        )
        session.add(ct)
        session.flush()

        ct.commit_to_connection_table(session=session)
        session.flush()

        conn = session.scalar(select(Connection).filter_by(conn_id="team_conn"))
        assert conn is not None
        assert conn.team_name == "team_a"

    def test_updates_existing_connection(self, session):
        conn = Connection(conn_id="existing_conn", conn_type="http", host="old-host.example.com")
        session.add(conn)
        session.flush()

        ct = ConnectionTestRequest(
            connection_id="existing_conn",
            conn_type="postgres",
            host="new-host.example.com",
            login="new_user",
            password="new_secret",
            commit_allows_update=True,
        )
        session.add(ct)
        session.flush()

        assert ct.commit_to_connection_table(session=session) is True
        session.flush()
        session.refresh(conn)

        assert conn.conn_type == "postgres"
        assert conn.host == "new-host.example.com"
        assert conn.login == "new_user"
        assert conn.password == "new_secret"

    @pytest.mark.parametrize(
        ("queued_team", "current_team", "updated"),
        [
            ("team_a", "team_b", False),
            ("team_a", "team_a", True),
            (None, "team_b", False),
            (None, None, True),
        ],
    )
    def test_update_requires_unchanged_team(self, session, queued_team, current_team, updated):
        for name in {queued_team, current_team} - {None}:
            session.add(Team(name=name))
        session.flush()

        conn = Connection(
            conn_id="existing_conn",
            conn_type="http",
            host="original.example.com",
            port=8000,
            password="stored_secret",
            team_name=queued_team,
        )
        session.add(conn)
        session.flush()
        ct = ConnectionTestRequest(
            connection_id="existing_conn",
            conn_type="http",
            host="tested.example.com",
            port=9000,
            commit_allows_update=True,
            team_name=queued_team,
        )
        session.add(ct)
        session.flush()

        conn.team_name = current_team
        conn.host = "later.example.com"
        conn.port = 8001
        session.flush()

        assert ct.commit_to_connection_table(session=session) is updated
        session.flush()
        session.expire_all()
        stored = session.scalar(select(Connection).filter_by(conn_id="existing_conn"))
        assert stored.team_name == current_team
        assert stored.host == ("tested.example.com" if updated else "later.example.com")
        assert stored.port == (9000 if updated else 8001)
        assert stored.password == "stored_secret"

    def test_does_not_update_existing_connection_without_commit_allows_update(self, session):
        """A create-only commit leaves a connection that appeared after enqueue untouched."""
        conn = Connection(conn_id="existing_conn", conn_type="http", host="old-host.example.com")
        session.add(conn)
        session.flush()

        ct = ConnectionTestRequest(
            connection_id="existing_conn",
            conn_type="postgres",
            host="new-host.example.com",
            login="new_user",
            password="new_secret",
        )
        session.add(ct)
        session.flush()

        assert ct.commit_to_connection_table(session=session) is False
        session.flush()
        session.refresh(conn)

        assert conn.conn_type == "http"
        assert conn.host == "old-host.example.com"
        assert conn.login is None
        assert conn.password is None

    def test_commit_allows_update_defaults_to_false(self):
        ct = ConnectionTestRequest(connection_id="test_conn", conn_type="postgres", commit_on_success=True)
        assert ct.commit_allows_update is False
