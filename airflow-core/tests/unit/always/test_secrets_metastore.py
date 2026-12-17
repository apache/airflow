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

import datetime
from unittest import mock

import pytest
import time_machine
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError

from airflow import settings
from airflow.models.connection import Connection
from airflow.models.variable import Variable
from airflow.secrets.metastore import MetastoreBackend
from airflow.utils.session import create_session

from tests_common.test_utils.db import clear_db_connections, clear_db_variables

pytestmark = pytest.mark.db_test


class TestMetastoreBackendSessionSafety:
    """MetastoreBackend must not corrupt the shared scoped session.

    Regression tests for https://github.com/apache/airflow/issues/62244.
    """

    def setup_method(self) -> None:
        clear_db_connections()
        clear_db_variables()

    def teardown_method(self) -> None:
        clear_db_connections()
        clear_db_variables()

    @pytest.mark.parametrize("conn_exists", [True, False], ids=["found", "not_found"])
    def test_get_connection_preserves_pending_session_objects(self, conn_exists):
        """get_connection must not remove unrelated pending objects from session.new."""
        if conn_exists:
            with create_session() as session:
                session.add(Connection(conn_id="target_conn", conn_type="mysql"))
                session.commit()

        with create_session() as session:
            # Simulate pending work from another function sharing the session
            pending = Connection(conn_id="pending_conn", conn_type="http")
            session.add(pending)

            # Same session passed to simulate shared scoped session behavior
            backend = MetastoreBackend()
            result = backend.get_connection("target_conn", session=session)

            if conn_exists:
                assert result is not None
                assert result.conn_id == "target_conn"
            else:
                assert result is None
            # The pending object must still be in session.new — expunge(conn) should only
            # detach the queried Connection, not wipe unrelated pending objects.
            assert pending in session.new

    @pytest.mark.parametrize("var_exists", [True, False], ids=["found", "not_found"])
    def test_get_variable_preserves_pending_session_objects(self, var_exists):
        """get_variable must not remove unrelated pending objects from session.new."""
        if var_exists:
            Variable.set(key="test_key", value="test_value")

        with create_session() as session:
            # Use any ORM model as the pending object to detect session corruption
            pending = Connection(conn_id="pending_conn", conn_type="http")
            session.add(pending)

            backend = MetastoreBackend()
            result = backend.get_variable("test_key", session=session)

            if var_exists:
                assert result == "test_value"
            else:
                assert result is None
            # The pending object must still be in session.new — expunge(var_value) should only
            # detach the queried Variable, not wipe unrelated pending objects.
            assert pending in session.new

    def test_get_connection_returns_detached_object(self):
        """Returned connection must be detached so callers can use it freely."""
        from sqlalchemy import inspect as sa_inspect

        with create_session() as session:
            session.add(Connection(conn_id="test_conn", conn_type="mysql", host="localhost"))
            session.commit()

        backend = MetastoreBackend()
        conn = backend.get_connection("test_conn")

        assert conn is not None
        # Object should be detached — not tracked by any session
        assert sa_inspect(conn).detached
        # Attributes should still be accessible
        assert conn.conn_id == "test_conn"
        assert conn.host == "localhost"

    @pytest.mark.parametrize("exists", [True, False], ids=["found", "not_found"])
    @pytest.mark.parametrize("lookup", ["get_connection", "get_variable"])
    def test_lookup_without_session_does_not_commit_or_close_caller_session(self, lookup, exists):
        """A lookup without a session must not commit or close the caller's scoped session."""
        with create_session() as session:
            session.add(Connection(conn_id="loaded_conn", conn_type="http"))
        if exists:
            with create_session() as session:
                session.add(Connection(conn_id="target", conn_type="mysql"))
            Variable.set(key="target", value="value")

        session = settings.Session()
        try:
            loaded = session.scalar(select(Connection).where(Connection.conn_id == "loaded_conn"))
            pending = Connection(conn_id="pending_conn", conn_type="http")
            session.add(pending)

            result = getattr(MetastoreBackend(), lookup)("target")

            assert (result is not None) == exists
            assert loaded in session
            assert pending in session.new
            session.rollback()
        finally:
            settings.Session.remove()

        with create_session() as session:
            assert session.scalar(select(Connection).where(Connection.conn_id == "pending_conn")) is None


T0 = datetime.datetime(2026, 12, 1, 9, 0, tzinfo=datetime.UTC)


class TestMetastoreBackendUsedAt:
    """Reading a Connection or Variable stamps ``used_at`` without counting as a modification."""

    def setup_method(self) -> None:
        clear_db_connections()
        clear_db_variables()

    def teardown_method(self) -> None:
        clear_db_connections()
        clear_db_variables()

    @staticmethod
    def _create(kind: str):
        if kind == "connection":
            with create_session() as session:
                session.add(Connection(conn_id="target", conn_type="http"))
            return Connection, MetastoreBackend().get_connection
        Variable.set(key="target", value="value")
        return Variable, MetastoreBackend().get_variable

    @staticmethod
    def _row(model):
        key = model.conn_id if model is Connection else model.key
        with create_session() as session:
            row = session.scalar(select(model).where(key == "target"))
            session.expunge(row)
            return row

    @pytest.mark.parametrize("kind", ["connection", "variable"])
    def test_read_stamps_used_at_but_not_updated_at(self, kind):
        with time_machine.travel(T0, tick=False):
            model, lookup = self._create(kind)
        assert self._row(model).used_at is None

        with time_machine.travel(T0 + datetime.timedelta(hours=2), tick=False):
            lookup("target")

        row = self._row(model)
        assert row.used_at == T0 + datetime.timedelta(hours=2)
        assert row.updated_at == T0

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["connection", "variable"])
    async def test_async_read_stamps_used_at_but_not_updated_at(self, kind):
        with time_machine.travel(T0, tick=False):
            model, _ = self._create(kind)
        backend = MetastoreBackend()
        alookup = backend.aget_connection if model is Connection else backend.aget_variable

        with time_machine.travel(T0 + datetime.timedelta(hours=2), tick=False):
            assert await alookup("target") is not None

        row = self._row(model)
        assert row.used_at == T0 + datetime.timedelta(hours=2)
        assert row.updated_at == T0

    @pytest.mark.parametrize("kind", ["connection", "variable"])
    def test_read_within_interval_does_not_stamp_again(self, kind):
        with time_machine.travel(T0, tick=False):
            model, lookup = self._create(kind)
            lookup("target")
        with time_machine.travel(T0 + datetime.timedelta(hours=23), tick=False):
            lookup("target")

        assert self._row(model).used_at == T0

    @pytest.mark.parametrize("kind", ["connection", "variable"])
    def test_read_after_interval_stamps_again(self, kind):
        with time_machine.travel(T0, tick=False):
            model, lookup = self._create(kind)
            lookup("target")
        with time_machine.travel(T0 + datetime.timedelta(days=2), tick=False):
            lookup("target")

        assert self._row(model).used_at == T0 + datetime.timedelta(days=2)

    @pytest.mark.parametrize("kind", ["connection", "variable"])
    @mock.patch("airflow.secrets.metastore.update", autospec=True, side_effect=SQLAlchemyError("boom"))
    def test_failed_stamp_does_not_fail_the_read(self, mock_update, kind):
        model, lookup = self._create(kind)

        assert lookup("target") is not None
        assert self._row(model).used_at is None

    def test_variable_set_keeps_used_at_and_bumps_updated_at(self):
        with time_machine.travel(T0, tick=False):
            Variable.set(key="target", value="one")
        with time_machine.travel(T0 + datetime.timedelta(hours=1), tick=False):
            MetastoreBackend().get_variable("target")
        with time_machine.travel(T0 + datetime.timedelta(hours=2), tick=False):
            Variable.set(key="target", value="two")

        row = self._row(Variable)
        assert row.used_at == T0 + datetime.timedelta(hours=1)
        assert row.updated_at == T0 + datetime.timedelta(hours=2)

    def test_modifying_a_connection_bumps_updated_at(self):
        with time_machine.travel(T0, tick=False):
            self._create("connection")
        with time_machine.travel(T0 + datetime.timedelta(hours=1), tick=False):
            with create_session() as session:
                session.scalar(
                    select(Connection).where(Connection.conn_id == "target")
                ).description = "changed"

        assert self._row(Connection).updated_at == T0 + datetime.timedelta(hours=1)
