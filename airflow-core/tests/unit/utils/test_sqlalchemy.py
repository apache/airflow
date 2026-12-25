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
import pickle
from unittest import mock
from uuid import UUID

import pytest
from kubernetes.client import Configuration, models as k8s
from sqlalchemy import Column, MetaData, Table, create_engine, event as sa_event, select, text, update
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.engine import Result
from sqlalchemy.exc import InternalError, OperationalError, StatementError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncSession
from sqlalchemy.orm import Session as SASession, sessionmaker
from sqlalchemy.schema import CreateTable

from airflow import settings
from airflow.models.pool import Pool
from airflow.sdk import DAG
from airflow.sdk.timezone import utcnow
from airflow.serialization.enums import DagAttributeTypes, Encoding
from airflow.serialization.serialized_objects import BaseSerialization
from airflow.settings import Session
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import (
    CompactUUID,
    ExecutorConfigType,
    apply_regex_query_timeout,
    apply_regex_query_timeout_async,
    compact_uuid_default,
    ensure_pod_is_valid_after_unpickling,
    get_dialect_name,
    is_deadlock_error,
    is_lock_not_available_error,
    prohibit_commit,
    with_db_lock_timeout,
    with_row_locks,
)
from airflow.utils.state import State
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from tests_common.test_utils.db import clear_db_pools

pytestmark = pytest.mark.db_test


TEST_POD = k8s.V1Pod(spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="base")]))


class _UnserializablePod(k8s.V1Pod):
    def to_dict(self, serialize=False):
        raise AttributeError("missing model field")


class TestGetDialectName:
    def test_returns_dialect_name_when_present(self, mocker):
        mock_session = mocker.Mock()
        mock_bind = mocker.Mock()
        mock_bind.dialect.name = "postgresql"
        mock_session.get_bind.return_value = mock_bind

        assert get_dialect_name(mock_session) == "postgresql"

    def test_raises_when_no_bind(self, mocker):
        mock_session = mocker.Mock()
        mock_session.get_bind.return_value = None

        with pytest.raises(ValueError, match="No bind/engine is associated"):
            get_dialect_name(mock_session)

    def test_returns_none_when_dialect_has_no_name(self, mocker):
        mock_session = mocker.Mock()
        mock_bind = mocker.Mock()
        # simulate dialect object without `name` attribute
        mock_bind.dialect = mock.Mock()
        delattr(mock_bind.dialect, "name") if hasattr(mock_bind.dialect, "name") else None
        mock_session.get_bind.return_value = mock_bind

        assert get_dialect_name(mock_session) is None


class TestSqlAlchemyUtils:
    def setup_method(self):
        session = Session()

        # make sure NOT to run in UTC. Only postgres supports storing
        # timezone information in the datetime field
        if get_dialect_name(session) == "postgresql":
            session.execute(text("SET timezone='Europe/Amsterdam'"))

        self.session = session

    def test_utc_transformations(self, testing_dag_bundle):
        """
        Test whether what we are storing is what we are retrieving
        for datetimes
        """
        dag_id = "test_utc_transformations"
        start_date = utcnow()
        iso_date = start_date.isoformat()
        logical_date = start_date + datetime.timedelta(hours=1, days=1)

        dag = sync_dag_to_db(DAG(dag_id=dag_id, schedule=datetime.timedelta(days=1), start_date=start_date))
        dag.clear()
        run = dag.create_dagrun(
            run_id=iso_date,
            run_type=DagRunType.MANUAL,
            state=State.NONE,
            logical_date=logical_date,
            start_date=start_date,
            session=self.session,
            data_interval=dag.timetable.infer_manual_data_interval(run_after=logical_date),
            run_after=logical_date,
            triggered_by=DagRunTriggeredByType.TEST,
        )

        assert logical_date == run.logical_date
        assert start_date == run.start_date

        assert logical_date.utcoffset().total_seconds() == 0.0
        assert start_date.utcoffset().total_seconds() == 0.0

        assert iso_date == run.run_id
        assert run.start_date.isoformat() == run.run_id

        dag.clear()

    def test_process_bind_param_naive(self):
        """
        Check if naive datetimes are prevented from saving to the db
        """
        dag_id = "test_process_bind_param_naive"

        # naive
        start_date = datetime.datetime.now()
        dag = sync_dag_to_db(DAG(dag_id=dag_id, start_date=start_date, schedule=datetime.timedelta(days=1)))
        dag.clear()

        with pytest.raises((ValueError, StatementError)):
            dag.create_dagrun(
                run_id=start_date.isoformat,
                run_type=DagRunType.MANUAL,
                state=State.NONE,
                logical_date=start_date,
                start_date=start_date,
                session=self.session,
                data_interval=dag.timetable.infer_manual_data_interval(run_after=start_date),
                run_after=start_date,
                triggered_by=DagRunTriggeredByType.TEST,
            )
        dag.clear()

    @pytest.mark.parametrize(
        ("dialect", "supports_for_update_of", "use_row_level_lock_conf", "expected_use_row_level_lock"),
        [
            ("postgresql", True, True, True),
            ("postgresql", True, False, False),
            ("mysql", False, True, False),
            ("mysql", False, False, False),
            ("mysql", True, True, True),
            ("mysql", True, False, False),
            ("sqlite", False, True, True),
        ],
    )
    def test_with_row_locks(
        self, dialect, supports_for_update_of, use_row_level_lock_conf, expected_use_row_level_lock
    ):
        query = mock.Mock()
        session = mock.Mock()
        session.bind.dialect.name = dialect
        session.bind.dialect.supports_for_update_of = supports_for_update_of
        session.get_bind.return_value = session.bind
        with mock.patch("airflow.utils.sqlalchemy.USE_ROW_LEVEL_LOCKING", use_row_level_lock_conf):
            returned_value = with_row_locks(query=query, session=session, nowait=True)

        if expected_use_row_level_lock:
            query.with_for_update.assert_called_once_with(nowait=True, key_share=True)
        else:
            assert returned_value == query
            query.with_for_update.assert_not_called()

    def test_prohibit_commit(self):
        with prohibit_commit(self.session) as guard:
            self.session.execute(text("SELECT 1"))
            with pytest.raises(RuntimeError):
                self.session.commit()
            self.session.rollback()

            self.session.execute(text("SELECT 1"))
            guard.commit()

            # Check the expected_commit is reset
            self.session.execute(text("SELECT 1"))
            with pytest.raises(RuntimeError, match="UNEXPECTED COMMIT"):
                self.session.commit()

    def test_create_session_inside_prohibit_commit_fails_before_touching_the_session(self):
        """A nested create_session() must not roll back and close the session the guard's owner holds."""
        with create_session() as session:
            pool = Pool(pool="guarded_pool", slots=1, include_deferred=False)
            session.add(pool)
            session.flush()

            with prohibit_commit(session):
                with pytest.raises(RuntimeError, match=r"UNEXPECTED COMMIT.*create_session\(\) was called"):
                    with create_session():
                        pass

                assert pool in session
                assert pool.slots == 1

            session.rollback()

    def test_create_session_works_again_after_prohibit_commit_exits(self):
        with create_session() as session:
            with prohibit_commit(session):
                with prohibit_commit(session):
                    pass
                with pytest.raises(RuntimeError, match="UNEXPECTED COMMIT"):
                    with create_session():
                        pass

            with create_session() as nested:
                assert nested is session

    def test_prohibit_commit_specific_session_only(self):
        """
        Test that "prohibit_commit" applies only to the given session object,
        not any other session objects that may be used
        """
        # We _want_ another session. By default this would be the _same_
        # session we already had
        other_session = Session.session_factory()
        assert other_session is not self.session

        with prohibit_commit(self.session):
            self.session.execute(text("SELECT 1"))
            with pytest.raises(RuntimeError):
                self.session.commit()
            self.session.rollback()

            other_session.execute(text("SELECT 1"))
            other_session.commit()

    def test_prohibit_commit_allows_savepoint_release(self):
        """A SAVEPOINT release (session.begin_nested()) dispatches the same before_commit
        event as a real commit, but must not trip the guard: it ends neither the outer
        transaction nor its row locks."""
        with prohibit_commit(self.session):
            self.session.execute(text("SELECT 1"))
            with self.session.begin_nested():
                self.session.execute(text("SELECT 1"))

            # The guard must still catch a real commit after the savepoint released.
            with pytest.raises(RuntimeError, match="UNEXPECTED COMMIT"):
                self.session.commit()
            self.session.rollback()

            # ...and an explicit commit while still inside an open savepoint.
            with pytest.raises(RuntimeError, match="UNEXPECTED COMMIT"):
                with self.session.begin_nested():
                    self.session.commit()
            self.session.rollback()

    def teardown_method(self):
        self.session.close()
        settings.engine.dispose()


class TestExecutorConfigType:
    @pytest.mark.parametrize(
        ("input", "expected"),
        [
            ("anything", "anything"),
            (
                {"pod_override": TEST_POD},
                {
                    "pod_override": {
                        "__var": {"spec": {"containers": [{"name": "base"}]}},
                        "__type": DagAttributeTypes.POD,
                    }
                },
            ),
        ],
    )
    def test_bind_processor(self, input, expected, mocker):
        """
        The returned bind processor should pickle the object as is, unless it is a dictionary with
        a pod_override node, in which case it should run it through BaseSerialization.
        """
        config_type = ExecutorConfigType()
        mock_dialect = mocker.MagicMock()
        mock_dialect.dbapi = None
        process = config_type.bind_processor(mock_dialect)
        assert pickle.loads(process(input)) == expected
        assert pickle.loads(process(input)) == expected, "should not mutate variable"

    @pytest.mark.parametrize(
        "input",
        [
            pytest.param(
                pickle.dumps("anything"),
                id="anything",
            ),
            pytest.param(
                pickle.dumps({"pod_override": BaseSerialization.serialize(TEST_POD)}),
                id="serialized_pod",
            ),
            pytest.param(
                pickle.dumps({"pod_override": TEST_POD}),
                id="old_pickled_raw_pod",
            ),
            pytest.param(
                pickle.dumps({"pod_override": {"name": "hi"}}),
                id="arbitrary_dict",
            ),
        ],
    )
    def test_result_processor(self, input, mocker):
        """
        The returned bind processor should pickle the object as is, unless it is a dictionary with
        a pod_override node whose value was serialized with BaseSerialization.
        """
        config_type = ExecutorConfigType()
        mock_dialect = mocker.MagicMock()
        mock_dialect.dbapi = None
        process = config_type.result_processor(mock_dialect, None)
        result = process(input)
        expected = pickle.loads(input)
        pod_override = isinstance(expected, dict) and expected.get("pod_override")
        if pod_override and isinstance(pod_override, dict) and pod_override.get(Encoding.TYPE):
            # We should only deserialize a pod_override with BaseSerialization if
            # it was serialized with BaseSerialization (which is the behavior added in #24356
            expected["pod_override"] = BaseSerialization.deserialize(expected["pod_override"])
        assert result == expected

    def test_compare_values(self):
        """
        When comparison raises AttributeError, return False.
        This can happen when executor config contains kubernetes objects pickled
        under older kubernetes library version.
        """

        class MockAttrError:  # noqa: PLW1641
            def __eq__(self, other):
                raise AttributeError("hello")

        a = MockAttrError()
        with pytest.raises(AttributeError):
            # just verify for ourselves that comparing directly will throw AttributeError
            assert a == a

        instance = ExecutorConfigType()
        assert instance.compare_values(a, a) is False
        assert instance.compare_values("a", "a") is True

    def test_result_processor_bad_pickled_obj(self, mocker):
        """Repair executor configs whose Kubernetes models cannot serialize after an upgrade."""
        input = pickle.dumps({"pod_override": _UnserializablePod(spec=TEST_POD.spec)})
        config_type = ExecutorConfigType()
        mock_dialect = mocker.MagicMock()
        mock_dialect.dbapi = None
        process = config_type.result_processor(mock_dialect, None)

        result = process(input)

        assert result["pod_override"].to_dict() == TEST_POD.to_dict()

    def test_ensure_pod_is_valid_after_unpickling_is_picklable_in_cluster(self, monkeypatch):
        """The repaired pod must not capture the unpicklable in-cluster Configuration.

        In-cluster, the kubernetes client installs a process-global default ``Configuration`` whose
        ``refresh_api_key_hook`` is an unpicklable local closure. When the repair branch re-deserializes
        the pod it must remain picklable for the KubernetesExecutor queue.
        """

        def _make_unpicklable_hook():
            def _refresh_api_key(config):
                return None

            return _refresh_api_key

        dirty = Configuration()
        dirty.refresh_api_key_hook = _make_unpicklable_hook()
        monkeypatch.setattr(Configuration, "_default", dirty, raising=False)

        container = k8s.V1Container(name="base")
        pod = _UnserializablePod(spec=k8s.V1PodSpec(containers=[container]))
        fixed_pod = ensure_pod_is_valid_after_unpickling(pod)

        assert fixed_pod is not None
        assert pickle.loads(pickle.dumps(fixed_pod)).to_dict() == TEST_POD.to_dict()


class TestApplyRegexQueryTimeout:
    @staticmethod
    def _mock_session(dialect_name):
        session = mock.MagicMock()
        session.get_bind.return_value.dialect.name = dialect_name
        return session

    def test_sets_and_restores_statement_timeout_on_postgresql(self):
        session = self._mock_session("postgresql")
        # Pre-existing (e.g. global) statement_timeout captured before we override it.
        session.execute.return_value.scalar.return_value = "10s"
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with apply_regex_query_timeout(session):
                # Capture-then-set on enter.
                assert session.execute.call_count == 2
                set_stmt = session.execute.call_args_list[1].args[0]
                # 5 seconds -> 5000 ms, passed as a bound parameter (no SQL injection).
                assert set_stmt.compile().params == {"timeout": "5000"}
        # Restored on exit to the previous value (not reset to 0), so a global timeout is preserved.
        assert session.execute.call_count == 3
        restore_stmt = session.execute.call_args_list[2].args[0]
        assert restore_stmt.compile().params == {"timeout": "10s"}

    def test_sets_and_restores_max_execution_time_on_mysql(self):
        session = self._mock_session("mysql")
        # Pre-existing (e.g. global) max_execution_time captured before we override it.
        session.execute.return_value.scalar.return_value = 1000
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with apply_regex_query_timeout(session):
                # Capture-then-set on enter (5 seconds -> 5000 ms).
                assert session.execute.call_count == 2
                assert "max_execution_time = 5000" in str(session.execute.call_args.args[0])
        # Restored on exit to the previous value, so a global limit is preserved.
        assert session.execute.call_count == 3
        assert "max_execution_time = 1000" in str(session.execute.call_args.args[0])

    def test_fractional_seconds_are_converted_to_milliseconds(self):
        session = self._mock_session("postgresql")
        session.execute.return_value.scalar.return_value = "0"
        with conf_vars({("api", "regexp_query_timeout"): "0.5"}):
            with apply_regex_query_timeout(session):
                # Set is the second call (after capturing the previous value).
                set_stmt = session.execute.call_args_list[1].args[0]
                # 0.5 seconds -> 500 ms.
                assert set_stmt.compile().params == {"timeout": "500"}

    def test_sub_millisecond_timeout_is_not_rounded_down_to_zero(self):
        session = self._mock_session("postgresql")
        session.execute.return_value.scalar.return_value = "0"
        with conf_vars({("api", "regexp_query_timeout"): "0.0004"}):
            with apply_regex_query_timeout(session):
                # 0 would disable the timeout entirely, so it is clamped to 1 ms.
                set_stmt = session.execute.call_args_list[1].args[0]
                assert set_stmt.compile().params == {"timeout": "1"}

    @staticmethod
    def _fail_restore_after_query_error(session, query_error, restore_error="connection lost"):
        def run_failing_query():
            with apply_regex_query_timeout(session):
                session.execute.side_effect = InternalError("restore timeout", {}, Exception(restore_error))
                raise query_error

        run_failing_query()

    @pytest.mark.parametrize("dialect_name", ["postgresql", "mysql"])
    def test_failed_restore_does_not_hide_the_query_error(self, dialect_name):
        session = self._mock_session(dialect_name)
        session.execute.return_value.scalar.return_value = "0"
        query_error = OperationalError(
            "SELECT ...", {}, Exception("canceling statement due to statement timeout")
        )
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError) as exc:
                # The failed query aborted the transaction, so the restore fails too.
                self._fail_restore_after_query_error(
                    session, query_error, restore_error="current transaction is aborted"
                )
        assert exc.value is query_error
        assert session.execute.call_count == 3

    def test_mysql_connection_is_invalidated_when_the_restore_fails(self):
        session = self._mock_session("mysql")
        session.execute.return_value.scalar.return_value = 0
        query_error = OperationalError("SELECT ...", {}, Exception("max_execution_time exceeded"))
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError) as exc:
                self._fail_restore_after_query_error(session, query_error)
        # SET SESSION survives a rollback, so the pooled connection must not be reused.
        assert exc.value is query_error
        session.connection.return_value.invalidate.assert_called_once_with()

    def test_mysql_connection_is_invalidated_when_the_restore_fails_after_success(self):
        session = self._mock_session("mysql")
        session.execute.return_value.scalar.return_value = 0

        def run_query():
            with apply_regex_query_timeout(session):
                session.execute.side_effect = InternalError(
                    "SET SESSION max_execution_time = 0", {}, Exception("connection lost")
                )

        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(InternalError, match="connection lost"):
                run_query()
        session.connection.return_value.invalidate.assert_called_once_with()

    def test_postgresql_connection_is_not_invalidated_when_the_restore_fails(self):
        # The setting is transaction-local there, so the rollback already undid it.
        session = self._mock_session("postgresql")
        session.execute.return_value.scalar.return_value = "0"
        query_error = OperationalError("SELECT ...", {}, Exception("statement timeout"))
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError):
                self._fail_restore_after_query_error(session, query_error)
        session.connection.assert_not_called()

    def test_failed_invalidation_does_not_hide_the_query_error(self):
        session = self._mock_session("mysql")
        session.execute.return_value.scalar.return_value = 0
        session.connection.side_effect = RuntimeError("no connection")
        query_error = OperationalError("SELECT ...", {}, Exception("max_execution_time exceeded"))
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError) as exc:
                self._fail_restore_after_query_error(session, query_error)
        assert exc.value is query_error

    @pytest.mark.db_test
    @pytest.mark.backend("mysql")
    def test_mysql_next_checkout_does_not_inherit_the_timeout_after_a_failed_restore(self):
        # One pooled connection, so the next checkout would get the same one back if it were kept.
        engine = create_engine(settings.engine.url, pool_size=1, max_overflow=0)
        with engine.connect() as conn:
            server_timeout = conn.execute(text("SELECT @@GLOBAL.max_execution_time")).scalar()
        # A new connection starts at the server's value, which is what the restore puts back. Pick a
        # test timeout that differs from it so the listener can tell the set from the restore.
        test_timeout_ms = 30000 if server_timeout != 30000 else 45000
        restore_sql = f"SET SESSION max_execution_time = {server_timeout}"

        def fail_restore(conn, cursor, statement, parameters, context, executemany):
            if statement == restore_sql:
                raise OperationalError(statement, {}, Exception("injected restore failure"))

        def run_query():
            with sessionmaker(bind=engine)() as session:
                with apply_regex_query_timeout(session):
                    pass

        sa_event.listen(engine, "before_cursor_execute", fail_restore)
        try:
            with conf_vars({("api", "regexp_query_timeout"): str(test_timeout_ms / 1000)}):
                with pytest.raises(OperationalError, match="injected restore failure"):
                    run_query()
        finally:
            sa_event.remove(engine, "before_cursor_execute", fail_restore)

        try:
            with engine.connect() as conn:
                assert conn.execute(text("SELECT @@SESSION.max_execution_time")).scalar() == server_timeout
        finally:
            engine.dispose()

    def test_noop_on_sqlite(self):
        session = self._mock_session("sqlite")
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with apply_regex_query_timeout(session):
                pass
        session.execute.assert_not_called()

    def test_noop_when_timeout_disabled(self):
        session = self._mock_session("postgresql")
        with conf_vars({("api", "regexp_query_timeout"): "0"}):
            with apply_regex_query_timeout(session):
                pass
        session.execute.assert_not_called()


class TestApplyRegexQueryTimeoutAsync:
    @staticmethod
    def _mock_session(dialect_name, previous=None):
        session = mock.MagicMock(spec=AsyncSession)
        session.sync_session = mock.MagicMock(spec=SASession)
        session.sync_session.get_bind.return_value.dialect.name = dialect_name
        result = mock.MagicMock(spec=Result)
        result.scalar.return_value = previous
        session.execute.return_value = result
        session.connection.return_value = mock.MagicMock(spec=AsyncConnection)
        return session

    @pytest.mark.asyncio
    async def test_sets_and_restores_statement_timeout_on_postgresql(self):
        session = self._mock_session("postgresql", previous="10s")
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            async with apply_regex_query_timeout_async(session=session):
                assert session.execute.await_count == 2
                set_stmt = session.execute.await_args_list[1].args[0]
                assert set_stmt.compile().params == {"timeout": "5000"}
        assert session.execute.await_count == 3
        restore_stmt = session.execute.await_args_list[2].args[0]
        assert restore_stmt.compile().params == {"timeout": "10s"}

    @pytest.mark.asyncio
    async def test_sets_and_restores_max_execution_time_on_mysql(self):
        session = self._mock_session("mysql", previous=1000)
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            async with apply_regex_query_timeout_async(session=session):
                assert session.execute.await_count == 2
                assert "max_execution_time = 5000" in str(session.execute.await_args.args[0])
        assert session.execute.await_count == 3
        assert "max_execution_time = 1000" in str(session.execute.await_args.args[0])

    @pytest.mark.asyncio
    async def test_restores_timeout_when_the_block_raises(self):
        session = self._mock_session("postgresql", previous="0")
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(RuntimeError):
                async with apply_regex_query_timeout_async(session=session):
                    raise RuntimeError("query failed")
        assert session.execute.await_count == 3
        assert session.execute.await_args_list[2].args[0].compile().params == {"timeout": "0"}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("dialect_name", ["postgresql", "mysql"])
    async def test_failed_restore_does_not_hide_the_query_error(self, dialect_name):
        session = self._mock_session(dialect_name, previous="0")
        query_error = OperationalError(
            "SELECT ...", {}, Exception("canceling statement due to statement timeout")
        )

        async def run_failing_query():
            async with apply_regex_query_timeout_async(session=session):
                # The failed query aborted the transaction, so the restore fails too.
                session.execute.side_effect = InternalError(
                    "SELECT set_config(...)", {}, Exception("current transaction is aborted")
                )
                raise query_error

        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError) as exc:
                await run_failing_query()
        assert exc.value is query_error
        assert session.execute.await_count == 3

    @pytest.mark.asyncio
    async def test_sub_millisecond_timeout_is_not_rounded_down_to_zero(self):
        session = self._mock_session("postgresql", previous="0")
        with conf_vars({("api", "regexp_query_timeout"): "0.0004"}):
            async with apply_regex_query_timeout_async(session=session):
                assert session.execute.await_args_list[1].args[0].compile().params == {"timeout": "1"}

    @pytest.mark.asyncio
    async def test_mysql_connection_is_invalidated_when_the_restore_fails(self):
        session = self._mock_session("mysql", previous=0)
        query_error = OperationalError("SELECT ...", {}, Exception("max_execution_time exceeded"))

        async def run_failing_query():
            async with apply_regex_query_timeout_async(session=session):
                session.execute.side_effect = InternalError(
                    "SET SESSION max_execution_time = 0", {}, Exception("connection lost")
                )
                raise query_error

        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError) as exc:
                await run_failing_query()
        assert exc.value is query_error
        session.connection.return_value.invalidate.assert_awaited_once_with()

    @pytest.mark.asyncio
    async def test_mysql_connection_is_invalidated_when_the_restore_fails_after_success(self):
        session = self._mock_session("mysql", previous=0)

        async def run_query():
            async with apply_regex_query_timeout_async(session=session):
                session.execute.side_effect = InternalError(
                    "SET SESSION max_execution_time = 0", {}, Exception("connection lost")
                )

        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(InternalError, match="connection lost"):
                await run_query()
        session.connection.return_value.invalidate.assert_awaited_once_with()

    @pytest.mark.asyncio
    async def test_postgresql_connection_is_not_invalidated_when_the_restore_fails(self):
        session = self._mock_session("postgresql", previous="0")

        async def run_failing_query():
            async with apply_regex_query_timeout_async(session=session):
                session.execute.side_effect = InternalError(
                    "SELECT set_config(...)", {}, Exception("current transaction is aborted")
                )
                raise OperationalError("SELECT ...", {}, Exception("statement timeout"))

        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError):
                await run_failing_query()
        session.connection.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_failed_invalidation_does_not_hide_the_query_error(self):
        session = self._mock_session("mysql", previous=0)
        session.connection.side_effect = RuntimeError("no connection")
        query_error = OperationalError("SELECT ...", {}, Exception("max_execution_time exceeded"))

        async def run_failing_query():
            async with apply_regex_query_timeout_async(session=session):
                session.execute.side_effect = InternalError(
                    "SET SESSION max_execution_time = 0", {}, Exception("connection lost")
                )
                raise query_error

        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            with pytest.raises(OperationalError) as exc:
                await run_failing_query()
        assert exc.value is query_error

    @pytest.mark.asyncio
    async def test_session_is_keyword_only(self):
        with pytest.raises(TypeError):
            apply_regex_query_timeout_async(self._mock_session("sqlite"))  # type: ignore[misc]

    @pytest.mark.asyncio
    async def test_noop_on_sqlite(self):
        session = self._mock_session("sqlite")
        with conf_vars({("api", "regexp_query_timeout"): "5"}):
            async with apply_regex_query_timeout_async(session=session):
                pass
        session.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_noop_when_timeout_disabled(self):
        session = self._mock_session("postgresql")
        with conf_vars({("api", "regexp_query_timeout"): "0"}):
            async with apply_regex_query_timeout_async(session=session):
                pass
        session.execute.assert_not_awaited()


class TestCompactUUID:
    value = UUID("0190a1b2-c3d4-7e5f-8a9b-0c1d2e3f4a5b")

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            pytest.param(mysql.dialect(), "BINARY(16)", id="mysql"),
            pytest.param(sqlite.dialect(), "CHAR(32)", id="sqlite"),
            pytest.param(postgresql.dialect(), "UUID", id="postgresql"),
        ],
    )
    def test_column_type_per_dialect(self, dialect, expected):
        assert CompactUUID().compile(dialect=dialect) == expected

    @pytest.mark.parametrize("given", [value, str(value)], ids=["uuid", "str"])
    def test_mysql_stores_the_sixteen_raw_bytes(self, given):
        assert CompactUUID().process_bind_param(given, mysql.dialect()) == self.value.bytes

    def test_mysql_reads_the_bytes_back_as_a_uuid(self):
        assert CompactUUID().process_result_value(self.value.bytes, mysql.dialect()) == self.value

    @pytest.mark.parametrize(
        "dialect", [sqlite.dialect(), postgresql.dialect()], ids=["sqlite", "postgresql"]
    )
    def test_other_dialects_leave_the_value_to_the_uuid_type(self, dialect):
        assert CompactUUID().process_bind_param(self.value, dialect) == self.value
        assert CompactUUID().process_result_value(self.value, dialect) == self.value

    def test_none_passes_through(self):
        assert CompactUUID().process_bind_param(None, mysql.dialect()) is None
        assert CompactUUID().process_result_value(None, mysql.dialect()) is None

    @pytest.mark.parametrize(
        ("dialect", "expected"),
        [
            pytest.param(mysql.dialect(), "(UNHEX('0190a1b2c3d47e5f8a9b0c1d2e3f4a5b'))", id="mysql"),
            pytest.param(sqlite.dialect(), "'0190a1b2c3d47e5f8a9b0c1d2e3f4a5b'", id="sqlite"),
            pytest.param(postgresql.dialect(), "'0190a1b2c3d47e5f8a9b0c1d2e3f4a5b'", id="postgresql"),
        ],
    )
    def test_server_default_per_dialect(self, dialect, expected):
        assert str(compact_uuid_default(self.value).compile(dialect=dialect)) == expected

    def test_mysql_column_default_is_parenthesized_without_a_server_version(self):
        table = Table(
            "t",
            MetaData(),
            Column(
                "region_id", CompactUUID(), nullable=False, server_default=compact_uuid_default(self.value)
            ),
        )
        ddl = str(CreateTable(table).compile(dialect=mysql.dialect()))
        assert "DEFAULT (UNHEX('0190a1b2c3d47e5f8a9b0c1d2e3f4a5b'))" in ddl


class TestIsDeadlockError:
    @staticmethod
    def _make_error(orig):
        return OperationalError("statement", {}, orig)

    @pytest.mark.parametrize(
        ("orig", "expected"),
        [
            pytest.param(
                mock.Mock(sqlstate=None, pgcode="40P01", args=("deadlock detected",)),
                True,
                id="postgres-deadlock",
            ),
            pytest.param(
                mock.Mock(sqlstate=None, pgcode=None, args=(1213, "Deadlock found when trying to get lock")),
                True,
                id="mysql-deadlock",
            ),
            pytest.param(
                mock.Mock(sqlstate=None, pgcode="55P03", args=("lock not available",)),
                False,
                id="postgres-nowait",
            ),
            pytest.param(
                mock.Mock(sqlstate=None, pgcode=None, args=(1205, "Lock wait timeout exceeded")),
                False,
                id="mysql-lock-wait-timeout",
            ),
            pytest.param(
                mock.Mock(sqlstate=None, pgcode=None, args=("connection reset",)),
                False,
                id="other-operational",
            ),
        ],
    )
    def test_is_deadlock_error(self, orig, expected):
        assert is_deadlock_error(self._make_error(orig)) is expected

    @pytest.mark.parametrize(
        ("error_name", "expected"),
        [
            pytest.param("DeadlockDetected", True, id="psycopg3-deadlock"),
            pytest.param("LockNotAvailable", False, id="psycopg3-nowait"),
        ],
    )
    def test_is_deadlock_error_psycopg3(self, error_name, expected):
        errors = pytest.importorskip("psycopg.errors", reason="Test only runs when psycopg v3 is installed.")
        orig = getattr(errors, error_name)("db error")
        assert is_deadlock_error(self._make_error(orig)) is expected

    def test_mysql_connector_deadlock(self):
        # mysql-connector-python raises InternalError for 1213, with a generic sqlstate next to the MySQL code.
        orig = mock.Mock(
            spec=["sqlstate", "args"],
            sqlstate="40001",
            args=(1213, "1213 (40001): Deadlock found when trying to get lock", "40001"),
        )
        assert is_deadlock_error(InternalError("statement", {}, orig)) is True

    def test_dbapi_error_without_orig_is_not_deadlock(self):
        assert is_deadlock_error(OperationalError("statement", {}, None)) is False

    def test_non_dbapi_error_is_not_deadlock(self):
        assert is_deadlock_error(RuntimeError("deadlock")) is False


def _lock_default_pool_nowait(session):
    Pool.slots_stats(lock_rows=True, session=session)


def _update_default_pool_with_lock_timeout(session):
    with with_db_lock_timeout(session, lock_timeout=1):
        session.execute(update(Pool).where(Pool.pool == Pool.DEFAULT_POOL_NAME).values(slots=Pool.slots))


class TestIsLockNotAvailableError:
    @staticmethod
    def _make_error(orig):
        return OperationalError("statement", {}, orig)

    @pytest.mark.parametrize(
        "orig",
        [
            pytest.param(
                mock.Mock(
                    spec=["sqlstate", "args"], sqlstate="55P03", args=("could not obtain lock on row",)
                ),
                id="psycopg3",
            ),
            pytest.param(RuntimeError("55P03"), id="scheduler-advisory-lock"),
        ],
    )
    def test_is_lock_not_available_error(self, orig):
        assert is_lock_not_available_error(self._make_error(orig)) is True

    @pytest.mark.parametrize(
        ("error_name", "expected"),
        [
            pytest.param("LockNotAvailable", True, id="psycopg3-lock-not-available"),
            pytest.param("DeadlockDetected", False, id="psycopg3-deadlock"),
        ],
    )
    def test_is_lock_not_available_error_psycopg3(self, error_name, expected):
        errors = pytest.importorskip("psycopg.errors", reason="Test only runs when psycopg v3 is installed.")
        orig = getattr(errors, error_name)("db error")
        assert is_lock_not_available_error(self._make_error(orig)) is expected

    def test_error_without_orig_is_not_lock_error(self):
        assert is_lock_not_available_error(OperationalError("statement", {}, None)) is False

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.parametrize(
        "lock_default_pool",
        [
            pytest.param(_lock_default_pool_nowait, id="scheduler-pool-nowait"),
            pytest.param(_update_default_pool_with_lock_timeout, id="lock-timeout"),
        ],
    )
    def test_lock_held_by_another_transaction(self, lock_default_pool):
        clear_db_pools()
        with Session.session_factory() as holder, Session.session_factory() as waiter:
            holder.execute(select(Pool.pool).where(Pool.pool == Pool.DEFAULT_POOL_NAME).with_for_update())
            with pytest.raises(OperationalError) as ctx:
                lock_default_pool(waiter)

        assert is_lock_not_available_error(ctx.value) is True
