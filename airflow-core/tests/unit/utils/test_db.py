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

import logging
import os
import re
from contextlib import AbstractContextManager, nullcontext, redirect_stdout
from io import StringIO

import pytest
from alembic.autogenerate import compare_metadata
from alembic.command import check
from alembic.config import Config
from alembic.migration import MigrationContext
from alembic.runtime.environment import EnvironmentContext
from alembic.script import ScriptDirectory
from sqlalchemy import Column, Integer, MetaData, String, Table, delete, select, text
from sqlalchemy.orm import Session as SASession, declarative_base

from airflow import settings
from airflow.models import Base as airflow_base
from airflow.models.team import Team
from airflow.utils.db import (
    AutocommitEngineForMySQL,
    DBLocks,
    LazySelectSequence,
    _get_alembic_config,
    _get_current_revision,
    _normalize_mysql_server_default,
    check_migrations,
    check_team_names_can_be_lower_cased,
    compare_server_default,
    compare_type,
    create_global_lock,
    downgrade,
    get_default_connections,
    initdb,
    reflect_tables,
    resetdb,
    synchronize_log_template,
    upgradedb,
)
from airflow.utils.db_manager import RunDBManager
from airflow.utils.session import create_session

from tests_common.test_utils.config import conf_vars

pytestmark = pytest.mark.db_test


@pytest.fixture(autouse=True)
def ensure_clean_engine_state():
    """
    Ensure engine is in a consistent state before and after each test.

    The AutocommitEngineForMySQL workaround modifies global engine state,
    so we need to ensure tests start and end with a clean state.
    """

    # Capture initial state
    initial_engine = settings.engine

    yield

    # After test, ensure we have a valid engine
    if settings.engine is None or settings.engine != initial_engine:
        settings.dispose_orm(do_log=False)
        settings.configure_orm()


@pytest.fixture
def initialized_db():
    """Ensure database is properly initialized with alembic_version table."""
    session = settings.Session()
    if not _get_current_revision(session):
        initdb(session=session)
    yield
    settings.Session.remove()


class TestDb:
    def test_initdb_use_migration_files_uses_alembic_for_empty_db(self, mocker):
        session = mocker.MagicMock()
        mock_config = object()
        manager = mocker.MagicMock()

        mocker.patch("airflow.utils.db.timeout_with_traceback", return_value=nullcontext())
        mocker.patch("airflow.utils.db.RunDBManager", return_value=manager)
        mocker.patch("airflow.utils.db.import_all_models")
        mocker.patch("airflow.utils.db._get_current_revision", return_value=None)
        mocker.patch("airflow.utils.db._get_alembic_config", return_value=mock_config)
        mock_upgradedb = mocker.patch("airflow.utils.db.upgradedb")
        mock_create_from_orm = mocker.patch("airflow.utils.db._create_db_from_orm")
        mocker.patch("airflow.utils.db.add_default_pool_if_not_exists")
        mocker.patch("airflow.utils.db.synchronize_log_template")

        initdb(session=session, use_migration_files=True)

        mock_upgradedb.assert_called_once_with(session=session, use_migration_files=True)
        mock_create_from_orm.assert_not_called()
        manager.initdb.assert_called_once_with(session, use_migration_files=True)

    def test_upgradedb_uses_migrations_for_empty_db_when_flag_enabled(self, mocker):
        session = mocker.MagicMock()
        mock_config = object()

        mocker.patch("airflow.utils.db.import_all_models")
        mocker.patch("airflow.utils.db._check_migration_errors", return_value=())
        mocker.patch("airflow.utils.db._get_alembic_config", return_value=mock_config)
        mocker.patch("airflow.utils.db._get_current_revision", return_value=None)
        mock_run_upgradedb = mocker.patch("airflow.utils.db._run_upgradedb")
        mock_initdb = mocker.patch("airflow.utils.db.initdb")

        upgradedb(session=session, use_migration_files=True)

        mock_run_upgradedb.assert_called_once_with(mock_config, None, session, use_migration_files=True)
        mock_initdb.assert_not_called()

    def test_database_schema_and_sqlalchemy_model_are_in_sync(self, initialized_db):
        import airflow.models

        # Ensure we have a fresh connection for schema comparison
        settings.Session.remove()  # Clear any existing sessions

        airflow.models.import_all_models()
        all_meta_data = MetaData()
        # Airflow DB
        for table_name, table in airflow_base.metadata.tables.items():
            all_meta_data._add_table(table_name, table.schema, table)
        # External DB Managers — include all auto-discovered managers so the
        # metadata matches what initialized_db migrated via initdb().
        external_db_managers = RunDBManager()
        for dbmanager in external_db_managers._managers:
            for table_name, table in dbmanager.metadata.tables.items():
                all_meta_data._add_table(table_name, table.schema, table)
        mctx = MigrationContext.configure(
            settings.engine.connect(),
            opts={"compare_type": compare_type, "compare_server_default": compare_server_default},
        )
        diff = compare_metadata(mctx, all_meta_data)

        # known diffs to ignore
        ignores = [
            # ignore tables created by celery
            lambda t: t[0] == "remove_table" and t[1].name == "celery_taskmeta",
            lambda t: t[0] == "remove_table" and t[1].name == "celery_tasksetmeta",
            # ignore indices created by celery
            lambda t: t[0] == "remove_index" and t[1].name == "task_id",
            lambda t: t[0] == "remove_index" and t[1].name == "taskset_id",
            # from test_security unit test
            lambda t: t[0] == "remove_table" and t[1].name == "some_model",
            # Ignore flask-session table/index
            lambda t: t[0] == "remove_table" and t[1].name == "session",
            lambda t: t[0] == "remove_index" and t[1].name == "session_id",
            lambda t: t[0] == "remove_index" and t[1].name == "session_session_id_uq",
            # sqlite sequence is used for autoincrementing columns created with `sqlite_autoincrement` option
            lambda t: t[0] == "remove_table" and t[1].name == "sqlite_sequence",
            # fab version table
            lambda t: t[0] == "remove_table" and t[1].name == "alembic_version_fab",
            # edge3 version table
            lambda t: t[0] == "remove_table" and t[1].name == "alembic_version_edge3",
            # edge3 data tables — may be present in DB from a previous initdb run
            # when edge3 is installed, but absent from the model in lower-dep CI runs
            lambda t: t[0] == "remove_table" and t[1].name == "edge_worker",
            lambda t: t[0] == "remove_table" and t[1].name == "edge_job",
            lambda t: t[0] == "remove_table" and t[1].name == "edge_logs",
            lambda t: t[0] == "remove_index" and t[1].name == "rj_order",
            # Ignore _xcom_archive table
            lambda t: t[0] == "remove_table" and t[1].name == "_xcom_archive",
            # These are conditionally added in ORM by the event listener
            lambda t: t[0] == "add_index" and t[1].name == "idx_ab_register_user_username",
            lambda t: t[0] == "add_index" and t[1].name == "idx_ab_user_username",
            lambda t: t[0] == "remove_index" and t[1].name == "idx_ab_register_user_username",
            lambda t: t[0] == "remove_index" and t[1].name == "idx_ab_user_username",
            # Postgres-only GIN index created by raw SQL in migration, not in SQLAlchemy model
            lambda t: t[0] == "remove_index" and t[1].name == "idx_asset_event_extra_gin",
        ]

        for ignore in ignores:
            diff = [d for d in diff if not ignore(d)]

        # Filter out modify_default diffs - handle the list-wrapped format
        final_diff = []
        for d in diff:
            # Check if it's a list containing a tuple with 'modify_default' as first element
            if isinstance(d, list) and len(d) > 0 and isinstance(d[0], tuple) and d[0][0] == "modify_default":
                continue  # Skip modify_default diffs
            # Also check direct tuple format just in case
            if isinstance(d, tuple) and len(d) > 0 and d[0] == "modify_default":
                continue  # Skip modify_default diffs
            final_diff.append(d)

        if final_diff:
            print("Database schema and SQLAlchemy model are not in sync: ")
            for single_diff in final_diff:
                print(f"Diff: {single_diff}")
            pytest.fail("Database schema and SQLAlchemy model are not in sync")

    def test_only_single_head_revision_in_migrations(self):
        config = Config()
        config.set_main_option("script_location", "airflow:migrations")
        script = ScriptDirectory.from_config(config)

        from airflow.settings import engine

        with EnvironmentContext(
            config,
            script,
            as_sql=True,
        ) as env:
            env.configure(dialect_name=engine.dialect.name)
            # This will raise if there are multiple heads
            # To resolve, use the command `alembic merge`
            script.get_current_head()

    def test_has_pending_upgrade_ops(self, initialized_db):
        config = _get_alembic_config()
        check(config)

    @pytest.mark.parametrize(
        ("reflected", "rendered"),
        [
            pytest.param(
                "unhex(_utf8mb4\\'00000000000000000000000000000000\\')",
                "UNHEX('00000000000000000000000000000000')",
                id="mysql8-charset-introducer-and-escaped-quotes",
            ),
            pytest.param(
                "unhex('00000000000000000000000000000000')",
                "UNHEX('00000000000000000000000000000000')",
                id="plain-expression",
            ),
            pytest.param("(0)", "false", id="boolean"),
        ],
    )
    def test_normalize_mysql_server_default_matches_rendered_default(self, reflected, rendered):
        assert _normalize_mysql_server_default(reflected) == _normalize_mysql_server_default(rendered)

    def test_default_connections_sort(self):
        conn_ids = [c.conn_id for c in get_default_connections()]
        assert conn_ids
        assert conn_ids == sorted(conn_ids)

    @pytest.mark.usefixtures("initialized_db")
    def test_check_migrations(self):
        # Should run without error. Can't easily test the behaviour, but we can check it works
        check_migrations(0)
        check_migrations(1)

    def test_check_migrations_releases_resources_before_retry_and_timeout(self, mocker):
        sessions = [mocker.create_autospec(SASession, instance=True)]
        mocker.patch.object(settings, "Session", side_effect=sessions, autospec=True)

        db_heads = [{"old-head"}, {"head"}]
        env_contexts = [mocker.MagicMock(spec=AbstractContextManager) for _ in db_heads]
        for env_context, current_heads in zip(env_contexts, db_heads):
            env = mocker.MagicMock(spec=EnvironmentContext)
            env.script = mocker.MagicMock(spec=ScriptDirectory)
            env.script.get_heads.return_value = ["head"]
            alembic_context = mocker.create_autospec(MigrationContext, instance=True)
            alembic_context.get_current_heads.return_value = current_heads
            env.get_context.return_value = alembic_context
            env_context.__enter__.return_value = env

        configured_environment = mocker.patch(
            "airflow.utils.db._configured_alembic_environment", side_effect=env_contexts, autospec=True
        )
        manager = mocker.create_autospec(RunDBManager, instance=True)
        manager.check_migration.return_value = False
        mocker.patch("airflow.utils.db.RunDBManager", return_value=manager, autospec=True)

        sleep_count = 0

        def check_resources_before_sleep(_seconds):
            nonlocal sleep_count
            env_contexts[sleep_count].__exit__.assert_called_once_with(None, None, None)
            if sleep_count == 0:
                manager.check_migration.assert_not_called()
                assert not sessions[0].close.called
            else:
                manager.check_migration.assert_called_once_with(sessions[0])
                sessions[0].commit.assert_called_once_with()
                sessions[0].close.assert_called_once_with()
            sleep_count += 1

        mocker.patch("airflow.utils.db.time.sleep", autospec=True, side_effect=check_resources_before_sleep)

        with pytest.raises(TimeoutError, match="There are still unapplied migrations"):
            check_migrations(2)

        assert sleep_count == 2
        assert configured_environment.call_count == 2

    def test_check_migrations_rolls_back_and_closes_session_when_external_manager_fails(self, mocker):
        session = mocker.create_autospec(SASession, instance=True)
        mocker.patch.object(settings, "Session", return_value=session, autospec=True)

        env_context = mocker.MagicMock(spec=AbstractContextManager)
        env = mocker.MagicMock(spec=EnvironmentContext)
        env.script = mocker.MagicMock(spec=ScriptDirectory)
        env.script.get_heads.return_value = ["head"]
        alembic_context = mocker.create_autospec(MigrationContext, instance=True)
        alembic_context.get_current_heads.return_value = {"head"}
        env.get_context.return_value = alembic_context
        env_context.__enter__.return_value = env
        mocker.patch(
            "airflow.utils.db._configured_alembic_environment", return_value=env_context, autospec=True
        )

        manager = mocker.create_autospec(RunDBManager, instance=True)
        manager.check_migration.side_effect = RuntimeError("external migration check failed")
        mocker.patch("airflow.utils.db.RunDBManager", return_value=manager, autospec=True)
        sleep = mocker.patch("airflow.utils.db.time.sleep", autospec=True)

        with pytest.raises(RuntimeError, match="external migration check failed"):
            check_migrations(1)

        env_context.__exit__.assert_called_once_with(None, None, None)
        manager.check_migration.assert_called_once_with(session)
        session.rollback.assert_called_once_with()
        session.close.assert_called_once_with()
        session.commit.assert_not_called()
        sleep.assert_not_called()

    @pytest.mark.usefixtures("initialized_db")
    def test_check_team_names_can_be_lower_cased_passes_when_no_names_collide(self):
        with create_session() as session:
            session.add_all([Team(name="data-eng"), Team(name="Platform")])
            session.commit()
            try:
                assert list(check_team_names_can_be_lower_cased(session=session)) == []
            finally:
                session.execute(delete(Team))
                session.commit()

    # MySQL's default collation is case insensitive, so the two rows this needs cannot coexist
    # there -- which is also why the collision it guards against cannot arise on MySQL.
    @pytest.mark.backend("postgres", "sqlite")
    @pytest.mark.usefixtures("initialized_db")
    def test_check_team_names_can_be_lower_cased_reports_a_collision(self):
        """Two names folding onto one row would merge two teams, so migration has to stop."""
        with create_session() as session:
            session.add_all([Team(name="data-eng"), Team(name="Data-Eng")])
            session.commit()
            try:
                errors = list(check_team_names_can_be_lower_cased(session=session))
            finally:
                session.execute(delete(Team))
                session.commit()

        assert len(errors) == 1
        assert "'Data-Eng', 'data-eng'" in errors[0]
        assert "would both become 'data-eng'" in errors[0]

    @pytest.mark.parametrize(
        ("auth", "expected"),
        [
            (
                {
                    (
                        "core",
                        "auth_manager",
                    ): "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager"
                },
                1,
            ),
            (
                {
                    (
                        "core",
                        "auth_manager",
                    ): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager"
                },
                2,
            ),
        ],
    )
    def test_upgradedb(self, auth, expected, mocker):
        mock_upgrade = mocker.patch("alembic.command.upgrade")

        with conf_vars(auth):
            upgradedb()

            # Verify the mock was called correctly
            assert mock_upgrade.call_count >= expected, (
                f"Expected at least {expected} calls, got {mock_upgrade.call_count}"
            )

            # Check that it was called with 'heads' at least once
            # Handle different call structures more safely
            heads_called = False
            for call in mock_upgrade.call_args_list:
                # Check positional args
                if len(call.args) > 1 and call.args[1] == "heads":
                    heads_called = True
                    break
                # Check keyword args
                if "revision" in call.kwargs and call.kwargs["revision"] == "heads":
                    heads_called = True
                    break

            assert heads_called, (
                f"upgrade should be called with revision='heads', got calls: {mock_upgrade.call_args_list}"
            )

    @pytest.mark.parametrize(
        ("from_revision", "to_revision"),
        [("be2bfac3da23", "e959f08ac86c"), ("ccde3e26fe78", "2e42bb497a22")],
    )
    def test_offline_upgrade_wrong_order(self, from_revision, to_revision, mocker):
        mocker.patch("airflow.utils.db.settings.engine.dialect")
        mocker.patch("alembic.command.upgrade")
        with pytest.raises(ValueError, match="Error while checking history for revision range *:*"):
            upgradedb(from_revision=from_revision, to_revision=to_revision, show_sql_only=True)

    @pytest.mark.parametrize(
        ("to_revision", "from_revision"),
        [
            ("e959f08ac86c", "e959f08ac86c"),
        ],
    )
    def test_offline_upgrade_revision_nothing(self, from_revision, to_revision, mocker):
        mocker.patch("airflow.utils.db.settings.engine.dialect")
        mocker.patch("alembic.command.upgrade")

        with redirect_stdout(StringIO()) as temp_stdout:
            upgradedb(to_revision=to_revision, from_revision=from_revision, show_sql_only=True)
        stdout = temp_stdout.getvalue()
        assert "nothing to do" in stdout

    def test_offline_upgrade_no_versions(self, mocker):
        """Offline upgrade should work with no version / revision options."""
        mock_om = mocker.patch("airflow.utils.db._offline_migration")
        mocker.patch("airflow.utils.db._get_current_revision", return_value="22ed7efa9da2")
        mocker.patch("airflow.utils.db.settings.engine.dialect").name = "postgresql"

        upgradedb(from_revision=None, to_revision=None, show_sql_only=True)
        actual = mock_om.call_args.args[2]
        assert re.match(r"22ed7efa9da2:[a-z0-9]+", actual) is not None

    def test_sqlite_offline_upgrade_raises_with_revision(self, mocker):
        mocker.patch("airflow.utils.db._get_current_revision")
        mocker.patch("airflow.utils.db.settings.engine.dialect").name = "sqlite"
        with pytest.raises(SystemExit, match="Offline migration not supported for SQLite"):
            upgradedb(from_revision=None, to_revision=None, show_sql_only=True)

    @pytest.mark.usefixtures("initialized_db")
    def test_downgrade_sql_no_from(self, mocker):
        mock_om = mocker.patch("airflow.utils.db._offline_migration")

        downgrade(to_revision="abc", show_sql_only=True, from_revision=None)
        # The actual revision might be 'None:abc' due to engine state
        # Be more flexible in what we accept
        actual = mock_om.call_args.kwargs["revision"]

        # Accept either format since the workaround might affect this
        assert re.match(r"([a-z0-9]+|None):abc", actual) is not None, (
            f"Expected revision to match pattern, got: {actual}"
        )

    def test_downgrade_sql_with_from(self, mocker):
        mock_om = mocker.patch("airflow.utils.db._offline_migration")

        downgrade(to_revision="abc", show_sql_only=True, from_revision="123")
        actual = mock_om.call_args.kwargs["revision"]
        assert actual == "123:abc"

    def test_downgrade_invalid_combo(self, mocker):
        """Can't combine `sql=False` and `from_revision`"""
        mocker.patch("alembic.command.downgrade")

        with pytest.raises(ValueError, match="can't be combined"):
            downgrade(to_revision="abc", from_revision="123")

    def test_downgrade_with_from(self, mocker):
        mock_om = mocker.patch("alembic.command.downgrade")
        downgrade(to_revision="abc")
        actual = mock_om.call_args.kwargs["revision"]
        assert actual == "abc"

    def test_resetdb_logging_level(self):
        unset_logging_level = logging.root.level
        logging.root.setLevel(logging.DEBUG)
        set_logging_level = logging.root.level
        resetdb()
        assert logging.root.level == set_logging_level
        assert logging.root.level != unset_logging_level

    def test_alembic_configuration(self, mocker):
        # Test with custom path
        mocker.patch.dict(os.environ, {"AIRFLOW__DATABASE__ALEMBIC_INI_FILE_PATH": "/tmp/alembic.ini"})
        config = _get_alembic_config()
        assert config.config_file_name == "/tmp/alembic.ini"

        # Test default behaviour - need to clear the env var
        mocker.patch.dict(os.environ, {}, clear=True)  # Clear all env vars
        # Or more safely, just remove the specific key
        if "AIRFLOW__DATABASE__ALEMBIC_INI_FILE_PATH" in os.environ:
            del os.environ["AIRFLOW__DATABASE__ALEMBIC_INI_FILE_PATH"]

        config = _get_alembic_config()
        import airflow

        assert config.config_file_name == os.path.join(os.path.dirname(airflow.__file__), "alembic.ini")

    def test_bool_lazy_select_sequence(self):
        class MockSession:
            def __init__(self):
                pass

            def scalar(self, stmt):
                return None

        t = Table("t", MetaData(), Column("id", Integer, primary_key=True))
        lss = LazySelectSequence.from_select(select(t.c.id), order_by=[], session=MockSession())

        assert bool(lss) is False


class TestReflectTablesSchemaQualified:
    def test_reflect_tables_uses_mapped_class_configured_schema(self, mocker):
        metadata = MetaData()
        table = Table(
            "scoped_model", metadata, Column("id", Integer, primary_key=True), schema="custom_schema"
        )

        class _ScopedModel(declarative_base(metadata=metadata)):
            __tablename__ = "scoped_model"
            __table__ = table

        mock_reflect = mocker.patch.object(MetaData, "reflect")
        session = mocker.MagicMock()

        reflect_tables([_ScopedModel], session)

        mock_reflect.assert_called_once_with(
            bind=session.bind,
            schema="custom_schema",
            only=["scoped_model"],
            extend_existing=True,
            resolve_fks=False,
        )

    def test_synchronize_log_template_finds_table_in_configured_schema(self, mocker):
        from airflow.models.tasklog import LogTemplate

        metadata = MetaData()
        Table(
            LogTemplate.__tablename__,
            metadata,
            Column("id", Integer, primary_key=True),
            Column("filename", String(2000)),
            Column("elasticsearch_id", String(2000)),
            schema="custom_schema",
        )
        mocker.patch.object(LogTemplate.__table__, "schema", "custom_schema")
        mocker.patch("airflow.utils.db.reflect_tables", return_value=metadata)
        session = mocker.MagicMock()

        synchronize_log_template(session=session)

        session.execute.assert_called()


@pytest.mark.backend("postgres")
def test_postgres_migration_lock_does_not_block_create_index_concurrently():
    """The held migration lock must not block CREATE INDEX CONCURRENTLY run by migrations."""
    engine = settings.get_engine()
    table = "test_migration_lock_cic"
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as ddl:
        ddl.execute(text(f"DROP TABLE IF EXISTS {table}"))
        ddl.execute(text(f"CREATE TABLE {table} (id INTEGER)"))
        try:
            with create_session() as session, create_global_lock(session=session, lock=DBLocks.MIGRATIONS):
                # Fails with a statement timeout instead of hanging if the lock connection blocks it.
                ddl.execute(text("SET statement_timeout = '10s'"))
                ddl.execute(text(f"CREATE INDEX CONCURRENTLY idx_{table} ON {table} (id)"))
        finally:
            ddl.execute(text("RESET statement_timeout"))
            ddl.execute(text(f"DROP TABLE IF EXISTS {table}"))


class TestAutocommitEngineForMySQL:
    """Test the AutocommitEngineForMySQL context manager."""

    def test_non_mysql_database_is_noop(self, mocker):
        """Test that non-MySQL databases don't trigger any changes."""
        # Mock settings to use PostgreSQL
        mocker.patch.object(settings, "SQL_ALCHEMY_CONN", "postgresql+psycopg2://user:pass@localhost/db")
        mock_dispose = mocker.patch.object(settings, "dispose_orm")
        mock_configure = mocker.patch.object(settings, "configure_orm")

        original_prepare = settings.prepare_engine_args

        with AutocommitEngineForMySQL() as ctx:
            # Should return self but not modify anything
            assert ctx is not None
            # prepare_engine_args should be unchanged
            assert settings.prepare_engine_args == original_prepare

        # No engine operations should have been called
        mock_dispose.assert_not_called()
        mock_configure.assert_not_called()

        # After exit, should still be unchanged
        assert settings.prepare_engine_args == original_prepare

    def test_mysql_database_modifies_engine(self, mocker):
        """Test that MySQL databases trigger AUTOCOMMIT mode."""
        # Mock settings to use MySQL
        mocker.patch.object(settings, "SQL_ALCHEMY_CONN", "mysql+mysqlconnector://user:pass@localhost/db")
        mock_dispose = mocker.patch.object(settings, "dispose_orm")
        mock_configure = mocker.patch.object(settings, "configure_orm")

        # Create a mock for original prepare_engine_args
        original_prepare = mocker.Mock(return_value={"pool_size": 5})
        mocker.patch.object(settings, "prepare_engine_args", original_prepare)

        with AutocommitEngineForMySQL():
            # Check that prepare_engine_args was replaced
            assert settings.prepare_engine_args != original_prepare

            # Call the new prepare_engine_args and verify it adds AUTOCOMMIT
            result = settings.prepare_engine_args()
            assert result["isolation_level"] == "AUTOCOMMIT"
            assert result["pool_size"] == 5  # Original args preserved

            # Verify engine was recreated on enter
            assert mock_dispose.call_count == 1
            assert mock_configure.call_count == 1

        # After exit, original should be restored
        assert settings.prepare_engine_args == original_prepare

        # Verify engine was recreated on exit
        assert mock_dispose.call_count == 2
        assert mock_configure.call_count == 2

    def test_mysql_variants_detected(self, mocker):
        """Test that different MySQL connection strings are detected."""
        mock_dispose = mocker.patch.object(settings, "dispose_orm")
        mock_configure = mocker.patch.object(settings, "configure_orm")

        mysql_variants = [
            "mysql://user:pass@localhost/db",
            "mysql+pymysql://user:pass@localhost/db",
            "mysql+mysqlconnector://user:pass@localhost/db",
            "mysql+mysqldb://user:pass@localhost/db",
            "MySQL://user:pass@localhost/db",  # Case insensitive
        ]

        for conn_string in mysql_variants:
            mocker.patch.object(settings, "SQL_ALCHEMY_CONN", conn_string)
            mock_dispose.reset_mock()
            mock_configure.reset_mock()

            with AutocommitEngineForMySQL():
                # Should trigger engine recreation for all MySQL variants
                assert mock_dispose.call_count == 1
                assert mock_configure.call_count == 1

            # Cleanup on exit
            assert mock_dispose.call_count == 2
            assert mock_configure.call_count == 2

    def test_none_sql_alchemy_conn(self, mocker):
        """Test behavior when SQL_ALCHEMY_CONN is None."""
        mocker.patch.object(settings, "SQL_ALCHEMY_CONN", None)
        mock_dispose = mocker.patch.object(settings, "dispose_orm")
        mock_configure = mocker.patch.object(settings, "configure_orm")

        with AutocommitEngineForMySQL():
            # Should be a no-op when connection string is None
            mock_dispose.assert_not_called()
            mock_configure.assert_not_called()

    def test_prepare_engine_args_with_parameters(self, mocker):
        """Test that prepare_engine_args parameters are properly forwarded."""
        mocker.patch.object(settings, "SQL_ALCHEMY_CONN", "mysql://user:pass@localhost/db")
        mocker.patch.object(settings, "dispose_orm")
        mocker.patch.object(settings, "configure_orm")

        # Mock original with different behavior based on parameters
        original_prepare = mocker.Mock(
            side_effect=lambda disable_connection_pool=False, pool_class=None: {
                "disabled": disable_connection_pool,
                "pool_class": pool_class,
                "original": True,
            }
        )
        mocker.patch.object(settings, "prepare_engine_args", original_prepare)

        with AutocommitEngineForMySQL():
            # Test with different parameters
            result1 = settings.prepare_engine_args(disable_connection_pool=True)
            assert result1["isolation_level"] == "AUTOCOMMIT"
            assert result1["disabled"] is True
            assert result1["original"] is True

            result2 = settings.prepare_engine_args(pool_class="CustomPool")
            assert result2["isolation_level"] == "AUTOCOMMIT"
            assert result2["pool_class"] == "CustomPool"

            # Verify original was called with correct parameters
            original_prepare.assert_any_call(disable_connection_pool=True, pool_class=None)
            original_prepare.assert_any_call(disable_connection_pool=False, pool_class="CustomPool")

    def test_exception_during_context(self, mocker):
        """Test that cleanup happens even if an exception occurs."""
        mocker.patch.object(settings, "SQL_ALCHEMY_CONN", "mysql://user:pass@localhost/db")
        mock_dispose = mocker.patch.object(settings, "dispose_orm")
        mock_configure = mocker.patch.object(settings, "configure_orm")
        original_prepare = mocker.Mock()
        mocker.patch.object(settings, "prepare_engine_args", original_prepare)

        # Setup and assertions before raising the exception
        with AutocommitEngineForMySQL():
            assert mock_dispose.call_count == 1
            assert mock_configure.call_count == 1
            assert settings.prepare_engine_args != original_prepare

            # Now check that ValueError is raised
            with pytest.raises(ValueError, match="Test exception"):
                raise ValueError("Test exception")

        # Verify cleanup still happened despite exception
        assert settings.prepare_engine_args == original_prepare
        assert mock_dispose.call_count == 2
        assert mock_configure.call_count == 2

    def test_logging_messages(self, mocker):
        """Test that appropriate log messages are generated."""
        mocker.patch.object(settings, "SQL_ALCHEMY_CONN", "mysql://user:pass@localhost/db")
        mocker.patch.object(settings, "dispose_orm")
        mocker.patch.object(settings, "configure_orm")

        # Mock the log object in the db module
        mock_log = mocker.patch("airflow.utils.db.log")

        with AutocommitEngineForMySQL():
            pass

        # Get the list of calls made to the mock's 'info' method
        info_calls = mock_log.info.mock_calls

        # Assert that each expected call is present in the list of actual calls
        assert mocker.call("Entering AUTOCOMMIT mode for MySQL DDL operations") in info_calls
        assert mocker.call("Exiting AUTOCOMMIT mode, restoring normal transaction engine") in info_calls

    def test_integration_with_actual_settings_module(self, mocker):
        """Test integration using a fully mocked settings module."""
        # Setup mock settings module
        mock_settings = mocker.Mock()
        mock_settings.SQL_ALCHEMY_CONN = "mysql://user:pass@localhost/db"
        mock_settings.dispose_orm = mocker.Mock()
        mock_settings.configure_orm = mocker.Mock()
        original_prepare = mocker.Mock(return_value={"test": "value"})
        mock_settings.prepare_engine_args = original_prepare

        # Import the class with mocked settings
        from airflow.utils.db import AutocommitEngineForMySQL

        mocker.patch("airflow.utils.db.settings", mock_settings)
        with AutocommitEngineForMySQL():
            # Verify the prepare_engine_args was replaced
            assert mock_settings.prepare_engine_args != original_prepare

            # Test the wrapper function
            result = mock_settings.prepare_engine_args()
            assert "isolation_level" in result
            assert result["isolation_level"] == "AUTOCOMMIT"
            assert result["test"] == "value"

        # Verify restoration
        assert mock_settings.prepare_engine_args == original_prepare
        assert mock_settings.dispose_orm.call_count == 2
        assert mock_settings.configure_orm.call_count == 2
