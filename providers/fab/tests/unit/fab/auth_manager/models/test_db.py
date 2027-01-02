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

import re
from unittest import mock

import pytest
import sqlalchemy as sa
from alembic import command
from alembic.autogenerate import compare_metadata
from alembic.migration import MigrationContext
from sqlalchemy import MetaData

import airflow.providers.fab as provider_fab
from airflow import settings
from airflow.settings import engine
from airflow.utils.db import (
    compare_server_default,
    compare_type,
)

from tests_common.test_utils.version_compat import AIRFLOW_V_3_2_PLUS

pytestmark = [pytest.mark.db_test]


def _email_unique_constraint_names(bind) -> list[str]:
    return sorted(
        uq["name"]
        for uq in sa.inspect(bind).get_unique_constraints("ab_register_user")
        if "email" in uq["column_names"]
    )


def _get_role_grants(bind) -> set[tuple[str, str, str]]:
    """Return every (role, resource, action) row of ab_permission_view_role."""
    return {
        (role, resource, action)
        for role, resource, action in bind.execute(
            sa.text(
                "SELECT r.name, v.name, p.name FROM ab_permission_view_role pvr "
                "JOIN ab_role r ON r.id = pvr.role_id "
                "JOIN ab_permission_view pv ON pv.id = pvr.permission_view_id "
                "JOIN ab_permission p ON p.id = pv.permission_id "
                "JOIN ab_view_menu v ON v.id = pv.view_menu_id"
            )
        )
    }


try:
    from airflow.providers.fab.auth_manager.models.db import FABDBManager

    class TestFABDBManager:
        def setup_method(self):
            self.providers_dir: str = provider_fab.__path__[0]

        def test_version_table_name_set(self, session):
            assert FABDBManager(session=session).version_table_name == "alembic_version_fab"

        def test_migration_dir_set(self, session):
            assert FABDBManager(session=session).migration_dir == f"{self.providers_dir}/migrations"

        def test_alembic_file_set(self, session):
            assert FABDBManager(session=session).alembic_file == f"{self.providers_dir}/alembic.ini"

        def test_supports_table_dropping_set(self, session):
            assert FABDBManager(session=session).supports_table_dropping is True

        def test_database_schema_and_sqlalchemy_model_are_in_sync(self, session):
            def include_object(_, name, type_, *args):
                if type_ == "table" and name not in FABDBManager(session=session).metadata.tables:
                    return False
                return True

            all_meta_data = MetaData()
            for table_name, table in FABDBManager(session=session).metadata.tables.items():
                all_meta_data._add_table(table_name, table.schema, table)
            # create diff between database schema and SQLAlchemy model
            mctx = MigrationContext.configure(
                engine.connect(),
                opts={
                    "compare_type": compare_type,
                    "compare_server_default": compare_server_default,
                    "include_object": include_object,
                },
            )
            diff = compare_metadata(mctx, all_meta_data)
            ignores = [
                # These are conditionally added in ORM by the event listener
                lambda t: t[0] == "remove_index" and t[1].name == "idx_ab_register_user_username",
                lambda t: t[0] == "remove_index" and t[1].name == "idx_ab_user_username",
                lambda t: t[0] == "add_index" and t[1].name == "idx_ab_register_user_username",
                lambda t: t[0] == "add_index" and t[1].name == "idx_ab_user_username",
            ]
            for ignore in ignores:
                diff = [d for d in diff if not ignore(d)]

            assert not diff, "Database schema and SQLAlchemy model are not in sync: " + str(diff)

        @mock.patch("airflow.providers.fab.auth_manager.models.db._offline_migration")
        def test_downgrade_sql_no_from(self, mock_om, session, caplog):
            FABDBManager(session=session).downgrade(to_revision="abc", show_sql_only=True, from_revision=None)
            actual = mock_om.call_args.kwargs["revision"]
            assert re.match(r"[a-z0-9]+:abc", actual) is not None

        @mock.patch("airflow.providers.fab.auth_manager.models.db._offline_migration")
        def test_downgrade_sql_with_from(self, mock_om, session):
            FABDBManager(session=session).downgrade(
                to_revision="abc", show_sql_only=True, from_revision="123"
            )
            actual = mock_om.call_args.kwargs["revision"]
            assert actual == "123:abc"

        @mock.patch("alembic.command.downgrade")
        def test_downgrade_invalid_combo(self, mock_om, session):
            """can't combine `sql=False` and `from_revision`"""
            with pytest.raises(ValueError, match="can't be combined"):
                FABDBManager(session=session).downgrade(to_revision="abc", from_revision="123")

        @mock.patch("alembic.command.downgrade")
        def test_downgrade_with_from(self, mock_om, session):
            FABDBManager(session=session).downgrade(to_revision="abc")
            actual = mock_om.call_args.kwargs["revision"]
            assert actual == "abc"

        @mock.patch.object(FABDBManager, "get_current_revision")
        def test_sqlite_offline_upgrade_raises_with_revision(self, mock_gcr, session):
            with mock.patch(
                "airflow.providers.fab.auth_manager.models.db.settings.SQL_ALCHEMY_CONN",
                "sqlite:////tmp/fab-test.db",
            ):
                with pytest.raises(SystemExit, match="Offline migration not supported for SQLite"):
                    FABDBManager(session).upgradedb(from_revision=None, to_revision=None, show_sql_only=True)

        @pytest.mark.parametrize(
            ("direction", "revision_range", "expected_statements"),
            [
                (
                    "upgrade",
                    "6709f7a774b9:02ca36b0235b",
                    (
                        "CREATE PROCEDURE CreateIdxPermissionViewId()",
                        "CREATE PROCEDURE CreateIdxRoleId()",
                        "CREATE PROCEDURE DropEmailUqIfExists()",
                        "UPDATE alembic_version_fab SET version_num='02ca36b0235b'",
                    ),
                ),
                (
                    "upgrade",
                    "20f2f9e27083:1c043c8da0f3",
                    (
                        "DELETE FROM ab_permission_view_role",
                        "ab_role.name IN ('Viewer', 'User', 'Op')",
                        "ab_view_menu.name = 'Audit Logs'",
                        "UPDATE alembic_version_fab SET version_num='1c043c8da0f3'",
                    ),
                ),
                (
                    "downgrade",
                    "02ca36b0235b:6709f7a774b9",
                    (
                        "CREATE PROCEDURE DropUniqueIfExists()",
                        "CREATE PROCEDURE DropIndexIfExists()",
                        "UPDATE alembic_version_fab SET version_num='6709f7a774b9'",
                    ),
                ),
            ],
        )
        @mock.patch("airflow.settings.SQL_ALCHEMY_CONN", "mysql+pymysql://user:pass@host/airflow")
        def test_offline_mysql_sql_generation(
            self, session, capsys, direction, revision_range, expected_statements
        ):
            # Offline mode hands the migration a MockConnection rather than None, so every
            # introspection has to be gated on the context's as_sql flag or it raises
            # NoInspectionAvailable and no script is produced at all. The version stamp is
            # emitted last, so asserting it proves the whole revision ran.
            config = FABDBManager(session=session).get_alembic_config()

            getattr(command, direction)(config, revision_range, sql=True)

            script = capsys.readouterr().out
            for statement in expected_statements:
                assert statement in script

        @mock.patch("alembic.command.upgrade")
        @mock.patch.object(FABDBManager, "create_db_from_orm")
        @mock.patch.object(FABDBManager, "_has_existing_manager_tables", return_value=False)
        @mock.patch.object(FABDBManager, "get_current_revision", return_value=None)
        def test_upgradedb_empty_db_without_migration_files_uses_create_db_from_orm(
            self,
            mock_get_current_revision,
            mock_has_existing_manager_tables,
            mock_create_db_from_orm,
            mock_upgrade,
            session,
        ):
            FABDBManager(session).upgradedb()

            mock_has_existing_manager_tables.assert_called_once()
            mock_create_db_from_orm.assert_called_once()
            mock_upgrade.assert_not_called()
            mock_get_current_revision.assert_called_once()

        @mock.patch("alembic.command.upgrade")
        @mock.patch("alembic.command.stamp")
        @mock.patch.object(FABDBManager, "get_script_object")
        @mock.patch.object(FABDBManager, "get_alembic_config", return_value=object())
        @mock.patch.object(FABDBManager, "create_db_from_orm")
        @mock.patch.object(FABDBManager, "_has_existing_manager_tables", return_value=True)
        @mock.patch.object(FABDBManager, "get_current_revision", return_value=None)
        def test_upgradedb_existing_tables_without_version_stamps_base_then_runs_migrations(
            self,
            mock_get_current_revision,
            mock_has_existing_manager_tables,
            mock_create_db_from_orm,
            mock_get_alembic_config,
            mock_get_script_object,
            mock_stamp,
            mock_upgrade,
            session,
        ):
            base_revision = mock.Mock(revision="base-revision", down_revision=None)
            mock_get_script_object.return_value.walk_revisions.return_value = [
                mock.Mock(revision="head-revision", down_revision="base-revision"),
                base_revision,
            ]

            FABDBManager(session).upgradedb()

            mock_has_existing_manager_tables.assert_called_once()
            mock_create_db_from_orm.assert_not_called()
            mock_stamp.assert_called_once_with(mock_get_alembic_config.return_value, "base-revision")
            mock_upgrade.assert_called_once_with(mock_get_alembic_config.return_value, revision="heads")
            mock_get_current_revision.assert_called_once()

        @mock.patch("alembic.command.upgrade")
        @mock.patch.object(FABDBManager, "create_db_from_orm")
        @mock.patch.object(FABDBManager, "get_current_revision", return_value=None)
        @mock.patch.object(FABDBManager, "get_alembic_config", return_value=object())
        def test_upgradedb_empty_db_with_use_migration_files_runs_alembic_upgrade(
            self,
            mock_get_alembic_config,
            mock_get_current_revision,
            mock_create_db_from_orm,
            mock_upgrade,
            session,
        ):
            FABDBManager(session).upgradedb(use_migration_files=True)

            mock_create_db_from_orm.assert_not_called()
            mock_get_current_revision.assert_called_once()
            mock_get_alembic_config.assert_called_once()
            mock_upgrade.assert_called_once_with(mock_get_alembic_config.return_value, revision="heads")

        @mock.patch("airflow.utils.db_manager.inspect")
        @mock.patch.object(FABDBManager, "metadata")
        @mock.patch("airflow.providers.fab.auth_manager.models.db._get_flask_db")
        def test_drop_tables(self, mock__get_flask_db, mock_metadata, mock_inspect, session):
            manager = FABDBManager(session)
            connection = mock.MagicMock()
            db = mock.MagicMock()
            mock__get_flask_db.return_value = db, mock.MagicMock()
            manager.drop_tables(connection)
            db.drop_all.assert_called_once_with()
            mock_metadata.drop_all.assert_called_once_with(connection)

        @pytest.mark.parametrize("skip_init", [True, False])
        @mock.patch.object(FABDBManager, "drop_tables")
        @mock.patch.object(FABDBManager, "initdb")
        @mock.patch("airflow.utils.db.create_global_lock", new=mock.MagicMock)
        def test_resetdb(self, mock_initdb, mock_drop_tables, session, skip_init):
            manager = FABDBManager(session)
            manager.resetdb(skip_init=skip_init)
            mock_drop_tables.assert_called_once()
            if skip_init:
                mock_initdb.assert_not_called()
            else:
                mock_initdb.assert_called_once()

        @pytest.mark.skipif(
            not AIRFLOW_V_3_2_PLUS, reason="Test DB has FAB migrations applied only on Airflow 3.2+"
        )
        def test_upgradedb_removes_permissions_withdrawn_from_default_roles(
            self, session, minimal_app_for_auth_api
        ):
            audit_logs = [("can_read", "Audit Logs"), ("menu_access", "Audit Logs")]
            plugins = [("can_read", "Plugins"), ("menu_access", "Plugins")]
            configurations = [("can_read", "Configurations")]
            withdrawn = {
                "Viewer": audit_logs + plugins + configurations,
                "User": audit_logs + plugins + configurations,
                "Op": audit_logs,
            }
            # Grants on the same permissions that the migration must leave alone: Op's own
            # Plugins/Configurations, Admin, and a custom role an Admin set up on purpose.
            kept = {
                "Op": plugins + configurations,
                "Admin": audit_logs + plugins + configurations,
                "Auditor": audit_logs + plugins + configurations,
            }
            expected_removed = {
                (role_name, resource, action)
                for role_name, perms in withdrawn.items()
                for action, resource in perms
            }
            manager = FABDBManager(session=session)
            original_revision = manager.get_current_revision()

            with minimal_app_for_auth_api.app_context():
                security_manager = minimal_app_for_auth_api.appbuilder.sm
                try:
                    manager.downgrade(to_revision="20f2f9e27083")
                    security_manager.bulk_sync_roles(
                        {"role": role_name, "perms": withdrawn.get(role_name, []) + kept.get(role_name, [])}
                        for role_name in ("Viewer", "User", "Op", "Admin", "Auditor")
                    )
                    with engine.connect() as conn:
                        before = _get_role_grants(conn)
                    assert expected_removed <= before

                    manager.upgradedb(to_revision="1c043c8da0f3")

                    with engine.connect() as conn:
                        after = _get_role_grants(conn)
                    assert before - after == expected_removed
                    assert after <= before
                finally:
                    security_manager.session.expire_all()
                    for role_name, perms in withdrawn.items():
                        if role := security_manager.find_role(role_name):
                            for action, resource in perms:
                                if perm := security_manager.get_permission(action, resource):
                                    security_manager.remove_permission_from_role(role, perm)
                    if security_manager.find_role("Auditor"):
                        security_manager.delete_role("Auditor")
                    current_revision = manager.get_current_revision()
                    if original_revision and current_revision != original_revision:
                        manager.upgradedb(to_revision=original_revision)

        @pytest.mark.backend("mysql")
        def test_upgradedb_mysql_keeps_permission_view_role_indexes_after_fk_recreation(self, session):
            manager = FABDBManager(session=session)
            original_revision = manager.get_current_revision()

            try:
                manager.downgrade(to_revision="6709f7a774b9")
                manager.upgradedb(to_revision="02ca36b0235b")

                index_names = {
                    index["name"] for index in sa.inspect(engine).get_indexes("ab_permission_view_role")
                }

                assert "idx_permission_view_id" in index_names
                assert "idx_role_id" in index_names
            finally:
                current_revision = manager.get_current_revision()
                if original_revision and current_revision != original_revision:
                    manager.upgradedb(to_revision=original_revision)

        @pytest.mark.backend("mysql")
        def test_upgradedb_mysql_succeeds_with_implicit_fk_names(self, session):
            # Legacy MySQL DBs carry FKs auto-named like ``<table>_ibfk_N`` rather than the
            # naming-convention names ``batch_op.f()`` produces. The upgrade must resolve the
            # live FK names via introspection so the drops issue the correct identifiers.
            manager = FABDBManager(session=session)
            original_revision = manager.get_current_revision()

            try:
                manager.downgrade(to_revision="6709f7a774b9")

                replacements = {
                    "ab_permission_view_role": [
                        ("permission_view_id", "ab_permission_view", "id"),
                        ("role_id", "ab_role", "id"),
                    ],
                    "ab_user_role": [
                        ("user_id", "ab_user", "id"),
                        ("role_id", "ab_role", "id"),
                    ],
                }
                with engine.begin() as conn:
                    for table_name, fks in replacements.items():
                        for fk in sa.inspect(conn).get_foreign_keys(table_name):
                            if fk["name"]:
                                conn.execute(
                                    sa.text(f"ALTER TABLE `{table_name}` DROP FOREIGN KEY `{fk['name']}`")
                                )
                        for column, ref_table, ref_column in fks:
                            conn.execute(
                                sa.text(
                                    f"ALTER TABLE `{table_name}` "
                                    f"ADD FOREIGN KEY (`{column}`) "
                                    f"REFERENCES `{ref_table}` (`{ref_column}`) ON DELETE CASCADE"
                                )
                            )

                implicit_fk_names = {
                    fk["name"] for fk in sa.inspect(engine).get_foreign_keys("ab_permission_view_role")
                }
                assert any(name and "_ibfk_" in name for name in implicit_fk_names)

                manager.upgradedb(to_revision="02ca36b0235b")

                pvr_fk_names = {
                    fk["name"] for fk in sa.inspect(engine).get_foreign_keys("ab_permission_view_role")
                }
                user_role_fk_names = {
                    fk["name"] for fk in sa.inspect(engine).get_foreign_keys("ab_user_role")
                }
                assert "ab_permission_view_role_role_id_fkey" in pvr_fk_names
                assert "ab_permission_view_role_permission_view_id_fkey" in pvr_fk_names
                assert "ab_user_role_role_id_fkey" in user_role_fk_names
                assert "ab_user_role_user_id_fkey" in user_role_fk_names
            finally:
                current_revision = manager.get_current_revision()
                if original_revision and current_revision != original_revision:
                    manager.upgradedb(to_revision=original_revision)

        @pytest.mark.backend("mysql")
        def test_upgradedb_and_downgrade_mysql_run_under_pymysql(self, session):
            # pymysql leaves CLIENT_MULTI_STATEMENTS off (mysqlclient, which CI uses, turns it
            # on), so the server rejects any revision that packs several statements into one
            # op.execute(). Drive the revision over a pymysql connection to keep it split.
            pytest.importorskip("pymysql")

            manager = FABDBManager(session=session)
            original_revision = manager.get_current_revision()
            pymysql_url = sa.engine.make_url(settings.SQL_ALCHEMY_CONN).set(drivername="mysql+pymysql")
            pymysql_engine = sa.create_engine(pymysql_url)

            try:
                manager.downgrade(to_revision="6709f7a774b9")

                # An Airflow 2.x database reaches this revision with FAB's own unique index on
                # email, named after the column. That is what the revision has to find and drop.
                with pymysql_engine.begin() as setup:
                    for name in _email_unique_constraint_names(setup):
                        setup.execute(sa.text(f"ALTER TABLE `ab_register_user` DROP INDEX `{name}`"))
                    setup.execute(sa.text("ALTER TABLE `ab_register_user` ADD UNIQUE KEY `email` (`email`)"))

                config = manager.get_alembic_config()
                with pymysql_engine.connect() as connection:
                    config.attributes["connection"] = connection
                    assert connection.dialect.driver == "pymysql"

                    command.upgrade(config, revision="02ca36b0235b")
                    assert _email_unique_constraint_names(connection) == ["ab_register_user_email_uq"]

                    command.downgrade(config, revision="6709f7a774b9")
                    assert _email_unique_constraint_names(connection) == []
                    index_names = {
                        index["name"]
                        for index in sa.inspect(connection).get_indexes("ab_permission_view_role")
                    }
                    assert "idx_permission_view_id" not in index_names
                    assert "idx_role_id" not in index_names

                    # The downgrade left no unique constraint on email at all, so this second
                    # upgrade runs the drops against objects that are already gone — the state a
                    # database is in after the revision failed part-way through.
                    command.upgrade(config, revision="02ca36b0235b")
                    assert _email_unique_constraint_names(connection) == ["ab_register_user_email_uq"]
            finally:
                pymysql_engine.dispose()
                current_revision = manager.get_current_revision()
                if original_revision and current_revision != original_revision:
                    manager.upgradedb(to_revision=original_revision)

except ModuleNotFoundError:
    pass
