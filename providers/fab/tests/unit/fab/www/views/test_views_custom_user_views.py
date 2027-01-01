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

from datetime import datetime, timedelta
from unittest import mock

import pytest
from cachetools import TTLCache
from flask.sessions import SecureCookieSessionInterface
from flask_login import current_user
from sqlalchemy import delete, event, func, select
from sqlalchemy.exc import OperationalError

from airflow.api_fastapi.app import get_auth_manager
from airflow.providers.fab.auth_manager.fab_auth_manager import FabAuthManager
from airflow.providers.fab.www import app as application
from airflow.providers.fab.www.security import permissions

from tests_common.test_utils.config import conf_vars
from unit.fab.auth_manager.test_utils import (
    create_user,
    delete_role,
    delete_user,
)
from unit.fab.utils import check_content_in_response, check_content_not_in_response, client_with_login

pytestmark = pytest.mark.db_test

PERMISSIONS_TESTS_PARAMS = [
    (
        "/resetpassword/form?pk={user.id}",
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_PASSWORD),
        "Reset Password Form",
    ),
    (
        "/resetmypassword/form",
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_MY_PASSWORD),
        "Reset Password Form",
    ),
    (
        "/users/userinfo/",
        (permissions.ACTION_CAN_READ, permissions.RESOURCE_MY_PROFILE),
        "Your user information",
    ),
    ("/userinfoeditview/form", (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_MY_PROFILE), "Edit User"),
    ("/users/add", (permissions.ACTION_CAN_CREATE, permissions.RESOURCE_USER), "Add User"),
    ("/users/list/", (permissions.ACTION_CAN_READ, permissions.RESOURCE_USER), "List Users"),
    ("/users/show/{user.id}", (permissions.ACTION_CAN_READ, permissions.RESOURCE_USER), "Show User"),
    ("/users/edit/{user.id}", (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_USER), "Edit User"),
]


def delete_roles(app):
    for role_name in ["role_edit_one_dag"]:
        delete_role(app, role_name)


@pytest.fixture
def app():
    with conf_vars(
        {
            (
                "core",
                "auth_manager",
            ): "airflow.providers.fab.auth_manager.fab_auth_manager.FabAuthManager",
        }
    ):
        app = application.create_app(enable_plugins=False)
        app.config["WTF_CSRF_ENABLED"] = False
        try:
            yield app
        finally:
            # flask_sqlalchemy creates a per-app engine in init_app(); a
            # function-scoped app fixture without disposal would leak that
            # engine's connection pool every test.
            with app.app_context():
                for fab_engine in app.extensions["sqlalchemy"].engines.values():
                    fab_engine.dispose()


@pytest.fixture
def client(app):
    return app.test_client()


class TestSecurity:
    @pytest.fixture(autouse=True)
    def app_context(self, app):
        with app.app_context():
            delete_roles(app)
            yield
            delete_user(app, "no_access")
            delete_user(app, "has_access")
            delete_user(app, "test_new_user")

    @pytest.mark.parametrize(("url", "_", "expected_text"), PERMISSIONS_TESTS_PARAMS)
    def test_user_model_view_without_access(self, url, expected_text, _, app, client):
        user_without_access = create_user(
            app,
            username="no_access",
            role_name="role_no_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
            ],
        )
        client = client_with_login(
            app,
            username="no_access",
            password="no_access",
        )
        response = client.get(url.replace("{user.id}", str(user_without_access.id)), follow_redirects=False)
        assert response.status_code == 302
        assert response.location.startswith("/login/")

    @pytest.mark.parametrize(("url", "permission", "expected_text"), PERMISSIONS_TESTS_PARAMS)
    def test_user_model_view_with_access(self, url, permission, expected_text, app, client):
        user_with_access = create_user(
            app,
            username="has_access",
            role_name="role_has_access",
            permissions=[(permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE), permission],
        )

        client = client_with_login(
            app,
            username="has_access",
            password="has_access",
        )
        response = client.get(url.replace("{user.id}", str(user_with_access.id)), follow_redirects=True)
        check_content_in_response(expected_text, response)

    def test_user_edit_view_shows_reset_password_action_with_access(self, app, client):
        # Visibility of the action link is gated on "read" access to Users (the same
        # rule the Show User view relies on); "read" on Passwords is what's required to
        # actually perform the reset once the link is followed.
        user_with_access = create_user(
            app,
            username="has_access",
            role_name="role_has_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_USER),
                (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_USER),
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_PASSWORD),
            ],
        )
        client = client_with_login(
            app,
            username="has_access",
            password="has_access",
        )
        response = client.get(f"/users/edit/{user_with_access.id}", follow_redirects=True)
        check_content_in_response("Reset Password", response)

        response = client.post(f"/users/action/resetpasswords/{user_with_access.id}", follow_redirects=False)
        assert response.status_code == 302
        assert "/resetpassword/form" in response.location

    def test_user_edit_view_hides_reset_password_action_without_access(self, app, client):
        # No "read" access to Users means the action link is not visible, even though
        # the user can still reach the edit page via "edit" access to Users.
        user_with_access = create_user(
            app,
            username="has_access",
            role_name="role_has_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
                (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_USER),
            ],
        )
        client = client_with_login(
            app,
            username="has_access",
            password="has_access",
        )
        response = client.get(f"/users/edit/{user_with_access.id}", follow_redirects=True)
        check_content_not_in_response("Reset Password", response)

    def test_user_edit_view_shows_reset_password_action_without_passwords_read_access(self, app, client):
        # The link's visibility follows "read" on Users, not "read" on Passwords, so a user
        # without the latter still sees the link, while following it is refused.
        user_with_access = create_user(
            app,
            username="has_access",
            role_name="role_has_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_USER),
                (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_USER),
            ],
        )
        client = client_with_login(
            app,
            username="has_access",
            password="has_access",
        )
        response = client.get(f"/users/edit/{user_with_access.id}", follow_redirects=True)
        check_content_in_response("Reset Password", response)

        response = client.post(f"/users/action/resetpasswords/{user_with_access.id}", follow_redirects=False)
        assert response.status_code == 302
        assert "resetpassword" not in response.location

    def test_user_model_view_without_delete_access(self, app, client):
        user_to_delete = create_user(
            app,
            username="user_to_delete",
            role_name="user_to_delete",
        )

        create_user(
            app,
            username="no_access",
            role_name="role_no_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
            ],
        )

        client = client_with_login(
            app,
            username="no_access",
            password="no_access",
        )

        response = client.post(f"/users/delete/{user_to_delete.id}", follow_redirects=False)
        assert response.status_code == 302
        assert response.location.startswith("/login/")
        assert bool(get_auth_manager().security_manager.get_user_by_id(user_to_delete.id)) is True

    def test_user_model_view_with_delete_access(self, app, client):
        user_to_delete = create_user(
            app,
            username="user_to_delete",
            role_name="user_to_delete",
        )

        create_user(
            app,
            username="has_access",
            role_name="role_has_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
                (permissions.ACTION_CAN_DELETE, permissions.RESOURCE_USER),
            ],
        )

        client = client_with_login(
            app,
            username="has_access",
            password="has_access",
        )

        client.post(f"/users/delete/{user_to_delete.id}", follow_redirects=False)
        assert bool(get_auth_manager().security_manager.get_user_by_id(user_to_delete.id)) is False

    def test_user_creation_without_role_shows_validation_error(self, app, client):
        """Regression test for https://github.com/apache/airflow/issues/59963"""
        create_user(
            app,
            username="has_access",
            role_name="role_has_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
                (permissions.ACTION_CAN_CREATE, permissions.RESOURCE_USER),
            ],
        )

        client = client_with_login(
            app,
            username="has_access",
            password="has_access",
        )

        response = client.post(
            "/users/add",
            data={
                "first_name": "Test",
                "last_name": "User",
                "username": "test_new_user",
                "email": "test_new_user@example.com",
                "password": "test_password",
                "conf_password": "test_password",
                "active": "y",
            },
            follow_redirects=True,
        )

        assert response.status_code == 200
        check_content_in_response("This field is required", response)

    @pytest.mark.parametrize(
        ("action", "error"),
        [
            pytest.param("edit", "is not active", id="deactivate"),
            pytest.param("delete", "not found", id="delete"),
        ],
    )
    @mock.patch.object(FabAuthManager, "cache", new_callable=lambda: TTLCache(maxsize=8, ttl=60))
    def test_user_change_ends_tokens_cached_before_it(self, cache, action, error, app):
        create_user(
            app,
            username="has_access",
            role_name="role_has_access",
            permissions=[
                (permissions.ACTION_CAN_READ, permissions.RESOURCE_WEBSITE),
                (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_USER),
                (permissions.ACTION_CAN_DELETE, permissions.RESOURCE_USER),
            ],
        )
        user = create_user(app, username="test_new_user", role_name="role_test_new_user")
        auth_manager = get_auth_manager()
        token = auth_manager.serialize_user(user)
        auth_manager.deserialize_user(token)
        assert user.id in cache
        client = client_with_login(app, username="has_access", password="has_access")

        if action == "edit":
            # The unchecked "active" box is left out of the form, which deactivates the user.
            client.post(
                f"/users/edit/{user.id}",
                data={
                    "first_name": user.first_name,
                    "last_name": user.last_name,
                    "username": user.username,
                    "email": user.email,
                    "roles": str(user.roles[0].id),
                },
            )
        else:
            client.post(f"/users/delete/{user.id}")

        with pytest.raises(ValueError, match=error):
            auth_manager.deserialize_user(token)


class TestPasswordChange:
    @pytest.fixture(autouse=True)
    def signed_in_client(self, app):
        # No app context is kept open for the requests: they would share ``g``, and with it the user.
        with app.app_context():
            self.other_user_id = create_user(app, username="test_new_user", role_name="role_test_new_user").id
            self.user_id = create_user(
                app,
                username="has_access",
                role_name="role_has_access",
                permissions=[
                    (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_MY_PASSWORD),
                    (permissions.ACTION_CAN_EDIT, permissions.RESOURCE_PASSWORD),
                ],
            ).id
        self.client = client_with_login(app, username="has_access", password="has_access")
        yield
        with app.app_context():
            delete_user(app, "has_access")
            delete_user(app, "test_new_user")

    def change_password(self, url: str):
        self.client.post(url, data={"password": "changed", "conf_password": "changed"})

    @pytest.mark.parametrize("url", ["/resetmypassword/form", "/resetpassword/form?pk={user_id}"])
    def test_own_password_change_continues_in_a_new_session(self, url):
        with self.client.session_transaction() as session:
            session["from_old_session"] = "value"

        with self.client:
            self.change_password(url.format(user_id=self.user_id))
            assert current_user.is_authenticated

        with self.client.session_transaction() as session:
            assert "from_old_session" not in session
        check_content_in_response("Password Changed", self.client.get("/login/"))

    def test_password_change_of_another_user_keeps_the_current_session(self):
        self.change_password(f"/resetpassword/form?pk={self.other_user_id}")

        # The login page redirects users who are signed in.
        assert self.client.get("/login/").status_code == 302


class TestResetUserSessions:
    @pytest.fixture(autouse=True)
    def app_context(self, app):
        self.app = app
        self.session = app.appbuilder.session
        self.security_manager = app.appbuilder.sm
        self.interface = app.session_interface
        self.model = self.interface.sql_session_model
        self.serializer = self.interface.serializer
        with app.app_context():
            self.session.execute(delete(self.model))
            self.session.commit()
            self.session.flush()
            self.user_1 = create_user(
                app,
                username="user_to_delete_1",
                role_name="user_to_delete",
            )
            self.user_2 = create_user(
                app,
                username="user_to_delete_2",
                role_name="user_to_delete",
            )
            self.session.commit()
            self.session.flush()
            yield
            delete_user(app, "user_to_delete_1")
            delete_user(app, "user_to_delete_2")

    def create_user_db_session(self, session_id: str, time_delta: timedelta, user_id: str | int):
        self.session.add(
            self.model(
                session_id=session_id,
                data=self.serializer.encode({"_user_id": user_id}),
                expiry=datetime.now() + time_delta,
            )
        )

    @pytest.mark.parametrize(
        ("time_delta", "user_sessions_deleted"),
        [
            pytest.param(timedelta(days=-1), True, id="Both expired"),
            pytest.param(timedelta(hours=1), True, id="Both fresh"),
            pytest.param(timedelta(days=1), True, id="Both future"),
        ],
    )
    def test_reset_user_sessions_delete(self, time_delta: timedelta, user_sessions_deleted: bool):
        self.create_user_db_session("session_id_1", time_delta, self.user_1.get_id())
        self.create_user_db_session("session_id_2", time_delta, self.user_2.get_id())
        self.session.commit()
        self.session.flush()
        assert self.session.scalar(select(func.count()).select_from(self.model)) == 2
        assert self.get_session_by_id("session_id_1") is not None
        assert self.get_session_by_id("session_id_2") is not None

        with self.app.app_context():
            self.security_manager.reset_password(self.user_1.id, "new_password")
        self.session.commit()
        self.session.flush()
        if user_sessions_deleted:
            assert self.session.scalar(select(func.count()).select_from(self.model)) == 1
            assert self.get_session_by_id("session_id_1") is None
        else:
            assert self.session.scalar(select(func.count()).select_from(self.model)) == 2
            assert self.get_session_by_id("session_id_1") is not None

    def test_reset_user_sessions_delete_legacy_integer_user_id(self):
        """Sessions written before ``get_id()`` returned a string stored an int."""
        self.create_user_db_session("session_id_1", timedelta(days=1), self.user_1.id)
        self.create_user_db_session("session_id_2", timedelta(days=1), self.user_2.id)
        self.session.commit()
        self.session.flush()

        with self.app.app_context():
            self.security_manager.reset_password(self.user_1.id, "new_password")
        self.session.commit()
        self.session.flush()

        assert self.get_session_by_id("session_id_1") is None
        assert self.get_session_by_id("session_id_2") is not None

    def test_reset_user_sessions_ignores_sessions_without_user_id(self):
        """A session row with no ``_user_id`` must not raise and must not be deleted."""
        self.session.add(
            self.model(
                session_id="session_id_anon",
                data=self.serializer.encode({}),
                expiry=datetime.now() + timedelta(days=1),
            )
        )
        self.session.commit()
        self.session.flush()

        with self.app.app_context():
            self.security_manager.reset_password(self.user_1.id, "new_password")
        self.session.commit()
        self.session.flush()

        assert self.get_session_by_id("session_id_anon") is not None

    def get_session_by_id(self, session_id: str):
        return self.session.scalar(select(self.model).where(self.model.session_id == session_id))

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.DATABASE_SESSION_SCAN_BATCH_SIZE", 2
    )
    def test_reset_user_sessions_delete_across_batches(self):
        """All of the user's sessions are deleted, however many rows the session table holds."""
        for i in range(3):
            self.create_user_db_session(f"user_1_session_{i}", timedelta(days=1), self.user_1.get_id())
            self.create_user_db_session(f"user_2_session_{i}", timedelta(days=1), self.user_2.get_id())
        self.session.commit()
        self.session.flush()
        assert self.session.scalar(select(func.count()).select_from(self.model)) == 6

        with self.app.app_context():
            self.security_manager.reset_password(self.user_1.id, "new_password")
        self.session.commit()
        self.session.flush()

        for i in range(3):
            assert self.get_session_by_id(f"user_1_session_{i}") is None
            assert self.get_session_by_id(f"user_2_session_{i}") is not None

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.DATABASE_SESSION_DELETE_BATCH_SIZE", 2
    )
    def test_reset_user_sessions_deletes_in_batches_below_the_parameter_limit(self):
        """Each delete binds at most DATABASE_SESSION_DELETE_BATCH_SIZE ids, below SQLite's old 999 limit."""
        for i in range(5):
            self.create_user_db_session(f"user_1_session_{i}", timedelta(days=1), self.user_1.get_id())
        self.session.commit()
        deletes: list[int] = []

        def record(conn, cursor, statement, parameters, context, executemany):
            if statement.lstrip().upper().startswith("DELETE FROM SESSION"):
                deletes.append(len(parameters))

        engine = self.session.get_bind()
        event.listen(engine, "before_cursor_execute", record)
        try:
            with self.app.app_context():
                assert self.security_manager.reset_password(self.user_1.id, "new_password")
        finally:
            event.remove(engine, "before_cursor_execute", record)
        self.session.commit()

        assert deletes == [2, 2, 1]
        for i in range(5):
            assert self.get_session_by_id(f"user_1_session_{i}") is None

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.DATABASE_SESSION_SCAN_BATCH_SIZE", 2
    )
    def test_reset_user_sessions_deletes_only_after_reading_the_table(self):
        """The session table is read without writing to it, so no write lock is held while it is read."""
        for i in range(3):
            self.create_user_db_session(f"user_1_session_{i}", timedelta(days=1), self.user_1.get_id())
            self.create_user_db_session(f"user_2_session_{i}", timedelta(days=1), self.user_2.get_id())
        self.session.commit()
        statements: list[str] = []

        def record(conn, cursor, statement, parameters, context, executemany):
            statements.append(" ".join(statement.split()).upper())

        engine = self.session.get_bind()
        event.listen(engine, "before_cursor_execute", record)
        try:
            with self.app.app_context():
                assert self.security_manager.reset_password(self.user_1.id, "new_password")
        finally:
            event.remove(engine, "before_cursor_execute", record)
        self.session.commit()

        session_reads = [
            i for i, stmt in enumerate(statements) if stmt.startswith("SELECT") and "FROM SESSION" in stmt
        ]
        session_deletes = [i for i, stmt in enumerate(statements) if stmt.startswith("DELETE FROM SESSION")]
        assert len(session_reads) > 1
        assert session_deletes
        assert max(session_reads) < min(session_deletes)
        for i in range(3):
            assert self.get_session_by_id(f"user_1_session_{i}") is None
            assert self.get_session_by_id(f"user_2_session_{i}") is not None

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.DATABASE_SESSION_SCAN_BATCH_SIZE", 1
    )
    @mock.patch("airflow.providers.fab.auth_manager.security_manager.override.log", autospec=True)
    def test_reset_user_sessions_database_failure_keeps_new_password(self, mock_log):
        """A database error part way through is logged, the reset succeeds and no deletion is kept."""
        for i in range(3):
            self.create_user_db_session(f"user_1_session_{i}", timedelta(days=1), self.user_1.get_id())
        self.session.commit()
        old_password = self.user_1.password
        original_execute = self.session.execute
        deletes = []

        def fail_on_second_delete(statement, *args, **kwargs):
            if getattr(statement, "is_delete", False):
                deletes.append(statement)
                if len(deletes) == 2:
                    raise OperationalError("DELETE", {}, Exception("database is locked"))
            return original_execute(statement, *args, **kwargs)

        with (
            mock.patch.object(self.session, "execute", autospec=True, side_effect=fail_on_second_delete),
            self.app.app_context(),
        ):
            assert self.security_manager.reset_password(self.user_1.id, "new_password") is True

        assert len(deletes) == 2
        mock_log.warning.assert_called_once_with(
            "Could not delete the database sessions of user %s", self.user_1.id, exc_info=True
        )
        self.session.expire_all()
        assert self.session.get(type(self.user_1), self.user_1.id).password != old_password
        for i in range(3):
            assert self.get_session_by_id(f"user_1_session_{i}") is not None

    def test_reset_user_sessions_other_failure_is_raised(self):
        """An error that is not a database error still reaches the caller."""
        self.create_user_db_session("user_1_session", timedelta(days=1), self.user_1.get_id())
        self.session.commit()
        old_password = self.user_1.password
        original_execute = self.session.execute
        deletes = []

        def fail_on_delete(statement, *args, **kwargs):
            if getattr(statement, "is_delete", False):
                deletes.append(statement)
                raise RuntimeError("delete failed")
            return original_execute(statement, *args, **kwargs)

        with (
            mock.patch.object(self.session, "execute", autospec=True, side_effect=fail_on_delete),
            self.app.app_context(),
            pytest.raises(RuntimeError, match="delete failed"),
        ):
            self.security_manager.reset_password(self.user_1.id, "new_password")
        self.session.rollback()

        assert len(deletes) == 1
        self.session.expire_all()
        assert self.session.get(type(self.user_1), self.user_1.id).password != old_password
        assert self.get_session_by_id("user_1_session") is not None

    def test_reset_user_sessions_skips_undecodable_rows(self):
        """A session row that cannot be decoded is left alone and does not stop the reset."""
        self.session.add(
            self.model(
                session_id="undecodable",
                data=b"not a serialized session",
                expiry=datetime.now() + timedelta(days=1),
            )
        )
        self.create_user_db_session("user_1_session", timedelta(days=1), self.user_1.get_id())
        self.session.commit()

        with self.app.app_context():
            self.security_manager.reset_password(self.user_1.id, "new_password")
        self.session.commit()

        assert self.get_session_by_id("user_1_session") is None
        assert self.get_session_by_id("undecodable") is not None

    @mock.patch(
        "airflow.providers.fab.auth_manager.security_manager.override.DATABASE_SESSION_SCAN_BATCH_SIZE", 1
    )
    def test_reset_user_sessions_scans_only_rows_present_at_start(self):
        """Rows added while the scan runs are outside the scanned id range, so the scan always ends."""
        self.create_user_db_session("user_1_session", timedelta(days=1), self.user_1.get_id())
        self.session.commit()
        interface = self.app.session_interface
        original_decode = interface.serializer.decode
        added = []

        def decode_and_add_row(data):
            if len(added) < 5:
                added.append(True)
                self.create_user_db_session(f"late_{len(added)}", timedelta(days=1), self.user_2.get_id())
                self.session.commit()
            return original_decode(data)

        with (
            mock.patch.object(interface.serializer, "decode", autospec=True, side_effect=decode_and_add_row),
            self.app.app_context(),
        ):
            self.security_manager.reset_password(self.user_1.id, "new_password")
        self.session.commit()

        assert self.get_session_by_id("user_1_session") is None
        # Only the row present when the scan started was decoded.
        assert len(added) == 1

    def test_reset_password_with_securecookie(self):
        """Sessions from before the reset end on their next request, whatever the session backend."""
        self.app.session_interface = SecureCookieSessionInterface()
        with self.app.app_context():
            assert self.security_manager.reset_password(self.user_1.id, "new_password")
