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

import re
import sys
from typing import TYPE_CHECKING, Any
from unittest import mock

import pytest
from sqlalchemy import inspect, select
from sqlalchemy.exc import IntegrityError, SQLAlchemyError
from sqlalchemy.orm import Session
from structlog.testing import capture_logs

from airflow.exceptions import AirflowException, AirflowNotFoundException
from airflow.models import Connection
from airflow.process_context import force_server_context
from airflow.sdk.exceptions import AirflowRuntimeError, ErrorType
from airflow.sdk.execution_time.comms import ErrorResponse
from airflow.secrets import BaseSecretsBackend
from airflow.secrets.cache import SecretCache
from airflow.secrets.metastore import MetastoreBackend
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import prohibit_commit

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_connections

if TYPE_CHECKING:
    from airflow.models.team import Team


class _SessionUnawareMetastoreBackend(MetastoreBackend):
    def get_connection(self, conn_id: str, team_name: str | None = None) -> Connection | None:  # type: ignore[override]
        return Connection(conn_id=conn_id, conn_type="http")


class _CustomKwargsSecretsBackend(BaseSecretsBackend):
    def __init__(self):
        super().__init__()
        self.received_kwargs: dict[str, Any] = {}

    def get_connection(self, conn_id: str, team_name: str | None = None, **kwargs: Any) -> Connection | None:
        self.received_kwargs = {"team_name": team_name, **kwargs}
        return Connection(conn_id=conn_id, conn_type="http")


class TestConnection:
    @pytest.fixture(autouse=True)
    def clear_fernet_cache(self):
        """Clear the fernet cache before each test to avoid encryption issues."""
        from airflow.crypto import get_fernet

        get_fernet.cache_clear()
        yield
        get_fernet.cache_clear()

    @pytest.mark.parametrize(
        (
            "uri",
            "expected_conn_type",
            "expected_host",
            "expected_login",
            "expected_password",
            "expected_port",
            "expected_schema",
            "expected_extra_dict",
            "expected_exception_message",
        ),
        [
            (
                "type://user:pass@host:100/schema",
                "type",
                "host",
                "user",
                "pass",
                100,
                "schema",
                {},
                None,
            ),
            (
                "type://user:pass@host/schema",
                "type",
                "host",
                "user",
                "pass",
                None,
                "schema",
                {},
                None,
            ),
            (
                "type://user:pass@host/schema?param1=val1&param2=val2",
                "type",
                "host",
                "user",
                "pass",
                None,
                "schema",
                {"param1": "val1", "param2": "val2"},
                None,
            ),
            (
                "type://host",
                "type",
                "host",
                None,
                None,
                None,
                "",
                {},
                None,
            ),
            (
                "spark://mysparkcluster.com:80?deploy-mode=cluster&spark_binary=command&namespace=kube+namespace",
                "spark",
                "mysparkcluster.com",
                None,
                None,
                80,
                "",
                {"deploy-mode": "cluster", "spark_binary": "command", "namespace": "kube namespace"},
                None,
            ),
            (
                "spark://k8s://100.68.0.1:443?deploy-mode=cluster",
                "spark",
                "k8s://100.68.0.1",
                None,
                None,
                443,
                "",
                {"deploy-mode": "cluster"},
                None,
            ),
            (
                "type://protocol://user:pass@host:123?param=value",
                "type",
                "protocol://host",
                "user",
                "pass",
                123,
                "",
                {"param": "value"},
                None,
            ),
            (  # Test password sanitisation
                "type://user:pass@protocol://host:port?param=value",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                r"Invalid connection string.",
            ),
            (
                "foo:pwd@host://://",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                r"Invalid connection string.",
            ),
            (
                "type://:foo@host/://://",
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                r"Invalid connection string.",
            ),
            (
                "type://host?int_param=123&bool_param=true&float_param=1.5&str_param=some_str",
                "type",
                "host",
                None,
                None,
                None,
                "",
                {"int_param": 123, "bool_param": True, "float_param": 1.5, "str_param": "some_str"},
                None,
            ),
            (
                "type://host?__extra__=%7B%22foo%22%3A+%22bar%22%7D",
                "type",
                "host",
                None,
                None,
                None,
                "",
                {"foo": "bar"},
                None,
            ),
        ],
    )
    def test_parse_from_uri(
        self,
        uri,
        expected_conn_type,
        expected_host,
        expected_login,
        expected_password,
        expected_port,
        expected_schema,
        expected_extra_dict,
        expected_exception_message,
    ):
        if expected_exception_message is not None:
            with pytest.raises(AirflowException, match=re.escape(expected_exception_message)):
                Connection(uri=uri)
        else:
            conn = Connection(uri=uri)
            assert conn.conn_type == expected_conn_type
            assert conn.login == expected_login
            assert conn.password == expected_password
            assert conn.host == expected_host
            assert conn.port == expected_port
            assert conn.schema == expected_schema
            assert conn.extra_dejson == expected_extra_dict

    @pytest.mark.parametrize(
        ("connection", "expected_uri"),
        [
            (
                Connection(
                    conn_type="type",
                    login="user",
                    password="pass",
                    host="host",
                    port=100,
                    schema="schema",
                    extra={"param1": "val1", "param2": "val2"},
                ),
                "type://user:pass@host:100/schema?param1=val1&param2=val2",
            ),
            (
                Connection(
                    conn_type="type",
                    host="protocol://host",
                    port=100,
                    schema="schema",
                    extra={"param1": "val1", "param2": "val2"},
                ),
                "type://protocol://host:100/schema?param1=val1&param2=val2",
            ),
            (
                Connection(
                    conn_type="type",
                    login="user",
                    password="pass",
                    host="protocol://host",
                    port=100,
                    schema="schema",
                    extra={"param1": "val1", "param2": "val2"},
                ),
                "type://protocol://user:pass@host:100/schema?param1=val1&param2=val2",
            ),
            (
                Connection(
                    conn_type="type",
                    host="host",
                    extra={"bool_param": True, "int_param": 123, "float_param": 1.5, "list_param": [1, 2]},
                ),
                "type://host/?__extra__=%7B%22bool_param%22%3A+true%2C+%22int_param%22%3A+123%2C+%22float_param%22%3A+1.5%2C+%22list_param%22%3A+%5B1%2C+2%5D%7D",
            ),
        ],
    )
    def test_get_uri(self, connection, expected_uri):
        assert connection.get_uri() == expected_uri

    @pytest.mark.parametrize(
        ("conn_type", "registered", "expected_remedy"),
        [
            # Typed with '-' where the provider registers '_': the connection is the thing to
            # fix, so say which spelling reaches the hook.
            pytest.param(
                "google-cloud-platform",
                "google_cloud_platform",
                "Spell this connection's type with '_' to reach it.",
                id="hyphenated-conn-type",
            ),
            # The reverse, which is what a hyphenated connection-type actually produces: a
            # connection read from a URI or from JSON normalizes to '_' and cannot reach the
            # registered name, so there is nothing that connection can do and the provider
            # has to rename. A metadata-DB row keeps the hyphen and does resolve.
            pytest.param(
                "pydanticai_vertex",
                "pydanticai-vertex",
                "so this connection cannot reach that hook",
                id="hyphenated-registration",
            ),
        ],
    )
    def test_get_hook_names_the_other_spelling_when_it_is_the_registered_one(
        self, conn_type, registered, expected_remedy
    ):
        """
        '-' and '_' are the same character to a URI scheme, so a connection type spelled one
        way cannot resolve a hook registered the other way. The bare 'Unknown hook type' named
        neither the cause nor which spelling would work.
        """
        conn = Connection(conn_id="c", conn_type=conn_type)

        with mock.patch("airflow.providers_manager.ProvidersManager") as mock_manager:
            mock_manager.return_value.hooks = {registered: mock.MagicMock()}
            with pytest.raises(AirflowException, match="Unknown hook type") as exc_info:
                conn.get_hook()

        message = str(exc_info.value)
        assert conn_type in message
        assert registered in message
        assert expected_remedy in message

    def test_get_hook_does_not_guess_an_unregistered_spelling(self):
        """
        A hyphenated connection-type registers verbatim and resolves for a connection built
        with that type directly, so an unresolved hyphenated type is not evidence that the
        underscored name exists. With nothing registered either way, say only what is known.
        """
        conn = Connection(conn_id="c", conn_type="google-cloud-platform")

        with mock.patch("airflow.providers_manager.ProvidersManager") as mock_manager:
            mock_manager.return_value.hooks = {}
            with pytest.raises(AirflowException) as exc_info:
                conn.get_hook()

        assert str(exc_info.value) == 'Unknown hook type "google-cloud-platform"'

    def test_get_hook_does_not_advise_a_spelling_whose_hook_cannot_be_imported(self):
        """
        ProvidersManager.hooks holds None for a connection type whose hook could not be
        imported, so membership alone does not mean the other spelling would resolve. Advice
        that still fails when followed is worse than no advice.
        """
        conn = Connection(conn_id="c", conn_type="google-cloud-platform")

        with mock.patch("airflow.providers_manager.ProvidersManager") as mock_manager:
            mock_manager.return_value.hooks = {"google_cloud_platform": None}
            with pytest.raises(AirflowException) as exc_info:
                conn.get_hook()

        assert str(exc_info.value) == 'Unknown hook type "google-cloud-platform"'

    def test_get_hook_explains_a_uri_whose_scheme_was_dropped(self):
        """
        A URI scheme cannot contain '_' (RFC 3986), so ``foo_bar://h`` parses with no scheme
        at all and leaves conn_type empty. The resulting failure used to read
        ``Unknown hook type ""``, which named neither the cause nor the fix.
        """
        conn = Connection(conn_id="c", uri="pydanticai_azure://h")
        assert conn.conn_type == ""

        with pytest.raises(AirflowException, match="has no connection type") as exc_info:
            conn.get_hook()

        assert "RFC 3986" in str(exc_info.value)

    @pytest.mark.parametrize(
        "connection",
        [
            # Parsed from a URI, so _normalize_conn_type has already decoded '-' to '_'.
            Connection(conn_id="test-uri-1", uri="google-cloud-platform://testlogin:testpassword@"),
            Connection(conn_id="test-uri-2", uri="amazon://test:test@"),
            # Set directly with a hyphen, which is the spelling that cannot round-trip.
            Connection(
                conn_id="test-non-uri-1",
                conn_type="google-cloud-platform",
                login="testlogin",
                password="testpassword",
            ),
            # The canonical underscore form, which serializes to 'google-cloud-platform://'
            # and decodes back unchanged.
            Connection(
                conn_id="test-non-uri-2",
                conn_type="google_cloud_platform",
                login="testlogin",
                password="testpassword",
            ),
            Connection(
                conn_id="test-non-uri-3", conn_type="amazon", login="testlogin", password="testpassword"
            ),
        ],
    )
    def test_get_uri_does_not_warn_about_the_connection_type(self, connection: Connection):
        """
        get_uri() serializes a connection; it does not validate one.

        It used to warn that a conn_type containing '_' broke RFC 3986. That is the one
        spelling which survives the round trip, since get_uri() encodes '_' as '-' and
        reading a connection back decodes it, and the warning fired on every uncached
        connection fetch. A connection type that cannot round-trip is reported where it
        fails, by get_hook(), and is rejected by the provider schema.
        """
        with capture_logs() as captured_logs:
            connection.get_uri()

        assert [
            captured_log for captured_log in captured_logs if captured_log["log_level"] == "warning"
        ] == []

    def test_rejects_uri_with_zero_port_argument(self):
        with pytest.raises(
            AirflowException, match="You must create an object using the URI or individual values"
        ):
            Connection(uri="http://example.com", port=0)

    @pytest.mark.parametrize("port", [0, 65535, None])
    def test_allows_valid_port_boundaries(self, port):
        conn = Connection(conn_id="test-port", conn_type="http", port=port)
        assert conn.port == port

    @pytest.mark.parametrize(("port", "expected"), [("123", 123), ("0", 0), ("", None)])
    def test_converts_string_port_values(self, port, expected):
        conn = Connection(conn_id="test-port", conn_type="http", port=port)
        assert conn.port == expected

    @pytest.mark.parametrize("port", [-1, 65536, 1.5, "abc", "65536"])
    def test_rejects_invalid_direct_port_values(self, port):
        with pytest.raises(ValueError, match="port"):
            Connection(conn_id="test-port", conn_type="http", port=port)

    def test_rejects_invalid_port_assignment(self):
        conn = Connection(conn_id="test-port", conn_type="http", port=5432)

        with pytest.raises(ValueError, match="port"):
            conn.port = 65536

        assert conn.port == 5432

    @pytest.mark.parametrize(
        ("connection", "expected_conn_id"),
        [
            # a valid example of connection id
            (
                Connection(
                    conn_id="12312312312213___12312321",
                    conn_type="type",
                    login="user",
                    password="pass",
                    host="host",
                    port=100,
                    schema="schema",
                    extra={"param1": "val1", "param2": "val2"},
                ),
                "12312312312213___12312321",
            ),
            # an invalid example of connection id, which allows potential code execution
            (
                Connection(
                    conn_id="<script>alert(1)</script>",
                    conn_type="type",
                    host="protocol://host",
                    port=100,
                    schema="schema",
                    extra={"param1": "val1", "param2": "val2"},
                ),
                None,
            ),
            # a valid connection as well
            (
                Connection(
                    conn_id="a_valid_conn_id_!!##",
                    conn_type="type",
                    login="user",
                    password="pass",
                    host="protocol://host",
                    port=100,
                    schema="schema",
                    extra={"param1": "val1", "param2": "val2"},
                ),
                "a_valid_conn_id_!!##",
            ),
            # a valid connection as well testing dashes
            (
                Connection(
                    conn_id="a_-.11",
                    conn_type="type",
                    login="user",
                    password="pass",
                    host="protocol://host",
                    port=100,
                    schema="schema",
                    extra={"param1": "val1", "param2": "val2"},
                ),
                "a_-.11",
            ),
        ],
    )
    # Responsible for ensuring that the sanitized connection id
    # string works as expected.
    def test_sanitize_conn_id(self, connection, expected_conn_id):
        assert connection.conn_id == expected_conn_id

    @pytest.mark.parametrize(
        ("conn_type", "host"),
        [
            # same protocol to type
            ("http", "http://host"),
            # different protocol to type
            ("spark", "k8s://100.68.0.1:443"),
        ],
    )
    def test_connection_uri_recovery(self, conn_type, host):
        original = Connection(conn_id="test", conn_type=conn_type, host=host)
        uri = original.get_uri()

        recovered = Connection(uri=uri)
        assert recovered.conn_type == original.conn_type
        assert recovered.host == original.host

    def test_extra_dejson(self):
        extra = (
            '{"trust_env": false, "verify": false, "stream": true, "headers":'
            '{\r\n "Content-Type": "application/json",\r\n  "X-Requested-By": "Airflow"\r\n}}'
        )
        connection = Connection(
            conn_id="pokeapi",
            conn_type="http",
            login="user",
            password="pass",
            host="https://pokeapi.co/",
            port=100,
            schema="https",
            extra=extra,
        )

        assert connection.extra_dejson == {
            "trust_env": False,
            "verify": False,
            "stream": True,
            "headers": {"Content-Type": "application/json", "X-Requested-By": "Airflow"},
        }

    @mock.patch("airflow.sdk.Connection.get")
    def test_get_connection_from_secrets_task_sdk_success(self, mock_get):
        """Test the get_connection_from_secrets method with Task SDK success path."""
        from airflow.sdk import Connection as SDKConnection

        expected_connection = SDKConnection(conn_id="test_conn", conn_type="test_type")
        mock_get.return_value = expected_connection

        mock_task_runner = mock.MagicMock()
        mock_task_runner.SUPERVISOR_COMMS = True

        with mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": mock_task_runner}):
            result = Connection.get_connection_from_secrets("test_conn")

            assert result.conn_id == "test_conn"
            assert result.conn_type == "test_type"

    @mock.patch("airflow.sdk.Connection")
    def test_get_connection_from_secrets_task_sdk_not_found(self, mock_task_sdk_connection):
        """Test the get_connection_from_secrets method with Task SDK not found path."""
        mock_task_runner = mock.MagicMock()
        mock_task_runner.SUPERVISOR_COMMS = True

        mock_task_sdk_connection.get.side_effect = AirflowRuntimeError(
            error=ErrorResponse(error=ErrorType.CONNECTION_NOT_FOUND)
        )

        with mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": mock_task_runner}):
            with pytest.raises(AirflowNotFoundException):
                Connection.get_connection_from_secrets("test_conn")

    @mock.patch.dict(
        sys.modules,
        {"airflow.sdk.execution_time.task_runner": mock.Mock(spec=["SUPERVISOR_COMMS"])},
    )
    @mock.patch(
        "airflow.sdk.Connection.from_json",
        side_effect=AssertionError(
            "Connection.from_json should not route through Task SDK in server context"
        ),
    )
    def test_connection_from_json_uses_core_path_when_server_context(self, mock_sdk_from_json):
        """Server context should prefer core Connection.from_json even if comms exist."""
        with force_server_context():
            result = Connection.from_json('{"conn_type": "http", "host": "localhost"}', conn_id="test_conn")

        assert isinstance(result, Connection)
        assert result.conn_id == "test_conn"
        assert result.conn_type == "http"
        assert result.host == "localhost"

    @mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": None})
    @mock.patch("airflow.sdk.Connection")
    @mock.patch("airflow.secrets.environment_variables.EnvironmentVariablesBackend.get_connection")
    @mock.patch("airflow.secrets.metastore.MetastoreBackend.get_connection")
    def test_get_connection_from_secrets_metastore_backend(
        self, mock_db_backend, mock_env_backend, mock_task_sdk_connection
    ):
        """Test the get_connection_from_secrets should call all the backends."""

        mock_env_backend.return_value = None
        mock_db_backend.return_value = Connection(conn_id="test_conn", conn_type="test", password="pass")

        # Mock TaskSDK Connection to verify it is never imported
        mock_task_sdk_connection.get.side_effect = Exception("TaskSDKConnection should not be used")

        result = Connection.get_connection_from_secrets("test_conn")

        expected_connection = Connection(conn_id="test_conn", conn_type="test", password="pass")

        # Verify the result is from MetastoreBackend
        assert result.conn_id == expected_connection.conn_id
        assert result.conn_type == expected_connection.conn_type

        # Verify TaskSDKConnection was never used
        mock_task_sdk_connection.get.assert_not_called()

        # Verify the backends were called
        mock_env_backend.assert_called_once_with(conn_id="test_conn", team_name=None)
        mock_db_backend.assert_called_once_with(conn_id="test_conn", team_name=None)

    @pytest.mark.db_test
    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": None})
    @mock.patch("airflow.sdk.Connection")
    @mock.patch("airflow.secrets.environment_variables.EnvironmentVariablesBackend.get_connection")
    @mock.patch("airflow.secrets.metastore.MetastoreBackend.get_connection")
    def test_get_connection_from_secrets_metastore_backend_with_team(
        self, mock_db_backend, mock_env_backend, mock_task_sdk_connection, testing_team
    ):
        """Test the get_connection_from_secrets should call all the backends."""

        mock_env_backend.return_value = None
        mock_db_backend.return_value = Connection(conn_id="test_conn", conn_type="test", password="pass")

        # Mock TaskSDK Connection to verify it is never imported
        mock_task_sdk_connection.get.side_effect = Exception("TaskSDKConnection should not be used")

        result = Connection.get_connection_from_secrets("test_conn", team_name=testing_team.name)

        expected_connection = Connection(conn_id="test_conn", conn_type="test", password="pass")

        # Verify the result is from MetastoreBackend
        assert result.conn_id == expected_connection.conn_id
        assert result.conn_type == expected_connection.conn_type

        # Verify the backends were called
        mock_env_backend.assert_called_once_with(conn_id="test_conn", team_name=testing_team.name)
        mock_db_backend.assert_called_once_with(conn_id="test_conn", team_name=testing_team.name)

    @mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": None})
    @mock.patch("airflow.sdk.Connection", autospec=True)
    @mock.patch(
        "airflow.secrets.environment_variables.EnvironmentVariablesBackend.get_connection", autospec=True
    )
    @mock.patch("airflow.secrets.metastore.MetastoreBackend.get_connection", autospec=True)
    def test_get_connection_from_secrets_forwards_session(
        self, mock_db_backend, mock_env_backend, mock_task_sdk_connection
    ):
        mock_env_backend.return_value = None
        mock_db_backend.return_value = Connection(conn_id="test_conn", conn_type="test")
        mock_session = mock.MagicMock(spec=Session)

        result = Connection.get_connection_from_secrets("test_conn", session=mock_session)

        assert result.conn_id == "test_conn"
        mock_task_sdk_connection.get.assert_not_called()
        mock_env_backend.assert_called_once_with(mock.ANY, conn_id="test_conn", team_name=None)
        mock_db_backend.assert_called_once_with(
            mock.ANY, conn_id="test_conn", team_name=None, session=mock_session
        )

    @mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": None})
    @mock.patch("airflow.configuration.ensure_secrets_loaded", autospec=True)
    def test_get_connection_from_secrets_omits_session_for_unaware_backend(self, mock_ensure_secrets):
        mock_ensure_secrets.return_value = [_SessionUnawareMetastoreBackend()]
        mock_session = mock.MagicMock(spec=Session)

        result = Connection.get_connection_from_secrets("test_conn", session=mock_session)
        assert result.conn_id == "test_conn"

    @mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": None})
    @mock.patch("airflow.configuration.ensure_secrets_loaded", autospec=True)
    def test_get_connection_from_secrets_omits_session_for_non_metastore_kwargs_backend(
        self, mock_ensure_secrets
    ):
        backend = _CustomKwargsSecretsBackend()
        mock_ensure_secrets.return_value = [backend]

        result = Connection.get_connection_from_secrets("test_conn", session=mock.Mock(spec=Session))
        assert result.conn_id == "test_conn"
        assert "session" not in backend.received_kwargs

    @pytest.mark.parametrize("use_getter", [True, False], ids=["get_supervisor_comms", "legacy_comms"])
    def test_get_connection_from_secrets_rejects_session_in_execution_context(self, use_getter):
        if use_getter:
            task_runner = mock.Mock(spec=["get_supervisor_comms"])
            task_runner.get_supervisor_comms.return_value = mock.Mock(spec=[])
        else:
            task_runner = mock.Mock(spec=["SUPERVISOR_COMMS"], SUPERVISOR_COMMS=True)
        with (
            mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": task_runner}),
            pytest.raises(ValueError, match="cannot use a metadata database session"),
        ):
            Connection.get_connection_from_secrets("test_conn", session=mock.Mock(spec=Session))

    @mock.patch("airflow.configuration.ensure_secrets_loaded", autospec=True)
    def test_get_connection_from_secrets_allows_session_under_force_server_context(self, mock_ensure_secrets):
        task_runner = mock.Mock(spec=["get_supervisor_comms"])
        task_runner.get_supervisor_comms.return_value = mock.Mock(spec=[])
        backend = mock.create_autospec(MetastoreBackend, instance=True)
        backend.get_connection.return_value = Connection(conn_id="test_conn", conn_type="http")
        mock_ensure_secrets.return_value = [backend]
        mock_session = mock.MagicMock(spec=Session)

        with (
            mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": task_runner}),
            force_server_context(),
        ):
            result = Connection.get_connection_from_secrets("test_conn", session=mock_session)

        assert result.conn_id == "test_conn"
        backend.get_connection.assert_called_once_with(
            team_name=None, conn_id="test_conn", session=mock_session
        )

    @pytest.mark.db_test
    @mock.patch("airflow.secrets.metastore.create_session", autospec=True)
    def test_get_connection_from_secrets_under_prohibit_commit(self, mock_create_session, session: Session):
        clear_db_connections()
        SecretCache.reset()
        try:
            conn = Connection(conn_id="test_prohibit_commit_conn", conn_type="http")
            session.add(conn)
            session.commit()

            with prohibit_commit(session):
                result = Connection.get_connection_from_secrets("test_prohibit_commit_conn", session=session)
                assert result.conn_id == "test_prohibit_commit_conn"

            mock_create_session.assert_not_called()
        finally:
            session.rollback()
            clear_db_connections()

    @pytest.mark.db_test
    def test_get_connection_from_secrets_reads_uncommitted_row_and_keeps_attached(self, session: Session):
        clear_db_connections()
        try:
            conn = Connection(conn_id="test_uncommitted_conn", conn_type="http", host="initial.example.com")
            session.add(conn)
            session.flush()

            with prohibit_commit(session):
                result = Connection.get_connection_from_secrets("test_uncommitted_conn", session=session)
                assert result is conn
                assert result in session
                assert not inspect(result).detached

            result.host = "updated.example.com"
            session.commit()

            with create_session() as verify_session:
                persisted = verify_session.scalar(
                    select(Connection).where(Connection.conn_id == "test_uncommitted_conn")
                )
                assert persisted is not None
                assert persisted.host == "updated.example.com"
        finally:
            session.rollback()
            clear_db_connections()

    @pytest.mark.db_test
    def test_get_connection_from_secrets_with_session_does_not_cache_uncommitted_row(self, session: Session):
        clear_db_connections()
        SecretCache.reset()
        try:
            SecretCache._initialize(ttl_seconds=15 * 60)
            conn = Connection(conn_id="test_rollback_conn", conn_type="http")
            session.add(conn)
            session.flush()

            result = Connection.get_connection_from_secrets("test_rollback_conn", session=session)
            assert result.conn_id == "test_rollback_conn"

            with pytest.raises(SecretCache.NotPresentException):
                SecretCache.get_connection_uri("test_rollback_conn")

            session.rollback()

            with pytest.raises(AirflowNotFoundException):
                Connection.get_connection_from_secrets("test_rollback_conn")
        finally:
            SecretCache.reset()
            clear_db_connections()

    @pytest.mark.db_test
    def test_get_connection_from_secrets_with_session_bypasses_secret_cache(self, session: Session):
        clear_db_connections()
        SecretCache.reset()
        try:
            conn = Connection(conn_id="test_cached_conn", conn_type="http", host="committed.example.com")
            session.add(conn)
            session.commit()

            SecretCache._initialize(ttl_seconds=15 * 60)

            cached = Connection.get_connection_from_secrets("test_cached_conn")
            assert cached.host == "committed.example.com"

            conn.host = "uncommitted.example.com"
            session.flush()

            in_tx = Connection.get_connection_from_secrets("test_cached_conn", session=session)
            assert in_tx.host == "uncommitted.example.com"

            session.delete(conn)
            session.flush()

            with pytest.raises(AirflowNotFoundException):
                Connection.get_connection_from_secrets("test_cached_conn", session=session)

            session.rollback()

            after_rollback = Connection.get_connection_from_secrets("test_cached_conn")
            assert after_rollback.host == "committed.example.com"
        finally:
            SecretCache.reset()
            clear_db_connections()

    @pytest.mark.db_test
    def test_get_connection_from_secrets_reraises_sqlalchemy_error_with_session(self, session: Session):
        clear_db_connections()
        prev_autoflush = session.autoflush
        try:
            session.add(Connection(conn_id="dup_conn", conn_type="http"))
            session.flush()
            session.add(Connection(conn_id="dup_conn", conn_type="http"))
            session.autoflush = True
            with pytest.raises(IntegrityError):
                Connection.get_connection_from_secrets("missing_conn", session=session)
        finally:
            session.autoflush = prev_autoflush
            session.rollback()
            clear_db_connections()

    @mock.patch.dict(sys.modules, {"airflow.sdk.execution_time.task_runner": None})
    @mock.patch("airflow.configuration.ensure_secrets_loaded", autospec=True)
    def test_get_connection_from_secrets_handles_sqlalchemy_error_by_session_forwarding(
        self, mock_ensure_secrets
    ):
        SecretCache.reset()
        try:
            other_backend = mock.create_autospec(BaseSecretsBackend, instance=True)
            other_backend.get_connection.side_effect = SQLAlchemyError("non-metastore failure")
            metastore = mock.create_autospec(MetastoreBackend, instance=True)
            expected = Connection(conn_id="test_conn", conn_type="http")
            metastore.get_connection.return_value = expected
            mock_ensure_secrets.return_value = [other_backend, metastore]

            caller_session = mock.Mock(spec=Session)
            assert Connection.get_connection_from_secrets("test_conn", session=caller_session) is expected
            metastore.get_connection.assert_called_once_with(
                team_name=None, conn_id="test_conn", session=caller_session
            )

            metastore.get_connection.side_effect = SQLAlchemyError("db failure")
            mock_ensure_secrets.return_value = [metastore]

            with pytest.raises(AirflowNotFoundException):
                Connection.get_connection_from_secrets("test_conn")

            with pytest.raises(SQLAlchemyError, match="db failure"):
                Connection.get_connection_from_secrets("test_conn", session=caller_session)
        finally:
            SecretCache.reset()

    @pytest.mark.db_test
    def test_get_team_name(self, testing_team: Team, session: Session):
        clear_db_connections()

        connection = Connection(conn_id="test_conn", conn_type="test_type", team_name=testing_team.name)
        session.add(connection)
        session.flush()

        assert Connection.get_team_name("test_conn", session=session) == "testing"
        clear_db_connections()

    @pytest.mark.db_test
    def test_get_conn_id_to_team_name_mapping(self, testing_team: Team, session: Session):
        clear_db_connections()

        connection1 = Connection(conn_id="test_conn1", conn_type="test_type", team_name=testing_team.name)
        connection2 = Connection(conn_id="test_conn2", conn_type="test_type")
        session.add(connection1)
        session.add(connection2)
        session.flush()

        assert Connection.get_conn_id_to_team_name_mapping(["test_conn1", "test_conn2"], session=session) == {
            "test_conn1": "testing",
            "test_conn2": None,
        }
        clear_db_connections()
