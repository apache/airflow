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

import json
from unittest import mock
from urllib.parse import urlparse

import pytest

from airflow.sdk import Connection
from airflow.sdk.configuration import initialize_secrets_backends
from airflow.sdk.exceptions import AirflowException, AirflowNotFoundException, ErrorType
from airflow.sdk.execution_time.comms import ConnectionResult, ErrorResponse
from airflow.sdk.execution_time.secrets import DEFAULT_SECRETS_SEARCH_PATH_WORKERS

from tests_common.test_utils.config import conf_vars


class TestConnections:
    @pytest.fixture
    def mock_providers_manager(self):
        """Mock the ProvidersManager to return predefined hooks."""
        with mock.patch("airflow.sdk.definitions.connection.ProvidersManagerTaskRuntime") as mock_manager:
            yield mock_manager

    @mock.patch("airflow.sdk._shared.module_loading.import_string")
    def test_get_hook(self, mock_import_string, mock_providers_manager):
        """Test that get_hook returns the correct hook instance."""

        mock_hook_class = mock.MagicMock()
        mock_hook_class.return_value = "mock_hook_instance"
        mock_import_string.return_value = mock_hook_class

        mock_hook = mock.MagicMock()
        mock_hook.hook_class_name = "airflow.providers.mysql.hooks.mysql.MySqlHook"
        mock_hook.connection_id_attribute_name = "conn_id"

        mock_providers_manager.return_value.hooks = {"mysql": mock_hook}

        conn = Connection(
            conn_id="test_conn",
            conn_type="mysql",
        )

        hook_instance = conn.get_hook(hook_params={"param1": "value1"})

        mock_import_string.assert_called_once_with("airflow.providers.mysql.hooks.mysql.MySqlHook")

        mock_hook_class.assert_called_once_with(conn_id="test_conn", param1="value1")

        assert hook_instance == "mock_hook_instance"

    def test_get_hook_invalid_type(self, mock_providers_manager):
        """Test that get_hook raises AirflowException for unknown hook type."""
        mock_providers_manager.return_value.hooks = {}

        conn = Connection(
            conn_id="test_conn",
            conn_type="unknown_type",
        )

        with pytest.raises(AirflowException, match='Unknown hook type "unknown_type"'):
            conn.get_hook()

    @pytest.mark.parametrize(
        ("conn_type", "registered", "expected_remedy"),
        [
            pytest.param(
                "google-cloud-platform",
                "google_cloud_platform",
                "Spell this connection's type with '_' to reach it.",
                id="hyphenated-conn-type",
            ),
            pytest.param(
                "pydanticai_vertex",
                "pydanticai-vertex",
                "so this connection cannot reach that hook",
                id="hyphenated-registration",
            ),
        ],
    )
    def test_get_hook_names_the_other_spelling_when_it_is_the_registered_one(
        self, mock_providers_manager, conn_type, registered, expected_remedy
    ):
        """Worker-side copy: this is the path a task actually raises from."""
        mock_providers_manager.return_value.hooks = {registered: mock.MagicMock()}
        conn = Connection(conn_id="test_conn", conn_type=conn_type)

        with pytest.raises(AirflowException, match="Unknown hook type") as exc_info:
            conn.get_hook()

        message = str(exc_info.value)
        assert conn_type in message
        assert registered in message
        assert expected_remedy in message

    def test_get_hook_does_not_guess_an_unregistered_spelling(self, mock_providers_manager):
        """With neither spelling registered, say only what is known."""
        mock_providers_manager.return_value.hooks = {}
        conn = Connection(conn_id="test_conn", conn_type="google-cloud-platform")

        with pytest.raises(AirflowException) as exc_info:
            conn.get_hook()

        assert str(exc_info.value) == 'Unknown hook type "google-cloud-platform"'

    def test_get_hook_does_not_advise_a_spelling_whose_hook_cannot_be_imported(self, mock_providers_manager):
        """A registered connection type maps to None when its hook cannot be imported."""
        mock_providers_manager.return_value.hooks = {"google_cloud_platform": None}
        conn = Connection(conn_id="test_conn", conn_type="google-cloud-platform")

        with pytest.raises(AirflowException) as exc_info:
            conn.get_hook()

        assert str(exc_info.value) == 'Unknown hook type "google-cloud-platform"'

    def test_get_hook_explains_a_uri_whose_scheme_was_dropped(self, mock_providers_manager):
        """
        A URI scheme cannot contain '_' (RFC 3986), so ``foo_bar://h`` parses with no scheme at
        all and leaves conn_type empty. This is the worker-side copy of that failure, which
        used to read ``Unknown hook type ""`` and named neither the cause nor the fix.
        """
        mock_providers_manager.return_value.hooks = {}
        conn = Connection(conn_id="test_conn", uri="pydanticai_azure://h")
        assert conn.conn_type == ""

        with pytest.raises(AirflowException, match="has no connection type") as exc_info:
            conn.get_hook()

        assert "RFC 3986" in str(exc_info.value)

    def test_get_uri(self):
        """Test that get_uri generates the correct URI based on connection attributes."""

        conn = Connection(
            conn_id="test_conn",
            conn_type="mysql",
            host="localhost",
            login="user",
            password="password",
            schema="test_schema",
            port=3306,
            extra=None,
        )

        uri = conn.get_uri()
        parsed_uri = urlparse(uri)

        assert uri == "mysql://user:password@localhost:3306/test_schema"
        assert parsed_uri.scheme == "mysql"
        assert parsed_uri.hostname == "localhost"
        assert parsed_uri.username == "user"
        assert parsed_uri.password == "password"
        assert parsed_uri.port == 3306
        assert parsed_uri.path.lstrip("/") == "test_schema"

    def test_conn_get(self, mock_supervisor_comms):
        conn_result = ConnectionResult(
            conn_id="mysql_conn",
            conn_type="mysql",
            host="mysql",
            port=3306,
            schema=None,
            login=None,
            password=None,
            extra=None,
        )
        mock_supervisor_comms.send.return_value = conn_result

        conn = Connection.get(conn_id="mysql_conn")
        assert conn is not None
        assert isinstance(conn, Connection)
        assert conn == Connection(
            conn_id="mysql_conn",
            conn_type="mysql",
            description=None,
            host="mysql",
            schema=None,
            login=None,
            password=None,
            port=3306,
            extra=None,
        )

    def test_conn_get_not_found(self, mock_supervisor_comms):
        error_response = ErrorResponse(error=ErrorType.CONNECTION_NOT_FOUND)
        mock_supervisor_comms.send.return_value = error_response

        with pytest.raises(AirflowNotFoundException, match="The conn_id `mysql_conn` isn't defined"):
            _ = Connection.get(conn_id="mysql_conn")

    def test_to_dict(self):
        """Test that to_dict returns correct dictionary representation."""
        connection = Connection(
            conn_id="test_conn",
            conn_type="http",
            login="user",
            password="pass",
            host="https://api.example.com/",
            port=443,
            schema="https",
            extra='{"timeout": 30, "verify": false}',
        )

        result = connection.to_dict()

        assert result == {
            "conn_id": "test_conn",
            "conn_type": "http",
            "description": None,
            "host": "https://api.example.com/",
            "login": "user",
            "password": "pass",
            "schema": "https",
            "port": 443,
            "extra": {"timeout": 30, "verify": False},
        }

    def test_as_json(self):
        """Test that as_json returns valid JSON string without conn_id."""
        connection = Connection(
            conn_id="test_conn",
            conn_type="postgres",
            host="localhost",
            port=5432,
        )

        json_str = connection.as_json()
        result = json.loads(json_str)

        # Should not include conn_id
        assert "conn_id" not in result
        assert result["conn_type"] == "postgres"
        assert result["host"] == "localhost"
        assert result["port"] == 5432

    def test_from_json(self):
        """Test that from_json creates Connection with type normalization."""
        json_data = {
            "conn_type": "postgresql",
            "host": "localhost",
            "port": "5432",
        }
        expected_id = "postgres"
        connection = Connection.from_json(json.dumps(json_data), conn_id="test_conn")

        assert connection.conn_id == "test_conn"
        assert connection.conn_type == expected_id
        assert connection.host == "localhost"
        assert connection.port == 5432

    @pytest.mark.parametrize("port", [0, 65535, None])
    def test_allows_valid_port_boundaries(self, port):
        connection = Connection(conn_id="test_conn", conn_type="http", port=port)
        assert connection.port == port

    @pytest.mark.parametrize(("port", "expected"), [("123", 123), ("0", 0), ("", None)])
    def test_converts_string_port_values(self, port, expected):
        connection = Connection(conn_id="test_conn", conn_type="http", port=port)
        assert connection.port == expected

    @pytest.mark.parametrize("port", [-1, 65536, 99999999, True, False, 1.5, "abc", "1.5", "65536"])
    def test_rejects_invalid_direct_port_values(self, port):
        with pytest.raises(ValueError, match="port"):
            Connection(conn_id="test_conn", conn_type="http", port=port)

    def test_port_assignment_coerces_and_validates(self):
        connection = Connection(conn_id="test_conn", conn_type="http", port=5432)

        connection.port = "8080"
        assert connection.port == 8080

        connection.port = ""
        assert connection.port is None

        connection.port = 0
        assert connection.port == 0

        with pytest.raises(ValueError, match="port"):
            connection.port = 65536

        assert connection.port == 0

    def test_get_uri_includes_zero_port(self):
        connection = Connection(conn_id="test_conn", conn_type="http", host="localhost", port=0)
        assert connection.get_uri() == "http://localhost:0"

    @pytest.mark.parametrize(
        ("payload", "expected_port"),
        [
            ({"port": 0}, 0),
            ({"port": "0"}, 0),
            ({"port": 65535}, 65535),
            ({"port": "65535"}, 65535),
            ({"port": ""}, None),
            ({"port": None}, None),
        ],
    )
    def test_from_json_port_boundaries(self, payload, expected_port):
        connection = Connection.from_json(json.dumps(payload), conn_id="test_conn")
        assert connection.port == expected_port

    @pytest.mark.parametrize(
        "payload",
        [
            {"port": -1},
            {"port": 65536},
            {"port": True},
            {"port": 1.5},
            {"port": "1.5"},
            {"port": "abc"},
            {"port": "65536"},
        ],
    )
    def test_from_json_rejects_invalid_port(self, payload):
        with pytest.raises(ValueError, match="port"):
            Connection.from_json(json.dumps(payload), conn_id="test_conn")

    def test_from_json_without_conn_type(self):
        """Test that from_json works without conn_type (backward compatibility with AF 2)."""
        json_data = {
            "host": "mydb.example.com",
            "port": "5432",
            "login": "admin",
            "password": "secret",
            "schema": "production",
        }
        connection = Connection.from_json(json.dumps(json_data), conn_id="test_conn")

        assert connection.conn_id == "test_conn"
        assert connection.conn_type is None
        assert connection.host == "mydb.example.com"
        assert connection.port == 5432
        assert connection.login == "admin"
        assert connection.password == "secret"
        assert connection.schema == "production"

    def test_extra_dejson_property(self):
        """Test that extra_dejson property correctly deserializes JSON extra field."""
        connection = Connection(
            conn_id="test_conn",
            conn_type="http",
            extra='{"timeout": 30, "verify": false, "retries": 3}',
        )

        result = connection.extra_dejson
        assert result == {"timeout": 30, "verify": False, "retries": 3}

        connection.extra = None
        assert connection.extra_dejson == {}

        connection.extra = '{"auth": {"type": "oauth"}, "headers": {"User-Agent": "Airflow"}}'
        assert connection.extra_dejson == {"auth": {"type": "oauth"}, "headers": {"User-Agent": "Airflow"}}

    @pytest.mark.asyncio
    @mock.patch("airflow.sdk.definitions.connection.Connection.aextra_dejson")
    async def test_aget_uri(self, mock_aextra_dejson):
        """aget_uri must produce the same URI as get_uri and use aextra_dejson."""
        extra = {"charset": "utf8", "timeout": "30"}
        mock_aextra_dejson.return_value = extra

        conn = Connection(
            conn_id="test_conn",
            conn_type="mysql",
            host="localhost",
            login="user",
            password="password",
            schema="test_schema",
            port=3306,
            extra='{"charset": "utf8", "timeout": "30"}',
        )

        uri = await conn.aget_uri()
        assert uri == conn.get_uri()
        mock_aextra_dejson.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_aextra_dejson_calls_amask_secret(self):
        """aextra_dejson must use amask_secret (async), never the sync mask_secret."""
        connection = Connection(
            conn_id="test_conn",
            conn_type="http",
            extra='{"api_key": "secret"}',
        )

        with (
            mock.patch("airflow.sdk.log.amask_secret") as mock_amask,
            mock.patch("airflow.sdk.log.mask_secret") as mock_mask,
        ):
            result = await connection.aextra_dejson()

        assert result == {"api_key": "secret"}
        mock_amask.assert_awaited_once_with({"api_key": "secret"})
        mock_mask.assert_not_called()

    @pytest.mark.asyncio
    async def test_aextra_dejson_no_extra(self):
        """aextra_dejson must return an empty dict without calling amask_secret when extra is None."""
        connection = Connection(conn_id="test_conn", conn_type="http")

        with mock.patch("airflow.sdk.log.amask_secret") as mock_amask:
            result = await connection.aextra_dejson()

        assert result == {}
        mock_amask.assert_not_called()


class TestConnectionsFromSecrets:
    def test_get_connection_secrets_backend(self, mock_supervisor_comms, tmp_path):
        """Tests getting a connection from secrets backend."""
        path = tmp_path / "conn.env"
        path.write_text("CONN_A=mysql://host_a")

        with conf_vars(
            {
                (
                    "workers",
                    "secrets_backend",
                ): "airflow.secrets.local_filesystem.LocalFilesystemBackend",
                ("workers", "secrets_backend_kwargs"): f'{{"connections_file_path": "{path}"}}',
            }
        ):
            retrieved_conn = Connection.get(conn_id="CONN_A")
            assert retrieved_conn is not None
            assert retrieved_conn.conn_id == "CONN_A"

    @mock.patch("airflow.secrets.environment_variables.EnvironmentVariablesBackend.get_connection")
    def test_get_connection_env_var(self, mock_env_get, mock_supervisor_comms):
        """Tests getting a connection from environment variable."""
        mock_env_get.return_value = Connection(conn_id="something", conn_type="some-type")  # return None
        Connection.get("something")
        mock_env_get.assert_called_once_with(conn_id="something", team_name=None)

    @conf_vars(
        {
            ("workers", "secrets_backend"): "airflow.secrets.local_filesystem.LocalFilesystemBackend",
            ("workers", "secrets_backend_kwargs"): '{"connections_file_path": "/files/conn.json"}',
        }
    )
    @mock.patch("airflow.secrets.local_filesystem.LocalFilesystemBackend.get_connection")
    @mock.patch("airflow.secrets.environment_variables.EnvironmentVariablesBackend.get_connection")
    def test_backend_fallback_to_env_var(self, mock_get_connection, mock_env_get, mock_supervisor_comms):
        """Tests if connection retrieval falls back to environment variable backend if not found in secrets backend."""
        mock_get_connection.return_value = None
        mock_env_get.return_value = Connection(conn_id="something", conn_type="some-type")

        backends = initialize_secrets_backends(DEFAULT_SECRETS_SEARCH_PATH_WORKERS)
        assert len(backends) == 3
        backend_classes = [backend.__class__.__name__ for backend in backends]
        assert "LocalFilesystemBackend" in backend_classes

        conn = Connection.get(conn_id="something")
        # mock_env is only called when LocalFilesystemBackend doesn't have it
        mock_env_get.assert_called()
        assert conn == Connection(conn_id="something", conn_type="some-type")


class TestConnectionFromUri:
    """Test the Connection.from_uri() classmethod."""

    def test_from_uri_basic(self):
        """Test basic URI parsing."""
        uri = "postgres://user:pass@host:5432/db"
        conn = Connection.from_uri(uri, conn_id="test_conn")

        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "postgres"
        assert conn.host == "host"
        assert conn.login == "user"
        assert conn.password == "pass"
        assert conn.port == 5432
        assert conn.schema == "db"
        assert conn.extra is None

    def test_from_uri_with_query_params(self):
        """Test URI parsing with query parameters."""
        uri = "mysql://user:pass@host:3306/db?charset=utf8&timeout=30"
        conn = Connection.from_uri(uri, conn_id="test_conn")

        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "mysql"
        assert conn.host == "host"
        assert conn.login == "user"
        assert conn.password == "pass"
        assert conn.port == 3306
        assert conn.schema == "db"
        # Extra should be JSON string with query params
        extra_dict = json.loads(conn.extra)
        assert extra_dict == {"charset": "utf8", "timeout": "30"}

    def test_from_uri_with_extra_key(self):
        """Test URI parsing with __extra__ query parameter."""
        extra_value = json.dumps({"ssl_mode": "require", "connect_timeout": 10})
        uri = f"postgres://user:pass@host:5432/db?__extra__={extra_value}"
        conn = Connection.from_uri(uri, conn_id="test_conn")

        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "postgres"
        assert conn.extra == extra_value

    def test_from_uri_with_protocol_in_host(self):
        """Test URI parsing with protocol in host (double ://)."""
        uri = "http://https://example.com:8080/path"
        conn = Connection.from_uri(uri, conn_id="test_conn")

        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "http"
        assert conn.host == "https://example.com"
        assert conn.port == 8080
        assert conn.schema == "path"

    def test_from_uri_encoded_credentials(self):
        """Test URI parsing with URL-encoded credentials."""
        uri = "postgres://user%40domain:pass%21word@host:5432/db"
        conn = Connection.from_uri(uri, conn_id="test_conn")

        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "postgres"
        assert conn.login == "user@domain"
        assert conn.password == "pass!word"

    def test_from_uri_minimal(self):
        """Test URI parsing with minimal information."""
        uri = "redis://"
        conn = Connection.from_uri(uri, conn_id="test_conn")

        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "redis"
        assert conn.host == ""  # urlsplit returns empty string, not None for minimal URI
        assert conn.login is None
        assert conn.password is None
        assert conn.port is None
        assert conn.schema == ""

    def test_from_uri_conn_type_normalization(self):
        """Test that connection types are normalized."""
        # postgresql -> postgres
        uri = "postgresql://user:pass@host:5432/db"
        conn = Connection.from_uri(uri, conn_id="test_conn")
        assert conn.conn_type == "postgres"

        # hyphen to underscore
        uri = "google-cloud-platform://user:pass@host/db"
        conn = Connection.from_uri(uri, conn_id="test_conn")
        assert conn.conn_type == "google_cloud_platform"

    def test_from_uri_too_many_schemes_error(self):
        """Test that too many schemes in URI raises an error."""
        uri = "http://https://ftp://example.com"
        with pytest.raises(AirflowException, match="Invalid connection string"):
            Connection.from_uri(uri, conn_id="test_conn")

    def test_from_uri_invalid_protocol_host_error(self):
        """Test that invalid protocol host raises an error."""
        uri = "http://user@host://example.com"
        with pytest.raises(AirflowException, match="Invalid connection string"):
            Connection.from_uri(uri, conn_id="test_conn")

    @pytest.mark.parametrize("uri", ["http://example.com:65536", "http://example.com:-1"])
    def test_from_uri_rejects_out_of_range_port(self, uri):
        with pytest.raises(ValueError, match=r"(?i)port"):
            Connection.from_uri(uri, conn_id="test_conn")

    def test_from_uri_allows_zero_port_roundtrip(self):
        conn = Connection.from_uri("http://example.com:0", conn_id="test_conn")
        assert conn.port == 0
        assert conn.get_uri() == "http://example.com:0"

    def test_connection_constructor_with_uri(self):
        """Test Connection(uri=..., conn_id=...) constructor form."""
        conn = Connection(conn_id="test_conn", uri="postgres://user:pass@host:5432/db")

        assert conn.conn_id == "test_conn"
        assert conn.conn_type == "postgres"
        assert conn.host == "host"
        assert conn.login == "user"
        assert conn.password == "pass"
        assert conn.port == 5432
        assert conn.schema == "db"
        # uri should not exist as an attribute (it's init-only)
        assert not hasattr(conn, "uri")

    def test_connection_constructor_with_uri_keeps_extra_serialized(self):
        """Test Connection(uri=...) keeps extra as a JSON string."""
        conn = Connection(conn_id="test_conn", uri="mysql://user:pass@host:3306/db?charset=utf8&timeout=30")

        assert json.loads(conn.extra) == {"charset": "utf8", "timeout": "30"}
        assert conn.extra_dejson == {"charset": "utf8", "timeout": "30"}
        assert conn.to_dict()["extra"] == {"charset": "utf8", "timeout": "30"}
        assert json.loads(conn.as_json())["extra"] == {"charset": "utf8", "timeout": "30"}

    def test_from_uri_roundtrip(self):
        """Test that from_uri and get_uri are inverse operations."""
        original_uri = "postgres://user:pass@host:5432/db?param1=value1&param2=value2"
        conn = Connection.from_uri(original_uri, conn_id="test_conn")
        roundtrip_uri = conn.get_uri()

        # Parse both URIs to compare (order of query params might differ)
        conn_from_original = Connection.from_uri(original_uri, conn_id="test")
        conn_from_roundtrip = Connection.from_uri(roundtrip_uri, conn_id="test")

        assert conn_from_original.conn_type == conn_from_roundtrip.conn_type
        assert conn_from_original.host == conn_from_roundtrip.host
        assert conn_from_original.login == conn_from_roundtrip.login
        assert conn_from_original.password == conn_from_roundtrip.password
        assert conn_from_original.port == conn_from_roundtrip.port
        assert conn_from_original.schema == conn_from_roundtrip.schema
        # Check extra content is equivalent (JSON order might differ)
        if conn_from_original.extra:
            original_extra = json.loads(conn_from_original.extra)
            roundtrip_extra = json.loads(conn_from_roundtrip.extra)
            assert original_extra == roundtrip_extra
