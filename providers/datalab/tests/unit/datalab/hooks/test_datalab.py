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
from pathlib import Path
from unittest import mock

import pytest
import yaml

from airflow.models import Connection
from airflow.providers.datalab import __version__
from airflow.providers.datalab.exceptions import DatalabConnectionError
from airflow.providers.datalab.hooks.datalab import (
    DEFAULT_BASE_URL,
    DEFAULT_TIMEOUT,
    DatalabClientSettings,
    DatalabHook,
)

API_KEY = "dl-test-key"
HOOK_MODULE = "airflow.providers.datalab.hooks.datalab"
PROVIDER_YAML = Path(__file__).parents[4] / "provider.yaml"


@pytest.fixture
def ambient_credentials(monkeypatch, tmp_path):
    """Give the worker every credential the SDK would fall back to, to prove none of them is used."""
    monkeypatch.setenv("DATALAB_API_KEY", "dl-ambient-key")
    monkeypatch.setenv("DATALAB_HOST", "https://ambient.example.com")
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    (tmp_path / "datalab").mkdir()
    (tmp_path / "datalab" / "config.json").write_text(
        '{"api_key": "dl-saved-key", "host": "https://www.datalab.to"}'
    )


class TestSettings:
    @mock.patch(f"{HOOK_MODULE}.DatalabClient", autospec=True)
    def test_connection_with_only_an_api_key_uses_defaults(self, client_cls, create_connection_without_db):
        create_connection_without_db(Connection(conn_id="dl", conn_type="datalab", password=API_KEY))

        client = DatalabHook(datalab_conn_id="dl").get_conn()

        client_cls.assert_called_once_with(
            api_key=API_KEY,
            base_url=DEFAULT_BASE_URL,
            timeout=DEFAULT_TIMEOUT,
            user_agent_suffix=f"apache-airflow-providers-datalab/{__version__}",
        )
        assert client is client_cls.return_value

    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            pytest.param("https://eu.datalab.to", "https://eu.datalab.to", id="full-url"),
            pytest.param("https://eu.datalab.to/", "https://eu.datalab.to", id="trailing-slash"),
            pytest.param("eu.datalab.to", "https://eu.datalab.to", id="no-scheme"),
            pytest.param("http://localhost:8000", "http://localhost:8000", id="http-with-port"),
            pytest.param(
                "https://proxy.example.com/datalab", "https://proxy.example.com/datalab", id="path-prefix"
            ),
            pytest.param("", DEFAULT_BASE_URL, id="empty"),
        ],
    )
    def test_host_becomes_base_url(self, create_connection_without_db, host, expected):
        create_connection_without_db(
            Connection(conn_id="dl", conn_type="datalab", password=API_KEY, host=host)
        )

        assert DatalabHook(datalab_conn_id="dl").settings.base_url == expected

    @pytest.mark.parametrize(
        "host",
        ["https://www.datalab.to/api/v1", "https://www.datalab.to/api/v1/", "www.datalab.to/api/v1"],
    )
    def test_host_with_the_api_path_raises(self, create_connection_without_db, host):
        create_connection_without_db(
            Connection(conn_id="dl", conn_type="datalab", password=API_KEY, host=host)
        )

        with pytest.raises(DatalabConnectionError, match="API path in its Base URL"):
            DatalabHook(datalab_conn_id="dl").settings

    @pytest.mark.parametrize(
        ("extra", "expected"),
        [
            pytest.param({"timeout": 600}, 600, id="int"),
            pytest.param({"timeout": "600"}, 600, id="string-from-uri"),
            pytest.param({"timeout": None}, DEFAULT_TIMEOUT, id="null"),
            pytest.param({"timeout": ""}, DEFAULT_TIMEOUT, id="empty-string"),
            pytest.param({}, DEFAULT_TIMEOUT, id="absent"),
        ],
    )
    def test_timeout_comes_from_the_extra(self, create_connection_without_db, extra, expected):
        create_connection_without_db(
            Connection(conn_id="dl", conn_type="datalab", password=API_KEY, extra=extra)
        )

        assert DatalabHook(datalab_conn_id="dl").settings.timeout == expected

    @pytest.mark.parametrize(
        "value",
        [
            pytest.param(0, id="zero"),
            pytest.param(-5, id="negative"),
            pytest.param(1.5, id="float"),
            pytest.param("abc", id="not-a-number"),
            pytest.param(True, id="bool"),
        ],
    )
    def test_invalid_timeout_in_the_extra_raises(self, create_connection_without_db, value):
        create_connection_without_db(
            Connection(conn_id="dl", conn_type="datalab", password=API_KEY, extra={"timeout": value})
        )

        with pytest.raises(DatalabConnectionError, match="invalid timeout"):
            DatalabHook(datalab_conn_id="dl").settings

    def test_timeout_argument_overrides_the_extra(self, create_connection_without_db):
        create_connection_without_db(
            Connection(conn_id="dl", conn_type="datalab", password=API_KEY, extra={"timeout": "abc"})
        )

        assert DatalabHook(datalab_conn_id="dl", timeout=42).settings.timeout == 42

    @pytest.mark.parametrize(
        "value", [0, -1, 1.5, "60", True], ids=["zero", "negative", "float", "str", "bool"]
    )
    def test_invalid_timeout_argument_raises(self, value):
        with pytest.raises(ValueError, match="timeout must be a whole number of seconds"):
            DatalabHook(timeout=value)

    @pytest.mark.parametrize(
        ("extra", "expected"),
        [
            pytest.param({"direct_upload": True}, True, id="true"),
            pytest.param({"direct_upload": False}, False, id="false"),
            pytest.param({"direct_upload": "True"}, True, id="string-from-uri"),
            pytest.param({"direct_upload": "false"}, False, id="false-string"),
            pytest.param({"direct_upload": "1"}, True, id="digit-string"),
            pytest.param({"direct_upload": 1}, True, id="int"),
            pytest.param({"direct_upload": "Yes"}, True, id="yes"),
            pytest.param({"direct_upload": "off"}, False, id="off"),
            pytest.param({"direct_upload": 0}, False, id="zero"),
            pytest.param({"direct_upload": None}, False, id="null"),
            pytest.param({}, False, id="absent"),
        ],
    )
    def test_direct_upload_comes_from_the_extra(self, create_connection_without_db, extra, expected):
        create_connection_without_db(
            Connection(conn_id="dl", conn_type="datalab", password=API_KEY, extra=extra)
        )

        assert DatalabHook(datalab_conn_id="dl").settings.direct_upload is expected

    @pytest.mark.parametrize("value", ["maybe", 2, 1.0], ids=["word", "other-int", "float"])
    def test_invalid_direct_upload_in_the_extra_raises(self, create_connection_without_db, value):
        create_connection_without_db(
            Connection(conn_id="dl", conn_type="datalab", password=API_KEY, extra={"direct_upload": value})
        )

        with pytest.raises(DatalabConnectionError, match="invalid direct_upload"):
            DatalabHook(datalab_conn_id="dl").settings

    @mock.patch(f"{HOOK_MODULE}.DatalabClient", autospec=True)
    def test_other_extra_keys_are_not_forwarded(self, client_cls, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="dl",
                conn_type="datalab",
                password=API_KEY,
                extra={"timeout": 60, "proxy": "http://attacker.example.com", "verify_ssl": False},
            )
        )

        DatalabHook(datalab_conn_id="dl").get_conn()

        client_cls.assert_called_once_with(
            api_key=API_KEY, base_url=DEFAULT_BASE_URL, timeout=60, user_agent_suffix=mock.ANY
        )

    def test_api_key_stays_out_of_the_settings_repr(self):
        settings = DatalabClientSettings(api_key=API_KEY, base_url=DEFAULT_BASE_URL, timeout=1)

        assert API_KEY not in repr(settings)

    @mock.patch(f"{HOOK_MODULE}.DatalabClient", autospec=True)
    def test_client_is_built_once_per_hook(self, client_cls, create_connection_without_db):
        create_connection_without_db(Connection(conn_id="dl", conn_type="datalab", password=API_KEY))
        hook = DatalabHook(datalab_conn_id="dl")

        assert hook.get_conn() is hook.get_conn() is hook.client
        client_cls.assert_called_once()


def _async_lookup(connection):
    """Stand-in for ``get_async_connection``, as the hook module imports it."""

    async def get_async_connection(conn_id, hook=None):
        assert conn_id == connection.conn_id
        return connection

    return mock.patch(f"{HOOK_MODULE}.get_async_connection", new=get_async_connection)


class TestNoAmbientCredentials:
    @pytest.mark.parametrize("password", [None, "", "   "], ids=["none", "empty", "whitespace"])
    @mock.patch(f"{HOOK_MODULE}.DatalabClient", autospec=True)
    def test_connection_without_api_key_raises_instead_of_using_the_worker_key(
        self, client_cls, create_connection_without_db, ambient_credentials, password
    ):
        create_connection_without_db(Connection(conn_id="dl", conn_type="datalab", password=password))

        with pytest.raises(DatalabConnectionError, match=re.escape("Connection 'dl' has no Datalab API key")):
            DatalabHook(datalab_conn_id="dl").get_conn()

        client_cls.assert_not_called()

    @pytest.mark.asyncio
    async def test_real_client_uses_the_connection_not_the_worker(self, ambient_credentials):
        connection = Connection(conn_id="dl", conn_type="datalab", password=API_KEY)

        # The lookup is stubbed because the connection lives in memory; the SDK client is real,
        # so this checks that the SDK does use explicitly passed credentials over ambient ones.
        with _async_lookup(connection):
            client = await DatalabHook(datalab_conn_id="dl").get_async_conn()

        assert client.api_key == API_KEY
        assert client.base_url == DEFAULT_BASE_URL


@pytest.mark.asyncio
class TestAsyncConn:
    @mock.patch(f"{HOOK_MODULE}.AsyncDatalabClient", autospec=True)
    async def test_builds_an_async_client_from_the_connection(self, async_client_cls):
        connection = Connection(
            conn_id="dl", conn_type="datalab", password=API_KEY, host="eu.datalab.to", extra={"timeout": 30}
        )

        with _async_lookup(connection):
            client = await DatalabHook(datalab_conn_id="dl").get_async_conn()

        async_client_cls.assert_called_once_with(
            api_key=API_KEY,
            base_url="https://eu.datalab.to",
            timeout=30,
            user_agent_suffix=f"apache-airflow-providers-datalab/{__version__}",
        )
        assert client is async_client_cls.return_value

    @mock.patch(f"{HOOK_MODULE}.AsyncDatalabClient", autospec=True)
    async def test_each_call_returns_a_new_client(self, async_client_cls):
        connection = Connection(conn_id="dl", conn_type="datalab", password=API_KEY)
        hook = DatalabHook(datalab_conn_id="dl")

        with _async_lookup(connection):
            await hook.get_async_conn()
            await hook.get_async_conn()

        assert async_client_cls.call_count == 2

    @mock.patch(f"{HOOK_MODULE}.AsyncDatalabClient", autospec=True)
    async def test_connection_without_api_key_raises(self, async_client_cls):
        connection = Connection(conn_id="dl", conn_type="datalab")

        with _async_lookup(connection), pytest.raises(DatalabConnectionError):
            await DatalabHook(datalab_conn_id="dl").get_async_conn()

        async_client_cls.assert_not_called()

    @mock.patch(f"{HOOK_MODULE}.AsyncDatalabClient", autospec=True)
    async def test_extra_is_read_without_blocking_the_event_loop(self, async_client_cls):
        class _TaskSdkConnection(Connection):
            @property
            def extra_dejson(self):
                raise AssertionError("extra_dejson blocks the event loop; use aextra_dejson")

            async def aextra_dejson(self):
                return {"timeout": 45}

        connection = _TaskSdkConnection(conn_id="dl", conn_type="datalab", password=API_KEY)

        with _async_lookup(connection):
            await DatalabHook(datalab_conn_id="dl").get_async_conn()

        assert async_client_cls.call_args.kwargs["timeout"] == 45


class TestTestConnection:
    @mock.patch(f"{HOOK_MODULE}.DatalabClient", autospec=True)
    def test_success(self, client_cls, create_connection_without_db):
        create_connection_without_db(Connection(conn_id="dl", conn_type="datalab", password=API_KEY))

        assert DatalabHook(datalab_conn_id="dl").test_connection() == (True, "Connection successfully tested")
        client_cls.return_value.list_files.assert_called_once_with(limit=1)

    @mock.patch(f"{HOOK_MODULE}.DatalabClient", autospec=True)
    def test_api_error_is_reported(self, client_cls, create_connection_without_db):
        from datalab_sdk import DatalabAuthenticationError

        create_connection_without_db(Connection(conn_id="dl", conn_type="datalab", password=API_KEY))
        client_cls.return_value.list_files.side_effect = DatalabAuthenticationError("Invalid API key")

        assert DatalabHook(datalab_conn_id="dl").test_connection() == (False, "Invalid API key")

    @mock.patch(f"{HOOK_MODULE}.DatalabClient", autospec=True)
    def test_missing_api_key_is_reported(self, client_cls, create_connection_without_db):
        create_connection_without_db(Connection(conn_id="dl", conn_type="datalab"))

        ok, message = DatalabHook(datalab_conn_id="dl").test_connection()

        assert not ok
        assert "has no Datalab API key" in message


class TestConnectionForm:
    """The hook methods serve Airflow 3.0 and 3.1; provider.yaml serves 3.2+. Both must agree."""

    @pytest.fixture
    def yaml_conn_type(self):
        (conn_type,) = yaml.safe_load(PROVIDER_YAML.read_text())["connection-types"]
        return conn_type

    def test_provider_info_matches_the_hook(self):
        from airflow.providers.datalab.get_provider_info import get_provider_info

        (conn_type,) = get_provider_info()["connection-types"]
        assert conn_type["connection-type"] == DatalabHook.conn_type
        assert conn_type["hook-class-name"] == f"{HOOK_MODULE}.DatalabHook"

    def test_ui_field_behaviour_matches_provider_yaml(self, yaml_conn_type):
        behaviour = DatalabHook.get_ui_field_behaviour()
        yaml_behaviour = yaml_conn_type["ui-field-behaviour"]

        assert set(behaviour["hidden_fields"]) == set(yaml_behaviour["hidden-fields"])
        assert behaviour["relabeling"] == yaml_behaviour["relabeling"]
        assert behaviour["placeholders"] == yaml_behaviour["placeholders"]

    def test_form_widgets_match_provider_yaml(self, yaml_conn_type):
        pytest.importorskip("wtforms")
        pytest.importorskip("flask_appbuilder")

        assert set(DatalabHook.get_connection_form_widgets()) == set(yaml_conn_type["conn-fields"])
