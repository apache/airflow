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
"""Test for Package Index Hook."""

from __future__ import annotations

import base64
import urllib.error
import urllib.request

import pytest

from airflow.models.connection import Connection
from airflow.providers.standard.hooks.package_index import PackageIndexHook


class MockConnection(Connection):
    """Mock for the Connection class."""

    def __init__(self, host: str | None, login: str | None, password: str | None):
        super().__init__()
        self.host = host
        self.login = login
        self.password = password


PI_MOCK_TESTDATA = {
    "missing-url": {},
    "anonymous-https": {
        "host": "https://site/path",
        "expected_result": "https://site/path",
    },
    "no_password-http": {
        "host": "http://site/path",
        "login": "any_user",
        "expected_result": "http://any_user@site/path",
    },
    "with_password-http": {
        "host": "http://site/path",
        "login": "any_user",
        "password": "secret@_%1234!",
        "expected_result": "http://any_user:secret%40_%251234%21@site/path",
    },
    "with_password-https": {
        "host": "https://old_user:pass@site/path",
        "login": "any_user",
        "password": "secret@_%1234!",
        "expected_result": "https://any_user:secret%40_%251234%21@site/path",
    },
}


@pytest.fixture(
    params=list(PI_MOCK_TESTDATA.values()),
    ids=list(PI_MOCK_TESTDATA.keys()),
)
def mock_get_connection(monkeypatch: pytest.MonkeyPatch, request: pytest.FixtureRequest) -> str | None:
    """Pytest Fixture."""
    testdata: dict[str, str | None] = request.param
    host: str | None = testdata.get("host", None)
    login: str | None = testdata.get("login", None)
    password: str | None = testdata.get("password", None)
    expected_result: str | None = testdata.get("expected_result", None)
    monkeypatch.setattr(
        "airflow.providers.standard.hooks.package_index.PackageIndexHook.get_connection",
        lambda *_: MockConnection(host, login, password),
    )
    return expected_result


def test_get_connection_url(mock_get_connection: str | None):
    """Test if connection url is assembled correctly from credentials and index_url."""
    expected_result = mock_get_connection
    hook_instance = PackageIndexHook()
    if expected_result:
        connection_url = hook_instance.get_connection_url()
        assert connection_url == expected_result
    else:
        with pytest.raises(ValueError, match="Please provide an index URL."):
            hook_instance.get_connection_url()


class MockResponse:
    """Mock for the response returned by ``urllib.request.urlopen``."""

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False


@pytest.mark.parametrize("success", [True, False])
def test_test_connection(monkeypatch: pytest.MonkeyPatch, mock_get_connection: str | None, success: bool):
    """Test if connection test responds correctly to the index response."""
    requests: list[urllib.request.Request] = []

    def mock_urlopen(request, **_):
        requests.append(request)
        if not success:
            raise urllib.error.HTTPError(request.full_url, 404, "Not Found", {}, None)  # type: ignore[arg-type]
        return MockResponse()

    monkeypatch.setattr("airflow.providers.standard.hooks.package_index.urllib.request.urlopen", mock_urlopen)

    hook_instance = PackageIndexHook()
    if mock_get_connection:
        result = hook_instance.test_connection()
        assert result[0] == success
        # The credentials go in a header, never in the requested URL or the message.
        assert "@" not in requests[0].full_url
        assert "secret" not in result[1]
    else:
        with pytest.raises(ValueError, match="Please provide an index URL"):
            hook_instance.test_connection()


@pytest.mark.parametrize(
    ("login", "password", "expected_header"),
    [
        (None, None, None),
        ("any_user", None, "Basic " + base64.b64encode(b"any_user:").decode()),
        ("any_user", "secret@_%1234!", "Basic " + base64.b64encode(b"any_user:secret@_%1234!").decode()),
    ],
)
def test_test_connection_sends_credentials_as_basic_auth(
    monkeypatch: pytest.MonkeyPatch, login: str | None, password: str | None, expected_header: str | None
):
    """Test that the login and password reach the index as a basic auth header."""
    requests: list[urllib.request.Request] = []

    def mock_urlopen(request, **_):
        requests.append(request)
        return MockResponse()

    monkeypatch.setattr(
        "airflow.providers.standard.hooks.package_index.PackageIndexHook.get_connection",
        lambda *_: MockConnection("https://site/simple/", login, password),
    )
    monkeypatch.setattr("airflow.providers.standard.hooks.package_index.urllib.request.urlopen", mock_urlopen)

    assert PackageIndexHook().test_connection() == (
        True,
        "Connection to https://site/simple/ tested successfully!",
    )
    assert requests[0].full_url == "https://site/simple/"
    assert requests[0].get_header("Authorization") == expected_header


def test_test_connection_unreachable_index(monkeypatch: pytest.MonkeyPatch):
    """Test that a network error is reported as a failed connection test."""

    def mock_urlopen(request, **_):
        raise urllib.error.URLError("Name or service not known")

    monkeypatch.setattr(
        "airflow.providers.standard.hooks.package_index.PackageIndexHook.get_connection",
        lambda *_: MockConnection("https://site/simple/", None, None),
    )
    monkeypatch.setattr("airflow.providers.standard.hooks.package_index.urllib.request.urlopen", mock_urlopen)

    success, message = PackageIndexHook().test_connection()
    assert not success
    assert "Name or service not known" in message


def test_get_ui_field_behaviour():
    """Tests UI field result structure"""
    ui_field_behavior = PackageIndexHook.get_ui_field_behaviour()
    assert "hidden_fields" in ui_field_behavior
    assert "relabeling" in ui_field_behavior
    assert "placeholders" in ui_field_behavior
