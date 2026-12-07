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

import base64
import hashlib
import os
import queue
import socket
import threading
import urllib.error
import urllib.request
from unittest.mock import patch
from urllib.parse import parse_qs, urlencode, urlsplit

import pytest

from airflowctl.ctl.utils.browser_login import build_pkce_pair, get_authorization_code, resolve_endpoint
from airflowctl.exceptions import AirflowCtlBrowserLoginException, AirflowCtlLoginException


def _fake_browser(build_callback_query, pages):
    """Return a ``webbrowser.open`` stand-in that calls back and puts ``(status, body)`` on ``pages``."""

    def open_login_page(login_url):
        params = {key: values[0] for key, values in parse_qs(urlsplit(login_url).query).items()}
        callback_url = f"{params['redirect_uri']}?{urlencode(build_callback_query(params))}"

        def call_back():
            redirect = urlsplit(params["redirect_uri"])
            with pytest.raises(urllib.error.HTTPError):
                urllib.request.urlopen(f"http://{redirect.netloc}/favicon.ico")
            try:
                response = urllib.request.urlopen(callback_url)
            except urllib.error.HTTPError as e:
                response = e
            pages.put((response.status, response.read()))

        threading.Thread(target=call_back, daemon=True).start()
        return True

    return open_login_page


def test_resolve_endpoint():
    assert (
        resolve_endpoint("https://airflow.example.com/prefix", "/prefix/auth/token/cli")
        == "https://airflow.example.com/prefix/auth/token/cli"
    )


@pytest.mark.parametrize(
    "endpoint",
    [
        pytest.param("https://evil.example.com/auth/token/cli", id="other-host"),
        pytest.param("http://airflow.example.com/auth/token/cli", id="other-scheme"),
    ],
)
def test_resolve_endpoint_rejects_other_origin(endpoint):
    # Shared by the browser and device code logins, so it raises neither flow's exception.
    with pytest.raises(AirflowCtlLoginException, match="is not an endpoint of") as exc_info:
        resolve_endpoint("https://airflow.example.com", endpoint)

    assert type(exc_info.value) is AirflowCtlLoginException


def test_build_pkce_pair():
    code_verifier, code_challenge = build_pkce_pair()

    assert 43 <= len(code_verifier) <= 128
    expected = base64.urlsafe_b64encode(hashlib.sha256(code_verifier.encode()).digest()).rstrip(b"=").decode()
    assert code_challenge == expected


@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code(mock_open, capsys):
    seen_params = {}
    pages = queue.Queue()

    def build_callback_query(params):
        seen_params.update(params)
        return {"code": "the-code", "state": params["state"]}

    mock_open.side_effect = _fake_browser(build_callback_query, pages)

    result = get_authorization_code(
        authorization_url="https://airflow.example.com/prefix/auth/login/cli",
        open_browser=True,
        timeout=10,
    )

    printed = capsys.readouterr()
    assert printed.out == ""
    assert printed.err == f"Log in from your browser: {mock_open.call_args.args[0]}\n"
    login_url = urlsplit(mock_open.call_args.args[0])
    assert (login_url.netloc, login_url.path) == ("airflow.example.com", "/prefix/auth/login/cli")
    assert seen_params["code_challenge_method"] == "S256"
    assert result.code == "the-code"
    assert result.redirect_uri == seen_params["redirect_uri"]
    assert urlsplit(result.redirect_uri).hostname == "127.0.0.1"
    challenge = base64.urlsafe_b64encode(hashlib.sha256(result.code_verifier.encode()).digest())
    assert challenge.rstrip(b"=").decode() == seen_params["code_challenge"]
    status, page = pages.get(timeout=5)
    assert status == 200
    assert b"return to the terminal to see the result" in page


@pytest.mark.parametrize(
    ("build_callback_query", "message"),
    [
        pytest.param(
            lambda params: {
                "error": "access_denied",
                "error_description": "User refused",
                "state": params["state"],
            },
            "Login refused: User refused",
            id="error",
        ),
        pytest.param(
            lambda params: {"state": params["state"]},
            "contains no authorization code",
            id="no-code",
        ),
    ],
)
@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code_rejects_callback(mock_open, build_callback_query, message):
    pages = queue.Queue()
    mock_open.side_effect = _fake_browser(build_callback_query, pages)

    with pytest.raises(AirflowCtlBrowserLoginException, match=message):
        get_authorization_code(
            authorization_url="http://localhost:8080/auth/login/cli",
            open_browser=True,
            timeout=10,
        )

    status, page = pages.get(timeout=5)
    assert status == 400
    assert b"Login failed" in page


@pytest.mark.parametrize(
    "stray_query",
    [
        pytest.param({"code": "stray-code", "state": "forged"}, id="state-mismatch"),
        pytest.param({"code": "stray-code", "state": "forgé"}, id="non-ascii-state"),
        pytest.param({"code": "stray-code"}, id="no-state"),
        pytest.param({"error": "access_denied", "state": "forged"}, id="error-with-wrong-state"),
    ],
)
@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code_keeps_waiting_after_stray_callback(mock_open, stray_query):
    stray_pages = []

    def open_login_page(login_url):
        params = {key: values[0] for key, values in parse_qs(urlsplit(login_url).query).items()}

        def call_back():
            try:
                urllib.request.urlopen(f"{params['redirect_uri']}?{urlencode(stray_query)}")
            except urllib.error.HTTPError as e:
                stray_pages.append((e.code, e.read()))
            query = urlencode({"code": "the-code", "state": params["state"]})
            urllib.request.urlopen(f"{params['redirect_uri']}?{query}").read()

        threading.Thread(target=call_back, daemon=True).start()
        return True

    mock_open.side_effect = open_login_page

    result = get_authorization_code(
        authorization_url="http://localhost:8080/auth/login/cli",
        open_browser=True,
        timeout=10,
    )

    assert result.code == "the-code"
    assert len(stray_pages) == 1
    assert stray_pages[0][0] == 400
    assert b"not for the current airflowctl login" in stray_pages[0][1]


@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code_keeps_browser_output_off_stdout(mock_open, capfd):
    fake_browser = _fake_browser(lambda params: {"code": "the-code", "state": params["state"]}, queue.Queue())

    def open_noisy_browser(login_url):
        os.write(1, b"Opening in existing browser session.\n")
        return fake_browser(login_url)

    mock_open.side_effect = open_noisy_browser

    get_authorization_code(
        authorization_url="http://localhost:8080/auth/login/cli",
        open_browser=True,
        timeout=10,
    )
    os.write(1, b"token\n")

    captured = capfd.readouterr()
    assert captured.out == "token\n"
    assert "Opening in existing browser session." in captured.err


@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code_keeps_endpoint_query(mock_open):
    mock_open.side_effect = _fake_browser(
        lambda params: {"code": "the-code", "state": params["state"]}, queue.Queue()
    )

    result = get_authorization_code(
        authorization_url="https://airflow.example.com/auth/login/cli?tenant=a",
        open_browser=True,
        timeout=10,
    )

    assert result.code == "the-code"
    login_params = parse_qs(urlsplit(mock_open.call_args.args[0]).query)
    assert login_params["tenant"] == ["a"]
    assert login_params["redirect_uri"] == [result.redirect_uri]


@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code_accepts_a_very_long_timeout(mock_open):
    mock_open.side_effect = _fake_browser(
        lambda params: {"code": "the-code", "state": params["state"]}, queue.Queue()
    )

    result = get_authorization_code(
        authorization_url="http://localhost:8080/auth/login/cli",
        open_browser=True,
        timeout=10_000_000,
    )

    assert result.code == "the-code"


@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code_drops_idle_connection(mock_open):
    closed_by_server = []

    def open_login_page(login_url):
        params = {key: values[0] for key, values in parse_qs(urlsplit(login_url).query).items()}
        redirect = urlsplit(params["redirect_uri"])

        def call_back():
            with socket.create_connection((redirect.hostname, redirect.port), timeout=10) as idle:
                try:
                    closed_by_server.append(idle.recv(1) == b"")
                except TimeoutError:
                    closed_by_server.append(False)
            query = urlencode({"code": "the-code", "state": params["state"]})
            urllib.request.urlopen(f"{params['redirect_uri']}?{query}").read()

        threading.Thread(target=call_back, daemon=True).start()
        return True

    mock_open.side_effect = open_login_page

    result = get_authorization_code(
        authorization_url="http://localhost:8080/auth/login/cli",
        open_browser=True,
        timeout=30,
    )

    assert closed_by_server == [True]
    assert result.code == "the-code"


@patch("airflowctl.ctl.utils.browser_login.webbrowser.open", autospec=True)
def test_get_authorization_code_no_browser_times_out(mock_open):
    with pytest.raises(AirflowCtlBrowserLoginException, match="No login completed within 0.2 seconds"):
        get_authorization_code(
            authorization_url="http://localhost:8080/auth/login/cli",
            open_browser=False,
            timeout=0.2,
        )

    mock_open.assert_not_called()
