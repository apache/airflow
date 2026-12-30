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

import contextlib
import functools
import importlib
import json
import logging
import os
import ssl
import sys
from http import HTTPStatus
from types import SimpleNamespace
from unittest import mock
from unittest.mock import ANY
from urllib.parse import urljoin

import aiohttp
import pytest
import requests
import tenacity
import time_machine
from aiohttp import web
from aiohttp.client_reqrep import ConnectionKey
from aiohttp.test_utils import TestServer, unused_port
from multidict import CIMultiDict
from requests.adapters import HTTPAdapter, Response
from requests.auth import AuthBase, HTTPBasicAuth
from requests.models import DEFAULT_REDIRECT_LIMIT
from urllib3.connection import HTTPConnection
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.exceptions import ConnectTimeoutError, MaxRetryError, NewConnectionError, ProtocolError

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.http.exceptions import HttpErrorException, HttpSrvLookupException
from airflow.providers.http.hooks.http import (
    HttpAsyncHook,
    HttpHook,
    _build_connection_header_middleware,
    _order_srv_targets,
    _parse_retry_after,
    _process_extra_options_from_connection,
    _redirect_leaves_origin,
)

from tests_common.test_utils.aiohttp import MockAiohttpClientResponse

# urllib3 requires a pool/connection on these exceptions; the fail-over path never reads them.
_DUMMY_POOL = HTTPConnectionPool("example.com")
_DUMMY_CONN = HTTPConnection("example.com")
CONNECTION_KEY = mock.create_autospec(ConnectionKey, instance=True)


def get_airflow_dummy_connection(conn_id: str = "http_default"):
    return Connection(conn_id=conn_id, conn_type="http", host="test:8080/")


def get_airflow_connection(conn_id: str = "http_default"):
    return Connection(conn_id=conn_id, conn_type="http", host="test:8080/", extra='{"bearer": "test"}')


def get_airflow_connection_with_extra(extra: dict):
    def inner(conn_id: str = "http_default"):
        return Connection(conn_id=conn_id, conn_type="http", host="test:8080/", extra=json.dumps(extra))

    return inner


def get_airflow_connection_with_port(conn_id: str = "http_default"):
    return Connection(conn_id=conn_id, conn_type="http", host="test.com", port=1234)


def get_airflow_connection_with_login_and_password(conn_id: str = "http_default"):
    return Connection(conn_id=conn_id, conn_type="http", host="test.com", login="username", password="pass")


@pytest.fixture
def setup_connections_with_extras(request, create_connection_without_db):
    extra = request.param if hasattr(request, "param") else {}
    create_connection_without_db(
        Connection(
            conn_id="http_conn_with_extras", conn_type="http", host="test:8080/", extra=json.dumps(extra)
        )
    )


class TestHttpHook:
    """Test get, post and raise_for_status"""

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="http_default", conn_type="http", host="test:8080/", extra='{"bearer": "test"}'
            )
        )
        create_connection_without_db(
            Connection(conn_id="http_conn_without_bearer", conn_type="http", host="test.com", port=1234)
        )
        create_connection_without_db(
            Connection(
                conn_id="http_conn_with_user_pwd",
                conn_type="http",
                host="test.com",
                login="username",
                password="pass",
            )
        )

    def setup_method(self):
        import requests_mock

        session = requests.Session()
        adapter = requests_mock.Adapter()
        session.mount("mock", adapter)
        self.get_hook = HttpHook(method="GET")
        self.get_lowercase_hook = HttpHook(method="get")
        self.post_hook = HttpHook(method="POST")

    def test_raise_for_status_with_200(self, requests_mock):
        requests_mock.get(
            "http://test:8080/v1/test", status_code=200, text='{"status":{"status": 200}}', reason="OK"
        )
        resp = self.get_hook.run("v1/test")
        assert resp.text == '{"status":{"status": 200}}'

    def test_get_request_with_port(self, requests_mock):
        from requests.exceptions import MissingSchema

        requests_mock.get(
            "http://test.com:1234/some/endpoint",
            status_code=200,
            text='{"status":{"status": 200}}',
            reason="OK",
        )

        expected_url = "http://test.com:1234/some/endpoint"
        get_hook = HttpHook(method="GET", http_conn_id="http_conn_without_bearer")
        for endpoint in ["some/endpoint", "/some/endpoint"]:
            with contextlib.suppress(MissingSchema):
                get_hook.run(endpoint)

            assert requests_mock.call_count == 1
            assert requests_mock.last_request.url == expected_url
            assert requests_mock.last_request.method == "GET"

            requests_mock.reset()

    def test_get_request_do_not_raise_for_status_if_check_response_is_false(self, requests_mock):
        requests_mock.get(
            "http://test:8080/v1/test",
            status_code=404,
            text='{"status":{"status": 404}}',
            reason="Bad request",
        )
        resp = self.get_hook.run("v1/test", extra_options={"check_response": False})
        assert resp.text == '{"status":{"status": 404}}'

    # need to check last
    @pytest.mark.parametrize("setup_connections_with_extras", [{"check_response": False}], indirect=True)
    def test_get_request_do_not_raise_for_status_if_check_response_is_false_in_connection(
        self, setup_connections_with_extras, requests_mock
    ):
        requests_mock.get(
            "http://test:8080/v1/test",
            status_code=404,
            text='{"status":{"status": 404}}',
            reason="Bad request",
        )

        get_hook = HttpHook(method="GET", http_conn_id="http_conn_with_extras")
        resp = get_hook.run("v1/test")
        assert resp.text == '{"status":{"status": 404}}'

    def test_hook_contains_header_from_extra_field(self):
        conn = self.get_hook.get_conn()
        assert dict(conn.headers, **{"bearer": "test"}) == conn.headers
        assert conn.headers.get("bearer") == "test"

    @pytest.mark.parametrize(
        "setup_connections_with_extras", [{"bearer": "test", "max_redirects": 3}], indirect=True
    )
    def test_hook_ignore_max_redirects_from_extra_field_as_header(self, setup_connections_with_extras):
        get_hook = HttpHook(method="GET", http_conn_id="http_conn_with_extras")
        conn = get_hook.get_conn()
        assert dict(conn.headers, **{"bearer": "test", "max_redirects": 3}) != conn.headers
        assert conn.headers.get("bearer") == "test"
        assert conn.headers.get("allow_redirects") is None
        assert conn.proxies == {}
        assert conn.stream is False
        assert conn.verify is True
        assert conn.cert is None
        assert conn.max_redirects == 3
        assert conn.trust_env is True

    @pytest.mark.parametrize(
        "setup_connections_with_extras",
        [{"bearer": "test", "proxies": {"http": "http://proxy:80", "https": "https://proxy:80"}}],
        indirect=True,
    )
    def test_hook_ignore_proxies_from_extra_field_as_header(self, setup_connections_with_extras):
        get_hook = HttpHook(method="GET", http_conn_id="http_conn_with_extras")
        conn = get_hook.get_conn()
        assert (
            dict(
                conn.headers,
                **{"bearer": "test", "proxies": {"http": "http://proxy:80", "https": "https://proxy:80"}},
            )
            != conn.headers
        )
        assert conn.headers.get("bearer") == "test"
        assert conn.headers.get("proxies") is None
        assert conn.proxies == {"http": "http://proxy:80", "https": "https://proxy:80"}
        assert conn.stream is False
        assert conn.verify is True
        assert conn.cert is None
        assert conn.max_redirects == DEFAULT_REDIRECT_LIMIT
        assert conn.trust_env is True

    @pytest.mark.parametrize(
        "setup_connections_with_extras", [{"bearer": "test", "verify": False}], indirect=True
    )
    def test_hook_ignore_verify_from_extra_field_as_header(self, setup_connections_with_extras):
        get_hook = HttpHook(method="GET", http_conn_id="http_conn_with_extras")
        conn = get_hook.get_conn()
        assert dict(conn.headers, **{"bearer": "test", "verify": False}) != conn.headers
        assert conn.headers.get("bearer") == "test"
        assert conn.headers.get("verify") is None
        assert conn.proxies == {}
        assert conn.stream is False
        assert conn.verify is False
        assert conn.cert is None
        assert conn.max_redirects == DEFAULT_REDIRECT_LIMIT
        assert conn.trust_env is True

    @pytest.mark.parametrize(
        "setup_connections_with_extras",
        [{"bearer": "test", "cert": "cert.crt", "stream": True}],
        indirect=True,
    )
    def test_hook_ignore_cert_from_extra_field_as_header(self, setup_connections_with_extras):
        get_hook = HttpHook(method="GET", http_conn_id="http_conn_with_extras")
        conn = get_hook.get_conn()
        assert dict(conn.headers, **{"bearer": "test", "cert": "cert.crt", "stream": True}) != conn.headers
        assert conn.headers.get("bearer") == "test"
        assert conn.headers.get("cert") is None
        assert conn.proxies == {}
        assert conn.stream is True
        assert conn.verify is True
        assert conn.cert == "cert.crt"
        assert conn.max_redirects == DEFAULT_REDIRECT_LIMIT
        assert conn.trust_env is True

    @pytest.mark.parametrize(
        "setup_connections_with_extras", [{"bearer": "test", "trust_env": False}], indirect=True
    )
    def test_hook_ignore_trust_env_from_extra_field_as_header(self, setup_connections_with_extras):
        get_hook = HttpHook(method="GET", http_conn_id="http_conn_with_extras")
        conn = get_hook.get_conn()
        assert dict(conn.headers, **{"bearer": "test", "trust_env": False}) != conn.headers
        assert conn.headers.get("bearer") == "test"
        assert conn.headers.get("cert") is None
        assert conn.proxies == {}
        assert conn.stream is False
        assert conn.verify is True
        assert conn.cert is None
        assert conn.max_redirects == DEFAULT_REDIRECT_LIMIT
        assert conn.trust_env is False

    def test_hook_with_method_in_lowercase(self, requests_mock):
        from requests.exceptions import InvalidURL, MissingSchema

        requests_mock.get(
            "http://test.com:1234/v1/test?test%20params",
            status_code=200,
            text='{"status":{"status": 200}}',
            reason="OK",
        )
        get_lowercase_hook = HttpHook(method="get", http_conn_id="http_conn_without_bearer")
        data = "test params"
        with contextlib.suppress(MissingSchema, InvalidURL):
            get_lowercase_hook.run("v1/test", data=data)

        assert requests_mock.call_count == 1
        assert requests_mock.last_request.url == "http://test.com:1234/v1/test?test%20params"
        assert requests_mock.last_request.method == "GET"

    def test_hook_has_no_header_from_extra(self):
        self.get_hook.http_conn_id = "http_conn_without_bearer"
        conn = self.get_hook.get_conn()
        assert conn.headers.get("bearer") is None

    def test_hooks_header_from_extra_is_overridden(self):
        conn = self.get_hook.get_conn(headers={"bearer": "newT0k3n"})
        assert conn.headers.get("bearer") == "newT0k3n"

    def test_post_request(self, requests_mock):
        requests_mock.post(
            "http://test:8080/v1/test", status_code=200, text='{"status":{"status": 200}}', reason="OK"
        )

        resp = self.post_hook.run("v1/test")
        assert resp.status_code == 200

    def test_post_request_with_error_code(self, requests_mock):
        requests_mock.post(
            "http://test:8080/v1/test",
            status_code=418,
            text='{"status":{"status": 418}}',
            reason="I'm a teapot",
        )
        with pytest.raises(AirflowException):
            self.post_hook.run("v1/test")

    @pytest.mark.parametrize(
        ("headers", "expected_retry_after"),
        [
            pytest.param({"Retry-After": "120"}, 120.0, id="retry-after"),
            pytest.param({}, None, id="no-retry-after"),
        ],
    )
    def test_error_status_raises_an_exception_carrying_the_status_and_retry_after(
        self, requests_mock, headers, expected_retry_after
    ):
        requests_mock.post(
            "http://test:8080/v1/test", status_code=429, reason="Too Many Requests", headers=headers
        )

        with pytest.raises(HttpErrorException, match="^429:Too Many Requests$") as exc_info:
            self.post_hook.run("v1/test")

        assert exc_info.value.http_status_code == 429
        assert exc_info.value.retry_after == expected_retry_after
        assert isinstance(exc_info.value.__cause__, requests.HTTPError)

    def test_post_request_do_not_raise_for_status_if_check_response_is_false(self, requests_mock):
        requests_mock.post(
            "http://test:8080/v1/test",
            status_code=418,
            text='{"status":{"status": 418}}',
            reason="I'm a teapot",
        )

        resp = self.post_hook.run("v1/test", extra_options={"check_response": False})
        assert resp.status_code == 418

    def test_post_request_raises_error_when_redirects_with_max_redirects_set_to_0(self, requests_mock):
        requests_mock.post(
            "http://test:8080/v1/test",
            status_code=302,
            headers={"Location": "http://test:8080/v1/redirected"},
        )

        requests_mock.post(
            "http://test:8080/v1/redirected",
            status_code=200,
            text='{"message": "OK"}',
        )
        with pytest.raises(requests.exceptions.TooManyRedirects) as err:
            self.post_hook.run("v1/test", extra_options={"max_redirects": 0})

        assert str(err.value) == "Exceeded 0 redirects."
        history = requests_mock.request_history
        assert len(history) == 1
        assert history[0].url == "http://test:8080/v1/test"
        assert history[0].method == "POST"

    @pytest.mark.parametrize(
        "setup_connections_with_extras", [{"bearer": "test", "check_response": False}], indirect=True
    )
    def test_post_request_do_not_raise_for_status_if_check_response_is_false_within_extra(
        self, setup_connections_with_extras, requests_mock
    ):
        requests_mock.post(
            "http://test:8080/v1/test",
            status_code=418,
            text='{"status":{"status": 418}}',
            reason="I'm a teapot",
        )
        post_hook = HttpHook(method="POST", http_conn_id="http_conn_with_extras")
        resp = post_hook.run("v1/test")
        assert resp.status_code == 418

    @mock.patch("requests.Session.send", autospec=True)
    def test_retry_on_conn_error(self, mock_session_send):
        retry_args = dict(
            wait=tenacity.wait_none(),
            stop=tenacity.stop_after_attempt(7),
            retry=tenacity.retry_if_exception_type(requests.exceptions.ConnectionError),
        )

        def send_and_raise(unused_self, unused_request, **kwargs):
            raise requests.exceptions.ConnectionError

        mock_session_send.side_effect = send_and_raise
        # The job failed for some reason
        with pytest.raises(tenacity.RetryError):
            self.get_hook.run_with_advanced_retry(endpoint="v1/test", _retry_args=retry_args)
        assert self.get_hook._retry_obj.stop.max_attempt_number == mock_session_send.call_count

    def test_run_with_advanced_retry(self, requests_mock):
        requests_mock.get("http://test:8080/v1/test", status_code=200, reason="OK")

        retry_args = dict(
            wait=tenacity.wait_none(),
            stop=tenacity.stop_after_attempt(3),
            retry=tenacity.retry_if_exception_type(Exception),
            reraise=True,
        )
        response = self.get_hook.run_with_advanced_retry(endpoint="v1/test", _retry_args=retry_args)
        assert isinstance(response, requests.Response)

    def test_header_from_extra_and_run_method_are_merged(self):
        def run_and_return(unused_self, unused_session, prepped_request, unused_extra_options, **kwargs):
            return prepped_request

        # The job failed for some reason
        with mock.patch(
            "airflow.providers.http.hooks.http.HttpHook.run_and_check",
            side_effect=run_and_return,
            autospec=True,
        ):
            prepared_request = self.get_hook.run("v1/test", headers={"some_other_header": "test"})
            actual = dict(prepared_request.headers)
            assert actual.get("bearer") == "test"
            assert actual.get("some_other_header") == "test"

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_http_connection(self, mock_get_connection):
        conn = Connection(conn_id="http_default", conn_type="http", host="localhost", schema="http")
        mock_get_connection.return_value = conn
        hook = HttpHook()
        hook.get_conn({})
        assert hook.base_url == "http://localhost"

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_https_connection(self, mock_get_connection):
        conn = Connection(conn_id="http_default", conn_type="http", host="localhost", schema="https")
        mock_get_connection.return_value = conn
        hook = HttpHook()
        hook.get_conn({})
        assert hook.base_url == "https://localhost"

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_https_connection_port(self, mock_get_connection):
        conn = Connection(
            conn_id="http_default", conn_type="http", host="https://localhost", schema="https", port=8080
        )
        mock_get_connection.return_value = conn
        hook = HttpHook()
        hook.get_conn({})
        assert hook.base_url == "https://localhost:8080"

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_host_encoded_http_connection(self, mock_get_connection):
        conn = Connection(conn_id="http_default", conn_type="http", host="http://localhost")
        mock_get_connection.return_value = conn
        hook = HttpHook()
        hook.get_conn({})
        assert hook.base_url == "http://localhost"

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_host_encoded_https_connection(self, mock_get_connection):
        conn = Connection(conn_id="http_default", conn_type="http", host="https://localhost")
        mock_get_connection.return_value = conn
        hook = HttpHook()
        hook.get_conn({})
        assert hook.base_url == "https://localhost"

    def test_method_converted_to_uppercase_when_created_in_lowercase(self):
        assert self.get_lowercase_hook.method == "GET"

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_connection_without_host(self, mock_get_connection):
        conn = Connection(conn_id="http_default", conn_type="http")
        mock_get_connection.return_value = conn

        hook = HttpHook()
        hook.get_conn({})
        assert hook.base_url == "http://"

    @pytest.mark.parametrize("method", ["GET", "POST"])
    def test_json_request(self, method, requests_mock):
        obj1 = {"a": 1, "b": "abc", "c": [1, 2, {"d": 10}]}

        def match_obj1(request):
            return request.json() == obj1

        requests_mock.request(method=method, url="//test:8080/v1/test", additional_matcher=match_obj1)

        # will raise NoMockAddress exception if obj1 != request.json()
        HttpHook(method=method).run("v1/test", json=obj1)

    @mock.patch("requests.Session.send", autospec=True)
    def test_verify_set_to_true_by_default(self, mock_session_send):
        self.get_hook.run("/some/endpoint")
        mock_session_send.assert_called_once_with(
            ANY,
            mock.ANY,
            allow_redirects=True,
            cert=None,
            proxies={},
            stream=False,
            timeout=None,
            verify=True,
        )

    @mock.patch("requests.Session.send", autospec=True)
    @mock.patch.dict(os.environ, {"REQUESTS_CA_BUNDLE": "/tmp/test.crt"})
    def test_requests_ca_bundle_env_var(self, mock_session_send):
        self.get_hook.run("/some/endpoint")

        mock_session_send.assert_called_once_with(
            ANY,
            mock.ANY,
            allow_redirects=True,
            cert=None,
            proxies={},
            stream=False,
            timeout=None,
            verify="/tmp/test.crt",
        )

    @mock.patch("requests.Session.send", autospec=True)
    @mock.patch.dict(os.environ, {"REQUESTS_CA_BUNDLE": "/tmp/test.crt"})
    def test_verify_respects_requests_ca_bundle_env_var(self, mock_session_send):
        self.get_hook.run("/some/endpoint", extra_options={"verify": True})

        mock_session_send.assert_called_once_with(
            ANY,
            mock.ANY,
            allow_redirects=True,
            cert=None,
            proxies={},
            stream=False,
            timeout=None,
            verify="/tmp/test.crt",
        )

    @mock.patch("requests.Session.send", autospec=True)
    @mock.patch.dict(os.environ, {"REQUESTS_CA_BUNDLE": "/tmp/test.crt"})
    def test_verify_false_parameter_overwrites_set_requests_ca_bundle_env_var(self, mock_session_send):
        self.get_hook.run("/some/endpoint", extra_options={"verify": False})

        mock_session_send.assert_called_once_with(
            ANY,
            mock.ANY,
            allow_redirects=True,
            cert=None,
            proxies={},
            stream=False,
            timeout=None,
            verify=False,
        )

    def test_connection_success(self, requests_mock):
        requests_mock.get("http://test:8080", status_code=200, json={"status": {"status": 200}}, reason="OK")
        status, msg = self.get_hook.test_connection()
        assert status is True
        assert msg == "Connection successfully tested"

    def test_connection_failure(self, requests_mock):
        requests_mock.get(
            "http://test:8080", status_code=500, json={"message": "internal server error"}, reason="NOT_OK"
        )
        status, msg = self.get_hook.test_connection()
        assert status is False
        assert msg == "500:NOT_OK"

    @mock.patch("requests.auth.AuthBase.__init__", autospec=True)
    def test_loginless_custom_auth_initialized_with_no_args(self, auth):
        auth.return_value = None
        hook = HttpHook("GET", "http_default", AuthBase)
        hook.get_conn()
        auth.assert_called_once_with()

    @mock.patch("requests.auth.AuthBase.__init__", autospec=True)
    def test_loginless_custom_auth_initialized_with_args(self, auth):
        auth.return_value = None
        auth_with_args = functools.partial(AuthBase, "test_arg")
        hook = HttpHook("GET", "http_default", auth_with_args)
        hook.get_conn()
        auth.assert_called_once_with("test_arg")

    @mock.patch("requests.auth.HTTPBasicAuth.__init__", autospec=True)
    def test_login_password_basic_auth_initialized(self, auth):
        auth.return_value = None
        hook = HttpHook("GET", "http_conn_with_user_pwd", HTTPBasicAuth)
        hook.get_conn()
        auth.assert_called_once_with(ANY, "username", "pass")

    @mock.patch("requests.auth.HTTPBasicAuth.__init__", autospec=True)
    def test_default_auth_not_initialized(self, auth):
        auth.return_value = None
        hook = HttpHook("GET", "http_default")
        hook.get_conn()
        auth.assert_not_called()

    def test_keep_alive_enabled(self):
        with (
            mock.patch(
                "requests_toolbelt.adapters.socket_options.TCPKeepAliveAdapter.send", autospec=True
            ) as tcp_keep_alive_send,
            mock.patch("requests.adapters.HTTPAdapter.send", autospec=True) as http_send,
        ):
            hook = HttpHook(method="GET")
            response = Response()
            response.status_code = HTTPStatus.OK
            tcp_keep_alive_send.return_value = response
            http_send.return_value = response
            hook.run("v1/test")
            tcp_keep_alive_send.assert_called()
            http_send.assert_not_called()

    def test_keep_alive_disabled(self):
        with (
            mock.patch(
                "requests_toolbelt.adapters.socket_options.TCPKeepAliveAdapter.send", autospec=True
            ) as tcp_keep_alive_send,
            mock.patch("requests.adapters.HTTPAdapter.send", autospec=True) as http_send,
        ):
            hook = HttpHook(method="GET", tcp_keep_alive=False)
            response = Response()
            response.status_code = HTTPStatus.OK
            tcp_keep_alive_send.return_value = response
            http_send.return_value = response
            hook.run("v1/test")
            tcp_keep_alive_send.assert_not_called()
            http_send.assert_called()

    @pytest.mark.parametrize(
        ("base_url", "endpoint", "expected_url"),
        [
            pytest.param("https://example.org", "/v1/test", "https://example.org/v1/test", id="both-set"),
            pytest.param("", "http://foo/bar/v1/test", "http://foo/bar/v1/test", id="only-endpoint"),
        ],
    )
    def test_url_from_endpoint(self, base_url: str, endpoint: str, expected_url: str):
        hook = HttpHook()
        hook.base_url = base_url
        hook._base_url_initialized = True  # Mark as initialized to prevent lazy loading
        assert hook.url_from_endpoint(endpoint) == expected_url

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_url_from_endpoint_lazy_initialization(self, mock_get_connection):
        """Test that url_from_endpoint works without calling get_conn() first."""
        # Mock the connection
        mock_connection = mock.MagicMock(spec=Connection)
        mock_connection.host = "foo.bar.com"
        mock_connection.schema = "https"
        mock_connection.port = None
        mock_connection.extra_dejson = {}
        mock_get_connection.return_value = mock_connection

        # Create hook without calling get_conn() and verify that base_url is not initialized
        hook = HttpHook(http_conn_id="test_conn")
        assert not hook._base_url_initialized

        # This should work now with our fix and verify the URL was constructed correctly
        url = hook.url_from_endpoint("baz/bop")
        assert url == "https://foo.bar.com/baz/bop"

        # Verify get_connection was called and verify that base_url is now initialized
        mock_get_connection.assert_called_once_with("test_conn")
        assert hook._base_url_initialized

    def test_custom_adapter(self):
        custom_adapter = HTTPAdapter()
        hook = HttpHook(method="GET", adapter=custom_adapter)
        session = hook.get_conn()
        assert isinstance(session.adapters["http://"], type(custom_adapter)), (
            "Custom HTTP adapter not correctly mounted"
        )
        assert isinstance(session.adapters["https://"], type(custom_adapter)), (
            "Custom HTTPS adapter not correctly mounted"
        )

    def test_process_extra_options_from_connection(self):
        extra_options = {}
        proxy = {"http": "http://proxy:80", "https": "https://proxy:80"}
        conn = get_airflow_connection_with_extra(
            extra={
                "bearer": "test",
                "stream": True,
                "cert": "cert.crt",
                "proxies": proxy,
                "timeout": 60,
                "verify": False,
                "allow_redirects": False,
                "max_redirects": 3,
                "trust_env": False,
                "srv_lookup": True,
            }
        )()

        actual_conn_extra, actual_merged_extra = _process_extra_options_from_connection(
            conn=conn, extra_options=extra_options
        )

        assert actual_merged_extra == {
            "cert": "cert.crt",
            "stream": True,
            "proxy": proxy,
            "timeout": 60,
            "verify_ssl": False,
            "allow_redirects": False,
            "max_redirects": 3,
            "trust_env": False,
        }
        assert actual_conn_extra == {"bearer": "test"}
        assert extra_options == {}
        assert all(isinstance(value, str) for value in actual_conn_extra.values())


@pytest.fixture
def stable_dns_import():
    """
    Point the ``dns`` package attributes at the submodules in ``sys.modules``, so the two agree.

    Another test's ``patch.dict(sys.modules, ...)`` can leave ``dns.resolver`` (the package attribute)
    and ``sys.modules["dns.resolver"]`` referring to different module objects.
    ``mock.patch("dns.resolver.resolve")`` and the hook's ``import dns.resolver`` then resolve to
    different objects - which one each picks depends on the Python version - so the mock is bypassed
    and the test hits real DNS. Importing the submodules again does not help, because they are already
    in ``sys.modules``; the package attributes must be reset.
    """
    dns = importlib.import_module("dns")
    for name in ("exception", "resolver", "asyncresolver"):
        setattr(dns, name, importlib.import_module(f"dns.{name}"))


class TestParseRetryAfter:
    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param("120", 120.0, id="seconds"),
            pytest.param("0", 0.0, id="zero"),
            pytest.param(" 5 ", 5.0, id="padded"),
            pytest.param("Wed, 21 Oct 2026 07:28:30 GMT", 30.0, id="http-date"),
            pytest.param("Wed, 21 Oct 2026 07:00:00 GMT", 0.0, id="http-date-in-the-past"),
            pytest.param(None, None, id="missing"),
            pytest.param("", None, id="empty"),
            pytest.param("-5", None, id="negative"),
            pytest.param("1.5", None, id="fraction"),
            pytest.param("soon", None, id="garbage"),
            pytest.param("9" * 400, None, id="seconds-too-large-for-a-float"),
            pytest.param("Wed, 21 Oct 2026 99999999999:28:30 GMT", None, id="http-date-out-of-range"),
        ],
    )
    @time_machine.travel("2026-10-21 07:28:00+00:00", tick=False)
    def test_parse_retry_after(self, value, expected):
        assert _parse_retry_after(value) == expected


@pytest.mark.usefixtures("stable_dns_import")
class TestHttpHookSrvLookup:
    """Test DNS SRV record resolution support in HttpHook."""

    @staticmethod
    def _make_srv_answer(priority: int, port: int, target: str, weight: int = 0):
        return SimpleNamespace(priority=priority, port=port, target=target, weight=weight)

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_set_base_url_enables_srv_lookup_from_extra(self, mock_get_connection):
        conn = Connection(
            conn_id="http_default",
            conn_type="http",
            host="_http._tcp.example.com",
            schema="https",
            extra=json.dumps({"srv_lookup": True}),
        )
        mock_get_connection.return_value = conn
        hook = HttpHook()
        hook._set_base_url(conn)
        assert hook._srv_lookup_enabled is True
        assert hook._srv_name == "_http._tcp.example.com"
        assert hook._srv_scheme == "https"

    def test_set_base_url_srv_lookup_disabled_by_default(self):
        conn = Connection(conn_id="http_default", conn_type="http", host="test.com")
        hook = HttpHook()
        hook._set_base_url(conn)
        assert hook._srv_lookup_enabled is False

    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_get_conn_only_puts_string_values_in_headers(self, mock_get_connection):
        # Any consumed (non-header) extra option that isn't a string, e.g. srv_lookup, must never
        # reach session.headers: requests rejects non-str/bytes header values outright.
        mock_get_connection.return_value = Connection(
            conn_id="http_default",
            conn_type="http",
            host="_http._tcp.example.com",
            schema="https",
            extra=json.dumps({"srv_lookup": True}),
        )
        hook = HttpHook()

        session = hook.get_conn()

        assert all(isinstance(value, str) for value in session.headers.values())

    @mock.patch("dns.resolver.resolve", autospec=True)
    def test_resolve_srv_targets_orders_by_priority(self, mock_resolve):
        backup = self._make_srv_answer(priority=20, port=9999, target="backup.example.com.")
        primary = self._make_srv_answer(priority=10, port=8080, target="primary.example.com.")
        mock_resolve.return_value = [backup, primary]

        hook = HttpHook()
        targets = hook._resolve_srv_targets("_http._tcp.example.com")

        assert targets == [("primary.example.com", 8080), ("backup.example.com", 9999)]
        mock_resolve.assert_called_once_with("_http._tcp.example.com", "SRV")

    @pytest.mark.parametrize(
        ("threshold", "expected_targets"),
        [
            pytest.param(
                0, [("zero.example.com", 8080), ("heavy.example.com", 8081)], id="zero-weight-first"
            ),
            pytest.param(5, [("heavy.example.com", 8081), ("zero.example.com", 8080)], id="weighted-first"),
        ],
    )
    @mock.patch("random.randint", autospec=True)
    @mock.patch("random.shuffle", autospec=True)
    def test_order_srv_targets_uses_weighted_order_within_priority(
        self, mock_shuffle, mock_randint, threshold, expected_targets
    ):
        heavy = self._make_srv_answer(priority=10, port=8081, target="heavy.example.com.", weight=10)
        zero = self._make_srv_answer(priority=10, port=8080, target="zero.example.com.", weight=0)
        mock_randint.side_effect = lambda low, high: min(threshold, high)

        assert _order_srv_targets([heavy, zero]) == expected_targets

    @mock.patch("dns.resolver.resolve", autospec=True)
    def test_resolve_srv_targets_dns_failure_raises(self, mock_resolve):
        import dns.exception

        mock_resolve.side_effect = dns.exception.DNSException("boom")
        hook = HttpHook()

        with pytest.raises(HttpSrvLookupException, match="Failed to resolve SRV record"):
            hook._resolve_srv_targets("_http._tcp.example.com")

    def test_resolve_srv_targets_missing_dependency_raises(self):
        hook = HttpHook()
        with mock.patch.dict(sys.modules, {"dns": None, "dns.resolver": None, "dns.exception": None}):
            with pytest.raises(HttpSrvLookupException, match="dnspython"):
                hook._resolve_srv_targets("_http._tcp.example.com")

    @mock.patch("airflow.providers.http.hooks.http.HttpHook._resolve_srv_targets", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_url_from_endpoint_resolves_srv_record(self, mock_get_connection, mock_resolve):
        conn = Connection(
            conn_id="http_default",
            conn_type="http",
            host="_http._tcp.example.com",
            schema="https",
            extra=json.dumps({"srv_lookup": True}),
        )
        mock_get_connection.return_value = conn
        mock_resolve.return_value = [("svc-1.example.com", 8443), ("svc-2.example.com", 8443)]

        hook = HttpHook()
        url = hook.url_from_endpoint("v1/test")

        assert url == "https://svc-1.example.com:8443/v1/test"
        mock_resolve.assert_called_once_with(ANY, "_http._tcp.example.com")

    @mock.patch("airflow.providers.http.hooks.http.HttpHook._resolve_srv_targets", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_url_from_endpoint_resolves_srv_record_on_every_call(self, mock_get_connection, mock_resolve):
        conn = Connection(
            conn_id="http_default",
            conn_type="http",
            host="_http._tcp.example.com",
            extra=json.dumps({"srv_lookup": True}),
        )
        mock_get_connection.return_value = conn
        mock_resolve.return_value = [("svc-1.example.com", 8080)]

        hook = HttpHook()
        hook.url_from_endpoint("a")
        hook.url_from_endpoint("b")

        assert mock_resolve.call_count == 2

    @pytest.mark.parametrize(
        ("primary_error", "expected_urls"),
        [
            pytest.param(
                requests.exceptions.ConnectionError(
                    MaxRetryError(
                        _DUMMY_POOL, "/", reason=NewConnectionError(_DUMMY_CONN, "Connection refused")
                    )
                ),
                ["https://primary.example.com:8443/v1/test", "https://backup.example.com:8443/v1/test"],
                id="connect-failure-fails-over",
            ),
            pytest.param(
                requests.exceptions.ConnectTimeout(
                    MaxRetryError(_DUMMY_POOL, "/", reason=ConnectTimeoutError("Connect timed out"))
                ),
                ["https://primary.example.com:8443/v1/test", "https://backup.example.com:8443/v1/test"],
                id="connect-timeout-fails-over",
            ),
            pytest.param(
                requests.exceptions.ConnectionError(
                    ProtocolError("Connection aborted", ConnectionResetError())
                ),
                ["https://primary.example.com:8443/v1/test"],
                id="failure-after-connect-does-not-fail-over",
            ),
        ],
    )
    @mock.patch("airflow.providers.http.hooks.http.HttpHook._resolve_srv_targets", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_run_fails_over_to_next_srv_target(
        self, mock_get_connection, mock_resolve, requests_mock, primary_error, expected_urls
    ):
        mock_get_connection.return_value = Connection(
            conn_id="http_default",
            conn_type="http",
            host="_http._tcp.example.com",
            schema="https",
            extra=json.dumps({"srv_lookup": True}),
        )
        mock_resolve.return_value = [("primary.example.com", 8443), ("backup.example.com", 8443)]
        requests_mock.post("https://primary.example.com:8443/v1/test", exc=primary_error)
        requests_mock.post("https://backup.example.com:8443/v1/test", status_code=200)

        hook = HttpHook()
        if len(expected_urls) == 1:
            with pytest.raises(type(primary_error)):
                hook.run("v1/test")
        else:
            assert hook.run("v1/test").status_code == 200

        assert [request.url for request in requests_mock.request_history] == expected_urls

    @mock.patch("airflow.providers.http.hooks.http.HttpHook._resolve_srv_targets", autospec=True)
    @mock.patch("airflow.providers.common.compat.sdk.BaseHook.get_connection", autospec=True)
    def test_run_raises_when_all_srv_targets_unreachable(
        self, mock_get_connection, mock_resolve, requests_mock
    ):
        mock_get_connection.return_value = Connection(
            conn_id="http_default",
            conn_type="http",
            host="_http._tcp.example.com",
            schema="https",
            extra=json.dumps({"srv_lookup": True}),
        )
        mock_resolve.return_value = [("primary.example.com", 8443), ("backup.example.com", 8443)]
        for host in ("primary", "backup"):
            requests_mock.post(
                f"https://{host}.example.com:8443/v1/test",
                exc=requests.exceptions.ConnectionError(
                    MaxRetryError(_DUMMY_POOL, "/", reason=NewConnectionError(_DUMMY_CONN, f"{host} refused"))
                ),
            )

        hook = HttpHook()
        with pytest.raises(requests.exceptions.ConnectionError, match="backup refused"):
            hook.run("v1/test")

        assert requests_mock.call_count == 2


class TestHttpAsyncHook:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="http_default", conn_type="http", host="test:8080/", extra='{"bearer": "test"}'
            )
        )
        create_connection_without_db(Connection(conn_id="http_empty_conn", conn_type="http"))

    @pytest.mark.asyncio
    async def test_do_api_call_async_non_retryable_error(self):
        """Test api call asynchronously with non retryable error."""
        hook = HttpAsyncHook(method="GET")

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.return_value = MockAiohttpClientResponse(
                status=400,
                reason="Bad Request",
                method="GET",
                url="http://httpbin.org/non_existent_endpoint",
            )
            with mock.patch.dict(
                "os.environ",
                AIRFLOW_CONN_HTTP_DEFAULT="http://httpbin.org/",
            ):
                async with aiohttp.ClientSession() as session:
                    with pytest.raises(AirflowException, match="400:Bad Request"):
                        await hook.run(session=session, endpoint="non_existent_endpoint")

    @pytest.mark.asyncio
    async def test_async_error_status_raises_an_exception_carrying_the_status_and_retry_after(
        self, create_connection_without_db
    ):
        async def throttle(request: web.Request) -> web.Response:
            return web.Response(status=429, headers={"Retry-After": "120"})

        app = web.Application()
        app.router.add_get("/throttled", throttle)
        async with TestServer(app) as server:
            create_connection_without_db(
                Connection(
                    conn_id="http_throttled_live",
                    conn_type="http",
                    host=server.host,
                    port=server.port,
                    schema="http",
                )
            )
            hook = HttpAsyncHook(method="GET", http_conn_id="http_throttled_live")

            with pytest.raises(HttpErrorException, match="^429:Too Many Requests$") as exc_info:
                await hook.run(endpoint="throttled")

        assert exc_info.value.http_status_code == 429
        assert exc_info.value.retry_after == 120.0
        assert isinstance(exc_info.value.__cause__, aiohttp.ClientResponseError)

    @pytest.mark.asyncio
    async def test_do_api_call_async_retryable_error(self, caplog):
        """Test api call asynchronously with retryable error."""
        caplog.set_level(logging.WARNING, logger="airflow.providers.http.hooks.http")
        hook = HttpAsyncHook(method="GET")

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.side_effect = [
                MockAiohttpClientResponse(
                    status=500,
                    reason="Internal Server Error",
                    method="GET",
                    url="http://httpbin.org/non_existent_endpoint",
                ),
                MockAiohttpClientResponse(
                    status=500,
                    reason="Internal Server Error",
                    method="GET",
                    url="http://httpbin.org/non_existent_endpoint",
                ),
                MockAiohttpClientResponse(
                    status=500,
                    reason="Internal Server Error",
                    method="GET",
                    url="http://httpbin.org/non_existent_endpoint",
                ),
            ]
            with mock.patch.dict(
                "os.environ",
                AIRFLOW_CONN_HTTP_DEFAULT="http://httpbin.org/",
            ):
                async with aiohttp.ClientSession() as session:
                    with pytest.raises(AirflowException, match="500:Internal Server Error"):
                        await hook.run(session=session, endpoint="non_existent_endpoint")

        assert "[Try 3 of 3] Request to http://httpbin.org/non_existent_endpoint failed" in caplog.text

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(
                aiohttp.ClientConnectorError(CONNECTION_KEY, OSError("refused")), id="connection-refused"
            ),
            pytest.param(aiohttp.ServerDisconnectedError(), id="server-disconnected"),
            pytest.param(aiohttp.ConnectionTimeoutError("timed out"), id="connection-timeout"),
            pytest.param(TimeoutError(), id="timeout"),
        ],
    )
    @pytest.mark.asyncio
    async def test_do_api_call_async_retries_connection_errors_and_timeouts(self, error, caplog):
        caplog.set_level(logging.WARNING, logger="airflow.providers.http.hooks.http")
        hook = HttpAsyncHook(method="GET", retry_delay=0)
        response = MockAiohttpClientResponse(
            status=200, payload={}, method="GET", url="http://httpbin.org/endpoint"
        )

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.side_effect = [error, error, response]
            with mock.patch.dict("os.environ", AIRFLOW_CONN_HTTP_DEFAULT="http://httpbin.org/"):
                async with aiohttp.ClientSession() as session:
                    assert await hook.run(session=session, endpoint="endpoint") is response

        assert mocked_get.call_count == 3
        assert "[Try 2 of 3] Request to http://httpbin.org/endpoint failed" in caplog.text

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(
                aiohttp.ClientConnectorError(CONNECTION_KEY, OSError("refused")), id="connection-refused"
            ),
            pytest.param(aiohttp.ConnectionTimeoutError("timed out"), id="connection-timeout"),
        ],
    )
    @pytest.mark.asyncio
    async def test_do_api_call_async_retries_post_when_connection_cannot_be_opened(self, error):
        hook = HttpAsyncHook(method="POST", retry_delay=0)
        response = MockAiohttpClientResponse(
            status=200, payload={}, method="POST", url="http://httpbin.org/endpoint"
        )

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_post:
            mocked_post.side_effect = [error, error, response]
            with mock.patch.dict("os.environ", AIRFLOW_CONN_HTTP_DEFAULT="http://httpbin.org/"):
                async with aiohttp.ClientSession() as session:
                    assert await hook.run(session=session, endpoint="endpoint") is response

        assert mocked_post.call_count == 3

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(aiohttp.ServerDisconnectedError(), id="server-disconnected"),
            pytest.param(aiohttp.SocketTimeoutError("timed out"), id="read-timeout"),
            pytest.param(TimeoutError(), id="timeout"),
        ],
    )
    @pytest.mark.asyncio
    async def test_do_api_call_async_does_not_retry_post_once_request_may_be_sent(self, error):
        hook = HttpAsyncHook(method="POST", retry_delay=0)

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_post:
            mocked_post.side_effect = error
            with mock.patch.dict("os.environ", AIRFLOW_CONN_HTTP_DEFAULT="http://httpbin.org/"):
                async with aiohttp.ClientSession() as session:
                    with pytest.raises(type(error)):
                        await hook.run(session=session, endpoint="endpoint")

        assert mocked_post.call_count == 1

    @pytest.mark.parametrize(
        ("method", "status", "expected_calls"),
        [
            pytest.param("POST", 303, 1, id="post-303"),
            pytest.param("POST", 307, 1, id="post-307"),
            pytest.param("PATCH", 303, 1, id="patch-303"),
            pytest.param("GET", 302, 3, id="get-302"),
        ],
    )
    @pytest.mark.asyncio
    async def test_run_with_unreachable_redirect_target(self, method, status, expected_calls):
        """The first server has already handled the request, so only idempotent methods are sent again."""
        received = []

        async def redirect(request: web.Request) -> web.Response:
            received.append(request.method)
            return web.Response(status=status, headers={"Location": f"http://127.0.0.1:{unused_port()}/"})

        app = web.Application()
        app.router.add_route("*", "/submit", redirect)
        hook = HttpAsyncHook(method=method, retry_limit=3, retry_delay=0)

        async with TestServer(app) as server:
            with mock.patch.dict("os.environ", AIRFLOW_CONN_HTTP_DEFAULT=str(server.make_url("/"))):
                with pytest.raises(aiohttp.ClientConnectorError):
                    await hook.run(endpoint="submit")

        assert received == [method] * expected_calls

    @pytest.mark.asyncio
    async def test_run_retries_post_when_only_an_earlier_attempt_was_answered(self):
        """A 503 on one attempt does not stop the retry of a later attempt that was never sent."""
        statuses = iter([503, 200])
        attempts = 0

        async def answer(request: web.Request) -> web.Response:
            return web.Response(status=next(statuses))

        async def refuse_second_attempt(req, handler):
            nonlocal attempts
            attempts += 1
            if attempts == 2:
                raise aiohttp.ClientConnectorError(CONNECTION_KEY, OSError("refused"))
            return await handler(req)

        app = web.Application()
        app.router.add_post("/submit", answer)
        hook = HttpAsyncHook(method="POST", retry_limit=3, retry_delay=0)

        async with TestServer(app) as server:
            with mock.patch.dict("os.environ", AIRFLOW_CONN_HTTP_DEFAULT=str(server.make_url("/"))):
                async with aiohttp.ClientSession(middlewares=(refuse_second_attempt,)) as session:
                    response = await hook.run(session=session, endpoint="submit")

        assert response.status == 200
        assert attempts == 3

    @pytest.mark.asyncio
    async def test_do_api_call_async_does_not_retry_certificate_error(self):
        hook = HttpAsyncHook(method="GET", retry_delay=0)
        error = aiohttp.ClientConnectorCertificateError(
            CONNECTION_KEY, ssl.SSLCertVerificationError("certificate verify failed")
        )

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.side_effect = error
            with mock.patch.dict("os.environ", AIRFLOW_CONN_HTTP_DEFAULT="http://httpbin.org/"):
                async with aiohttp.ClientSession() as session:
                    with pytest.raises(aiohttp.ClientConnectorCertificateError):
                        await hook.run(session=session, endpoint="endpoint")

        assert mocked_get.call_count == 1

    @pytest.mark.asyncio
    async def test_do_api_call_async_unknown_method(self):
        """Test api call asynchronously for unknown http method."""
        hook = HttpAsyncHook(method="NOPE")
        json = {"existing_cluster_id": "xxxx-xxxxxx-xxxxxx"}

        with pytest.raises(AirflowException, match="Unexpected HTTP Method: NOPE"):
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="non_existent_endpoint", data=json)

    @pytest.mark.asyncio
    async def test_async_get_request(self):
        """Test api call asynchronously for POST request."""
        hook = HttpAsyncHook()

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="GET",
                url="http://test:8080/v1/test",
            )
            async with hook.session(method="GET") as session:
                resp = await session.run(endpoint="v1/test")
                assert resp.status == 200

    @pytest.mark.asyncio
    async def test_async_post_request(self):
        """Test api call asynchronously for POST request."""
        hook = HttpAsyncHook()

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_post:
            mocked_post.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="POST",
                url="http://test:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                resp = await hook.run(session=session, endpoint="v1/test")
                assert resp.status == 200

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data", [{"item_id": "42"}, "item_id=42"])
    @pytest.mark.parametrize("use_external_session", [True, False])
    @mock.patch(
        "aiohttp.ClientSession.delete", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.delete
    )
    async def test_async_delete_request_preserves_data(self, mocked_delete, data, use_external_session):
        hook = HttpAsyncHook(method="DELETE")
        response = MockAiohttpClientResponse(
            status=200,
            method="DELETE",
            url="http://test:8080/v1/test",
        )
        mocked_delete.return_value = response

        if use_external_session:
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="v1/test", data=data)
        else:
            await hook.run(endpoint="v1/test", data=data)

        assert mocked_delete.call_args.kwargs["data"] == data
        assert mocked_delete.call_args.kwargs["params"] is None

    @pytest.mark.asyncio
    async def test_async_post_request_with_error_code(self):
        """Test api call asynchronously for POST request with error."""
        hook = HttpAsyncHook()

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_post:
            mocked_post.return_value = MockAiohttpClientResponse(
                status=418,
                reason="I am teapot",
                payload={"status": {"status": 418}},
                method="POST",
                url="http://test:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                with pytest.raises(AirflowException):
                    await hook.run(session=session, endpoint="v1/test")

    @pytest.mark.asyncio
    async def test_async_request_uses_connection_extra(self):
        """Test api call asynchronously with a connection that has extra field."""

        connection_extra = {"bearer": "test"}

        hook = HttpAsyncHook()
        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_function:
            mocked_function.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="POST",
                url="http://test:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="v1/test")
                headers = mocked_function.call_args.kwargs.get("headers")
                assert all(
                    key in headers and headers[key] == value for key, value in connection_extra.items()
                )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "setup_connections_with_extras",
        [
            {
                "bearer": "test",
                "proxies": {"http": "http://proxy:80", "https": "https://proxy:80"},
                "timeout": 60,
                "verify": False,
                "allow_redirects": False,
                "max_redirects": 3,
            }
        ],
        indirect=True,
    )
    async def test_async_request_uses_connection_extra_with_requests_parameters(
        self, setup_connections_with_extras
    ):
        """Test api call asynchronously with a connection that has extra field."""
        connection_extra = {"bearer": "test"}
        proxy = {"http": "http://proxy:80", "https": "https://proxy:80"}

        hook = HttpAsyncHook(http_conn_id="http_conn_with_extras")

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_function:
            mocked_function.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="POST",
                url="http://test:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="v1/test")
                headers = mocked_function.call_args.kwargs.get("headers")
                assert all(
                    key in headers and headers[key] == value for key, value in connection_extra.items()
                )
                assert mocked_function.call_args.kwargs.get("proxy") == proxy
                assert mocked_function.call_args.kwargs.get("timeout") == 60
                assert mocked_function.call_args.kwargs.get("verify_ssl") is False
                assert mocked_function.call_args.kwargs.get("allow_redirects") is False
                assert mocked_function.call_args.kwargs.get("max_redirects") == 3

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "setup_connections_with_extras",
        [{"stream": True, "cert": "client.pem", "trust_env": True}],
        indirect=True,
    )
    async def test_async_request_ignores_unsupported_extra_options(
        self, setup_connections_with_extras, caplog
    ):
        """stream/cert/trust_env have no aiohttp equivalent and must not reach the request call."""
        hook = HttpAsyncHook(http_conn_id="http_conn_with_extras")

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_function:
            mocked_function.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="POST",
                url="http://test:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="v1/test")

        kwargs = mocked_function.call_args.kwargs
        assert "stream" not in kwargs
        assert "cert" not in kwargs
        assert "trust_env" not in kwargs
        assert (
            "Ignoring connection extra option(s) cert, stream, trust_env: not supported by HttpAsyncHook."
            in caplog.messages
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "setup_connections_with_extras",
        [{"check_response": False}],
        indirect=True,
    )
    async def test_async_request_does_not_raise_for_status_if_check_response_is_false(
        self, setup_connections_with_extras
    ):
        hook = HttpAsyncHook(http_conn_id="http_conn_with_extras", method="GET")

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.return_value = MockAiohttpClientResponse(
                status=500,
                reason="Internal Server Error",
                method="GET",
                url="http://test:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                resp = await hook.run(session=session, endpoint="v1/test")

        assert resp.status == 500

    @pytest.mark.asyncio
    async def test_build_request_url_from_connection(self):
        conn = get_airflow_connection()
        schema = conn.schema or "http"  # default to http
        hook = HttpAsyncHook()

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_function:
            mocked_function.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="POST",
                url=f"{schema}://test:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="v1/test")
                assert mocked_function.call_args.args[0] == f"{schema}://{conn.host}v1/test"

    @pytest.mark.asyncio
    async def test_build_request_url_from_endpoint_param(self):
        hook = HttpAsyncHook(http_conn_id="http_empty_conn")

        with mock.patch(
            "aiohttp.ClientSession.post", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.post
        ) as mocked_function:
            mocked_function.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="POST",
                url="http://test.com:8080/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="test.com:8080/v1/test")
                assert mocked_function.call_args.args[0] == "http://test.com:8080/v1/test"

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get)
    async def test_async_request_without_extra_headers_uses_native_redirects(self, mocked_get):
        hook = HttpAsyncHook(method="GET", http_conn_id="http_empty_conn")
        mocked_get.return_value = MockAiohttpClientResponse(
            status=200, method="GET", url="http://example.com/v1"
        )
        async with aiohttp.ClientSession() as session:
            await hook.run(session=session, endpoint="http://example.com/v1")
        assert mocked_get.call_count == 1
        assert mocked_get.call_args.kwargs.get("allow_redirects") is None
        assert mocked_get.call_args.kwargs.get("middlewares") is None

    @pytest.mark.asyncio
    async def test_async_config_records_extra_header_names(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="http_redirect_conn",
                conn_type="http",
                host="api.example.com",
                extra=json.dumps({"X-API-Key": "secret", "max_redirects": 3}),
            )
        )
        hook = HttpAsyncHook(http_conn_id="http_redirect_conn")
        config = await hook.config()
        assert config.connection_headers == {"X-API-Key"}
        assert config.extra_options.get("max_redirects") == 3

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get)
    async def test_async_extra_headers_pass_middleware_without_forcing_redirects(
        self, mocked_get, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(
                conn_id="http_redirect_conn",
                conn_type="http",
                host="api.example.com",
                schema="https",
                extra=json.dumps({"X-API-Key": "secret"}),
            )
        )
        hook = HttpAsyncHook(method="GET", http_conn_id="http_redirect_conn")
        mocked_get.return_value = MockAiohttpClientResponse(
            status=200, method="GET", url="https://api.example.com/v1"
        )

        async with aiohttp.ClientSession() as session:
            await hook.run(session=session, endpoint="v1")

        assert mocked_get.call_count == 1
        kwargs = mocked_get.call_args.kwargs
        assert kwargs.get("allow_redirects") is not False
        middlewares = kwargs.get("middlewares")
        assert middlewares
        assert callable(middlewares[0])

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("extra_middlewares_spec", "expected_after_ours"),
        [
            pytest.param("omit", ("session",), id="session-middlewares-kept"),
            pytest.param(None, ("session",), id="explicit-none-keeps-session"),
            pytest.param(("extra",), ("extra",), id="per-request-replaces-session"),
            pytest.param((), (), id="empty-per-request-disables-session"),
        ],
    )
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get)
    async def test_async_extra_headers_compose_middlewares(
        self, mocked_get, create_connection_without_db, extra_middlewares_spec, expected_after_ours
    ):
        create_connection_without_db(
            Connection(
                conn_id="http_redirect_conn",
                conn_type="http",
                host="api.example.com",
                schema="https",
                extra=json.dumps({"X-API-Key": "secret"}),
            )
        )
        hook = HttpAsyncHook(method="GET", http_conn_id="http_redirect_conn")
        mocked_get.return_value = MockAiohttpClientResponse(
            status=200, method="GET", url="https://api.example.com/v1"
        )

        async def session_mw(req, handler):
            return await handler(req)

        async def extra_mw(req, handler):
            return await handler(req)

        by_name = {"session": session_mw, "extra": extra_mw}
        if extra_middlewares_spec == "omit":
            extra_options: dict[str, object] = {}
        elif extra_middlewares_spec is None:
            extra_options = {"middlewares": None}
        else:
            extra_options = {"middlewares": tuple(by_name[name] for name in extra_middlewares_spec)}

        async with aiohttp.ClientSession(middlewares=(session_mw,)) as session:
            await hook.run(session=session, endpoint="v1", extra_options=extra_options)

        middlewares = mocked_get.call_args.kwargs["middlewares"]
        assert middlewares[0] not in (session_mw, extra_mw)
        assert middlewares[1:] == tuple(by_name[name] for name in expected_after_ours)

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get)
    async def test_async_allow_redirects_false_is_a_single_call(
        self, mocked_get, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(
                conn_id="http_redirect_conn",
                conn_type="http",
                host="api.example.com",
                schema="https",
                extra=json.dumps({"X-API-Key": "secret"}),
            )
        )
        hook = HttpAsyncHook(method="GET", http_conn_id="http_redirect_conn")
        mocked_get.return_value = MockAiohttpClientResponse(
            status=302,
            method="GET",
            url="https://api.example.com/v1",
            headers={"Location": "https://cdn.example.com/file"},
        )

        async with aiohttp.ClientSession() as session:
            resp = await hook.run(
                session=session,
                endpoint="v1",
                extra_options={"allow_redirects": False},
            )

        assert resp.status == 302
        assert mocked_get.call_count == 1
        assert mocked_get.call_args.kwargs["headers"]["X-API-Key"] == "secret"
        assert mocked_get.call_args.kwargs.get("allow_redirects") is False

    @pytest.mark.asyncio
    @mock.patch("aiohttp.ClientSession.head", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.head)
    async def test_async_head_with_extra_does_not_force_allow_redirects(
        self, mocked_head, create_connection_without_db
    ):
        create_connection_without_db(
            Connection(
                conn_id="http_redirect_conn",
                conn_type="http",
                host="api.example.com",
                schema="https",
                extra=json.dumps({"X-API-Key": "secret"}),
            )
        )
        hook = HttpAsyncHook(method="HEAD", http_conn_id="http_redirect_conn")
        mocked_head.return_value = MockAiohttpClientResponse(
            status=200, method="HEAD", url="https://api.example.com/v1"
        )

        async with aiohttp.ClientSession() as session:
            await hook.run(session=session, endpoint="v1")

        assert mocked_head.call_count == 1
        kwargs = mocked_head.call_args.kwargs
        assert kwargs.get("allow_redirects") is not True
        assert kwargs.get("middlewares")

    @pytest.fixture
    def redirect_servers(self):
        @contextlib.asynccontextmanager
        async def _start(*, same_origin: bool = False):
            seen: dict[str, CIMultiDict] = {}

            async def dest(request: web.Request) -> web.Response:
                seen["dest"] = CIMultiDict(request.headers)
                return web.Response(text="ok")

            def start_handler(location: str):
                async def start(request: web.Request) -> web.StreamResponse:
                    seen["start"] = CIMultiDict(request.headers)
                    raise web.HTTPFound(location)

                return start

            if same_origin:
                app = web.Application()
                app.router.add_get("/dest", dest)
                app.router.add_get("/start", start_handler("/dest"))
                async with TestServer(app) as origin_server:
                    yield origin_server, seen
                return

            dest_app = web.Application()
            dest_app.router.add_get("/dest", dest)
            async with TestServer(dest_app) as dest_server:
                origin_app = web.Application()
                origin_app.router.add_get("/start", start_handler(str(dest_server.make_url("/dest"))))
                async with TestServer(origin_app) as origin_server:
                    yield origin_server, seen

        return _start

    @pytest.mark.asyncio
    @pytest.mark.parametrize("same_origin", [True, False])
    async def test_async_connection_header_is_only_forwarded_on_a_same_origin_redirect(
        self, same_origin, create_connection_without_db, redirect_servers
    ):
        async with redirect_servers(same_origin=same_origin) as (origin_server, seen):
            create_connection_without_db(
                Connection(
                    conn_id="http_redirect_live",
                    conn_type="http",
                    host=origin_server.host,
                    port=origin_server.port,
                    schema="http",
                    extra=json.dumps({"X-API-Key": "secret"}),
                )
            )
            hook = HttpAsyncHook(method="GET", http_conn_id="http_redirect_live")
            resp = await hook.run(endpoint="start")
            try:
                assert resp.status == 200
                assert await resp.text() == "ok"
                assert len(resp.history) == 1
                assert seen["start"]["X-API-Key"] == "secret"
                if same_origin:
                    assert seen["dest"]["X-API-Key"] == "secret"
                else:
                    assert "X-API-Key" not in seen["dest"]
            finally:
                resp.release()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("caller_header_name", ["Accept", "accept", "ACCEPT"])
    async def test_caller_header_overriding_connection_header_is_kept(
        self, create_connection_without_db, redirect_servers, caller_header_name
    ):
        async with redirect_servers(same_origin=False) as (origin_server, seen):
            create_connection_without_db(
                Connection(
                    conn_id="http_redirect_caller_override",
                    conn_type="http",
                    host=origin_server.host,
                    port=origin_server.port,
                    schema="http",
                    extra=json.dumps({"X-API-Key": "secret", "Accept": "application/json"}),
                )
            )
            hook = HttpAsyncHook(method="GET", http_conn_id="http_redirect_caller_override")
            resp = await hook.run(
                endpoint="start",
                headers={caller_header_name: "text/csv", "X-Caller": "c"},
            )
            try:
                assert resp.status == 200
                assert len(resp.history) == 1
                assert seen["start"]["X-API-Key"] == "secret"
                assert seen["start"]["Accept"] == "text/csv"
                assert seen["start"]["X-Caller"] == "c"
                assert "X-API-Key" not in seen["dest"]
                assert seen["dest"]["Accept"] == "text/csv"
                assert seen["dest"]["X-Caller"] == "c"
            finally:
                resp.release()


class _FakeClientRequest:
    def __init__(self, url: str, headers):
        self.url = url
        self.headers = headers


async def _passthrough_handler(req):
    return req


class TestConnectionHeaderMiddleware:
    @pytest.mark.asyncio
    async def test_cross_host_strips_extra_keeps_caller_auth_headers(self):
        middleware = _build_connection_header_middleware({"X-API-Key"})
        headers = CIMultiDict(
            {
                "X-API-Key": "secret",
                "Authorization": "Bearer token",
                "Cookie": "sid=1",
                "Proxy-Authorization": "Basic abc",
            }
        )
        first = _FakeClientRequest("https://api.example.com/v1", headers)
        await middleware(first, _passthrough_handler)
        assert first.headers["X-API-Key"] == "secret"
        assert first.headers["Authorization"] == "Bearer token"
        assert first.headers["Cookie"] == "sid=1"
        assert first.headers["Proxy-Authorization"] == "Basic abc"

        second = _FakeClientRequest(
            "https://cdn.example.com/file",
            CIMultiDict(headers),
        )
        await middleware(second, _passthrough_handler)
        assert "X-API-Key" not in second.headers
        assert second.headers["Authorization"] == "Bearer token"
        assert second.headers["Cookie"] == "sid=1"
        assert second.headers["Proxy-Authorization"] == "Basic abc"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("first_url", "second_url", "keep_extra"),
        [
            pytest.param(
                "https://api.example.com/v1",
                "https://api.example.com/v2",
                True,
                id="same-host",
            ),
            pytest.param(
                "https://api.example.com/v1",
                urljoin("https://api.example.com/v1", "/v2"),
                True,
                id="relative",
            ),
            pytest.param(
                "http://api.example.com/v1",
                "https://api.example.com/v1",
                True,
                id="default-port-http-https",
            ),
            pytest.param(
                "https://api.example.com/v1",
                "https://api.example.com:8443/v1",
                False,
                id="port-change",
            ),
            pytest.param(
                "https://api.example.com/v1",
                "https://other.example.com/v1",
                False,
                id="hostname-change",
            ),
        ],
    )
    async def test_origin_leave_controls_extra(self, first_url, second_url, keep_extra):
        middleware = _build_connection_header_middleware({"X-API-Key"})
        first = _FakeClientRequest(first_url, CIMultiDict({"X-API-Key": "secret"}))
        await middleware(first, _passthrough_handler)
        assert first.headers["X-API-Key"] == "secret"

        second = _FakeClientRequest(second_url, CIMultiDict({"X-API-Key": "secret"}))
        await middleware(second, _passthrough_handler)
        assert ("X-API-Key" in second.headers) is keep_extra

    @pytest.mark.asyncio
    async def test_accept_in_extra_strips_accept_only(self):
        middleware = _build_connection_header_middleware({"Accept"})
        headers = CIMultiDict({"Accept": "application/json", "X-Request-Id": "req-1"})
        first = _FakeClientRequest("https://api.example.com/v1", headers)
        await middleware(first, _passthrough_handler)
        assert first.headers["Accept"] == "application/json"

        second = _FakeClientRequest("https://cdn.example.com/file", CIMultiDict(headers))
        await middleware(second, _passthrough_handler)
        assert "Accept" not in second.headers
        assert second.headers["X-Request-Id"] == "req-1"


class TestRedirectLeavesOrigin:
    @pytest.mark.parametrize(
        ("old_url", "new_url", "leaves"),
        [
            ("https://api.example.com/a", "https://cdn.example.com/a", True),
            ("https://api.example.com/a", "https://api.example.com/b", False),
            ("http://api.example.com/a", "https://api.example.com/a", False),
            ("http://api.example.com:80/a", "https://api.example.com/a", False),
            ("http://api.example.com/a", "https://api.example.com:443/a", False),
            ("https://api.example.com/a", "https://api.example.com:443/a", False),
            ("https://api.example.com/a", "https://api.example.com:8443/a", True),
            ("https://api.example.com/a", "http://api.example.com/a", True),
            ("http://api.example.com:8080/a", "https://api.example.com/a", True),
        ],
    )
    def test_redirect_leaves_origin(self, old_url, new_url, leaves):
        assert _redirect_leaves_origin(old_url, new_url) is leaves
        assert requests.Session().should_strip_auth(old_url, new_url) is leaves


@pytest.mark.usefixtures("stable_dns_import")
class TestHttpAsyncHookSrvLookup:
    """Test DNS SRV record resolution support in HttpAsyncHook."""

    @pytest.fixture(autouse=True)
    def setup_connections(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="http_async_srv_conn",
                conn_type="http",
                host="_http._tcp.example.com",
                schema="https",
                extra=json.dumps({"srv_lookup": True}),
            )
        )

    @staticmethod
    def _make_srv_answer(priority: int, port: int, target: str, weight: int = 0):
        return SimpleNamespace(priority=priority, port=port, target=target, weight=weight)

    @pytest.mark.asyncio
    @mock.patch("dns.asyncresolver.resolve", autospec=True)
    async def test_run_resolves_srv_record(self, mock_resolve):
        mock_resolve.return_value = [self._make_srv_answer(10, 8443, "svc-1.example.com.")]
        hook = HttpAsyncHook(http_conn_id="http_async_srv_conn", method="GET")

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.return_value = MockAiohttpClientResponse(
                status=200,
                payload={"status": {"status": 200}},
                method="GET",
                url="https://svc-1.example.com:8443/v1/test",
            )
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="v1/test")

        assert mocked_get.call_args.args[0] == "https://svc-1.example.com:8443/v1/test"
        mock_resolve.assert_called_once_with("_http._tcp.example.com", "SRV")

    @pytest.mark.asyncio
    @mock.patch("dns.asyncresolver.resolve", autospec=True)
    async def test_run_resolves_srv_record_on_every_call(self, mock_resolve):
        mock_resolve.return_value = [self._make_srv_answer(10, 8080, "svc-1.example.com.")]
        hook = HttpAsyncHook(http_conn_id="http_async_srv_conn", method="GET")

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.return_value = MockAiohttpClientResponse(
                status=200, payload={}, method="GET", url="https://svc-1.example.com:8080"
            )
            async with aiohttp.ClientSession() as session:
                await hook.run(session=session, endpoint="a")
                await hook.run(session=session, endpoint="b")

        assert mock_resolve.call_count == 2

    @pytest.mark.parametrize(
        "primary_error",
        [
            pytest.param(
                aiohttp.ClientConnectorError(CONNECTION_KEY, OSError("refused")), id="connector-error"
            ),
            pytest.param(aiohttp.ConnectionTimeoutError("timed out"), id="connection-timeout"),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("dns.asyncresolver.resolve", autospec=True)
    async def test_run_fails_over_to_next_srv_target(self, mock_resolve, primary_error):
        mock_resolve.return_value = [
            self._make_srv_answer(20, 8443, "backup.example.com."),
            self._make_srv_answer(10, 8443, "primary.example.com."),
        ]
        hook = HttpAsyncHook(http_conn_id="http_async_srv_conn", method="GET")
        backup_response = MockAiohttpClientResponse(
            status=200, payload={}, method="GET", url="https://backup.example.com:8443/v1/test"
        )

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.side_effect = [primary_error, backup_response]
            async with aiohttp.ClientSession() as session:
                response = await hook.run(session=session, endpoint="v1/test")

        assert response is backup_response
        assert [call.args[0] for call in mocked_get.call_args_list] == [
            "https://primary.example.com:8443/v1/test",
            "https://backup.example.com:8443/v1/test",
        ]

    @pytest.mark.asyncio
    @mock.patch("dns.asyncresolver.resolve", autospec=True)
    async def test_run_does_not_fail_over_post_with_unreachable_redirect_target(
        self, mock_resolve, monkeypatch
    ):
        """The primary has already handled the POST, so the backup must not get it too."""
        received = []

        async def redirect(request: web.Request) -> web.Response:
            received.append("primary" if request.app is primary_app else "backup")
            return web.Response(status=303, headers={"Location": f"http://127.0.0.1:{unused_port()}/"})

        primary_app, backup_app = web.Application(), web.Application()
        primary_app.router.add_post("/submit", redirect)
        backup_app.router.add_post("/submit", redirect)
        monkeypatch.setenv(
            "AIRFLOW_CONN_HTTP_SRV_REDIRECT",
            json.dumps(
                {"conn_type": "http", "host": "_http._tcp.example.com", "extra": {"srv_lookup": True}}
            ),
        )
        hook = HttpAsyncHook(http_conn_id="http_srv_redirect", method="POST", retry_delay=0)

        async with TestServer(primary_app) as primary, TestServer(backup_app) as backup:
            mock_resolve.return_value = [
                self._make_srv_answer(10, primary.port, "127.0.0.1."),
                self._make_srv_answer(20, backup.port, "127.0.0.1."),
            ]
            with pytest.raises(aiohttp.ClientConnectorError):
                await hook.run(endpoint="submit")

        assert received == ["primary"]

    @pytest.mark.parametrize(
        ("errors", "expected_error"),
        [
            pytest.param(
                [aiohttp.ClientConnectorError(CONNECTION_KEY, OSError("refused"))] * 4,
                aiohttp.ClientConnectorError,
                id="all-targets-unreachable",
            ),
            pytest.param(
                [aiohttp.ServerDisconnectedError()] * 3,
                aiohttp.ServerDisconnectedError,
                id="failure-after-connect-does-not-fail-over",
            ),
        ],
    )
    @pytest.mark.asyncio
    @mock.patch("dns.asyncresolver.resolve", autospec=True)
    async def test_run_raises_without_further_failover(self, mock_resolve, errors, expected_error):
        mock_resolve.return_value = [
            self._make_srv_answer(10, 8443, "primary.example.com."),
            self._make_srv_answer(20, 8443, "backup.example.com."),
        ]
        hook = HttpAsyncHook(http_conn_id="http_async_srv_conn", method="GET", retry_delay=0)

        with mock.patch(
            "aiohttp.ClientSession.get", new_callable=mock.AsyncMock, spec=aiohttp.ClientSession.get
        ) as mocked_get:
            mocked_get.side_effect = errors
            async with aiohttp.ClientSession() as session:
                with pytest.raises(expected_error):
                    await hook.run(session=session, endpoint="v1/test")

        assert mocked_get.call_count == len(errors)

    @pytest.mark.asyncio
    async def test_config_only_puts_string_values_in_headers(self, create_connection_without_db):
        create_connection_without_db(
            Connection(
                conn_id="http_async_srv_conn_extra",
                conn_type="http",
                host="_http._tcp.example.com",
                schema="https",
                extra=json.dumps({"srv_lookup": True}),
            )
        )
        hook = HttpAsyncHook(http_conn_id="http_async_srv_conn_extra", method="GET")

        config = await hook.config()

        assert all(isinstance(value, str) for value in config.headers.values())

    @pytest.mark.asyncio
    async def test_resolve_srv_targets_async_dns_failure_raises(self):
        import dns.exception

        with mock.patch("dns.asyncresolver.resolve", autospec=True) as mock_resolve:
            mock_resolve.side_effect = dns.exception.DNSException("boom")
            hook = HttpAsyncHook()

            with pytest.raises(HttpSrvLookupException, match="Failed to resolve SRV record"):
                await hook._resolve_srv_targets_async("_http._tcp.example.com")

    @pytest.mark.asyncio
    async def test_resolve_srv_targets_async_missing_dependency_raises(self):
        hook = HttpAsyncHook()
        with mock.patch.dict(sys.modules, {"dns": None, "dns.asyncresolver": None, "dns.exception": None}):
            with pytest.raises(HttpSrvLookupException, match="dnspython"):
                await hook._resolve_srv_targets_async("_http._tcp.example.com")
