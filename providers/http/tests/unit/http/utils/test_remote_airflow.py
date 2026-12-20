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

import pytest

from airflow.models import Connection
from airflow.providers.common.compat.sdk import AirflowFailException
from airflow.providers.http.utils.remote_airflow import (
    DEFAULT_REQUEST_TIMEOUT_SECONDS,
    RemoteAirflowApiMixin,
)

REMOTE = "http://remote-airflow:8080"


class Remote(RemoteAirflowApiMixin):
    def __init__(self, http_conn_id: str = "remote", api_version="v2") -> None:
        self.http_conn_id = http_conn_id
        self.api_version = api_version


@pytest.fixture(autouse=True)
def remote_connections(create_connection_without_db):
    for conn_id, login, extra in (("remote", "bot", '{"timeout": [5, 60]}'), ("remote_no_auth", None, None)):
        create_connection_without_db(
            Connection(
                conn_id=conn_id,
                conn_type="http",
                host="remote-airflow",
                port=8080,
                login=login,
                password="secret" if login else None,
                extra=extra,
            )
        )


class TestRemoteAirflowApiMixin:
    def test_connect_reads_the_timeout_and_gets_a_token(self, requests_mock):
        requests_mock.post(f"{REMOTE}/auth/token", json={"access_token": "jwt"})
        remote = Remote()

        remote._connect_to_remote()

        assert remote._access_token == "jwt"
        assert remote._request_timeout == (5, 60)
        # The token request itself must not hang either.
        assert requests_mock.last_request.timeout == (5, 60)

    @pytest.mark.parametrize("remote", [Remote(api_version="v1"), Remote("remote_no_auth")], ids=["v1", "v2"])
    def test_connect_without_a_token(self, requests_mock, remote):
        remote._connect_to_remote()

        assert remote._access_token is None
        assert requests_mock.call_count == 0

    def test_default_timeout(self):
        remote = Remote("remote_no_auth")

        remote._connect_to_remote()

        assert remote._request_timeout == DEFAULT_REQUEST_TIMEOUT_SECONDS

    def test_expected_error_is_returned(self, requests_mock):
        requests_mock.get(f"{REMOTE}/path", status_code=409)

        assert Remote()._send("GET", "path", expected_errors={409}).status_code == 409
        with pytest.raises(AirflowFailException, match="returned 409"):
            Remote()._send("GET", "path", expected_errors={404})

    def test_expired_token_is_replaced(self, requests_mock):
        requests_mock.post(f"{REMOTE}/auth/token", [{"json": {"access_token": t}} for t in ("old", "new")])
        requests_mock.post(f"{REMOTE}/path", status_code=401)
        path = requests_mock.post(
            f"{REMOTE}/path", request_headers={"Authorization": "Bearer new"}, json={"ok": True}
        )
        remote = Remote()
        remote._connect_to_remote()

        assert remote._send("POST", "path", json={"a": 1}).json() == {"ok": True}

        assert path.last_request.json() == {"a": 1}
        # Kept for the next requests.
        assert remote._access_token == "new"

    def test_new_token_is_requested_once_if_it_does_not_help(self, requests_mock):
        token = requests_mock.post(f"{REMOTE}/auth/token", json={"access_token": "jwt"})
        path = requests_mock.get(f"{REMOTE}/path", status_code=401)
        remote = Remote()
        remote._connect_to_remote()

        with pytest.raises(AirflowFailException, match="returned 401"):
            remote._send("GET", "path")

        assert (token.call_count, path.call_count) == (2, 2)

    @pytest.mark.parametrize("remote", [Remote(api_version="v1"), Remote("remote_no_auth")], ids=["v1", "v2"])
    def test_unauthorized_without_a_token_is_not_sent_again(self, requests_mock, remote):
        path = requests_mock.get(f"{REMOTE}/path", status_code=401)
        remote._connect_to_remote()

        with pytest.raises(AirflowFailException, match="returned 401"):
            remote._send("GET", "path")

        assert path.call_count == 1
