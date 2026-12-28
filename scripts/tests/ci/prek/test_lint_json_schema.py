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

from pathlib import Path
from unittest import mock

import lint_json_schema as lint
import pytest
import requests
from lint_json_schema import (
    MAX_RETRIES,
    REQUEST_TIMEOUT_SECONDS,
    fetch_and_cache,
    get_with_retry,
)

URL = "https://raw.githubusercontent.com/org/repo/main/schema.json"


def _response(status_code: int, content: bytes = b"{}") -> mock.Mock:
    response = mock.Mock(spec=requests.Response)
    response.status_code = status_code
    response.content = content
    response.headers = {}
    return response


def test_get_with_retry_retries_transient_http_error():
    responses = [_response(503), _response(200)]

    with (
        mock.patch("lint_json_schema.requests.get", autospec=True, side_effect=responses) as get,
        mock.patch("lint_json_schema.time.sleep", autospec=True) as sleep,
    ):
        assert get_with_retry(URL) is responses[1]

    assert get.call_args_list == [
        mock.call(URL, headers=None, timeout=REQUEST_TIMEOUT_SECONDS),
        mock.call(URL, headers=None, timeout=REQUEST_TIMEOUT_SECONDS),
    ]
    sleep.assert_called_once_with(1)


def test_get_with_retry_does_not_retry_permanent_http_error():
    response = _response(404)
    response.raise_for_status.side_effect = requests.HTTPError("404")

    with (
        mock.patch("lint_json_schema.requests.get", autospec=True, return_value=response) as get,
        mock.patch("lint_json_schema.time.sleep", autospec=True) as sleep,
    ):
        with pytest.raises(requests.HTTPError, match="404"):
            get_with_retry(URL)

    get.assert_called_once_with(URL, headers=None, timeout=REQUEST_TIMEOUT_SECONDS)
    sleep.assert_not_called()


def test_get_with_retry_retries_connection_error_until_limit():
    with (
        mock.patch(
            "lint_json_schema.requests.get",
            autospec=True,
            side_effect=requests.ConnectionError("temporary failure"),
        ) as get,
        mock.patch("lint_json_schema.time.sleep", autospec=True) as sleep,
    ):
        with pytest.raises(requests.ConnectionError, match="temporary failure"):
            get_with_retry(URL)

    assert get.call_count == MAX_RETRIES + 1
    assert sleep.call_args_list == [mock.call(1), mock.call(2), mock.call(4)]


def test_get_with_retry_raises_after_final_transient_http_error():
    response = _response(503)
    response.raise_for_status.side_effect = requests.HTTPError("503")

    with (
        mock.patch("lint_json_schema.requests.get", autospec=True, return_value=response) as get,
        mock.patch("lint_json_schema.time.sleep", autospec=True) as sleep,
    ):
        with pytest.raises(requests.HTTPError, match="503"):
            get_with_retry(URL)

    assert get.call_count == MAX_RETRIES + 1
    assert sleep.call_args_list == [mock.call(1), mock.call(2), mock.call(4)]


def test_fetch_and_cache_retries_transient_http_error(tmp_path):
    responses = [_response(503), _response(200, b'{"type": "object"}')]

    with (
        mock.patch.object(lint, "_cache_dir", autospec=True, return_value=tmp_path),
        mock.patch("lint_json_schema.requests.get", autospec=True, side_effect=responses),
        mock.patch("lint_json_schema.time.sleep", autospec=True),
    ):
        cache_file = fetch_and_cache(URL, "schema.json")

    assert Path(cache_file).read_bytes() == b'{"type": "object"}'


@pytest.mark.parametrize(
    "url",
    [
        pytest.param("http://raw.githubusercontent.com/org/repo/main/schema.json", id="plain-http"),
        pytest.param("https://example.com/schema.json", id="other-host"),
        pytest.param("https://169.254.169.254/latest/meta-data/", id="metadata-address"),
        pytest.param("https://raw.githubusercontent.com.example.com/schema.json", id="lookalike-host"),
        pytest.param("file:///etc/passwd", id="file-scheme"),
    ],
)
def test_get_with_retry_refuses_url_outside_allowlist_without_fetching(url):
    with mock.patch("lint_json_schema.requests.get", autospec=True) as get:
        with pytest.raises(ValueError, match="^Refusing to fetch"):
            get_with_retry(url)

    get.assert_not_called()
