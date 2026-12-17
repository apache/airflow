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

from unittest import mock

import pypi_metadata as pypi
import pytest
import requests


def make_response(status, retry_after=None):
    response = requests.Response()
    response.status_code = status
    if retry_after is not None:
        response.headers["Retry-After"] = retry_after
    return response


@pytest.mark.parametrize(
    ("failure", "delay"),
    [
        (requests.exceptions.SSLError("UNEXPECTED_EOF_WHILE_READING"), 1.5),
        (requests.ReadTimeout(), 1.5),
        (requests.ConnectionError(), 1.5),
        (requests.exceptions.ChunkedEncodingError(), 1.5),
        (make_response(429, "7"), 7),
        (make_response(500), 1.5),
        (make_response(502), 1.5),
        (make_response(503, "120"), 30),
        (make_response(504, "invalid"), 1.5),
    ],
)
@mock.patch.object(pypi, "time", autospec=True)
@mock.patch.object(pypi, "random", autospec=True)
@mock.patch.object(requests.Session, "get", autospec=True)
def test_retry_only_failed_lookup(mock_get, mock_random, mock_time, failure, delay):
    mock_random.random.return_value = 0.5
    success = make_response(200)
    mock_get.side_effect = [success, failure, success]
    with pypi.open_pypi_executor(1) as executor:
        assert list(executor.map(pypi.fetch_pypi_metadata, ["a", "b"])) == [success, success]
    assert [call.args[1] for call in mock_get.call_args_list] == [
        f"https://pypi.org/pypi/{name}/json" for name in ("a", "b", "b")
    ]
    mock_time.sleep.assert_called_once_with(delay)


@pytest.mark.parametrize(
    ("failure", "attempts"),
    [
        (requests.exceptions.SSLError("CERTIFICATE_VERIFY_FAILED"), 1),
        (make_response(404), 1),
        (make_response(403), 1),
        (requests.ReadTimeout(), 4),
        (make_response(503), 4),
    ],
)
@mock.patch.object(pypi, "time", autospec=True)
@mock.patch.object(pypi, "random", autospec=True)
@mock.patch.object(requests, "get", autospec=True)
def test_stop_retrying(mock_get, mock_random, mock_time, failure, attempts):
    mock_random.random.return_value = 0.5
    mock_get.side_effect = [failure] * attempts
    if isinstance(failure, Exception):
        with pytest.raises(type(failure)) as exc:
            pypi.fetch_pypi_metadata("a")
        assert exc.value is failure
    else:
        assert pypi.fetch_pypi_metadata("a") is failure
    assert mock_get.call_count == attempts
    assert mock_time.sleep.call_args_list == [mock.call(delay) for delay in (1.5, 2.5, 4.5)[: attempts - 1]]
