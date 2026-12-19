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

import io
import json
from unittest import mock

import pytest
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.response import HTTPResponse

from sphinx_exts import extra_provider_files_with_substitutions

PYPI_JSON = {"releases": {"1.0.0": [{"upload_time": "2024-01-02T03:04:05"}], "1.1.0rc1": []}}


def _build_pypi_response(status: int = 200, payload: dict | None = None) -> HTTPResponse:
    return HTTPResponse(
        body=io.BytesIO(json.dumps(PYPI_JSON if payload is None else payload).encode()),
        status=status,
        headers={"Content-Type": "application/json"},
        preload_content=False,
    )


@pytest.mark.parametrize(
    "first_attempt",
    [
        pytest.param(ConnectionResetError(104, "Connection reset by peer"), id="connection-reset"),
        pytest.param(_build_pypi_response(status=503, payload={}), id="service-unavailable"),
    ],
)
@mock.patch.object(HTTPConnectionPool, "_make_request", autospec=True)
def test_get_all_versions_retries_transient_pypi_failure(mock_make_request, first_attempt):
    mock_make_request.side_effect = [first_attempt, _build_pypi_response()]

    versions = extra_provider_files_with_substitutions._get_all_versions("apache-airflow-providers-common-io")

    assert versions == [("1.0.0", "2024-01-02")]
    assert mock_make_request.call_count == 2


@mock.patch.object(HTTPConnectionPool, "_make_request", autospec=True)
def test_get_all_versions_returns_empty_for_provider_not_on_pypi(mock_make_request):
    mock_make_request.return_value = _build_pypi_response(status=404, payload={"message": "Not Found"})

    versions = extra_provider_files_with_substitutions._get_all_versions(
        "apache-airflow-providers-unreleased"
    )

    assert versions == []
