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

import hashlib
import io
import logging
import runpy
from unittest import mock

import pytest
import requests
from urllib3.connectionpool import HTTPConnectionPool
from urllib3.response import HTTPResponse

from docs.utils import conf_constants


@pytest.fixture
def swagger_cache(tmp_path, monkeypatch):
    monkeypatch.setenv("no_proxy", "unpkg.com")
    monkeypatch.setattr(conf_constants, "GENERATED_PATH", tmp_path)
    monkeypatch.setattr(conf_constants, "BASIC_SPHINX_EXTENSIONS", [])
    monkeypatch.setattr(conf_constants, "BASIC_AUTOAPI_IGNORE_PATTERNS", [])
    monkeypatch.setattr(logging.getLogger("sphinx.autoapi.mappers.base"), "filters", [])
    monkeypatch.setenv("BUILDING_AIRFLOW_DOCS", "TRUE")
    monkeypatch.setenv("AIRFLOW_PACKAGE_NAME", "apache-airflow-providers-keycloak")
    monkeypatch.setattr(
        conf_constants,
        "_SWAGGER_UI_SHA256",
        {
            url: hashlib.sha256(url.rsplit("/", 1)[-1].encode()).hexdigest()
            for url in (
                conf_constants.SWAGGER_PRESENT_URI,
                conf_constants.SWAGGER_BUNDLE_URI,
                conf_constants.SWAGGER_CSS_URI,
            )
        },
        raising=False,
    )
    return tmp_path / "_swagger_ui_cache" / conf_constants._SWAGGER_VERSION


def _build_response(status, body=b"", headers=None):
    return HTTPResponse(body=io.BytesIO(body), status=status, headers=headers, preload_content=False)


@mock.patch.object(HTTPConnectionPool, "_make_request", autospec=True)
def test_swagger_ui_retries_and_shares_pinned_assets_between_packages(mock_request, swagger_cache):
    assets = {
        "swagger_present_uri": "swagger-ui-standalone-preset.js",
        "swagger_bundle_uri": "swagger-ui-bundle.js",
        "swagger_css_uri": "swagger-ui.css",
    }
    mock_request.side_effect = [
        _build_response(302, headers={"Location": "http://unpkg.com/mirror/swagger-ui-standalone-preset.js"}),
        _build_response(503),
        *(_build_response(200, name.encode()) for name in assets.values()),
    ]

    swagger_cache.mkdir(parents=True)
    (swagger_cache / "swagger-ui.css").write_bytes(b"<html>Bad Gateway</html>")

    for conf in ("devel-common/src/docs/provider_conf.py", "airflow-core/docs/conf.py"):
        config = runpy.run_path(str(conf_constants.AIRFLOW_REPO_ROOT_PATH / conf))
        assert config["swagger_mirror_external_resources"] is True
        for key, name in assets.items():
            assert config[key] == (swagger_cache / name).as_uri()
            assert (swagger_cache / name).read_bytes() == name.encode()
        assert mock_request.call_count == 5

    prefix = f"/swagger-ui-dist@{conf_constants._SWAGGER_VERSION}"
    assert [call.args[3] for call in mock_request.call_args_list] == [
        f"{prefix}/swagger-ui-standalone-preset.js",
        "/mirror/swagger-ui-standalone-preset.js",
        "/mirror/swagger-ui-standalone-preset.js",
        f"{prefix}/swagger-ui-bundle.js",
        f"{prefix}/swagger-ui.css",
    ]


@pytest.mark.parametrize(
    ("status", "body", "attempts", "error"),
    [
        *((code, b"", 4, requests.HTTPError) for code in (429, 500, 502, 503, 504)),
        (404, b"", 1, requests.HTTPError),
        (200, b"", 1, ValueError),
        (200, b"Bad Gateway", 1, ValueError),
        (206, b"swagger-ui-standalone-preset.js", 1, ValueError),
    ],
)
@mock.patch("urllib3.util.retry.time", autospec=True)
@mock.patch.object(HTTPConnectionPool, "_make_request", autospec=True)
def test_swagger_ui_rejects_failed_downloads(
    mock_request, mock_time, swagger_cache, status, body, attempts, error
):
    headers = {"Retry-After": "120"} if status == 503 else {}
    mock_request.side_effect = [_build_response(status, body, headers) for _ in range(attempts)]

    with pytest.raises(error, match=str(status)) as exc:
        runpy.run_path(str(conf_constants.AIRFLOW_CORE_DOCS_PATH / "conf.py"))

    assert conf_constants.SWAGGER_PRESENT_URI in str(exc.value)
    assert mock_request.call_count == attempts
    assert mock_time.sleep.call_args_list == ([mock.call(2), mock.call(4)] if attempts > 1 else [])
    assert not (swagger_cache / "swagger-ui-standalone-preset.js").exists()
