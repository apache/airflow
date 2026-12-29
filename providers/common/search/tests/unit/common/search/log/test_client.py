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
import gzip
import json
import ssl
import warnings
from unittest import mock

import httpx2
import pytest

from airflow.providers.common.compat.sdk import AirflowConfigException
from airflow.providers.common.search.log.client import (
    SearchBulkWriteError,
    SearchError,
    SearchHttpClient,
    SearchNotFoundError,
    _coerce_bool,
    _coerce_float,
    _coerce_int,
    format_url,
    strip_userinfo,
)


class TestUrlAndCoercionHelpers:
    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            ("localhost:9200", "http://localhost:9200"),
            ("http://localhost:9200", "http://localhost:9200"),
            ("https://search.example.com", "https://search.example.com"),
            ("https://[::1]:9200/es", "https://[::1]:9200/es"),
            (
                "https://user:pass@search.example.com:9200/prefix",
                "https://user:pass@search.example.com:9200/prefix",
            ),
        ],
    )
    def test_format_url_valid(self, host, expected):
        assert format_url(host) == expected

    @pytest.mark.parametrize("host", ["", "http://", "https://", "http://host:notaport"])
    def test_format_url_invalid(self, host):
        with pytest.raises(ValueError, match="not a valid URL"):
            format_url(host)

    def test_format_url_rejects_non_http_scheme_and_redacts_credentials(self):
        with pytest.raises(ValueError, match="Unsupported URL scheme 'ftp'"):
            format_url("ftp://user:topsecret@host:9200")

        with pytest.raises(ValueError, match="not a valid URL") as exc_info:
            format_url("https://user:topsecret@")
        assert "topsecret" not in str(exc_info.value)

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("https://user:secret@search.example.com:9200/path", "https://search.example.com:9200/path"),
            ("https://user:secret@[::1]:9200/es", "https://[::1]:9200/es"),
            ("http://user@search.example.com", "http://search.example.com"),
            ("http://search.example.com:9200", "http://search.example.com:9200"),
            ("not-a-url", "not-a-url"),
            ("http://user:topsecret@[bad-ipv6", "http://[bad-ipv6"),
            ("http://user:topsecret@host:notaport", "http://host:notaport"),
            ("http://user:p@ssword@host:notaport", "http://host:notaport"),
            ("https://user:p@ssword@", "https://"),
        ],
    )
    def test_strip_userinfo(self, url, expected):
        assert strip_userinfo(url) == expected

    def test_strip_userinfo_non_string(self):
        assert strip_userinfo(123) == 123  # type: ignore[arg-type]

    @pytest.mark.parametrize(
        ("raw", "expected"),
        [
            (True, True),
            (False, False),
            (1, True),
            (0, False),
            ("True", True),
            ("true", True),
            ("yes", True),
            ("1", True),
            ("on", True),
            ("False", False),
            ("false", False),
            ("no", False),
            ("0", False),
            ("off", False),
        ],
    )
    def test_coerce_bool_valid(self, raw, expected):
        assert _coerce_bool(raw, key_name="flag") is expected

    @pytest.mark.parametrize("raw", ["", "maybe", object()])
    def test_coerce_bool_invalid(self, raw):
        with pytest.raises(AirflowConfigException, match="Invalid boolean value"):
            _coerce_bool(raw, key_name="flag")

    @pytest.mark.parametrize(("raw", "expected"), [(None, 30.0), ("", 30.0), ("15.5", 15.5), (10, 10.0)])
    def test_coerce_float_valid(self, raw, expected):
        assert _coerce_float(raw, default=30.0) == expected

    @pytest.mark.parametrize("raw", [True, "abc", "0", -1.5, "inf", "-inf", "nan"])
    def test_coerce_float_invalid(self, raw):
        with pytest.raises(AirflowConfigException):
            _coerce_float(raw, default=30.0)

    @pytest.mark.parametrize(("raw", "expected"), [(None, 3), ("", 3), ("5", 5), (0, 0)])
    def test_coerce_int_valid(self, raw, expected):
        assert _coerce_int(raw, default=3) == expected

    @pytest.mark.parametrize("raw", [True, "abc", "-1", -2])
    def test_coerce_int_invalid(self, raw):
        with pytest.raises(AirflowConfigException):
            _coerce_int(raw, default=3)


class TestSearchHttpClientInitAndAuth:
    @pytest.mark.parametrize(
        ("host", "port", "client_kwargs", "expected_base_url"),
        [
            ("https://es.cloud.example.com", None, {}, "https://es.cloud.example.com"),
            ("localhost", 9200, {}, "http://localhost:9200"),
            ("localhost:9201", None, {"use_ssl": "True"}, "https://localhost:9201"),
            ("https://user:pass@proxy.example.com:9443/es/", None, {}, "https://proxy.example.com:9443/es"),
            ("https://user:secret@[::1]:9200/es", None, {}, "https://[::1]:9200/es"),
        ],
    )
    def test_base_url_normalization(self, host, port, client_kwargs, expected_base_url):
        client = SearchHttpClient(
            host,
            port=port,
            client_kwargs=client_kwargs,
            transport=httpx2.MockTransport(lambda req: httpx2.Response(200, json={})),
        )
        assert client.base_url == expected_base_url
        client.close()

    @pytest.mark.parametrize(
        ("init_kwargs", "expected_auth_header"),
        [
            (
                {"client_kwargs": {"api_key": ("id1", "secret1")}},
                f"ApiKey {base64.b64encode(b'id1:secret1').decode()}",
            ),
            (
                {"client_kwargs": {"api_key": "id2:secret2"}},
                f"ApiKey {base64.b64encode(b'id2:secret2').decode()}",
            ),
            (
                {"client_kwargs": {"api_key": "already_encoded_key"}},
                "ApiKey already_encoded_key",
            ),
            (
                {"client_kwargs": {"bearer_auth": "tok-123"}},
                "Bearer tok-123",
            ),
            (
                {"client_kwargs": {"basic_auth": ("user", "pa:ss")}},
                "Basic dXNlcjpwYTpzcw==",
            ),
            (
                {"client_kwargs": {"http_auth": "user:pa:ss"}},
                "Basic dXNlcjpwYTpzcw==",
            ),
            (
                {"client_kwargs": {"basic_auth": "dXNlcjpwYTpzcw=="}},
                "Basic dXNlcjpwYTpzcw==",
            ),
            (
                {"username": "osuser", "password": "ospwd"},
                f"Basic {base64.b64encode(b'osuser:ospwd').decode()}",
            ),
            (
                {"host": "https://url%20user:url%3Apass@search.example.com:9200"},
                f"Basic {base64.b64encode(b'url user:url:pass').decode()}",
            ),
        ],
    )
    def test_auth_headers(self, init_kwargs, expected_auth_header):
        captured: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            captured.append(request)
            return httpx2.Response(200, json={"hits": {"hits": []}})

        kwargs = {"host": "http://localhost:9200", **init_kwargs}
        client = SearchHttpClient(**kwargs, transport=httpx2.MockTransport(handler))
        client.search(index="airflow-logs", body={"query": {"match_all": {}}})
        client.close()

        assert captured[0].headers["authorization"] == expected_auth_header

    @pytest.mark.parametrize(
        "client_kwargs",
        [
            {"api_key": 12345},
            {"api_key": "bad\r\nX-Injected: 1"},
            {"bearer_auth": 12345},
            {"bearer_auth": "tok\nInjected: 1"},
            {"basic_auth": 12345},
            {"basic_auth": "encoded\r\nInjected: 1"},
        ],
    )
    def test_invalid_auth_formats_raise_config_error(self, client_kwargs):
        with pytest.raises(AirflowConfigException):
            SearchHttpClient("http://localhost:9200", client_kwargs=client_kwargs)

    @mock.patch("airflow.providers.common.search.log.client.httpx2.Client", autospec=True)
    def test_tls_coercion_empty_strings_and_ssl_context(self, mock_client_cls):
        SearchHttpClient("https://localhost:9200", client_kwargs={"verify_certs": "False"})
        assert mock_client_cls.call_args.kwargs["verify"] is False

        SearchHttpClient("https://localhost:9200", default_verify_certs=False)
        assert mock_client_cls.call_args.kwargs["verify"] is False

        # Empty strings must preserve defaults instead of silently disabling TLS verification.
        SearchHttpClient(
            "https://localhost:9200",
            client_kwargs={"verify_certs": "", "ssl_assert_hostname": ""},
            default_verify_certs=True,
        )
        assert mock_client_cls.call_args.kwargs["verify"] is True

        SearchHttpClient("https://localhost:9200", client_kwargs={"verify_certs": "True", "ca_certs": ""})
        assert mock_client_cls.call_args.kwargs["verify"] is True

        SearchHttpClient(
            "https://localhost:9200",
            client_kwargs={"verify_certs": "True", "ssl_assert_hostname": "False"},
        )
        verify_ctx = mock_client_cls.call_args.kwargs["verify"]
        assert isinstance(verify_ctx, ssl.SSLContext)
        assert verify_ctx.check_hostname is False

    def test_ca_certs_file_and_dir_build_ssl_context_without_deprecation_warning(self, tmp_path):
        ca_dir = tmp_path / "certs"
        ca_dir.mkdir()
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always", DeprecationWarning)
            client_dir = SearchHttpClient(
                "https://localhost:9200",
                client_kwargs={"verify_certs": "True", "ca_certs": str(ca_dir)},
            )
            client_dir.close()
        assert not [w for w in caught if issubclass(w.category, DeprecationWarning)]

        with (
            mock.patch(
                "airflow.providers.common.search.log.client.ssl.create_default_context",
                autospec=True,
                return_value=ssl.create_default_context(),
            ) as mock_ctx,
            warnings.catch_warnings(record=True) as caught_file,
        ):
            warnings.simplefilter("always", DeprecationWarning)
            client_file = SearchHttpClient(
                "https://localhost:9200",
                client_kwargs={"verify_certs": "True", "ca_certs": "/etc/ssl/custom-ca.pem"},
            )
            client_file.close()
        mock_ctx.assert_called_once_with(cafile="/etc/ssl/custom-ca.pem")
        assert not [w for w in caught_file if issubclass(w.category, DeprecationWarning)]

    @pytest.mark.parametrize("bad_compat", ["eight", "0", "٨", "-1"])
    def test_invalid_es_compat_with_raises(self, bad_compat):
        with pytest.raises(AirflowConfigException, match="es_compat_with"):
            SearchHttpClient("http://localhost:9200", es_compat_with=bad_compat)


class TestSearchHttpClientOperations:
    def test_search_headers_preference_source_and_compression(self):
        captured: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            captured.append(request)
            return httpx2.Response(200, json={"hits": {"hits": [{"_source": {"event": "ok"}}]}})

        client = SearchHttpClient(
            "http://localhost:9200",
            es_compat_with="8",
            client_kwargs={"http_compress": "True"},
            transport=httpx2.MockTransport(handler),
        )
        res = client.search(
            index="airflow-logs-*,filebeat-*",
            body={"size": 10, "query": {"match_all": {}}},
            preference="ti-uuid-1",
            source_includes=["event", "offset"],
        )
        client.close()

        assert res["hits"]["hits"][0]["_source"]["event"] == "ok"
        (req,) = captured
        assert req.url.path == "/airflow-logs-*,filebeat-*/_search"
        assert req.url.params["preference"] == "ti-uuid-1"
        assert req.headers["accept"] == "application/vnd.elasticsearch+json; compatible-with=8"
        assert req.headers["content-type"] == "application/vnd.elasticsearch+json; compatible-with=8"
        assert req.headers["content-encoding"] == "gzip"
        assert json.loads(gzip.decompress(req.content))["_source"] == ["event", "offset"]

    @pytest.mark.parametrize("bad_index", ["", "   ", ".", "..", "a/b", "a?x=1", "a#frag"])
    def test_search_rejects_invalid_index_patterns(self, bad_index):
        client = SearchHttpClient(
            "https://proxy.example.com:9443/es",
            transport=httpx2.MockTransport(lambda req: httpx2.Response(200, json={})),
        )
        with pytest.raises(ValueError, match="index pattern"):
            client.search(index=bad_index, body={})
        client.close()

    def test_search_error_status_decoding_and_non_json_mapping(self):
        client_404 = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 0},
            transport=httpx2.MockTransport(lambda req: httpx2.Response(404, text="index_not_found")),
        )
        with pytest.raises(SearchNotFoundError, match="HTTP 404"):
            client_404.search(index="missing-*", body={})
        client_404.close()

        client_400 = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 0},
            transport=httpx2.MockTransport(lambda req: httpx2.Response(400, text="bad_query")),
        )
        with pytest.raises(SearchError, match="HTTP 400"):
            client_400.search(index="airflow-logs", body={})
        client_400.close()

        client_bad_gzip = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 0, "http_compress": True},
            transport=httpx2.MockTransport(
                lambda req: httpx2.Response(200, headers={"content-encoding": "gzip"}, content=b"not-gzip")
            ),
        )
        with pytest.raises(SearchError, match="Request to"):
            client_bad_gzip.search(index="airflow-logs", body={})
        client_bad_gzip.close()

        client_html = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 0},
            transport=httpx2.MockTransport(lambda req: httpx2.Response(200, text="<html>WAF</html>")),
        )
        with pytest.raises(SearchError, match="non-JSON"):
            client_html.search(index="airflow-logs", body={})
        client_html.close()

        client_list_json = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 0},
            transport=httpx2.MockTransport(lambda req: httpx2.Response(200, json=[1, 2])),
        )
        with pytest.raises(SearchError, match="unexpected JSON type"):
            client_list_json.search(index="airflow-logs", body={})
        client_list_json.close()

    def test_bulk_index_ndjson_empty_and_errors(self):
        captured: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            captured.append(request)
            return httpx2.Response(200, json={"errors": False, "items": []})

        client = SearchHttpClient(
            "http://localhost:9200",
            es_compat_with="8",
            transport=httpx2.MockTransport(handler),
        )
        client.bulk_index(target_index="airflow-logs", documents=[])
        assert captured == []

        client.bulk_index(target_index="airflow-logs", documents=[{"event": "a"}, {"event": "b"}])
        client.close()

        (req,) = captured
        assert req.url.path == "/_bulk"
        assert req.headers["content-type"] == "application/vnd.elasticsearch+x-ndjson; compatible-with=8"
        lines = req.content.decode("utf-8").splitlines()
        assert [json.loads(line) for line in lines] == [
            {"index": {"_index": "airflow-logs"}},
            {"event": "a"},
            {"index": {"_index": "airflow-logs"}},
            {"event": "b"},
        ]

        err_http_client = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 0},
            transport=httpx2.MockTransport(lambda req: httpx2.Response(500, text="boom")),
        )
        with pytest.raises(SearchBulkWriteError) as http_exc:
            err_http_client.bulk_index(target_index="airflow-logs", documents=[{"event": "a"}])
        assert http_exc.value.errors[0]["status"] == 500
        err_http_client.close()

        err_html_client = SearchHttpClient(
            "http://localhost:9200",
            transport=httpx2.MockTransport(lambda req: httpx2.Response(200, text="<html>proxy</html>")),
        )
        with pytest.raises(SearchBulkWriteError, match="non-JSON"):
            err_html_client.bulk_index(target_index="airflow-logs", documents=[{"event": "a"}])
        err_html_client.close()

        err_list_client = SearchHttpClient(
            "http://localhost:9200",
            transport=httpx2.MockTransport(lambda req: httpx2.Response(200, json=["bad"])),
        )
        with pytest.raises(SearchBulkWriteError, match="unexpected JSON type"):
            err_list_client.bulk_index(target_index="airflow-logs", documents=[{"event": "a"}])
        err_list_client.close()

        err_items_client = SearchHttpClient(
            "http://localhost:9200",
            transport=httpx2.MockTransport(
                lambda req: httpx2.Response(
                    200,
                    json={
                        "errors": True,
                        "items": [
                            {"index": {"status": 201}},
                            {"index": {"status": 400, "error": {"type": "mapper_parsing_exception"}}},
                        ],
                    },
                )
            ),
        )
        with pytest.raises(SearchBulkWriteError) as item_exc:
            err_items_client.bulk_index(target_index="airflow-logs", documents=[{"event": "a"}])
        assert len(item_exc.value.errors) == 1
        assert item_exc.value.errors[0]["error"]["type"] == "mapper_parsing_exception"
        err_items_client.close()

    def test_retries_on_transient_status_and_transport_errors(self):
        attempts = 0

        def flaky_handler(request: httpx2.Request) -> httpx2.Response:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                raise httpx2.ConnectError("connection reset", request=request)
            if attempts == 2:
                return httpx2.Response(503, text="service unavailable")
            return httpx2.Response(200, json={"hits": {"hits": []}})

        client = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": "3", "retry_timeout": "True", "timeout": "30"},
            transport=httpx2.MockTransport(flaky_handler),
            sleep=lambda _: None,
        )
        assert client.search(index="airflow-logs", body={}) == {"hits": {"hits": []}}
        assert attempts == 3
        client.close()

    def test_retry_on_timeout_false_does_not_retry_timeout(self):
        attempts = 0

        def timeout_handler(request: httpx2.Request) -> httpx2.Response:
            nonlocal attempts
            attempts += 1
            raise httpx2.ReadTimeout("timed out", request=request)

        client = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 3, "retry_on_timeout": "False"},
            transport=httpx2.MockTransport(timeout_handler),
            sleep=lambda _: None,
        )
        with pytest.raises(SearchError, match="timed out"):
            client.search(index="airflow-logs", body={})
        assert attempts == 1
        client.close()

    def test_retryable_status_exhausted_returns_error(self):
        attempts = 0

        def always_429(request: httpx2.Request) -> httpx2.Response:
            nonlocal attempts
            attempts += 1
            return httpx2.Response(429, text="too many requests")

        client = SearchHttpClient(
            "http://localhost:9200",
            client_kwargs={"max_retries": 2},
            transport=httpx2.MockTransport(always_429),
            sleep=lambda _: None,
        )
        with pytest.raises(SearchError, match="HTTP 429"):
            client.search(index="airflow-logs", body={})
        assert attempts == 3
        client.close()
