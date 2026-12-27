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

import json
import logging
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest import mock

import httpx2
import pytest

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import TaskInstanceState, conf
from airflow.providers.common.search.log.client import (
    SearchHttpClient,
    SearchNotFoundError,
)
from airflow.providers.common.search.log.response import Hit
from airflow.providers.common.search.log.task_handler import (
    SearchRemoteLogIO,
    SearchTaskHandler,
    _build_log_fields,
    _build_log_query,
    _clean_date,
    _get_ti_id_fields,
    _render_log_id,
    _resolve_try_number,
    getattr_nested,
    load_client_kwargs_from_config,
)
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.log_reader import TaskLogReader

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_4_PLUS,
)


class _DummySearchTaskHandler(SearchTaskHandler):
    @property
    def log_name(self) -> str:
        return "Elasticsearch"


def _make_ti(**overrides):
    defaults = {
        "id": "ti-uuid-123",
        "dag_id": "test_dag",
        "task_id": "test_task",
        "run_id": "manual__2026-01-01",
        "try_number": 1,
        "map_index": -1,
        "region_index": None,
        "state": TaskInstanceState.SUCCESS,
        "hostname": "worker-1",
        "logical_date": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC),
        "data_interval_start": datetime(2026, 1, 1, 11, 0, 0, tzinfo=UTC),
        "data_interval_end": datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC),
        "is_trigger_log_context": False,
        "raw": False,
        "task": None,
    }
    defaults.update(overrides)
    return SimpleNamespace(**defaults)


def _mock_client(handler, **kwargs) -> SearchHttpClient:
    return SearchHttpClient(
        "http://localhost:9200",
        transport=httpx2.MockTransport(handler),
        sleep=lambda _: None,
        **kwargs,
    )


class TestTaskHandlerHelpers:
    def test_build_log_fields(self):
        hit = {
            "@timestamp": "2026-01-01T00:00:00Z",
            "levelname": "INFO",
            "message": "hello",
            "error_detail": [],
            "ignored_field": "drop",
        }
        assert _build_log_fields(hit) == {
            "timestamp": "2026-01-01T00:00:00Z",
            "level": "INFO",
            "event": "hello",
        }

    def test_getattr_nested_handles_nested_and_flat_dotted_keys(self):
        nested_hit = Hit({"_source": {"log": {"offset": 42}}})
        flat_hit = Hit({"_source": {"log.offset": 99}})
        assert getattr_nested(nested_hit, "log.offset") == 42
        assert getattr_nested(flat_hit, "log.offset") == 99
        assert getattr_nested(flat_hit, "missing.field", "fallback") == "fallback"

    @pytest.mark.parametrize(
        ("relative_path", "ti_try", "expected"),
        [
            ("dag_id=d/run_id=r/task_id=t/attempt=1.log", 2, 1),
            ("dag_id=d/run_id=r/task_id=t/attempt=3.log.trigger.5.log", 4, 3),
            ("d/t/2026-01-01/2.log", 5, 2),
            ("custom/path/output.txt", 4, 4),
        ],
    )
    def test_resolve_try_number(self, relative_path, ti_try, expected):
        ti = _make_ti(try_number=ti_try)
        assert _resolve_try_number(relative_path, ti) == expected

    def test_render_log_id_region_per_run_template_and_dates(self):
        ti = _make_ti(region_index=7)
        assert _render_log_id("{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}", ti, 2) == (
            "test_dag-test_task-manual__2026-01-01-7-2"
        )

        ti_with_template = _make_ti(log_id_template="{dag_id}:{logical_date}:{try_number}")
        assert _render_log_id("ignored", ti_with_template, 1, json_format=True) == (
            "test_dag:2026_01_01T12_00_00_000000:1"
        )
        assert _render_log_id("ignored", ti_with_template, 1, json_format=False) == (
            "test_dag:2026-01-01T12:00:00+00:00:1"
        )

        dag_run = SimpleNamespace(logical_date=datetime(2026, 2, 3, 4, 5, 6, tzinfo=UTC))
        ti_from_dr = SimpleNamespace(
            dag_id="d", task_id="t", run_id="r", map_index=-1, logical_date=None, dag_run=dag_run
        )
        assert _render_log_id("{logical_date}", ti_from_dr, 1) == "2026-02-03T04:05:06+00:00"
        assert _clean_date(None) == ""

        worker_ti_without_dates = SimpleNamespace(dag_id="d", task_id="t", run_id="r", map_index=-1)
        assert _render_log_id("{dag_id}-{logical_date}-{try_number}", worker_ti_without_dates, 1) == "d--1"

    @pytest.mark.parametrize("is_v3_4_plus", [True, False])
    def test_ti_id_fields_and_log_query(self, is_v3_4_plus):
        ti = _make_ti(id="uuid-42", try_number=2)
        with mock.patch(
            "airflow.providers.common.search.log.task_handler.AIRFLOW_V_3_4_PLUS",
            is_v3_4_plus,
        ):
            fields = _get_ti_id_fields(ti)
            query_current = _build_log_query("lid-2", ti, try_number=2)
            query_old = _build_log_query("lid-1", ti, try_number=1)

        if is_v3_4_plus:
            assert fields == {"ti_id": "uuid-42"}
            assert query_current[0]["bool"]["should"][0] == {"match_phrase": {"ti_id": "uuid-42"}}
            # Historical attempt falls back to log_id instead of using attempt 2's ti_id.
            assert query_old == [{"match_phrase": {"log_id": "lid-1"}}]
        else:
            assert fields == {}
            assert query_current == [{"match_phrase": {"log_id": "lid-2"}}]
            assert query_old == [{"match_phrase": {"log_id": "lid-1"}}]

    def test_load_client_kwargs_from_config(self, monkeypatch):
        monkeypatch.setattr(
            conf,
            "sensitive_config_values",
            conf.sensitive_config_values | {("search_configs", "basic_auth")},
        )
        with conf_vars(
            {
                ("search_configs", "basic_auth_cmd"): "printf user:pa:ss",
                ("search_configs", "verify_certs"): "False",
                ("search_configs", "ca_certs"): "",
            }
        ):
            kwargs = load_client_kwargs_from_config("search_configs")
        assert kwargs["basic_auth"] == ("user", "pa:ss")
        assert "basic_auth_cmd" not in kwargs
        assert "ca_certs" not in kwargs
        assert kwargs["verify_certs"] is False

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="Secret-backend lookup exists only in Airflow 3.2+")
    def test_load_client_kwargs_resolves_secret_env(self, monkeypatch):
        monkeypatch.setattr(
            conf,
            "sensitive_config_values",
            conf.sensitive_config_values | {("search_configs", "api_key")},
        )
        monkeypatch.setenv("AIRFLOW__SEARCH_CONFIGS__API_KEY_SECRET", "search/api_key")
        with mock.patch.object(
            conf, "_get_config_value_from_secret_backend", autospec=True, return_value="secret-key"
        ):
            kwargs = load_client_kwargs_from_config("search_configs")
        assert kwargs["api_key"] == "secret-key"
        assert "api_key_secret" not in kwargs


class TestSearchRemoteLogIO:
    def test_repr_hides_sensitive_fields(self, tmp_path):
        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            host="https://admin:topsecret@search.example.com:9200",
            password="db-password",
            client_kwargs={"api_key": "super-secret-key"},
            client=_mock_client(lambda req: httpx2.Response(200, json={})),
        )
        rendered = repr(io)
        assert "topsecret" not in rendered
        assert "db-password" not in rendered
        assert "super-secret-key" not in rendered

    def test_upload_noop_for_none_ti_missing_file_or_traversal(self, tmp_path):
        requests: list[httpx2.Request] = []
        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            write_to_search=True,
            client=_mock_client(
                lambda req: requests.append(req) or httpx2.Response(200, json={"errors": False})
            ),
        )
        ti = _make_ti()

        io.upload("attempt=1.log", None)
        io.upload("missing.log", ti)

        outside = tmp_path.parent / "outside.log"
        outside.write_text('{"event": "escape"}\n', encoding="utf-8")
        try:
            io.upload("../outside.log", ti)
        finally:
            outside.unlink(missing_ok=True)

        assert requests == []

    def test_upload_stdout_and_monotonic_nanosecond_offsets(self, tmp_path, capsys):
        log_file = tmp_path / "attempt=1.log"
        log_file.write_text('{"event": "line 1"}\nplain line\n{"foo": "bar"}\n123\n\n', encoding="utf-8")
        io = SearchRemoteLogIO(base_log_folder=tmp_path, write_stdout=True, write_to_search=False)
        ti = _make_ti()

        with mock.patch("airflow.providers.common.search.log.task_handler.time", autospec=True) as mock_time:
            mock_time.time_ns.side_effect = [1_700_000_000_000_000_000, 1_700_000_001_000_000_000]
            io.upload("attempt=1.log", ti)
            io.upload("attempt=1.log", ti)

        emitted = [json.loads(line) for line in capsys.readouterr().out.strip().splitlines()]
        assert len(emitted) == 8
        assert [e["offset"] for e in emitted[:4]] == [
            1_700_000_000_000_000_000,
            1_700_000_000_000_000_001,
            1_700_000_000_000_000_002,
            1_700_000_000_000_000_003,
        ]
        assert emitted[4]["offset"] == 1_700_000_001_000_000_000
        assert emitted[1]["unparsed"] is True
        assert emitted[2]["event"] == '{"foo": "bar"}'
        assert emitted[3]["event"] == "123"
        if AIRFLOW_V_3_4_PLUS:
            assert emitted[0]["ti_id"] == "ti-uuid-123"

    def test_upload_bulk_deletes_only_uploaded_file_prunes_dirs_and_handles_symlinks_and_non_utf8(
        self, tmp_path
    ):
        nested_dir = tmp_path / "dag_id=d" / "run_id=r" / "task_id=t"
        nested_dir.mkdir(parents=True)
        attempt1 = nested_dir / "attempt=1.log"
        attempt2 = nested_dir / "attempt=2.log"
        attempt1.write_text('{"event": "try 1"}\n', encoding="utf-8")
        attempt2.write_bytes(b'{"event": "try 2 \xff\xfe"}\n')

        link = tmp_path / "link.log"
        link.symlink_to(attempt2)

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            write_to_search=True,
            delete_local_copy=True,
            client=_mock_client(lambda req: httpx2.Response(200, json={"errors": False, "items": []})),
        )
        # Uploading an internal symlink unlinks only the symlink, preserving target attempt=2.log.
        io.upload(link, _make_ti(try_number=2))
        assert not link.exists()
        assert not link.is_symlink()
        assert attempt2.exists()

        # Sibling attempt=2.log must survive deleting attempt=1.log.
        io.upload(attempt1, _make_ti(try_number=1))
        assert not attempt1.exists()
        assert attempt2.exists()

        # Non-UTF-8 bytes upload cleanly; empty parent dirs up to base_log_folder are pruned.
        io.upload(attempt2, _make_ti(try_number=2))
        assert not attempt2.exists()
        assert not (tmp_path / "dag_id=d").exists()
        assert tmp_path.exists()

    def test_upload_bulk_failure_keeps_local_file(self, tmp_path):
        log_file = tmp_path / "attempt=1.log"
        log_file.write_text('{"event": "keep me"}\n', encoding="utf-8")

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            write_to_search=True,
            delete_local_copy=True,
            client=_mock_client(
                lambda req: httpx2.Response(
                    200,
                    json={"errors": True, "items": [{"index": {"status": 400, "error": "bad"}}]},
                )
            ),
        )
        io.upload(log_file, _make_ti())
        assert log_file.exists()

    def test_stream_single_page_includes_offset_zero_and_makes_one_http_request(self, tmp_path):
        requests: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            return httpx2.Response(
                200,
                json={
                    "hits": {
                        "hits": [
                            {
                                "_source": {"host": "worker-1", "offset": 0, "event": "first line"},
                                "sort": [0, 0],
                            }
                        ]
                    }
                },
            )

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            max_lines_per_page=100,
            backend_name="Elasticsearch",
            client=_mock_client(handler),
        )
        sources, streams = io.stream("dag_id=d/attempt=1.log", _make_ti())
        assert sources == ["worker-1"]
        assert len(streams) == 1
        lines = [json.loads(line) for line in streams[0]]
        assert lines == [{"event": "first line"}]
        assert len(requests) == 1
        body = json.loads(requests[0].content)
        # Page 1 must omit offset > 0 range filter so offset == 0 lines are never dropped.
        assert "filter" not in body["query"]["bool"]
        assert body["sort"] == [
            {"offset": {"order": "asc", "unmapped_type": "long"}},
            {"_doc": "asc"},
        ]

    def test_stream_paginates_lazily_with_search_after_and_preference(self, tmp_path):
        requests: list[httpx2.Request] = []
        pages = [
            [
                {"_source": {"host": "h1", "offset": 1, "event": "l1"}, "sort": [1, 0]},
                {"_source": {"host": "h1", "offset": 2, "event": "l2"}, "sort": [2, 1]},
            ],
            [
                {"_source": {"host": "h1", "offset": 3, "event": "l3"}, "sort": [3, 2]},
            ],
        ]

        def handler(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            idx = len(requests) - 1
            return httpx2.Response(200, json={"hits": {"hits": pages[idx]}})

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            max_lines_per_page=2,
            client=_mock_client(handler),
        )
        sources, streams = io.stream("dag_id=d/attempt=1.log", _make_ti())
        assert sources == ["h1"]
        # Second page must not be fetched until the generator advances past page 1.
        assert len(requests) == 1
        lines = [json.loads(line)["event"] for line in streams[0]]
        assert lines == ["l1", "l2", "l3"]
        assert len(requests) == 2
        assert requests[0].url.params["preference"] == requests[1].url.params["preference"]
        assert json.loads(requests[1].content)["search_after"] == [2, 1]

    def test_stream_and_read_empty_none_ti_404_and_errors(self, tmp_path):
        empty_io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            backend_name="Opensearch",
            client=_mock_client(lambda req: httpx2.Response(200, json={"hits": {"hits": []}})),
        )
        assert empty_io.stream("attempt=1.log", None) == ([], [])
        assert empty_io.read("attempt=1.log", None) == ([], [])

        ti = _make_ti()
        assert empty_io.stream("attempt=1.log", ti) == ([], [])
        sources, messages = empty_io.read("attempt=1.log", ti)
        assert messages == []
        assert "not found in Opensearch" in sources[0]

        missing_index_io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            backend_name="Elasticsearch",
            client=_mock_client(lambda req: httpx2.Response(404, text="index_not_found")),
        )
        # _search_page propagates SearchNotFoundError; stream() returns empty so core can fall back.
        with pytest.raises(SearchNotFoundError):
            missing_index_io._search_page("lid", ti)
        assert missing_index_io.stream("attempt=1.log", ti) == ([], [])
        missing_sources, missing_msgs = missing_index_io.read("attempt=1.log", ti)
        assert missing_msgs == []
        assert "not found in Elasticsearch" in missing_sources[0]

        server_err_io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            client=_mock_client(
                lambda req: httpx2.Response(500, text="internal error"),
                client_kwargs={"max_retries": 0},
            ),
        )
        assert server_err_io.stream("attempt=1.log", ti) == ([], [])

    def test_index_patterns_callable(self, tmp_path):
        captured: list[httpx2.Request] = []

        def handler(request: httpx2.Request) -> httpx2.Response:
            captured.append(request)
            return httpx2.Response(200, json={"hits": {"hits": []}})

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            index_patterns_callable="airflow.providers.common.search.log.client.strip_userinfo",
            client=_mock_client(handler),
        )
        with mock.patch(
            "airflow.providers.common.search.log.task_handler.import_string",
            autospec=True,
            return_value=lambda ti: f"logs-{ti.dag_id}",
        ):
            io.stream("attempt=1.log", _make_ti())

        assert captured[0].url.path == "/logs-test_dag/_search"

    def test_upload_noop_when_both_outputs_disabled_and_generic_write_error(self, tmp_path):
        log_file = tmp_path / "attempt=1.log"
        log_file.write_text('{"event": "hello"}\n', encoding="utf-8")
        io_disabled = SearchRemoteLogIO(base_log_folder=tmp_path, write_stdout=False, write_to_search=False)
        io_disabled.upload(log_file, _make_ti())

        def boom(req: httpx2.Request) -> httpx2.Response:
            raise httpx2.ConnectError("refused", request=req)

        io_err = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            write_to_search=True,
            delete_local_copy=True,
            client=_mock_client(boom, client_kwargs={"max_retries": 0}),
        )
        io_err.upload(log_file, _make_ti())
        assert log_file.exists()

    def test_stream_offset_range_fallback_when_sort_missing_or_null(self, tmp_path):
        requests: list[httpx2.Request] = []
        pages = [
            [
                {"_source": {"host": "h1", "offset": 10, "event": "p1-a"}, "sort": [10, None]},
                {"_source": {"host": "h1", "offset": 20, "event": "p1-b"}, "sort": [20, None]},
            ],
            [
                {"_source": {"host": "h1", "offset": 30, "event": "p2-a"}},
            ],
        ]

        def handler(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            return httpx2.Response(200, json={"hits": {"hits": pages[len(requests) - 1]}})

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            max_lines_per_page=2,
            client=_mock_client(handler),
        )
        _, streams = io.stream("attempt=1.log", _make_ti())
        events = [json.loads(line)["event"] for line in streams[0]]
        assert events == ["p1-a", "p1-b", "p2-a"]
        second_body = json.loads(requests[1].content)
        assert "search_after" not in second_body
        assert second_body["query"]["bool"]["filter"] == [{"range": {"offset": {"gt": 20}}}]

        # Mid-stream 404 (e.g. index deleted between pages) terminates cleanly without raising.
        midstream_calls = 0

        def midstream_404(request: httpx2.Request) -> httpx2.Response:
            nonlocal midstream_calls
            midstream_calls += 1
            if midstream_calls == 1:
                return httpx2.Response(
                    200,
                    json={
                        "hits": {
                            "hits": [
                                {"_source": {"host": "h1", "offset": 1, "event": "first"}, "sort": [1, 0]},
                                {"_source": {"host": "h1", "offset": 2, "event": "second"}, "sort": [2, 1]},
                            ]
                        }
                    },
                )
            return httpx2.Response(404, text="index_not_found")

        io_404 = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            max_lines_per_page=2,
            client=_mock_client(midstream_404),
        )
        _, mid_streams = io_404.stream("attempt=1.log", _make_ti())
        assert [json.loads(line)["event"] for line in mid_streams[0]] == ["first", "second"]

    def test_read_strips_userinfo_for_host_fallback(self, tmp_path):
        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            host="https://admin:topsecret@search.example.com:9200",
            client=_mock_client(
                lambda req: httpx2.Response(
                    200,
                    json={"hits": {"hits": [{"_source": {"offset": 1, "event": "hi"}, "sort": [1, 0]}]}},
                )
            ),
        )
        sources, messages = io.read("attempt=1.log", _make_ti())
        assert sources == ["https://search.example.com:9200"]
        assert "topsecret" not in sources[0]
        assert json.loads(messages[0])["event"] == "hi"


class TestSearchTaskHandler:
    @pytest.mark.parametrize(
        ("frontend", "expected_supported", "expected_url"),
        [
            ("", False, ""),
            (
                "kibana.example.com/discover?q={log_id}",
                True,
                "https://kibana.example.com/discover?q=test_dag-test_task-manual__2026-01-01--1-1",
            ),
            (
                "http://dashboards.local:5601/app?q={log_id}",
                True,
                "http://dashboards.local:5601/app?q=test_dag-test_task-manual__2026-01-01--1-1",
            ),
        ],
    )
    def test_external_log_url(self, tmp_path, frontend, expected_supported, expected_url):
        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            client=_mock_client(lambda req: httpx2.Response(200, json={"hits": {"hits": []}})),
        )
        with mock.patch.object(_DummySearchTaskHandler, "_register_implicit_remote_task_log", autospec=True):
            handler = _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=False,
                json_fields="asctime, message",
                frontend=frontend,
                io=io,
            )
        assert handler.supports_external_link is expected_supported
        assert handler.get_external_log_url(_make_ti(), 1) == expected_url

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 streaming delegation test")
    def test_airflow_3_read_delegates_terminates_and_falls_back_on_404(self, tmp_path, monkeypatch):
        requests: list[httpx2.Request] = []

        def handler_fn(request: httpx2.Request) -> httpx2.Response:
            requests.append(request)
            return httpx2.Response(
                200,
                json={
                    "hits": {
                        "hits": [
                            {
                                "_source": {
                                    "host": "worker-1",
                                    "offset": 1,
                                    "event": "task finished cleanly",
                                    "timestamp": "2026-01-01T12:00:00Z",
                                },
                                "sort": [1, 0],
                            }
                        ]
                    }
                },
            )

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            backend_name="Elasticsearch",
            client=_mock_client(handler_fn),
        )
        with mock.patch.object(_DummySearchTaskHandler, "_register_implicit_remote_task_log", autospec=True):
            handler = _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=False,
                json_fields="asctime, message",
                io=io,
            )

        ti = _make_ti(state=TaskInstanceState.SUCCESS, try_number=1)
        reader = TaskLogReader()
        monkeypatch.setattr(TaskLogReader, "log_handler", property(lambda self: handler))
        with (
            mock.patch.object(
                FileTaskHandler,
                "_render_filename",
                autospec=True,
                return_value="dag_id=test_dag/run_id=manual__2026-01-01/task_id=test_task/attempt=1.log",
            ),
            mock.patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=io),
        ):
            streamed = list(reader.read_log_stream(ti, 1, {}))

        assert len(requests) == 1
        events = [json.loads(line)["event"] for line in streamed]
        assert "task finished cleanly" in events

        # On 404 index_not_found, FileTaskHandler._read falls back to local logs on both 3.0-3.0.3 and 3.0.4+.
        local_log = tmp_path / "attempt=1.log"
        local_log.write_text('{"event": "from local disk"}\n', encoding="utf-8")
        missing_io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            client=_mock_client(lambda req: httpx2.Response(404, text="index_not_found")),
        )
        for is_3_0_4_plus in (True, False):
            with (
                mock.patch(
                    "airflow.providers.common.search.log.task_handler.AIRFLOW_V_3_0_4_PLUS",
                    is_3_0_4_plus,
                ),
                mock.patch.object(
                    FileTaskHandler, "_render_filename", autospec=True, return_value="attempt=1.log"
                ),
                mock.patch(
                    "airflow.logging_config.get_remote_task_log", autospec=True, return_value=missing_io
                ),
            ):
                fallback_stream, _ = handler.read(ti, 1, {})
                fallback_events = [msg.event for msg in fallback_stream]
            assert "from local disk" in fallback_events

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Airflow 3 remote IO version dispatch test")
    def test_read_remote_logs_compat_across_airflow_3_0_to_3_2(self, tmp_path, monkeypatch):
        io_self = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            client=_mock_client(
                lambda req: httpx2.Response(
                    200,
                    json={
                        "hits": {"hits": [{"_source": {"offset": 1, "event": "from-self"}, "sort": [1, 0]}]}
                    },
                )
            ),
        )
        io_mod = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            client=_mock_client(
                lambda req: httpx2.Response(
                    200,
                    json={
                        "hits": {"hits": [{"_source": {"offset": 1, "event": "from-mod"}, "sort": [1, 0]}]}
                    },
                )
            ),
        )
        with mock.patch.object(_DummySearchTaskHandler, "_register_implicit_remote_task_log", autospec=True):
            handler = _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=False,
                json_fields="message",
                io=io_self,
            )

        ti = _make_ti()
        # Airflow 3.0.0-3.0.3: uses module-level REMOTE_TASK_LOG and returns list[str] (non-streaming).
        import airflow.logging_config as alc

        monkeypatch.setattr(alc, "REMOTE_TASK_LOG", io_mod, raising=False)
        with (
            mock.patch("airflow.providers.common.search.log.task_handler.AIRFLOW_V_3_2_PLUS", False),
            mock.patch("airflow.providers.common.search.log.task_handler.AIRFLOW_V_3_0_4_PLUS", False),
            mock.patch.object(
                FileTaskHandler, "_render_filename", autospec=True, return_value="attempt=1.log"
            ),
        ):
            _, logs_3_0 = handler._read_remote_logs(ti, 1)
        assert isinstance(logs_3_0, list)
        assert isinstance(logs_3_0[0], str)
        assert json.loads(logs_3_0[0])["event"] == "from-mod"

        # Airflow 3.2+: falls back to self.io when get_remote_task_log() is None.
        with (
            mock.patch.object(
                FileTaskHandler, "_render_filename", autospec=True, return_value="attempt=1.log"
            ),
            mock.patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=None),
        ):
            _, streams_3_2 = handler._read_remote_logs(ti, 1)
        assert json.loads(next(streams_3_2[0]))["event"] == "from-self"

    def test_legacy_airflow_2_read_and_close_upload(self, tmp_path, time_machine):
        time_machine.move_to("2026-01-01T12:00:00Z", tick=False)
        bulk_requests: list[httpx2.Request] = []

        def handler_fn(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/_bulk":
                bulk_requests.append(request)
                return httpx2.Response(200, json={"errors": False, "items": []})
            return httpx2.Response(
                200,
                json={
                    "hits": {
                        "hits": [
                            {"_source": {"host": "h1", "offset": 10, "message": "line-1"}},
                            {"_source": {"host": "h1", "offset": 11, "message": "end_of_log"}},
                        ]
                    }
                },
            )

        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            write_to_search=True,
            backend_name="Elasticsearch",
            client=_mock_client(handler_fn),
        )
        with mock.patch("airflow.providers.common.search.log.task_handler.AIRFLOW_V_3_0_PLUS", False):
            handler = _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=False,
                json_fields="asctime, message",
                write_to_search=True,
                io=io,
            )
            ti = _make_ti(execution_date=datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC))
            msgs, meta = handler._read(ti, 1, {})
            assert msgs == [("h1", "line-1")]
            assert meta["end_of_log"] is True
            assert meta["offset"] == "11"

            # Verify close() uploads local file on Airflow 2.11 when write_to_search=True.
            log_file = tmp_path / "attempt=1.log"
            log_file.write_text("", encoding="utf-8")
            with mock.patch.object(FileTaskHandler, "_init_file", autospec=True, return_value=str(log_file)):
                handler.set_context(ti)
            handler.emit(logging.makeLogRecord({"msg": "legacy line"}))
            assert isinstance(handler.handler, logging.FileHandler)
            handler.handler.stream.close()
            handler.close()
            # Calling close() a second time is a no-op.
            handler.close()

            empty_io = SearchRemoteLogIO(
                base_log_folder=tmp_path,
                backend_name="Elasticsearch",
                client=_mock_client(lambda req: httpx2.Response(200, json={"hits": {"hits": []}})),
            )
            empty_handler = _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=False,
                json_format=True,
                json_fields="asctime, message",
                io=empty_io,
            )
            empty_handler.setFormatter(logging.Formatter("%(message)s"))
            assert empty_handler._format_msg(Hit({"_source": {"message": "fmt"}})) == "fmt"
            assert empty_handler._get_log_message(Hit({"_source": {"event": "ev"}})) == "ev"
            assert empty_handler._get_log_message(Hit({"_source": {}})) == ""
            assert empty_handler._read_grouped_logs() is True
            assert empty_handler.format_url("localhost:9200") == "http://localhost:9200"

            msgs_empty, meta_empty = empty_handler._read(ti, 1, {})
            assert msgs_empty == []
            assert meta_empty["end_of_log"] is True

            missing_msgs, missing_meta = empty_handler._read(
                ti, 1, {"offset": 0, "last_log_timestamp": "2026-01-01T11:59:50+00:00"}
            )
            assert missing_meta["end_of_log"] is True
            assert "not found in Elasticsearch" in missing_msgs[0][1]

            _, idle_meta = empty_handler._read(
                ti, 1, {"offset": 5, "last_log_timestamp": "2026-01-01T11:50:00+00:00"}
            )
            assert idle_meta["end_of_log"] is True

            empty_handler.close()
            assert empty_handler.closed is True

            raw_handler = _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=False,
                json_fields="message",
                io=empty_io,
            )
            raw_handler.mark_end_on_close = False
            raw_handler.close()
            assert raw_handler.closed is True

        assert len(bulk_requests) == 1

    def test_set_context_write_stdout_json_format_and_close_guards(self, tmp_path):
        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            write_stdout=True,
            client=_mock_client(lambda req: httpx2.Response(200, json={"hits": {"hits": []}})),
        )
        with mock.patch.object(_DummySearchTaskHandler, "_register_implicit_remote_task_log", autospec=True):
            handler = _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=True,
                json_format=True,
                json_fields="asctime, message",
                io=io,
            )
        handler.setFormatter(logging.Formatter("%(message)s"))
        ti = _make_ti()
        handler.set_context(ti)
        first_handler = handler.handler
        handler.set_context(ti)
        assert handler.handler is first_handler
        handler.close()
        assert handler.closed is True

    @pytest.mark.skipif(not AIRFLOW_V_3_2_PLUS, reason="ActiveLoggingConfig deprecation test on Airflow 3.2+")
    def test_implicit_remote_task_log_emits_deprecation_warning(self, tmp_path):
        io = SearchRemoteLogIO(
            base_log_folder=tmp_path,
            client=_mock_client(lambda req: httpx2.Response(200, json={"hits": {"hits": []}})),
        )
        with (
            mock.patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=None),
            mock.patch("airflow.logging_config._ActiveLoggingConfig.set", autospec=True) as mock_set,
            pytest.warns(AirflowProviderDeprecationWarning, match="Implicit REMOTE_TASK_LOG registration"),
        ):
            _DummySearchTaskHandler(
                base_log_folder=str(tmp_path),
                end_of_log_mark="end_of_log",
                write_stdout=False,
                json_fields="message",
                io=io,
            )
        mock_set.assert_called_once_with(io, None)
