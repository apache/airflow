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

import copy
import dataclasses
import json
import logging
import os
import re
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from unittest import mock
from unittest.mock import Mock, patch
from urllib.parse import quote
from uuid import UUID, uuid4

import elasticsearch
import pendulum
import pytest

from airflow.providers.common.compat.sdk import conf, timezone
from airflow.providers.elasticsearch.log.es_json_formatter import ElasticsearchJSONFormatter
from airflow.providers.elasticsearch.log.es_response import ElasticSearchResponse
from airflow.providers.elasticsearch.log.es_task_handler import (
    TASK_LOG_FIELDS,
    VALID_ES_CONFIG_KEYS,
    ElasticsearchRemoteLogIO,
    ElasticsearchTaskHandler,
    _build_log_fields,
    _build_log_query,
    _clean_date,
    _format_error_detail,
    _get_ti_id_fields,
    _render_log_id,
    _safe_build_structured_log_message,
    _strip_userinfo,
    get_es_kwargs_from_config,
    getattr_nested,
)
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.state import DagRunState, TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_runs
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS


@pytest.mark.parametrize(
    ("is_airflow_3_4_plus", "expected"),
    [(False, {}), (True, {"ti_id": "some-ti-id"})],
)
def test_ti_id_is_only_written_from_airflow_3_4(is_airflow_3_4_plus, expected):
    ti = SimpleNamespace(id="some-ti-id")

    with patch("airflow.providers.elasticsearch.log.es_task_handler.AIRFLOW_V_3_4_PLUS", is_airflow_3_4_plus):
        assert _get_ti_id_fields(ti) == expected


@pytest.mark.parametrize("is_airflow_3_4_plus", [False, True])
def test_log_query_matches_ti_id_or_documents_without_it(is_airflow_3_4_plus):
    ti = SimpleNamespace(id=uuid4())
    log_id_match = {"match_phrase": {"log_id": "some-log-id"}}

    with patch("airflow.providers.elasticsearch.log.es_task_handler.AIRFLOW_V_3_4_PLUS", is_airflow_3_4_plus):
        must = _build_log_query("some-log-id", ti)

    if not is_airflow_3_4_plus:
        assert must == [log_id_match]
        return
    assert must == [
        {
            "bool": {
                "should": [
                    {"match_phrase": {"ti_id": str(ti.id)}},
                    {"bool": {"must": [log_id_match], "must_not": {"exists": {"field": "ti_id"}}}},
                ],
                "minimum_should_match": 1,
            }
        }
    ]


@dataclasses.dataclass
class _MockTI:
    dag_id: str = "dag_for_testing_es_log_handler"
    task_id: str = "task_for_testing_es_log_handler"
    run_id: str = "run_for_testing_es_log_handler"
    try_number: int = 1
    map_index: int = -1
    id: UUID = dataclasses.field(default_factory=uuid4)


def get_ti(dag_id, task_id, run_id, logical_date, create_task_instance):
    ti = create_task_instance(
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        logical_date=logical_date,
        dagrun_state=DagRunState.RUNNING,
        state=TaskInstanceState.RUNNING,
    )
    ti.try_number = 1
    ti.raw = False
    return ti


def _build_es_search_response(*sources: dict, index: str = "test_index", doc_type: str = "_doc") -> dict:
    hits = [
        {
            "_id": str(i),
            "_index": index,
            "_score": 1.0,
            "_source": source,
            "_type": doc_type,
        }
        for i, source in enumerate(sources, start=1)
    ]
    return {
        "_shards": {"failed": 0, "skipped": 0, "successful": 1, "total": 1},
        "hits": {
            "hits": hits,
            "max_score": 1.0,
            "total": {"relation": "eq", "value": len(hits)},
        },
        "timed_out": False,
        "took": 1,
    }


def _make_es_response(search, *sources: dict) -> ElasticSearchResponse:
    return ElasticSearchResponse(search, _build_es_search_response(*sources))


def _metadata_from_result(metadatas):
    return metadatas if AIRFLOW_V_3_0_PLUS else metadatas[0]


def _assert_log_events(logs, metadatas, *, expected_events: list[str], expected_sources: list[str]):
    metadata = _metadata_from_result(metadatas)
    if AIRFLOW_V_3_0_PLUS:
        logs = list(logs)
        assert logs[0].event == "::group::Log message source details"
        for i, source in enumerate(expected_sources, start=1):
            assert logs[i].event == source
        assert logs[1 + len(expected_sources)].event == "::endgroup::"
        assert [log.event for log in logs[(2 + len(expected_sources)) :]] == expected_events
    else:
        assert len(logs) == 1
        assert len(logs[0]) == 1
        assert logs[0][0][0] == expected_sources[0]
        assert logs[0][0][1] == "\n".join(expected_events)
    return metadata


def _assert_no_logs(logs, metadatas):
    metadata = _metadata_from_result(metadatas)
    if AIRFLOW_V_3_0_PLUS:
        assert logs == []
    else:
        assert logs == [[]]
    return metadata


def _assert_missing_log_message(logs):
    expected_pattern = r"^\*\*\* Log .* not found in Elasticsearch.*"
    if AIRFLOW_V_3_0_PLUS:
        logs = list(logs)
        assert len(logs) == 1
        assert logs[0].event is not None
        assert logs[0].event.startswith("*** Log ")
        assert logs[0].event.endswith("may have been removed.")
        assert logs[0].event
        assert re.match(expected_pattern, logs[0].event) is not None
    else:
        assert len(logs) == 1
        assert len(logs[0]) == 1
        assert re.match(expected_pattern, logs[0][0][1]) is not None


class TestElasticsearchTaskHandler:
    DAG_ID = "dag_for_testing_es_task_handler"
    TASK_ID = "task_for_testing_es_log_handler"
    RUN_ID = "run_for_testing_es_log_handler"
    MAP_INDEX = -1
    TRY_NUM = 1
    LOGICAL_DATE = timezone.datetime(2016, 1, 1)
    LOG_ID = f"{DAG_ID}-{TASK_ID}-{RUN_ID}-{MAP_INDEX}-{TRY_NUM}"
    FILENAME_TEMPLATE = "{try_number}.log"

    @pytest.fixture(autouse=True)
    def _use_historical_filename_templates(self):
        with conf_vars({("core", "use_historical_filename_templates"): "True"}):
            yield

    @pytest.fixture(autouse=True)
    def _setup_handler(self, tmp_path):
        self.local_log_location = str(tmp_path / "logs")
        self.end_of_log_mark = "end_of_log\n"
        self.write_stdout = False
        self.json_format = False
        self.json_fields = "asctime,filename,lineno,levelname,message,exc_text"
        self.host_field = "host"
        self.offset_field = "offset"
        self.test_message = "some random stuff"
        self.base_log_source = {
            "message": self.test_message,
            "event": self.test_message,
            "log_id": self.LOG_ID,
            "offset": 1,
        }
        self.es_task_handler = ElasticsearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=self.write_stdout,
            json_format=self.json_format,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
        )

    @pytest.fixture
    def ti(self, create_task_instance, create_log_template):
        create_log_template(
            self.FILENAME_TEMPLATE,
            (
                "{dag_id}-{task_id}-{logical_date}-{try_number}"
                if AIRFLOW_V_3_0_PLUS
                else "{dag_id}-{task_id}-{execution_date}-{try_number}"
            ),
        )
        yield get_ti(
            dag_id=self.DAG_ID,
            task_id=self.TASK_ID,
            run_id=self.RUN_ID,
            logical_date=self.LOGICAL_DATE,
            create_task_instance=create_task_instance,
        )
        clear_db_runs()
        clear_db_dags()

    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            ("http://localhost:9200", "http://localhost:9200"),
            ("https://localhost:9200", "https://localhost:9200"),
            ("localhost:9200", "http://localhost:9200"),
            ("someurl", "http://someurl"),
            ("https://", "ValueError"),
        ],
    )
    def test_format_url(self, host, expected):
        if expected == "ValueError":
            with pytest.raises(ValueError, match="'https://' is not a valid URL."):
                ElasticsearchTaskHandler.format_url(host)
        else:
            assert ElasticsearchTaskHandler.format_url(host) == expected

    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            ("https://user:pass@elk.example.com:9200", "https://elk.example.com:9200"),
            ("http://USER:PASS@elk.example.com", "http://elk.example.com"),
            ("https://elk.example.com:9200", "https://elk.example.com:9200"),
            ("http://localhost:9200", "http://localhost:9200"),
            ("https://user@elk.example.com", "https://elk.example.com"),
            ("not-a-url", "not-a-url"),
            ("", ""),
        ],
    )
    def test_strip_userinfo(self, host, expected):
        assert _strip_userinfo(host) == expected

    def test_client(self):
        assert isinstance(self.es_task_handler.client, elasticsearch.Elasticsearch)
        assert self.es_task_handler.index_patterns == "_all"

    def test_client_with_config(self):
        es_conf = dict(conf.getsection("elasticsearch_configs"))
        expected_dict = {
            "http_compress": False,
            "verify_certs": True,
        }
        assert es_conf == expected_dict
        ElasticsearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=self.write_stdout,
            json_format=self.json_format,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
            es_kwargs=es_conf,
        )

    @pytest.mark.db_test
    @pytest.mark.parametrize("metadata_mode", ["provided", "none", "empty"])
    def test_read(self, ti, metadata_mode):
        # A finished task reads from Elasticsearch directly. A running task is delegated to the
        # base handler (covered by test_read_running_task_delegates_to_base_handler).
        ti.state = TaskInstanceState.SUCCESS
        start_time = pendulum.now()
        response = _make_es_response(self.es_task_handler.io, self.base_log_source)

        with patch.object(self.es_task_handler.io, "_es_read", return_value=response):
            if metadata_mode == "provided":
                logs, metadatas = self.es_task_handler.read(
                    ti,
                    1,
                    {"offset": 0, "last_log_timestamp": str(start_time), "end_of_log": False},
                )
            elif metadata_mode == "empty":
                logs, metadatas = self.es_task_handler.read(ti, 1, {})
            else:
                logs, metadatas = self.es_task_handler.read(ti, 1)

        metadata = _assert_log_events(
            logs,
            metadatas,
            expected_events=[self.test_message],
            expected_sources=["http://localhost:9200"],
        )

        assert not metadata["end_of_log"]
        assert metadata["offset"] == "1"
        assert timezone.parse(metadata["last_log_timestamp"]) >= start_time

    @pytest.mark.db_test
    def test_read_defaults_offset_when_missing_from_metadata(self, ti):
        ti.state = TaskInstanceState.SUCCESS
        start_time = pendulum.now()
        with patch.object(self.es_task_handler.io, "_es_read", return_value=None):
            logs, metadatas = self.es_task_handler.read(ti, 1, {"end_of_log": False})

        metadata = _assert_no_logs(logs, metadatas)
        assert metadata["end_of_log"]
        assert metadata["offset"] == "0"
        assert timezone.parse(metadata["last_log_timestamp"]) >= start_time

    @pytest.mark.db_test
    @pytest.mark.parametrize("seconds", [3, 6])
    def test_read_missing_logs(self, ti, seconds):
        ti.state = TaskInstanceState.SUCCESS
        start_time = pendulum.now().add(seconds=-seconds)
        with patch.object(self.es_task_handler.io, "_es_read", return_value=None):
            logs, metadatas = self.es_task_handler.read(
                ti,
                1,
                {"offset": 0, "last_log_timestamp": str(start_time), "end_of_log": False},
            )

        metadata = _metadata_from_result(metadatas)
        if seconds > 5:
            _assert_missing_log_message(logs)
        else:
            _assert_no_logs(logs, metadatas)

        assert metadata["end_of_log"]
        assert metadata["offset"] == "0"
        assert timezone.parse(metadata["last_log_timestamp"]) == start_time

    @pytest.mark.db_test
    def test_read_timeout(self, ti):
        ti.state = TaskInstanceState.SUCCESS
        start_time = pendulum.now().subtract(minutes=5)
        with patch.object(self.es_task_handler.io, "_es_read", return_value=None):
            logs, metadatas = self.es_task_handler.read(
                task_instance=ti,
                try_number=1,
                metadata={
                    "offset": 1,
                    "last_log_timestamp": str(start_time),
                    "end_of_log": False,
                },
            )

        metadata = _assert_no_logs(logs, metadatas)
        assert metadata["end_of_log"]
        assert metadata["offset"] == "1"
        assert timezone.parse(metadata["last_log_timestamp"]) == start_time

    @pytest.mark.db_test
    def test_read_with_custom_offset_and_host_fields(self, ti):
        ti.state = TaskInstanceState.SUCCESS
        self.es_task_handler.host_field = "host.name"
        self.es_task_handler.offset_field = "log.offset"
        self.es_task_handler.io.host_field = "host.name"
        self.es_task_handler.io.offset_field = "log.offset"
        response = _make_es_response(
            self.es_task_handler.io,
            {
                "message": self.test_message,
                "event": self.test_message,
                "log_id": self.LOG_ID,
                "log": {"offset": 1},
                "host": {"name": "somehostname"},
            },
        )

        with patch.object(self.es_task_handler.io, "_es_read", return_value=response):
            logs, metadatas = self.es_task_handler.read(
                ti,
                1,
                {"offset": 0, "last_log_timestamp": str(pendulum.now()), "end_of_log": False},
            )

        metadata = _assert_log_events(
            logs,
            metadatas,
            expected_events=[self.test_message],
            expected_sources=["somehostname"],
        )
        assert metadata["offset"] == "1"
        assert not metadata["end_of_log"]

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="StructuredLogMessage fallback is Airflow 3+ only")
    @pytest.mark.db_test
    def test_read_with_malformed_event_falls_back_to_stringified_event(self, ti):
        ti.state = TaskInstanceState.SUCCESS
        malformed_event = ["not", "a", "string"]
        malformed_source = {
            "message": self.test_message,
            "event": malformed_event,
            "log_id": self.LOG_ID,
            "offset": 2,
        }
        response = _make_es_response(self.es_task_handler.io, self.base_log_source, malformed_source)

        with patch.object(self.es_task_handler.io, "_es_read", return_value=response):
            with patch("airflow.providers.elasticsearch.log.es_task_handler.logger") as mock_logger:
                logs, metadatas = self.es_task_handler.read(ti, 1)

        metadata = _assert_log_events(
            logs,
            metadatas,
            expected_events=[self.test_message, str(malformed_event)],
            expected_sources=["http://localhost:9200"],
        )
        assert not metadata["end_of_log"]
        mock_logger.debug.assert_called_once()

    @pytest.mark.db_test
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Live-log delegation only applies to Airflow 3")
    @pytest.mark.parametrize("state", [TaskInstanceState.RUNNING, TaskInstanceState.DEFERRED])
    def test_read_running_task_delegates_to_base_handler(self, ti, state):
        ti.state = state
        base_result = (["live log line"], {"end_of_log": False})
        with (
            patch.object(FileTaskHandler, "_read", return_value=base_result) as base_read,
            patch.object(self.es_task_handler.io, "_es_read") as es_read,
        ):
            result = self.es_task_handler._read(ti, 1, {})

        assert result == base_result
        base_read.assert_called_once()
        es_read.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Live-log delegation only applies to Airflow 3")
    def test_read_old_try_of_running_task_does_not_delegate(self, ti):
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 2
        response = _make_es_response(self.es_task_handler.io, self.base_log_source)
        with (
            patch.object(FileTaskHandler, "_read") as base_read,
            patch.object(self.es_task_handler.io, "_es_read", return_value=response) as es_read,
        ):
            self.es_task_handler.read(ti, 1, {"offset": 0})

        base_read.assert_not_called()
        es_read.assert_called_once()

    @pytest.mark.db_test
    def test_set_context(self, ti):
        self.es_task_handler.set_context(ti)
        assert self.es_task_handler.mark_end_on_close

    @pytest.mark.db_test
    def test_set_context_w_json_format_and_write_stdout(self, ti):
        self.es_task_handler.formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        self.es_task_handler.write_stdout = True
        self.es_task_handler.json_format = True

        self.es_task_handler.set_context(ti)

        assert isinstance(self.es_task_handler.formatter, ElasticsearchJSONFormatter)
        assert isinstance(self.es_task_handler.handler, logging.StreamHandler)
        assert self.es_task_handler.context_set

    @pytest.mark.db_test
    def test_close(self, ti):
        self.es_task_handler.formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )

        self.es_task_handler.set_context(ti)
        self.es_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert log_file.read_text().strip().endswith(self.end_of_log_mark.strip())
        assert self.es_task_handler.closed

    @pytest.mark.db_test
    def test_close_no_mark_end(self, ti):
        ti.raw = True
        self.es_task_handler.set_context(ti)
        self.es_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert self.end_of_log_mark not in log_file.read_text()
        assert self.es_task_handler.closed

    @pytest.mark.db_test
    def test_close_with_no_handler(self, ti):
        self.es_task_handler.set_context(ti)
        self.es_task_handler.handler = None
        self.es_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert log_file.read_text() == ""
        assert self.es_task_handler.closed

    @pytest.mark.db_test
    @pytest.mark.parametrize("stream_state", ["none", "closed"])
    def test_close_reopens_stream(self, ti, stream_state):
        self.es_task_handler.set_context(ti)
        if stream_state == "none":
            self.es_task_handler.handler.stream = None
        else:
            self.es_task_handler.handler.stream.close()

        self.es_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert self.end_of_log_mark in log_file.read_text()
        assert self.es_task_handler.closed

    @pytest.mark.db_test
    def test_render_log_id(self, ti):
        assert _render_log_id(self.es_task_handler.log_id_template, ti, 1) == self.LOG_ID

    def test_render_log_id_uses_the_stored_region_index_of_a_loop_pass(self):
        public = _MockTI(map_index=-1)
        public.region_index = 3
        assert _render_log_id("{map_index}", public, 1) == "3"
        assert _render_log_id("{map_index}", _MockTI(map_index=4), 1) == "4"

    def test_clean_date(self):
        clean_logical_date = _clean_date(timezone.datetime(2016, 7, 8, 9, 10, 11, 12))
        assert clean_logical_date == "2016_07_08T09_10_11_000012"

    @pytest.mark.db_test
    @pytest.mark.parametrize(
        ("json_format", "es_frontend", "expected_url"),
        [
            (True, "localhost:5601/{log_id}", "https://localhost:5601/{log_id}"),
            (False, "localhost:5601/{log_id}", "https://localhost:5601/{log_id}"),
            (False, "localhost:5601", "https://localhost:5601"),
            (False, "https://localhost:5601/path/{log_id}", "https://localhost:5601/path/{log_id}"),
            (False, "http://localhost:5601/path/{log_id}", "http://localhost:5601/path/{log_id}"),
            (False, "other://localhost:5601/path/{log_id}", "other://localhost:5601/path/{log_id}"),
        ],
    )
    def test_get_external_log_url(self, ti, json_format, es_frontend, expected_url):
        es_task_handler = ElasticsearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=self.write_stdout,
            json_format=json_format,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
            frontend=es_frontend,
        )
        assert es_task_handler.get_external_log_url(ti, ti.try_number) == expected_url.format(
            log_id=quote(self.LOG_ID)
        )

    @pytest.mark.parametrize(
        ("frontend", "expected"),
        [
            ("localhost:5601/{log_id}", True),
            (None, False),
        ],
    )
    def test_supports_external_link(self, frontend, expected):
        self.es_task_handler.frontend = frontend
        assert self.es_task_handler.supports_external_link == expected

    @pytest.mark.db_test
    @mock.patch("sys.__stdout__", new_callable=StringIO)
    def test_dynamic_offset(self, stdout_mock, ti, time_machine):
        handler = ElasticsearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=True,
            json_format=True,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
        )
        handler.formatter = logging.Formatter()

        logger = logging.getLogger("tests.elasticsearch.dynamic_offset")
        logger.handlers = [handler]
        logger.propagate = False

        ti._log = logger
        handler.set_context(ti)

        t1 = pendulum.local(year=2017, month=1, day=1, hour=1, minute=1, second=15)
        t2 = t1 + pendulum.duration(seconds=5)
        t3 = t1 + pendulum.duration(seconds=10)

        try:
            time_machine.move_to(t1, tick=False)
            ti.log.info("Test")
            time_machine.move_to(t2, tick=False)
            ti.log.info("Test2")
            time_machine.move_to(t3, tick=False)
            ti.log.info("Test3")
        finally:
            logger.handlers = []

        first_log, second_log, third_log = map(json.loads, stdout_mock.getvalue().strip().splitlines())
        assert first_log["offset"] < second_log["offset"] < third_log["offset"]
        assert first_log["asctime"] == t1.format("YYYY-MM-DDTHH:mm:ss.SSSZZ")
        assert second_log["asctime"] == t2.format("YYYY-MM-DDTHH:mm:ss.SSSZZ")
        assert third_log["asctime"] == t3.format("YYYY-MM-DDTHH:mm:ss.SSSZZ")

    def test_get_index_patterns_with_callable(self):
        with patch("airflow.providers.elasticsearch.log.es_task_handler.import_string") as mock_import_string:
            mock_callable = Mock(return_value="callable_index_pattern")
            mock_import_string.return_value = mock_callable

            self.es_task_handler.io.index_patterns_callable = "path.to.index_pattern_callable"
            result = self.es_task_handler.io._get_index_patterns({})

        mock_import_string.assert_called_once_with("path.to.index_pattern_callable")
        mock_callable.assert_called_once_with({})
        assert result == "callable_index_pattern"

    def test_filename_template_for_backward_compatibility(self):
        ElasticsearchTaskHandler(
            base_log_folder="local/log/location",
            end_of_log_mark="end_of_log\n",
            write_stdout=False,
            json_format=False,
            json_fields="asctime,filename,lineno,levelname,message,exc_text",
            filename_template=None,
        )

    def test_get_es_source_includes_legacy_json_format_includes_json_fields(self):
        self.es_task_handler.json_format = True

        with patch("airflow.providers.elasticsearch.log.es_task_handler.AIRFLOW_V_3_0_PLUS", False):
            fields = self.es_task_handler._get_es_source_includes()

        assert fields == [
            "@timestamp",
            *TASK_LOG_FIELDS,
            self.host_field,
            self.offset_field,
            "asctime",
            "filename",
            "lineno",
            "exc_text",
        ]


class TestTaskHandlerHelpers:
    def test_safe_attrgetter(self):
        class A: ...

        a = A()
        a.b = "b"
        a.c = None
        a.x = a
        a.x.d = "blah"
        assert getattr_nested(a, "b", None) == "b"
        assert getattr_nested(a, "x.d", None) == "blah"
        assert getattr_nested(a, "aa", "heya") == "heya"
        assert getattr_nested(a, "c", "heya") is None
        assert getattr_nested(a, "aa", None) is None

    def test_retrieve_config_keys(self):
        with conf_vars(
            {
                ("elasticsearch_configs", "http_compress"): "False",
                ("elasticsearch_configs", "request_timeout"): "10",
            }
        ):
            args_from_config = get_es_kwargs_from_config().keys()
            assert "verify_certs" in args_from_config
            assert "request_timeout" in args_from_config
            assert "http_compress" in args_from_config
            assert "self" not in args_from_config

    def test_retrieve_retry_on_timeout(self):
        with conf_vars(
            {
                ("elasticsearch_configs", "retry_on_timeout"): "True",
            }
        ):
            args_from_config = get_es_kwargs_from_config().keys()
            assert "retry_on_timeout" in args_from_config

    def test_self_not_valid_arg(self):
        assert "self" not in VALID_ES_CONFIG_KEYS

    @pytest.mark.parametrize(
        ("section", "option"),
        [
            ("elasticsearch", "host"),
            ("elasticsearch_configs", "api_key"),
            ("elasticsearch_configs", "basic_auth"),
            ("elasticsearch_configs", "bearer_auth"),
            ("elasticsearch_configs", "http_auth"),
        ],
    )
    def test_connection_options_are_sensitive(self, section, option):
        assert (section, option) in conf.sensitive_config_values

    def test_unset_client_auth_options_are_not_passed_to_client(self):
        args_from_config = get_es_kwargs_from_config().keys()
        assert args_from_config.isdisjoint({"api_key", "basic_auth", "bearer_auth", "http_auth"})

    @conf_vars({("elasticsearch_configs", "api_key"): "some_api_key"})
    def test_configured_api_key_is_passed_to_client(self):
        assert get_es_kwargs_from_config()["api_key"] == "some_api_key"

    @pytest.mark.skipif(
        not AIRFLOW_V_3_2_PLUS, reason="Secret-backend lookup on conf exists only in Airflow 3.2+"
    )
    def test_api_key_secret_env_var_is_resolved(self, monkeypatch):
        monkeypatch.setenv("AIRFLOW__ELASTICSEARCH_CONFIGS__API_KEY_SECRET", "es/api_key")
        with mock.patch.object(
            conf, "_get_config_value_from_secret_backend", autospec=True, return_value="key-from-backend"
        ) as mock_backend:
            kwargs = get_es_kwargs_from_config()
        mock_backend.assert_any_call("es/api_key")
        assert kwargs["api_key"] == "key-from-backend"
        assert "api_key_secret" not in kwargs

    @conf_vars({("elasticsearch_configs", "basic_auth_cmd"): "printf user:pass"})
    def test_basic_auth_cmd_config_option_is_resolved(self):
        kwargs = get_es_kwargs_from_config()
        assert kwargs["basic_auth"] == ("user", "pass")
        assert "basic_auth_cmd" not in kwargs

    @pytest.mark.parametrize("option", ["basic_auth", "http_auth"])
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param("user:pa:ss", id="plain"),
            pytest.param("dXNlcjpwYTpzcw==", id="base64-encoded"),
        ],
    )
    def test_basic_auth_sends_encoded_credentials(self, option, value):
        with conf_vars({("elasticsearch_configs", option): value}):
            client = elasticsearch.Elasticsearch("http://localhost:9200", **get_es_kwargs_from_config())

        assert client._headers["authorization"] == "Basic dXNlcjpwYTpzcw=="


class TestElasticsearchRemoteLogIO:
    @pytest.fixture(autouse=True)
    def _setup_tests(self, tmp_path):
        self.elasticsearch_io = ElasticsearchRemoteLogIO(
            write_to_es=True,
            write_stdout=True,
            delete_local_copy=True,
            host="http://localhost:9200",
            base_log_folder=tmp_path,
        )

    @pytest.fixture
    def ti(self):
        return _MockTI()

    @pytest.fixture
    def tmp_json_file(self, tmp_path):
        file_path = tmp_path / "1.log"
        sample_logs = [
            {"message": "start"},
            {"message": "processing"},
            {"message": "end"},
        ]
        file_path.write_text("\n".join(json.dumps(log) for log in sample_logs) + "\n")
        return file_path

    @patch("airflow.providers.elasticsearch.log.es_task_handler.AIRFLOW_V_3_4_PLUS", True)
    def test_write_to_stdout(self, tmp_json_file, ti, capsys):
        self.elasticsearch_io.write_to_es = False
        self.elasticsearch_io.upload(tmp_json_file, ti)

        captured = capsys.readouterr()
        stdout_lines = captured.out.strip().splitlines()
        log_entries = [json.loads(line) for line in stdout_lines]
        assert [entry["message"] for entry in log_entries] == ["start", "processing", "end"]
        assert {entry["ti_id"] for entry in log_entries} == {str(ti.id)}

    def test_invalid_task_log_file_path(self, ti):
        with (
            patch.object(self.elasticsearch_io, "_parse_raw_log") as mock_parse,
            patch.object(self.elasticsearch_io, "_write_to_es") as mock_write,
        ):
            self.elasticsearch_io.upload(Path("/invalid/path"), ti)

        mock_parse.assert_not_called()
        mock_write.assert_not_called()

    def test_raw_log_contains_log_id_and_offset(self, tmp_json_file, ti):
        raw_log = tmp_json_file.read_text()
        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)
        json_log_lines = self.elasticsearch_io._parse_raw_log(raw_log, log_id)

        assert len(json_log_lines) == 3
        assert [line["offset"] for line in json_log_lines] == [1, 2, 3]
        assert all(line["log_id"] == log_id for line in json_log_lines)

    def test_raw_log_handles_invalid_json_line(self, ti):

        raw_log = '{"message": "ok"}\nINVALID_JSON\n{"message": "ok2"}\n'
        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)

        json_log_lines = self.elasticsearch_io._parse_raw_log(raw_log, log_id)

        assert len(json_log_lines) == 3

        assert json_log_lines[1]["message"] == "INVALID_JSON"
        assert json_log_lines[1]["unparsed"] is True

        assert [line["offset"] for line in json_log_lines] == [1, 2, 3]

    def test_raw_log_all_plain_text(self, ti):
        raw_log = "line1\nline2\nline3\n"
        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)

        json_log_lines = self.elasticsearch_io._parse_raw_log(raw_log, log_id)

        assert len(json_log_lines) == 3
        assert all(line["unparsed"] for line in json_log_lines)
        assert [line["message"] for line in json_log_lines] == ["line1", "line2", "line3"]

    def test_raw_log_mixed_content(self, ti):
        raw_log = '{"event": "ok"}\nplain text\n{"message": "done"}\n'
        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)

        json_log_lines = self.elasticsearch_io._parse_raw_log(raw_log, log_id)

        assert json_log_lines[0]["event"] == "ok"
        assert json_log_lines[1]["message"] == "plain text"
        assert json_log_lines[1]["unparsed"] is True
        assert json_log_lines[2]["message"] == "done"

    def test_raw_log_ignores_empty_lines(self, ti):
        raw_log = '\n{"message": "ok"}\n\n'
        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)

        json_log_lines = self.elasticsearch_io._parse_raw_log(raw_log, log_id)

        assert len(json_log_lines) == 1
        assert json_log_lines[0]["message"] == "ok"

    def test_get_source_includes(self):
        assert self.elasticsearch_io._get_source_includes() == [
            "@timestamp",
            *TASK_LOG_FIELDS,
            self.elasticsearch_io.host_field,
            self.elasticsearch_io.offset_field,
        ]

    def test_get_source_includes_with_custom_host_and_offset_fields(self):
        self.elasticsearch_io.host_field = "host.name"
        self.elasticsearch_io.offset_field = "log.offset"

        assert self.elasticsearch_io._get_source_includes() == [
            "@timestamp",
            *TASK_LOG_FIELDS,
            "host.name",
            "log.offset",
        ]

    def test_get_source_includes_deduplicates_when_offset_overlaps_task_fields(self):
        self.elasticsearch_io.offset_field = "timestamp"  # already in TASK_LOG_FIELDS
        fields = self.elasticsearch_io._get_source_includes()
        assert fields.count("timestamp") == 1

    def test_es_read_builds_expected_query(self, ti):
        self.elasticsearch_io.client = Mock()
        self.elasticsearch_io.client.search.return_value = _build_es_search_response(
            {
                "event": "hello",
                "log_id": _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number),
                "offset": 3,
            }
        )
        self.elasticsearch_io.index_patterns = "airflow-logs-*"
        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)
        query = {
            "bool": {
                "filter": [{"range": {self.elasticsearch_io.offset_field: {"gt": 2}}}],
                "must": _build_log_query(log_id, ti),
            }
        }

        response = self.elasticsearch_io._es_read(log_id, 2, ti)

        self.elasticsearch_io.client.count.assert_not_called()
        self.elasticsearch_io.client.search.assert_called_once_with(
            index="airflow-logs-*",
            query=query,
            sort=[self.elasticsearch_io.offset_field],
            size=self.elasticsearch_io.MAX_LINE_PER_PAGE,
            from_=0,
            source_includes=[
                "@timestamp",
                *TASK_LOG_FIELDS,
                self.elasticsearch_io.host_field,
                self.elasticsearch_io.offset_field,
            ],
        )
        assert response is not None
        assert response.hits[0].event == "hello"

    def test_es_read_returns_none_when_search_returns_empty(self, ti):
        self.elasticsearch_io.client = Mock()
        self.elasticsearch_io.client.search.return_value = _build_es_search_response()

        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)
        response = self.elasticsearch_io._es_read(log_id, 0, ti)

        assert response is None

    def test_es_read_propagates_missing_index(self, ti):
        self.elasticsearch_io.client = Mock()
        self.elasticsearch_io.client.search.side_effect = elasticsearch.exceptions.NotFoundError(
            404,
            "IndexMissingException[[missing] missing]",
            {},
        )

        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)
        with pytest.raises(elasticsearch.exceptions.NotFoundError):
            self.elasticsearch_io._es_read(log_id, 0, ti)

    def test_es_read_logs_and_returns_none_on_search_error(self, ti):
        self.elasticsearch_io.client = Mock()
        self.elasticsearch_io.client.search.side_effect = RuntimeError("boom")

        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)
        with patch.object(self.elasticsearch_io.log, "exception") as mock_exception:
            response = self.elasticsearch_io._es_read(log_id, 0, ti)

        assert response is None
        mock_exception.assert_called_once()

    def test_read_returns_missing_log_message_when_es_read_returns_none(self, ti):
        with patch.object(self.elasticsearch_io, "_es_read", return_value=None):
            log_source_info, log_messages = self.elasticsearch_io.read("", ti)

        log_id = _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number)
        assert log_source_info == []
        assert f"*** Log {log_id} not found in Elasticsearch" in log_messages[0]

    def test_upload_returns_early_when_ti_is_none(self, tmp_json_file):
        self.elasticsearch_io.upload(tmp_json_file, ti=None)

    def test_read_returns_no_logs_when_ti_is_none(self):
        assert self.elasticsearch_io.read("executor_callbacks/dag/run/cb", None) == ([], [])


def _watcher_line(event: str, timestamp: str | None, trigger_id: int = 5) -> str:
    fields = {"event": event, "level": "info", "trigger_id": trigger_id}
    if timestamp is not None:
        fields["timestamp"] = timestamp
    return json.dumps(fields)


class TestElasticsearchRemoteLogIOTriggerLogs:
    """An asset watcher's own log: no task instance, stored and read by trigger id."""

    LOG_DIR = "triggers/trigger_id=5/triggerer_job_id=2"
    # A triggerer without a job names its directory after its supervisor's id.
    SUPERVISOR_ID = "0f8e8b5c-2d4a-4c1e-9b7a-3e6f1d2c4b5a"
    SUPERVISOR_LOG_DIR = f"triggers/trigger_id=5/triggerer_job_id={SUPERVISOR_ID}"

    @pytest.fixture(autouse=True)
    def _setup_tests(self, tmp_path):
        self.base = tmp_path
        self.elasticsearch_io = ElasticsearchRemoteLogIO(
            write_to_es=True,
            write_stdout=False,
            delete_local_copy=False,
            host="http://user:secret@localhost:9200",
            base_log_folder=tmp_path,
        )
        self.elasticsearch_io.client = Mock(spec=elasticsearch.Elasticsearch)

    def _write(self, relative_path: str, *lines: str) -> Path:
        path = self.base / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(f"{line}\n" for line in lines))
        return path

    def _upload(self, path) -> list[dict]:
        with patch(
            "airflow.providers.elasticsearch.log.es_task_handler.helpers.bulk", autospec=True
        ) as mock_bulk:
            self.elasticsearch_io.upload(path, None)
        if not mock_bulk.called:
            return []
        return mock_bulk.call_args.args[1]

    @pytest.mark.parametrize(
        "name", ["trigger.log", "trigger.held.log", "rotated/trigger.log", "rotated/trigger.000003.log"]
    )
    def test_upload_stores_watcher_lines_by_trigger_and_triggerer_job(self, name):
        self._write(
            f"{self.LOG_DIR}/{name}",
            _watcher_line("polling", "2026-11-16T10:00:00.000001Z"),
            _watcher_line("got event", "2026-11-16T10:00:01.5+00:00"),
        )

        actions = self._upload(f"{self.LOG_DIR}/{name}")

        assert [action["_index"] for action in actions] == ["airflow-logs", "airflow-logs"]
        assert [action["_source"]["event"] for action in actions] == ["polling", "got event"]
        for action in actions:
            assert action["_source"]["trigger_id"] == 5
            assert action["_source"]["watcher_trigger_id"] == 5
            assert action["_source"]["triggerer_job_id"] == 2
            assert "triggerer_supervisor_id" not in action["_source"]
            assert action["_source"]["log_id"] == self.LOG_DIR
        # Offsets are the lines' times, so lines of several files sort together.
        assert [action["_source"]["offset"] for action in actions] == [
            1_794_823_200_000_001_000,
            1_794_823_201_500_000_000,
        ]

    def test_upload_stores_watched_assets_as_name_and_uri_pairs(self):
        # As a map, each asset name would be a field of the index: ``orders`` would be text for one watcher and an
        # object for a watcher of ``orders.daily``, and many names would use up the index's field limit.
        line = json.loads(_watcher_line("polling", "2026-11-16T10:00:00Z"))
        line["watched_assets"] = {"orders": "s3://bucket/orders", "orders.daily": "s3://bucket/orders/daily"}
        self._write(f"{self.LOG_DIR}/trigger.log", json.dumps(line))

        [action] = self._upload(f"{self.LOG_DIR}/trigger.log")

        assert action["_source"]["watched_assets"] == [
            {"name": "orders", "uri": "s3://bucket/orders"},
            {"name": "orders.daily", "uri": "s3://bucket/orders/daily"},
        ]

    def test_upload_of_triggerer_without_job_stores_its_supervisor_id(self):
        self._write(
            f"{self.SUPERVISOR_LOG_DIR}/trigger.log", _watcher_line("polling", "2026-11-16T10:00:00Z")
        )

        [action] = self._upload(f"{self.SUPERVISOR_LOG_DIR}/trigger.log")

        assert action["_source"]["trigger_id"] == 5
        # Not in triggerer_job_id: an index that mapped it as a number would refuse the line.
        assert action["_source"]["triggerer_supervisor_id"] == self.SUPERVISOR_ID
        assert "triggerer_job_id" not in action["_source"]
        assert action["_source"]["log_id"] == self.SUPERVISOR_LOG_DIR

    def test_upload_of_absolute_path_inside_log_folder(self):
        path = self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("polling", "2026-11-16T10:00:00Z"))

        assert len(self._upload(path)) == 1

    @pytest.mark.parametrize(
        "relative_path",
        [
            "triggerer_callbacks/dag/run/1/callback.log",
            "triggers/trigger_id=5/trigger.log",
            "triggers/trigger_id=x/triggerer_job_id=2/trigger.log",
            "dag_id=d/run_id=r/task_id=t/attempt=1.log",
        ],
    )
    def test_upload_skips_other_logs_without_task_instance(self, relative_path):
        self._write(relative_path, _watcher_line("polling", "2026-11-16T10:00:00Z"))

        assert self._upload(relative_path) == []

    def test_upload_skips_watcher_path_outside_log_folder(self, tmp_path_factory):
        outside = tmp_path_factory.mktemp("elsewhere") / self.LOG_DIR / "trigger.log"
        outside.parent.mkdir(parents=True)
        outside.write_text(_watcher_line("polling", "2026-11-16T10:00:00Z") + "\n")

        assert self._upload(outside) == []

    def test_upload_of_missing_file_writes_nothing(self):
        assert self._upload(f"{self.LOG_DIR}/trigger.log") == []

    def test_lines_sent_again_get_the_same_ids(self):
        first = [
            _watcher_line("polling", "2026-11-16T10:00:00Z"),
            _watcher_line("polling", "2026-11-16T10:00:01Z"),
        ]
        self._write(f"{self.LOG_DIR}/trigger.log", *first)
        ids_first = [action["_id"] for action in self._upload(f"{self.LOG_DIR}/trigger.log")]

        # The same file, with a line more, sent again (e.g. by the next triggerer to start on this disk).
        self._write(f"{self.LOG_DIR}/trigger.log", *first, _watcher_line("done", "2026-11-16T10:00:02Z"))
        ids_second = [action["_id"] for action in self._upload(f"{self.LOG_DIR}/trigger.log")]

        assert len(set(ids_first)) == 2
        assert ids_second[:2] == ids_first
        assert ids_second[2] not in ids_first

    def test_same_line_of_another_triggerer_job_is_another_document(self):
        line = _watcher_line("polling", "2026-11-16T10:00:00Z")
        self._write(f"{self.LOG_DIR}/trigger.log", line)
        self._write("triggers/trigger_id=5/triggerer_job_id=3/trigger.log", line)

        [first] = self._upload(f"{self.LOG_DIR}/trigger.log")
        [second] = self._upload("triggers/trigger_id=5/triggerer_job_id=3/trigger.log")

        assert first["_id"] != second["_id"]

    def test_repeated_lines_without_time_are_all_kept_in_order(self):
        self._write(
            f"{self.LOG_DIR}/trigger.log",
            _watcher_line("start", "2026-11-16T10:00:00Z"),
            "not json",
            "not json",
            _watcher_line("end", "2026-11-16T09:59:59Z"),  # a clock that went back
        )

        actions = self._upload(f"{self.LOG_DIR}/trigger.log")

        assert len({action["_id"] for action in actions}) == 4
        offsets = [action["_source"]["offset"] for action in actions]
        assert offsets == sorted(offsets)
        assert len(set(offsets)) == 4

    def test_upload_to_stdout_adds_trigger_fields(self, capsys):
        self.elasticsearch_io.write_to_es = False
        self.elasticsearch_io.write_stdout = True
        self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("polling", "2026-11-16T10:00:00Z"))

        assert self._upload(f"{self.LOG_DIR}/trigger.log") == []

        [entry] = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert entry["trigger_id"] == 5
        assert entry["triggerer_job_id"] == 2
        assert entry["log_id"] == self.LOG_DIR

    @pytest.mark.parametrize(("success", "removed"), [(True, True), (False, False)])
    def test_delete_local_copy_after_upload(self, success, removed):
        self.elasticsearch_io.delete_local_copy = True
        path = self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("polling", "2026-11-16T10:00:00Z"))

        with patch.object(self.elasticsearch_io, "_write_to_es", autospec=True, return_value=success):
            self.elasticsearch_io.upload(path, None)

        assert path.parent.exists() is not removed

    def test_write_to_es_sends_ids(self):
        with patch(
            "airflow.providers.elasticsearch.log.es_task_handler.helpers.bulk", autospec=True
        ) as mock_bulk:
            assert self.elasticsearch_io._write_to_es([{"event": "a"}, {"event": "b"}], ["id-a", "id-b"])

        assert mock_bulk.call_args.args[1] == [
            {"_index": "airflow-logs", "_source": {"event": "a"}, "_id": "id-a"},
            {"_index": "airflow-logs", "_source": {"event": "b"}, "_id": "id-b"},
        ]

    def test_read_one_triggerer_job(self):
        self.elasticsearch_io.index_patterns = "airflow-logs-*"
        stored = {"trigger_id": 5, "log_id": self.LOG_DIR, "triggerer_job_id": 2}
        # Newest first, as asked for.
        self.elasticsearch_io.client.search.return_value = _build_es_search_response(
            {"event": "got event", "timestamp": "2026-11-16T10:00:01Z", **stored, "offset": 2},
            {"event": "polling", "timestamp": "2026-11-16T10:00:00Z", **stored, "offset": 1},
        )

        sources, logs = self.elasticsearch_io.read(f"{self.LOG_DIR}/", None)

        self.elasticsearch_io.client.search.assert_called_once_with(
            index="airflow-logs-*",
            query={
                "bool": {
                    "filter": [
                        {"term": {"trigger_id": 5}},
                        {"term": {"triggerer_job_id": 2}},
                        {"match_phrase": {"log_id": self.LOG_DIR}},
                    ]
                }
            },
            sort=[{"offset": {"order": "desc", "unmapped_type": "long"}}],
            size=self.elasticsearch_io.MAX_LINE_PER_PAGE,
        )
        assert sources == ["http://localhost:9200"]
        [log] = logs
        assert [json.loads(line) for line in log.split("\n")] == [
            {"event": "polling", "timestamp": "2026-11-16T10:00:00Z", "trigger_id": 5},
            {"event": "got event", "timestamp": "2026-11-16T10:00:01Z", "trigger_id": 5},
        ]

    @pytest.mark.parametrize("log_dir", [LOG_DIR, SUPERVISOR_LOG_DIR, "triggers/trigger_id=5"])
    def test_read_returns_a_line_as_it_was_written(self, log_dir):
        # Core drops a line it also read from a triggerer's disk only if every field but its time is the same.
        written = {
            "timestamp": "2026-11-16T10:00:00.123456Z",
            "event": "polling",
            "level": "info",
            "logger": "airflow.triggers.watcher",
            "filename": "watcher.py",
            "lineno": 12,
            "trigger_id": 5,
            "watched_assets": {"orders": "s3://bucket/orders", "orders.daily": "s3://bucket/orders/daily"},
            "n": 1,
        }
        upload_dir = self.LOG_DIR if log_dir == "triggers/trigger_id=5" else log_dir
        self._write(f"{upload_dir}/trigger.log", json.dumps(written))
        [action] = self._upload(f"{upload_dir}/trigger.log")
        self.elasticsearch_io.client.search.return_value = _build_es_search_response(action["_source"])

        _, [log] = self.elasticsearch_io.read(f"{log_dir}/", None)

        assert json.loads(log) == written

    def test_read_of_a_line_that_was_not_json(self):
        self._write(f"{self.LOG_DIR}/trigger.log", "not json")
        [action] = self._upload(f"{self.LOG_DIR}/trigger.log")
        self.elasticsearch_io.client.search.return_value = _build_es_search_response(action["_source"])

        _, [log] = self.elasticsearch_io.read(f"{self.LOG_DIR}/", None)

        # JSON still, or core would take it for a notice from the store.
        assert json.loads(log) == {"event": "not json", "trigger_id": 5}

    @pytest.mark.parametrize("tail_lines", [1, 200, 10_000])
    def test_read_asks_for_the_newest_tail_lines(self, tail_lines):
        # Core reads each triggerer on its own, and keeps the newest tail_lines of them all.
        self.elasticsearch_io.client.search.return_value = _build_es_search_response()

        self.elasticsearch_io.read(f"{self.LOG_DIR}/", None, tail_lines=tail_lines)

        assert self.elasticsearch_io.client.search.call_args.kwargs["size"] == tail_lines

    @pytest.mark.parametrize(
        ("write_to_es", "write_stdout", "stores"),
        [(True, False, True), (False, True, True), (True, True, True), (False, False, False)],
    )
    def test_stores_watcher_logs_when_it_writes_them_somewhere(self, write_to_es, write_stdout, stores):
        # Core then sends a watcher's files as to a handler that stores files, also when the watcher leaves.
        self.elasticsearch_io.write_to_es = write_to_es
        self.elasticsearch_io.write_stdout = write_stdout

        assert self.elasticsearch_io.stores_watcher_logs is stores

    def test_a_file_written_to_stdout_counts_as_stored(self, capsys):
        # Core tells a stored file by its removal with delete_local_copy, as it uploads a link to the file.
        self.elasticsearch_io.write_to_es = False
        self.elasticsearch_io.write_stdout = True
        self.elasticsearch_io.delete_local_copy = True
        path = self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("polling", "2026-11-16T10:00:00Z"))

        self.elasticsearch_io.upload(path, None)

        assert not path.parent.exists()
        assert json.loads(capsys.readouterr().out)["event"] == "polling"

    def test_a_copy_with_other_settings_stores_with_the_same_client(self, tmp_path_factory):
        # As core uploads a watcher's file: through a copy that uploads a link to it from another folder.
        self.elasticsearch_io.index_patterns = "watcher-logs-*"
        storing = copy.copy(self.elasticsearch_io)
        storing.base_log_folder = tmp_path_factory.mktemp("upload")
        storing.delete_local_copy = True
        link = storing.base_log_folder / self.LOG_DIR / "trigger.log"
        link.parent.mkdir(parents=True)
        link.write_text(_watcher_line("polling", "2026-11-16T10:00:00Z") + "\n")

        with patch(
            "airflow.providers.elasticsearch.log.es_task_handler.helpers.bulk", autospec=True
        ) as mock_bulk:
            storing.upload(f"{self.LOG_DIR}/trigger.log", None)

        assert mock_bulk.call_args.args[0] is self.elasticsearch_io.client
        assert not link.exists()
        assert storing.index_patterns == "watcher-logs-*"
        assert self.elasticsearch_io.base_log_folder == self.base
        assert self.elasticsearch_io.delete_local_copy is False

    def test_read_whole_trigger_keeps_to_watcher_lines(self):
        self.elasticsearch_io.client.search.return_value = _build_es_search_response(
            {"event": "polling", "timestamp": "2026-11-16T10:00:00Z", "trigger_id": 5, "offset": 1},
        )

        self.elasticsearch_io.read("triggers/trigger_id=5/", None)

        # By a field only upload adds, as a task line can carry a trigger_id and a triggerer job id too.
        assert self.elasticsearch_io.client.search.call_args.kwargs["query"] == {
            "bool": {"filter": [{"term": {"watcher_trigger_id": 5}}]}
        }

    def test_read_one_triggerer_without_job(self):
        self.elasticsearch_io.client.search.return_value = _build_es_search_response(
            {"event": "polling", "timestamp": "2026-11-16T10:00:00Z", "trigger_id": 5, "offset": 1},
        )

        _, [log] = self.elasticsearch_io.read(f"{self.SUPERVISOR_LOG_DIR}/", None)

        assert self.elasticsearch_io.client.search.call_args.kwargs["query"] == {
            "bool": {
                "filter": [
                    {"term": {"trigger_id": 5}},
                    {"match_phrase": {"triggerer_supervisor_id": self.SUPERVISOR_ID}},
                    {"match_phrase": {"log_id": self.SUPERVISOR_LOG_DIR}},
                ]
            }
        }
        assert json.loads(log)["event"] == "polling"

    def test_read_passes_no_task_instance_to_index_patterns_callable(self):
        self.elasticsearch_io.index_patterns_callable = "some.module.patterns"
        self.elasticsearch_io.client.search.return_value = _build_es_search_response()
        called_with = []

        def patterns(ti):
            called_with.append(ti)
            return "watcher-logs-*"

        with patch(
            "airflow.providers.elasticsearch.log.es_task_handler.import_string",
            autospec=True,
            return_value=patterns,
        ):
            self.elasticsearch_io.read(f"{self.LOG_DIR}/", None)

        assert called_with == [None]
        assert self.elasticsearch_io.client.search.call_args.kwargs["index"] == "watcher-logs-*"

    def test_read_with_nothing_stored(self):
        self.elasticsearch_io.client.search.return_value = _build_es_search_response()

        assert self.elasticsearch_io.read(f"{self.LOG_DIR}/", None) == ([], [])

    def test_read_with_no_index_yet(self):
        self.elasticsearch_io.client.search.side_effect = elasticsearch.exceptions.NotFoundError(
            404, "index_not_found_exception", {}
        )

        assert self.elasticsearch_io.read(f"{self.LOG_DIR}/", None) == ([], [])

    def test_read_error_reaches_the_caller(self):
        # Core reports a remote log store that failed, and stops asking it for older triggerer jobs.
        self.elasticsearch_io.client.search.side_effect = elasticsearch.exceptions.ConnectionError("down")

        with pytest.raises(elasticsearch.exceptions.ConnectionError):
            self.elasticsearch_io.read(f"{self.LOG_DIR}/", None)

    @pytest.mark.parametrize(
        "relative_path",
        [
            "triggers/trigger_id=5",  # without the slash, it would also be the start of trigger_id=50
            "triggers/trigger_id=5/triggerer_job_id=2/trigger.log",
            "triggers/",
            "triggerer_callbacks/dag/run/1/callback.log",
        ],
    )
    def test_read_other_paths_without_task_instance(self, relative_path):
        assert self.elasticsearch_io.read(relative_path, None) == ([], [])
        self.elasticsearch_io.client.search.assert_not_called()


class TestFormatErrorDetail:
    def test_returns_none_for_empty(self):
        assert _format_error_detail(None) is None
        assert _format_error_detail([]) is None

    def test_returns_string_for_non_list(self):
        assert _format_error_detail("raw string") == "raw string"

    def test_formats_single_exception(self):
        error_detail = [
            {
                "is_cause": False,
                "frames": [{"filename": "/app/task.py", "lineno": 13, "name": "log_and_raise"}],
                "exc_type": "RuntimeError",
                "exc_value": "Something went wrong.",
                "exceptions": [],
                "is_group": False,
            }
        ]
        result = _format_error_detail(error_detail)
        assert result is not None
        assert "Traceback (most recent call last):" in result
        assert 'File "/app/task.py", line 13, in log_and_raise' in result
        assert "RuntimeError: Something went wrong." in result

    def test_formats_chained_exceptions(self):
        error_detail = [
            {
                "is_cause": True,
                "frames": [{"filename": "/a.py", "lineno": 1, "name": "foo"}],
                "exc_type": "ValueError",
                "exc_value": "original",
                "exceptions": [],
            },
            {
                "is_cause": False,
                "frames": [{"filename": "/b.py", "lineno": 2, "name": "bar"}],
                "exc_type": "RuntimeError",
                "exc_value": "wrapped",
                "exceptions": [],
            },
        ]
        result = _format_error_detail(error_detail)
        assert result is not None
        assert "direct cause" in result
        assert "ValueError: original" in result
        assert "RuntimeError: wrapped" in result

    def test_exc_type_without_value(self):
        error_detail = [
            {
                "is_cause": False,
                "frames": [],
                "exc_type": "StopIteration",
                "exc_value": "",
            }
        ]
        result = _format_error_detail(error_detail)
        assert result is not None
        assert result.endswith("StopIteration")

    def test_non_dict_items_are_stringified(self):
        result = _format_error_detail(["unexpected string item"])
        assert result is not None
        assert "unexpected string item" in result


class TestBuildStructuredLogFields:
    def test_filters_to_allowed_fields(self):
        hit = {"event": "hello", "level": "info", "unknown_field": "should be dropped"}
        result = _build_log_fields(hit)
        assert "event" in result
        assert "level" in result
        assert "unknown_field" not in result

    def test_message_mapped_to_event(self):
        hit = {"message": "plain message", "timestamp": "2024-01-01T00:00:00Z"}
        fields = _build_log_fields(hit)
        assert fields["event"] == "plain message"
        assert "message" not in fields

    def test_message_preserved_if_event_exists(self):
        hit = {"event": "structured event", "message": "plain message"}
        fields = _build_log_fields(hit)
        assert fields["event"] == "structured event"
        assert fields["message"] == "plain message"

    def test_levelname_mapped_to_level(self):
        hit = {"event": "msg", "levelname": "ERROR"}
        result = _build_log_fields(hit)
        assert result["level"] == "ERROR"
        assert "levelname" not in result

    def test_at_timestamp_mapped_to_timestamp_if_no_timestamp_present(self):
        hit = {"event": "msg", "@timestamp": "2024-01-01T00:00:00Z"}
        result = _build_log_fields(hit)
        assert result["timestamp"] == "2024-01-01T00:00:00Z"
        assert "@timestamp" not in result

    def test_at_timestamp_not_included_if_timestamp_present(self):
        hit = {"event": "msg", "@timestamp": "2024-01-01T00:00:00Z", "timestamp": "2024-01-01T00:00:00Z"}
        result = _build_log_fields(hit)
        assert result["timestamp"] == "2024-01-01T00:00:00Z"
        assert "@timestamp" not in result

    def test_error_detail_is_kept_as_list(self):
        error_detail = [
            {
                "is_cause": False,
                "frames": [{"filename": "/dag.py", "lineno": 10, "name": "run"}],
                "exc_type": "RuntimeError",
                "exc_value": "Woopsie.",
            }
        ]
        hit = {"event": "Task failed with exception", "error_detail": error_detail}
        result = _build_log_fields(hit)
        assert result["error_detail"] == error_detail

    def test_error_detail_dropped_when_empty(self):
        hit = {"event": "msg", "error_detail": []}
        result = _build_log_fields(hit)
        assert "error_detail" not in result


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="StructuredLogMessage fallback is Airflow 3+ only")
class TestSafeBuildStructuredLogMessage:
    def test_string_event_returns_unchanged_and_does_not_log(self):
        hit = {"event": "hello", "level": "info"}
        with patch("airflow.providers.elasticsearch.log.es_task_handler.logger") as mock_logger:
            result = _safe_build_structured_log_message(hit)
        assert result.event == "hello"
        mock_logger.debug.assert_not_called()

    def test_non_string_event_falls_back_to_stringified_event(self):
        hit = {"event": ["a", "b"], "timestamp": "2024-01-01T00:00:00Z"}
        with patch("airflow.providers.elasticsearch.log.es_task_handler.logger") as mock_logger:
            result = _safe_build_structured_log_message(hit)
        assert result.event == str(["a", "b"])
        assert result.timestamp is not None
        mock_logger.debug.assert_called_once()


class TestElasticsearchRemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "delete_local_logs"): "True",
            ("elasticsearch", "host"): "http://elasticsearch.example.com:9200",
            ("elasticsearch", "target_index"): "my-logs",
            ("elasticsearch", "write_stdout"): "True",
            ("elasticsearch", "write_to_es"): "True",
            ("elasticsearch", "json_format"): "True",
            ("elasticsearch", "host_field"): "host.name",
            ("elasticsearch", "offset_field"): "log.offset",
            ("elasticsearch", "log_id_template"): "{dag_id}-{task_id}-{run_id}",
        }
    )
    def test_from_config(self):
        subject = ElasticsearchRemoteLogIO.from_config()

        assert subject.base_log_folder == Path(os.path.expanduser("~/airflow/logs"))
        assert subject.delete_local_copy is True
        assert subject.host == "http://elasticsearch.example.com:9200"
        assert subject.target_index == "my-logs"
        assert subject.write_stdout is True
        assert subject.write_to_es is True
        assert subject.json_format is True
        assert subject.host_field == "host.name"
        assert subject.offset_field == "log.offset"
        assert subject.log_id_template == "{dag_id}-{task_id}-{run_id}"

    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("elasticsearch", "host"): "",
            ("elasticsearch", "target_index"): "my-logs",
            ("elasticsearch", "host_field"): "host",
            ("elasticsearch", "offset_field"): "offset",
            ("elasticsearch", "log_id_template"): "{dag_id}-{task_id}-{run_id}",
        }
    )
    def test_from_config_missing_host_keeps_class_default(self):
        # An empty [elasticsearch] host must not override the class default with "", which would
        # make elasticsearch.Elasticsearch("") raise and silently disable remote logging.
        subject = ElasticsearchRemoteLogIO.from_config()

        assert subject.host == "http://localhost:9200"

    def test_provider_registers_elasticsearch_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("elasticsearch")

        assert info is not None
        assert (
            info.classpath == "airflow.providers.elasticsearch.log.es_task_handler.ElasticsearchRemoteLogIO"
        )
