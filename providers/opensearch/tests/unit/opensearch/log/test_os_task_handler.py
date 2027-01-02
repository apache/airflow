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
from unittest.mock import Mock, call, patch
from uuid import UUID, uuid4

import pendulum
import pytest
from opensearchpy import OpenSearch
from opensearchpy.exceptions import ConnectionError as OpensearchConnectionError, NotFoundError

from airflow.providers.common.compat.sdk import conf, timezone
from airflow.providers.opensearch.log.os_json_formatter import OpensearchJSONFormatter
from airflow.providers.opensearch.log.os_response import OpensearchResponse
from airflow.providers.opensearch.log.os_task_handler import (
    OpensearchRemoteLogIO,
    OpensearchTaskHandler,
    _build_log_fields,
    _build_log_query,
    _format_error_detail,
    _get_ti_id_fields,
    _render_log_id,
    _safe_build_structured_log_message,
    _strip_userinfo,
    get_os_kwargs_from_config,
    getattr_nested,
)
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.state import DagRunState, TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_runs
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_PLUS

opensearchpy = pytest.importorskip("opensearchpy")


@pytest.mark.parametrize(
    ("is_airflow_3_4_plus", "expected"),
    [(False, {}), (True, {"ti_id": "some-ti-id"})],
)
def test_ti_id_is_only_written_from_airflow_3_4(is_airflow_3_4_plus, expected):
    ti = SimpleNamespace(id="some-ti-id")

    with patch("airflow.providers.opensearch.log.os_task_handler.AIRFLOW_V_3_4_PLUS", is_airflow_3_4_plus):
        assert _get_ti_id_fields(ti) == expected


@pytest.mark.parametrize("is_airflow_3_4_plus", [False, True])
def test_log_query_matches_ti_id_or_documents_without_it(is_airflow_3_4_plus):
    ti = SimpleNamespace(id=uuid4())
    log_id_match = {"match_phrase": {"log_id": "some-log-id"}}

    with patch("airflow.providers.opensearch.log.os_task_handler.AIRFLOW_V_3_4_PLUS", is_airflow_3_4_plus):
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
    dag_id: str = "dag_for_testing_os_log_handler"
    task_id: str = "task_for_testing_os_log_handler"
    run_id: str = "run_for_testing_os_log_handler"
    try_number: int = 1
    map_index: int = -1
    id: UUID = dataclasses.field(default_factory=uuid4)


def get_ti(dag_id, task_id, logical_date, create_task_instance):
    ti = create_task_instance(
        dag_id=dag_id,
        task_id=task_id,
        logical_date=logical_date,
        dagrun_state=DagRunState.RUNNING,
        state=TaskInstanceState.RUNNING,
    )
    ti.try_number = 1
    ti.raw = False
    return ti


def _build_os_search_response(*sources: dict, index: str = "test_index", doc_type: str = "_doc") -> dict:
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


def _make_os_response(search, *sources: dict) -> OpensearchResponse:
    return OpensearchResponse(search, _build_os_search_response(*sources))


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
    expected_pattern = r"^\*\*\* Log .* not found in Opensearch.*"
    if AIRFLOW_V_3_0_PLUS:
        logs = list(logs)
        assert len(logs) == 1
        assert logs[0].event is not None
        assert re.match(expected_pattern, logs[0].event) is not None
    else:
        assert len(logs) == 1
        assert len(logs[0]) == 1
        assert re.match(expected_pattern, logs[0][0][1]) is not None


class TestOpensearchTaskHandler:
    DAG_ID = "dag_for_testing_os_task_handler"
    TASK_ID = "task_for_testing_os_log_handler"
    LOGICAL_DATE = timezone.datetime(2016, 1, 1)
    LOG_ID = f"{DAG_ID}-{TASK_ID}-2016-01-01T00:00:00+00:00-1"
    JSON_LOG_ID = f"{DAG_ID}-{TASK_ID}-{OpensearchTaskHandler._clean_date(LOGICAL_DATE)}-1"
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
        self.test_message = "Some Message 1"
        self.base_log_source = {
            "message": self.test_message,
            "event": self.test_message,
            "log_id": self.LOG_ID,
            "offset": 1,
        }
        self.os_task_handler = OpensearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=self.write_stdout,
            host="localhost",
            port=9200,
            username="admin",
            password="admin",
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
            logical_date=self.LOGICAL_DATE,
            create_task_instance=create_task_instance,
        )
        clear_db_runs()
        clear_db_dags()

    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            ("http://localhost", "http://localhost"),
            ("https://localhost", "https://localhost"),
            ("localhost", "http://localhost"),
            ("someurl", "http://someurl"),
            ("https://", "ValueError"),
        ],
    )
    def test_format_url(self, host, expected):
        if expected == "ValueError":
            with pytest.raises(ValueError, match="'https://' is not a valid URL."):
                OpensearchTaskHandler.format_url(host)
        else:
            assert OpensearchTaskHandler.format_url(host) == expected

    @pytest.mark.parametrize(
        ("host", "expected"),
        [
            ("https://user:pass@opensearch.example.com:9200", "https://opensearch.example.com:9200"),
            ("http://USER:PASS@opensearch.example.com", "http://opensearch.example.com"),
            ("https://opensearch.example.com:9200", "https://opensearch.example.com:9200"),
            ("http://localhost:9200", "http://localhost:9200"),
            ("https://user@opensearch.example.com", "https://opensearch.example.com"),
            ("not-a-url", "not-a-url"),
            ("", ""),
        ],
    )
    def test_strip_userinfo(self, host, expected):
        assert _strip_userinfo(host) == expected

    def test_client(self):
        assert isinstance(self.os_task_handler.client, opensearchpy.OpenSearch)
        assert self.os_task_handler.index_patterns == "_all"

    def test_client_with_config(self):
        os_conf = dict(conf.getsection("opensearch_configs"))
        expected_dict = {
            "http_compress": False,
            "use_ssl": False,
            "verify_certs": False,
            "ssl_assert_hostname": False,
            "ssl_show_warn": False,
            "ca_certs": "",
        }
        assert os_conf == expected_dict
        OpensearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=self.write_stdout,
            host="localhost",
            port=9200,
            username="admin",
            password="admin",
            json_format=self.json_format,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
            os_kwargs=os_conf,
        )

    def test_client_with_patterns(self):
        patterns = "test_*,other_*"
        handler = OpensearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=self.write_stdout,
            host="localhost",
            port=9200,
            username="admin",
            password="admin",
            json_format=self.json_format,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
            index_patterns=patterns,
        )
        assert handler.index_patterns == patterns

    @pytest.mark.parametrize(
        ("username", "password", "expect_http_auth"),
        [
            ("admin", "secret", True),
            ("admin", "", True),
            ("", "secret", True),
        ],
    )
    def test_client_with_auth(self, username, password, expect_http_auth):
        """If either username or password are provided, the handler should pass http_auth to the client."""
        handler = OpensearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=self.write_stdout,
            host="localhost",
            port=9200,
            username=username,
            password=password,
            json_format=self.json_format,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
        )

        transport_args = handler.client.transport.kwargs
        if expect_http_auth:
            assert "http_auth" in transport_args
            assert transport_args["http_auth"] == (username, password)
        else:
            assert "http_auth" not in handler.client.transport.kwargs

    @pytest.mark.db_test
    @pytest.mark.parametrize("metadata_mode", ["provided", "none", "empty"])
    def test_read(self, ti, metadata_mode):
        # A finished task reads from OpenSearch directly. A running task is delegated to the
        # base handler (covered by test_read_running_task_delegates_to_base_handler).
        ti.state = TaskInstanceState.SUCCESS
        start_time = pendulum.now()
        response = _make_os_response(self.os_task_handler.io, self.base_log_source)

        with patch.object(self.os_task_handler.io, "_os_read", return_value=response):
            if metadata_mode == "provided":
                logs, metadatas = self.os_task_handler.read(
                    ti,
                    1,
                    {"offset": 0, "last_log_timestamp": str(start_time), "end_of_log": False},
                )
            elif metadata_mode == "empty":
                logs, metadatas = self.os_task_handler.read(ti, 1, {})
            else:
                logs, metadatas = self.os_task_handler.read(ti, 1)

        metadata = _assert_log_events(
            logs,
            metadatas,
            expected_events=[self.test_message],
            expected_sources=["http://localhost"],
        )

        assert not metadata["end_of_log"]
        assert metadata["offset"] == "1"
        assert timezone.parse(metadata["last_log_timestamp"]) >= start_time

    @pytest.mark.db_test
    def test_read_defaults_offset_when_missing_from_metadata(self, ti):
        ti.state = TaskInstanceState.SUCCESS
        start_time = pendulum.now()
        with patch.object(self.os_task_handler.io, "_os_read", return_value=None):
            logs, metadatas = self.os_task_handler.read(ti, 1, {"end_of_log": False})

        metadata = _assert_no_logs(logs, metadatas)
        assert metadata["end_of_log"]
        assert metadata["offset"] == "0"
        assert timezone.parse(metadata["last_log_timestamp"]) >= start_time

    @pytest.mark.db_test
    @pytest.mark.parametrize("seconds", [3, 6])
    def test_read_missing_logs(self, ti, seconds):
        ti.state = TaskInstanceState.SUCCESS
        start_time = pendulum.now().add(seconds=-seconds)
        with patch.object(self.os_task_handler.io, "_os_read", return_value=None):
            logs, metadatas = self.os_task_handler.read(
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
        with patch.object(self.os_task_handler.io, "_os_read", return_value=None):
            logs, metadatas = self.os_task_handler.read(
                ti,
                1,
                {"offset": 1, "last_log_timestamp": str(start_time), "end_of_log": False},
            )

        metadata = _assert_no_logs(logs, metadatas)
        assert metadata["end_of_log"]
        assert metadata["offset"] == "1"
        assert timezone.parse(metadata["last_log_timestamp"]) == start_time

    @pytest.mark.db_test
    def test_read_with_custom_offset_and_host_fields(self, ti):
        ti.state = TaskInstanceState.SUCCESS
        self.os_task_handler.host_field = "host.name"
        self.os_task_handler.offset_field = "log.offset"
        self.os_task_handler.io.host_field = "host.name"
        self.os_task_handler.io.offset_field = "log.offset"
        response = _make_os_response(
            self.os_task_handler.io,
            {
                "message": self.test_message,
                "event": self.test_message,
                "log_id": self.LOG_ID,
                "log": {"offset": 1},
                "host": {"name": "somehostname"},
            },
        )

        with patch.object(self.os_task_handler.io, "_os_read", return_value=response):
            logs, metadatas = self.os_task_handler.read(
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
        response = _make_os_response(self.os_task_handler.io, self.base_log_source, malformed_source)

        with patch.object(self.os_task_handler.io, "_os_read", return_value=response):
            with patch("airflow.providers.opensearch.log.os_task_handler.logger") as mock_logger:
                logs, metadatas = self.os_task_handler.read(ti, 1)

        metadata = _assert_log_events(
            logs,
            metadatas,
            expected_events=[self.test_message, str(malformed_event)],
            expected_sources=["http://localhost"],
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
            patch.object(self.os_task_handler.io, "_os_read") as os_read,
        ):
            result = self.os_task_handler._read(ti, 1, {})

        assert result == base_result
        base_read.assert_called_once()
        os_read.assert_not_called()

    @pytest.mark.db_test
    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Live-log delegation only applies to Airflow 3")
    def test_read_old_try_of_running_task_does_not_delegate(self, ti):
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 2
        response = _make_os_response(self.os_task_handler.io, self.base_log_source)
        with (
            patch.object(FileTaskHandler, "_read") as base_read,
            patch.object(self.os_task_handler.io, "_os_read", return_value=response) as os_read,
        ):
            self.os_task_handler.read(ti, 1, {"offset": 0})

        base_read.assert_not_called()
        os_read.assert_called_once()

    @pytest.mark.db_test
    def test_set_context(self, ti):
        self.os_task_handler.set_context(ti)
        assert self.os_task_handler.mark_end_on_close

    @pytest.mark.db_test
    def test_set_context_w_json_format_and_write_stdout(self, ti):
        self.os_task_handler.formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )
        self.os_task_handler.write_stdout = True
        self.os_task_handler.json_format = True

        self.os_task_handler.set_context(ti)

        assert isinstance(self.os_task_handler.formatter, OpensearchJSONFormatter)
        assert isinstance(self.os_task_handler.handler, logging.StreamHandler)
        assert self.os_task_handler.context_set

    @pytest.mark.db_test
    def test_close(self, ti):
        self.os_task_handler.formatter = logging.Formatter(
            "%(asctime)s - %(name)s - %(levelname)s - %(message)s"
        )

        self.os_task_handler.set_context(ti)
        self.os_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert log_file.read_text().strip().endswith(self.end_of_log_mark.strip())
        assert self.os_task_handler.closed

    @pytest.mark.db_test
    def test_close_no_mark_end(self, ti):
        ti.raw = True
        self.os_task_handler.set_context(ti)
        self.os_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert self.end_of_log_mark not in log_file.read_text()
        assert self.os_task_handler.closed

    @pytest.mark.db_test
    def test_close_with_no_handler(self, ti):
        self.os_task_handler.set_context(ti)
        self.os_task_handler.handler = None
        self.os_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert log_file.read_text() == ""
        assert self.os_task_handler.closed

    @pytest.mark.db_test
    @pytest.mark.parametrize("stream_state", ["none", "closed"])
    def test_close_reopens_stream(self, ti, stream_state):
        self.os_task_handler.set_context(ti)
        if stream_state == "none":
            self.os_task_handler.handler.stream = None
        else:
            self.os_task_handler.handler.stream.close()

        self.os_task_handler.close()

        log_file = Path(self.local_log_location) / self.FILENAME_TEMPLATE.format(try_number=1)
        assert self.end_of_log_mark in log_file.read_text()
        assert self.os_task_handler.closed

    @pytest.mark.db_test
    def test_render_log_id(self, ti):
        assert self.os_task_handler._render_log_id(ti, 1) == self.LOG_ID

        self.os_task_handler.json_format = True
        assert self.os_task_handler._render_log_id(ti, 1) == self.JSON_LOG_ID

    def test_render_log_id_uses_the_stored_region_index_of_a_loop_pass(self):
        loop_pass = _MockTI(map_index=-1)
        loop_pass.region_index = 3
        assert _render_log_id("{map_index}", loop_pass, 1) == "3"
        assert _render_log_id("{map_index}", _MockTI(map_index=4), 1) == "4"

    def test_clean_date(self):
        clean_logical_date = OpensearchTaskHandler._clean_date(timezone.datetime(2016, 7, 8, 9, 10, 11, 12))
        assert clean_logical_date == "2016_07_08T09_10_11_000012"

    @pytest.mark.db_test
    @patch("sys.__stdout__", new_callable=StringIO)
    def test_dynamic_offset(self, stdout_mock, ti, time_machine):
        handler = OpensearchTaskHandler(
            base_log_folder=self.local_log_location,
            end_of_log_mark=self.end_of_log_mark,
            write_stdout=True,
            host="localhost",
            port=9200,
            username="admin",
            password="admin",
            json_format=True,
            json_fields=self.json_fields,
            host_field=self.host_field,
            offset_field=self.offset_field,
        )
        handler.formatter = logging.Formatter()

        logger = logging.getLogger("tests.opensearch.dynamic_offset")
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
        with patch("airflow.providers.opensearch.log.os_task_handler.import_string") as mock_import_string:
            mock_callable = Mock(return_value="callable_index_pattern")
            mock_import_string.return_value = mock_callable

            self.os_task_handler.io.index_patterns_callable = "path.to.index_pattern_callable"
            result = self.os_task_handler.io._get_index_patterns({})

        mock_import_string.assert_called_once_with("path.to.index_pattern_callable")
        mock_callable.assert_called_once_with({})
        assert result == "callable_index_pattern"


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
                ("opensearch_configs", "http_compress"): "False",
                ("opensearch_configs", "timeout"): "10",
            }
        ):
            args_from_config = get_os_kwargs_from_config().keys()
            assert "verify_certs" in args_from_config
            assert "timeout" in args_from_config
            assert "http_compress" in args_from_config
            assert "self" not in args_from_config

    @conf_vars(
        {
            ("opensearch_configs", "use_ssl"): "True",
            ("opensearch_configs", "verify_certs"): "True",
            ("opensearch_configs", "ca_certs"): "",
        }
    )
    def test_empty_ca_certs_is_not_forwarded_to_client(self):
        """The provider default for ``ca_certs`` is an empty string, which opensearch-py treats as
        "no root certificates" rather than "use certifi" once TLS verification is enabled."""
        from airflow.providers.opensearch.log.os_task_handler import _create_opensearch_client

        os_kwargs = get_os_kwargs_from_config()

        assert "ca_certs" not in os_kwargs
        # Raises ImproperlyConfigured("Root certificates are missing ...") if ca_certs="" is forwarded.
        client = _create_opensearch_client("localhost", 9200, "admin", "admin", os_kwargs)
        assert isinstance(client, opensearchpy.OpenSearch)

    @conf_vars({("opensearch_configs", "ca_certs"): "/etc/ssl/certs/ca.pem"})
    def test_configured_ca_certs_is_forwarded_to_client(self):
        assert get_os_kwargs_from_config()["ca_certs"] == "/etc/ssl/certs/ca.pem"

    def test_http_auth_is_sensitive(self):
        assert ("opensearch_configs", "http_auth") in conf.sensitive_config_values

    @pytest.mark.parametrize(
        ("host", "expected_masked"),
        [
            ("https://osuser:s3cretValue@search.internal", [call("s3cretValue")]),
            ("opensearch", []),
        ],
    )
    @patch("airflow.providers.opensearch.log.os_task_handler.mask_secret", autospec=True)
    def test_only_password_in_host_is_masked(self, mock_mask_secret, host, expected_masked):
        from airflow.providers.opensearch.log.os_task_handler import _create_opensearch_client

        _create_opensearch_client(host, 9200, "", "", {})

        assert mock_mask_secret.call_args_list == expected_masked

    def test_http_auth_with_username_and_password_is_refused(self):
        from airflow.providers.opensearch.log.os_task_handler import _create_opensearch_client

        with pytest.raises(ValueError, match="Set only one of them"):
            _create_opensearch_client("localhost", 9200, "admin", "admin", {"http_auth": "user:pass"})

    def test_unset_http_auth_is_not_forwarded_to_client(self):
        assert "http_auth" not in get_os_kwargs_from_config()

    @conf_vars({("opensearch_configs", "http_auth"): "some_user:some_password"})
    def test_configured_http_auth_is_forwarded_to_client(self):
        assert get_os_kwargs_from_config()["http_auth"] == "some_user:some_password"

    @pytest.mark.skipif(
        not AIRFLOW_V_3_2_PLUS, reason="Secret-backend lookup on conf exists only in Airflow 3.2+"
    )
    def test_http_auth_secret_env_var_is_resolved(self, monkeypatch):
        monkeypatch.setenv("AIRFLOW__OPENSEARCH_CONFIGS__HTTP_AUTH_SECRET", "os/http_auth")
        with patch.object(
            conf, "_get_config_value_from_secret_backend", autospec=True, return_value="user:from-backend"
        ) as mock_backend:
            kwargs = get_os_kwargs_from_config()
        mock_backend.assert_any_call("os/http_auth")
        assert kwargs["http_auth"] == "user:from-backend"
        assert "http_auth_secret" not in kwargs

    @conf_vars({("opensearch_configs", "http_auth_cmd"): "printf user:pass"})
    def test_http_auth_cmd_config_option_is_resolved(self):
        kwargs = get_os_kwargs_from_config()
        assert kwargs["http_auth"] == "user:pass"
        assert "http_auth_cmd" not in kwargs


class TestOpensearchRemoteLogIO:
    @pytest.fixture(autouse=True)
    def _setup_tests(self, tmp_path):
        self.opensearch_io = OpensearchRemoteLogIO(
            write_to_opensearch=True,
            write_stdout=True,
            delete_local_copy=True,
            host="localhost",
            port=9200,
            username="admin",
            password="admin",
            base_log_folder=tmp_path,
            log_id_template="{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}",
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

    def test_write_to_stdout(self, tmp_json_file, ti, capsys):
        self.opensearch_io.write_to_opensearch = False
        self.opensearch_io.upload(tmp_json_file, ti)

        captured = capsys.readouterr()
        stdout_lines = captured.out.strip().splitlines()
        log_entries = [json.loads(line) for line in stdout_lines]
        assert [entry["message"] for entry in log_entries] == ["start", "processing", "end"]

    def test_invalid_task_log_file_path(self, ti):
        with (
            patch.object(self.opensearch_io, "_parse_raw_log") as mock_parse,
            patch.object(self.opensearch_io, "_write_to_opensearch") as mock_write,
        ):
            self.opensearch_io.upload(Path("/invalid/path"), ti)

        mock_parse.assert_not_called()
        mock_write.assert_not_called()

    @patch("airflow.providers.opensearch.log.os_task_handler.AIRFLOW_V_3_4_PLUS", True)
    def test_write_to_opensearch(self, tmp_json_file, ti):
        self.opensearch_io.write_stdout = False
        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)
        expected_log_lines = self.opensearch_io._parse_raw_log(
            tmp_json_file.read_text(), log_id, {"ti_id": str(ti.id)}
        )

        with patch.object(self.opensearch_io, "_write_to_opensearch", return_value=True) as mock_write:
            self.opensearch_io.upload(tmp_json_file, ti)

        mock_write.assert_called_once_with(expected_log_lines)
        assert all(line["ti_id"] == str(ti.id) for line in expected_log_lines)

    def test_raw_log_contains_log_id_and_offset(self, tmp_json_file, ti):
        raw_log = tmp_json_file.read_text()
        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)
        json_log_lines = self.opensearch_io._parse_raw_log(raw_log, log_id)

        assert len(json_log_lines) == 3
        assert [line["offset"] for line in json_log_lines] == [1, 2, 3]
        assert all(line["log_id"] == log_id for line in json_log_lines)

    def test_os_read_builds_expected_query(self, ti):
        self.opensearch_io.client = Mock()
        self.opensearch_io.client.count.return_value = {"count": 1}
        self.opensearch_io.client.search.return_value = _build_os_search_response(
            {
                "event": "hello",
                "log_id": _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number),
                "offset": 3,
            }
        )
        self.opensearch_io.index_patterns = "airflow-logs-*"
        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)
        query = {
            "query": {
                "bool": {
                    "filter": [{"range": {self.opensearch_io.offset_field: {"gt": 2}}}],
                    "must": _build_log_query(log_id, ti),
                }
            }
        }

        response = self.opensearch_io._os_read(log_id, 2, ti)

        self.opensearch_io.client.count.assert_called_once_with(index="airflow-logs-*", body=query)
        self.opensearch_io.client.search.assert_called_once_with(
            index="airflow-logs-*",
            body=query,
            sort=[self.opensearch_io.offset_field],
            size=self.opensearch_io.MAX_LINE_PER_PAGE,
            from_=0,
        )
        assert response is not None
        assert response.hits[0].event == "hello"

    def test_os_read_returns_none_when_count_is_zero(self, ti):
        self.opensearch_io.client = Mock()
        self.opensearch_io.client.count.return_value = {"count": 0}

        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)
        response = self.opensearch_io._os_read(log_id, 0, ti)

        assert response is None
        self.opensearch_io.client.search.assert_not_called()

    def test_os_read_propagates_missing_index(self, ti):
        self.opensearch_io.client = Mock()
        self.opensearch_io.client.count.side_effect = NotFoundError(
            404,
            "IndexMissingException[[missing] missing]",
        )

        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)
        with pytest.raises(NotFoundError):
            self.opensearch_io._os_read(log_id, 0, ti)

    def test_os_read_logs_and_returns_none_on_search_error(self, ti):
        self.opensearch_io.client = Mock()
        self.opensearch_io.client.count.return_value = {"count": 1}
        self.opensearch_io.client.search.side_effect = RuntimeError("boom")

        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)
        with patch.object(self.opensearch_io.log, "exception") as mock_exception:
            response = self.opensearch_io._os_read(log_id, 0, ti)

        assert response is None
        mock_exception.assert_called_once()

    def test_read_returns_no_logs_when_ti_is_none(self):
        assert self.opensearch_io.read("executor_callbacks/dag/run/cb", None) == ([], [])

    def test_read_returns_missing_log_message_when_os_read_returns_none(self, ti):
        with patch.object(self.opensearch_io, "_os_read", return_value=None):
            log_source_info, log_messages = self.opensearch_io.read("", ti)

        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)
        assert log_source_info == []
        assert f"*** Log {log_id} not found in Opensearch" in log_messages[0]

    def test_read_returns_all_logs_when_exceeding_page_size(self, ti):
        log_id = _render_log_id(self.opensearch_io.log_id_template, ti, ti.try_number)

        first_page = [
            {
                "event": f"log line {i}",
                "log_id": log_id,
                "offset": i + 1,
            }
            for i in range(1000)
        ]
        second_page = [
            {
                "event": f"log line {1000 + i}",
                "log_id": log_id,
                "offset": 1001 + i,
            }
            for i in range(500)
        ]

        responses = [
            _make_os_response(self.opensearch_io, *first_page),
            _make_os_response(self.opensearch_io, *second_page),
            None,
        ]

        with patch.object(self.opensearch_io, "_os_read", side_effect=responses) as mock_os_read:
            log_source_info, log_messages = self.opensearch_io.read("", ti)

        assert log_source_info == ["http://localhost"]
        assert len(log_messages) == 1500
        assert json.loads(log_messages[0])["event"] == "log line 0"
        assert json.loads(log_messages[-1])["event"] == "log line 1499"

        assert mock_os_read.call_args_list == [
            call(log_id, 0, ti),
            call(log_id, 1000, ti),
            call(log_id, 1500, ti),
        ]

    def test_get_index_patterns_with_callable(self):
        with patch("airflow.providers.opensearch.log.os_task_handler.import_string") as mock_import_string:
            mock_callable = Mock(return_value="callable_index_pattern")
            mock_import_string.return_value = mock_callable

            self.opensearch_io.index_patterns_callable = "path.to.index_pattern_callable"
            result = self.opensearch_io._get_index_patterns({})

        mock_import_string.assert_called_once_with("path.to.index_pattern_callable")
        mock_callable.assert_called_once_with({})
        assert result == "callable_index_pattern"

    def test_upload_returns_early_when_ti_is_none(self, tmp_path):
        log_file = tmp_path / "1.log"
        log_file.write_text('{"message": "test"}\n')
        self.opensearch_io.upload(log_file, ti=None)

    @pytest.mark.parametrize(
        ("username", "password", "expect_http_auth"),
        [
            ("admin", "secret", True),
            ("admin", "", True),
            ("", "secret", True),
        ],
    )
    def test_client_with_auth(self, username, password, expect_http_auth):
        """If either username or password are provided, the IO should pass http_auth to the client."""
        opensearch_io = OpensearchRemoteLogIO(
            write_to_opensearch=True,
            write_stdout=True,
            delete_local_copy=True,
            host="localhost",
            port=9200,
            username=username,
            password=password,
            base_log_folder=self.opensearch_io.base_log_folder,
            log_id_template="{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}",
        )

        transport_args = opensearch_io.client.transport.kwargs
        if expect_http_auth:
            assert "http_auth" in transport_args
            assert transport_args["http_auth"] == (username, password)
        else:
            assert "http_auth" not in opensearch_io.client.transport.kwargs


# The assets of an asset watcher, as the triggerer adds them to each of its lines: one name extends the other.
WATCHED_ASSETS = {"orders": "s3://bucket/orders", "orders.daily": "s3://bucket/orders/daily"}


def _watcher_line(event: str, timestamp: str | None = "2026-11-16T10:00:00Z", trigger_id: int = 5) -> str:
    fields: dict[str, object] = {"event": event, "level": "info", "trigger_id": trigger_id}
    if timestamp is not None:
        fields["timestamp"] = timestamp
    return json.dumps(fields)


class TestOpensearchRemoteLogIOAssetWatcherLogs:
    """An asset watcher has no task instance, so its own log is stored and read back by trigger id."""

    LOG_DIR = "triggers/trigger_id=5/triggerer_job_id=2"
    # A triggerer that runs without a job names its directory after its supervisor's id.
    SUPERVISOR_ID = "6b1e3f0a-8f43-4c1d-9a55-0d6e2c7b9f10"
    SUPERVISOR_LOG_DIR = f"triggers/trigger_id=5/triggerer_job_id={SUPERVISOR_ID}"

    @pytest.fixture(autouse=True)
    def _setup_tests(self, tmp_path):
        self.base = tmp_path
        self.opensearch_io = OpensearchRemoteLogIO(
            write_to_opensearch=True,
            write_stdout=False,
            delete_local_copy=False,
            host="http://admin:secret@localhost:9200",
            port=9200,
            username="admin",
            password="secret",
            base_log_folder=tmp_path,
        )
        self.opensearch_io.client = Mock(spec=OpenSearch)

    @pytest.fixture
    def bulk(self):
        with patch(
            "airflow.providers.opensearch.log.os_task_handler.helpers.bulk",
            autospec=True,
            return_value=(0, []),
        ) as bulk:
            yield bulk

    def _write(self, relative_path: str, *lines: str) -> Path:
        path = self.base / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("".join(f"{line}\n" for line in lines))
        return path

    @staticmethod
    def _sent(bulk) -> list[dict]:
        return bulk.call_args.args[1] if bulk.called else []

    @pytest.mark.parametrize(
        "name", ["trigger.log", "trigger.held.log", "rotated/trigger.log", "rotated/trigger.000003.log"]
    )
    def test_upload_stores_lines_by_trigger_and_triggerer_job(self, bulk, name):
        self._write(
            f"{self.LOG_DIR}/{name}",
            _watcher_line("polling", "2026-11-16T10:00:00.000001Z"),
            _watcher_line("got event", "2026-11-16T10:00:01.5+00:00"),
        )

        self.opensearch_io.upload(f"{self.LOG_DIR}/{name}", None)

        actions = self._sent(bulk)
        assert [action["_index"] for action in actions] == ["airflow-logs", "airflow-logs"]
        assert [action["_source"]["event"] for action in actions] == ["polling", "got event"]
        for action in actions:
            assert action["_source"]["trigger_id"] == 5
            assert action["_source"]["triggerer_job_id"] == 2
            assert "triggerer_supervisor_id" not in action["_source"]
            assert action["_source"]["log_id"] == self.LOG_DIR
        # The lines' times, so that the lines of a watcher's several files sort together.
        assert [action["_source"]["offset"] for action in actions] == [
            1_794_823_200_000_001_000,
            1_794_823_201_500_000_000,
        ]

    def test_upload_of_triggerer_without_job_stores_its_supervisor_id(self, bulk):
        self._write(f"{self.SUPERVISOR_LOG_DIR}/trigger.log", _watcher_line("polling"))

        self.opensearch_io.upload(f"{self.SUPERVISOR_LOG_DIR}/trigger.log", None)

        [action] = self._sent(bulk)
        # Not in triggerer_job_id, which an index that mapped it as a number would refuse.
        assert action["_source"]["triggerer_supervisor_id"] == self.SUPERVISOR_ID
        assert "triggerer_job_id" not in action["_source"]
        assert action["_source"]["log_id"] == self.SUPERVISOR_LOG_DIR

    def test_upload_stores_watched_assets_as_name_and_uri_pairs(self, bulk, capsys):
        # As a map, each asset name would be a field of the index, and "orders.daily" would clash with "orders".
        self.opensearch_io.write_stdout = True
        line = {**json.loads(_watcher_line("polling")), "watched_assets": WATCHED_ASSETS}
        self._write(f"{self.LOG_DIR}/trigger.log", json.dumps(line))

        self.opensearch_io.upload(f"{self.LOG_DIR}/trigger.log", None)

        pairs = [
            {"name": "orders", "uri": "s3://bucket/orders"},
            {"name": "orders.daily", "uri": "s3://bucket/orders/daily"},
        ]
        [action] = self._sent(bulk)
        assert action["_source"]["watched_assets"] == pairs
        [entry] = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert entry["watched_assets"] == pairs

    def test_upload_of_absolute_path_inside_log_folder(self, bulk):
        path = self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("polling"))

        self.opensearch_io.upload(path, None)

        assert len(self._sent(bulk)) == 1

    @pytest.mark.parametrize(
        "relative_path",
        [
            "triggerer_callbacks/dag/run/1/callback.log",
            "triggers/trigger_id=5/trigger.log",
            "triggers/trigger_id=x/triggerer_job_id=2/trigger.log",
            "dag_id=d/run_id=r/task_id=t/attempt=1.log",
        ],
    )
    def test_upload_skips_other_logs_without_task_instance(self, bulk, relative_path):
        self._write(relative_path, _watcher_line("polling"))

        self.opensearch_io.upload(relative_path, None)

        bulk.assert_not_called()

    def test_upload_skips_watcher_path_outside_log_folder(self, bulk, tmp_path_factory):
        outside = tmp_path_factory.mktemp("elsewhere") / self.LOG_DIR / "trigger.log"
        outside.parent.mkdir(parents=True)
        outside.write_text(_watcher_line("polling") + "\n")

        self.opensearch_io.upload(outside, None)

        bulk.assert_not_called()

    def test_lines_sent_again_get_the_same_ids(self, bulk):
        first = [
            _watcher_line("polling", "2026-11-16T10:00:00Z"),
            _watcher_line("polling", "2026-11-16T10:00:01Z"),
        ]
        self._write(f"{self.LOG_DIR}/trigger.log", *first)
        self.opensearch_io.upload(f"{self.LOG_DIR}/trigger.log", None)
        ids_first = [action["_id"] for action in self._sent(bulk)]
        # The same file with one more line, as the next triggerer to start on this disk sends it again.
        self._write(f"{self.LOG_DIR}/trigger.log", *first, _watcher_line("done", "2026-11-16T10:00:02Z"))
        self.opensearch_io.upload(f"{self.LOG_DIR}/trigger.log", None)
        ids_second = [action["_id"] for action in self._sent(bulk)]

        assert len(set(ids_first)) == 2
        assert ids_second[:2] == ids_first
        assert ids_second[2] not in ids_first

    def test_same_line_under_another_triggerer_is_another_document(self, bulk):
        self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("polling"))
        self._write("triggers/trigger_id=5/triggerer_job_id=3/trigger.log", _watcher_line("polling"))

        self.opensearch_io.upload(f"{self.LOG_DIR}/trigger.log", None)
        [first] = self._sent(bulk)
        self.opensearch_io.upload("triggers/trigger_id=5/triggerer_job_id=3/trigger.log", None)
        [second] = self._sent(bulk)

        assert first["_id"] != second["_id"]

    def test_repeated_lines_without_time_are_all_kept_in_order(self, bulk):
        self._write(
            f"{self.LOG_DIR}/trigger.log",
            _watcher_line("start", "2026-11-16T10:00:00Z"),
            "not json",
            "not json",
            _watcher_line("end", "2026-11-16T09:59:59Z"),  # written after a clock went back
        )

        self.opensearch_io.upload(f"{self.LOG_DIR}/trigger.log", None)

        actions = self._sent(bulk)
        assert len({action["_id"] for action in actions}) == 4
        offsets = [action["_source"]["offset"] for action in actions]
        assert offsets == sorted(set(offsets))

    def test_lines_without_timestamp_get_distinct_ids_across_rotated_parts(self, bulk):
        part1 = f"{self.LOG_DIR}/rotated/trigger.000001.log"
        part2 = f"{self.LOG_DIR}/rotated/trigger.000002.log"
        self._write(
            part1,
            _watcher_line("start", "2026-11-16T10:00:00Z"),
            "plain line",
            _watcher_line("no ts", timestamp=None),
        )
        self._write(
            part2,
            _watcher_line("next", "2026-11-16T10:00:05Z"),
            "plain line",
            _watcher_line("no ts", timestamp=None),
        )

        self.opensearch_io.upload(part1, None)
        ids_part1 = [action["_id"] for action in self._sent(bulk)]
        self.opensearch_io.upload(part2, None)
        ids_part2 = [action["_id"] for action in self._sent(bulk)]
        self.opensearch_io.upload(part1, None)
        ids_part1_resend = [action["_id"] for action in self._sent(bulk)]

        # Same lines without a timestamp in a later part get distinct ids instead of replacing the earlier part.
        assert ids_part1[1] != ids_part2[1]
        assert ids_part1[2] != ids_part2[2]
        # Resending the same file derives the same offsets from the lines before them, so ids stay stable.
        assert ids_part1_resend == ids_part1

    @pytest.mark.parametrize(("stored", "removed"), [(True, True), (False, False)])
    def test_delete_local_copy_removes_only_the_stored_file(self, stored, removed):
        # Airflow core can upload a watcher's rotated file in place, next to the live file it is still writing.
        self.opensearch_io.delete_local_copy = True
        rotated = self._write(f"{self.LOG_DIR}/rotated/trigger.log", _watcher_line("polling"))
        live = self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("still polling"))

        with patch.object(self.opensearch_io, "_write_to_opensearch", autospec=True, return_value=stored):
            self.opensearch_io.upload(f"{self.LOG_DIR}/rotated/trigger.log", None)

        assert rotated.exists() is not removed
        assert live.exists()

    def test_lines_written_to_stdout_count_as_stored(self, bulk, capsys):
        self.opensearch_io.write_to_opensearch = False
        self.opensearch_io.write_stdout = True
        self.opensearch_io.delete_local_copy = True
        path = self._write(f"{self.LOG_DIR}/trigger.log", _watcher_line("polling"))

        self.opensearch_io.upload(path, None)

        bulk.assert_not_called()
        [entry] = [json.loads(line) for line in capsys.readouterr().out.splitlines()]
        assert entry["trigger_id"] == 5
        assert entry["triggerer_job_id"] == 2
        assert entry["log_id"] == self.LOG_DIR
        # A log shipper forwards them from there, so the file is removed as if stored.
        assert not path.exists()

    @pytest.mark.parametrize(
        ("write_to_opensearch", "write_stdout", "stores"),
        [(True, False, True), (False, True, True), (False, False, False)],
    )
    def test_stores_watcher_logs_when_it_writes_them_somewhere(
        self, write_to_opensearch, write_stdout, stores
    ):
        self.opensearch_io.write_to_opensearch = write_to_opensearch
        self.opensearch_io.write_stdout = write_stdout

        assert self.opensearch_io.stores_watcher_logs is stores

    def test_a_copy_with_other_settings_stores_with_the_same_client(self, bulk, tmp_path_factory):
        # As Airflow core can upload a watcher's file: through a copy that uploads a link to it from another folder.
        self.opensearch_io.index_patterns = "watcher-logs-*"
        storing = copy.copy(self.opensearch_io)
        storing.base_log_folder = tmp_path_factory.mktemp("upload")
        storing.delete_local_copy = True
        link = storing.base_log_folder / self.LOG_DIR / "trigger.log"
        link.parent.mkdir(parents=True)
        link.write_text(_watcher_line("polling") + "\n")

        storing.upload(f"{self.LOG_DIR}/trigger.log", None)

        assert bulk.call_args.args[0] is self.opensearch_io.client
        assert not link.exists()
        assert storing.index_patterns == "watcher-logs-*"
        assert self.opensearch_io.base_log_folder == self.base
        assert self.opensearch_io.delete_local_copy is False

    def test_write_to_opensearch_sends_ids(self, bulk):
        assert self.opensearch_io._write_to_opensearch([{"event": "a"}, {"event": "b"}], ["id-a", "id-b"])

        assert self._sent(bulk) == [
            {"_index": "airflow-logs", "_source": {"event": "a"}, "_id": "id-a"},
            {"_index": "airflow-logs", "_source": {"event": "b"}, "_id": "id-b"},
        ]

    def test_write_to_opensearch_sends_every_chunk(self, bulk):
        assert self.opensearch_io._write_to_opensearch([{"event": "a"}, {"event": "b"}])

        # Not raised at the first chunk with a rejected line, so the chunks after it are still sent.
        assert bulk.call_args.kwargs["raise_on_error"] is False

    @pytest.mark.parametrize(
        ("errors", "expected_stored"),
        [
            pytest.param(
                [{"index": {"_id": "id-b", "status": 400, "error": {"type": "mapper_parsing_exception"}}}],
                True,
                id="mapping-conflict-400",
            ),
            pytest.param(
                [{"index": {"_id": "id-b", "status": 400, "error": {"type": "document_parsing_exception"}}}],
                True,
                id="document-parsing-400",
            ),
            pytest.param(
                [{"index": {"_id": "id-b", "status": 400, "error": {"type": "index_closed_exception"}}}],
                False,
                id="index-closed-400",
            ),
            pytest.param(
                [{"index": {"_id": "id-b", "status": 403, "error": {"type": "cluster_block_exception"}}}],
                False,
                id="write-block-403",
            ),
            pytest.param(
                [{"index": {"_id": "id-b", "status": 413, "error": {"type": "content_too_long"}}}],
                False,
                id="other-4xx",
            ),
            pytest.param(
                [
                    {
                        "index": {
                            "_id": "id-b",
                            "status": 429,
                            "error": {"type": "es_rejected_execution_exception"},
                        }
                    }
                ],
                False,
                id="throttled-429",
            ),
            pytest.param(
                [
                    {
                        "index": {
                            "_id": "id-b",
                            "status": 503,
                            "error": {"type": "unavailable_shards_exception"},
                        }
                    }
                ],
                False,
                id="server-error-503",
            ),
            pytest.param(
                [
                    {"index": {"_id": "id-a", "status": 400, "error": {"type": "mapper_parsing_exception"}}},
                    {
                        "index": {
                            "_id": "id-b",
                            "status": 500,
                            "error": {"type": "internal_server_error"},
                        }
                    },
                ],
                False,
                id="mixed-permanent-and-retryable",
            ),
            pytest.param(
                [{"index": {"_id": "id-b", "error": "missing status"}}],
                False,
                id="missing-status",
            ),
            pytest.param(
                [{"unexpected": "shape"}],
                False,
                id="non-dict-item-info",
            ),
            pytest.param(
                ["not-a-dict"],
                False,
                id="non-dict-error",
            ),
        ],
    )
    def test_write_to_opensearch_handles_bulk_item_errors(self, bulk, caplog, errors, expected_stored):
        bulk.return_value = (1, errors)

        with caplog.at_level(logging.ERROR):
            stored = self.opensearch_io._write_to_opensearch(
                [{"event": "a"}, {"event": "b"}], ["id-a", "id-b"]
            )

        assert stored is expected_stored
        assert {"event": f"Bulk upload failed for {len(errors)} log(s)", "log_level": "error"} in caplog
        for error in errors:
            assert {"event": str(error), "log_level": "error"} in caplog

    @pytest.mark.parametrize(
        ("status", "error_type", "removed"),
        [
            pytest.param(400, "mapper_parsing_exception", True, id="per-document-rejection-removes-file"),
            pytest.param(400, "index_closed_exception", False, id="index-level-400-keeps-file"),
            pytest.param(403, "cluster_block_exception", False, id="write-block-403-keeps-file"),
            pytest.param(429, "es_rejected_execution_exception", False, id="retryable-429-keeps-file"),
            pytest.param(503, "unavailable_shards_exception", False, id="retryable-503-keeps-file"),
        ],
    )
    @pytest.mark.parametrize(
        ("relative_path", "with_ti"),
        [
            pytest.param(f"{LOG_DIR}/trigger.log", False, id="watcher-log"),
            pytest.param("dag_id=d/run_id=r/task_id=t/attempt=1.log", True, id="task-log"),
        ],
    )
    def test_upload_delete_local_copy_depends_on_error_retryability(
        self, bulk, status, error_type, removed, relative_path, with_ti
    ):
        self.opensearch_io.delete_local_copy = True
        log_file = self._write(relative_path, _watcher_line("polling"))
        bulk.return_value = (0, [{"index": {"_id": "id-a", "status": status, "error": {"type": error_type}}}])

        self.opensearch_io.upload(relative_path, _MockTI() if with_ti else None)

        assert log_file.exists() is not removed

    def test_read_one_triggerer_job(self):
        self.opensearch_io.index_patterns = "airflow-logs-*"
        stored = {"trigger_id": 5, "log_id": self.LOG_DIR, "triggerer_job_id": 2}
        # Newest first, as asked for.
        self.opensearch_io.client.search.return_value = _build_os_search_response(
            {"event": "got event", "timestamp": "2026-11-16T10:00:01Z", **stored, "offset": 2},
            {"event": "polling", "timestamp": "2026-11-16T10:00:00Z", **stored, "offset": 1},
        )

        sources, logs = self.opensearch_io.read(f"{self.LOG_DIR}/", None)

        self.opensearch_io.client.search.assert_called_once_with(
            index="airflow-logs-*",
            body={
                "query": {
                    "bool": {"filter": [{"term": {"trigger_id": 5}}, {"term": {"triggerer_job_id": 2}}]}
                },
                "sort": [{"offset": {"order": "desc", "unmapped_type": "long"}}],
            },
            size=self.opensearch_io.MAX_LINE_PER_PAGE,
        )
        assert sources == [self.LOG_DIR]
        [log] = logs
        assert [json.loads(line) for line in log.split("\n")] == [
            {"event": "polling", "timestamp": "2026-11-16T10:00:00Z", "trigger_id": 5},
            {"event": "got event", "timestamp": "2026-11-16T10:00:01Z", "trigger_id": 5},
        ]

    def test_read_one_triggerer_without_job(self):
        self.opensearch_io.client.search.return_value = _build_os_search_response(
            {"event": "polling", "trigger_id": 5, "triggerer_supervisor_id": self.SUPERVISOR_ID, "offset": 1},
        )

        sources, [log] = self.opensearch_io.read(f"{self.SUPERVISOR_LOG_DIR}/", None)

        assert self.opensearch_io.client.search.call_args.kwargs["body"]["query"] == {
            "bool": {
                "filter": [
                    {"term": {"trigger_id": 5}},
                    {"match_phrase": {"triggerer_supervisor_id": self.SUPERVISOR_ID}},
                ]
            }
        }
        assert sources == [self.SUPERVISOR_LOG_DIR]
        assert json.loads(log) == {"event": "polling", "trigger_id": 5}

    def test_read_whole_trigger_keeps_to_watcher_lines(self):
        # A deferred task's trigger logs its trigger_id too, into the task's log, which has no triggerer field.
        # Job triggerers and triggerers without a job are searched separately, so each gets its own size.
        self.opensearch_io.client.search.return_value = _build_os_search_response()

        self.opensearch_io.read("triggers/trigger_id=5/", None)

        queries = [call.kwargs["body"]["query"] for call in self.opensearch_io.client.search.call_args_list]
        assert queries == [
            {"bool": {"filter": [{"term": {"trigger_id": 5}}, {"exists": {"field": "triggerer_job_id"}}]}},
            {
                "bool": {
                    "filter": [{"term": {"trigger_id": 5}}, {"exists": {"field": "triggerer_supervisor_id"}}]
                }
            },
        ]

    def test_read_whole_trigger_groups_lines_by_triggerer_log_dir(self):
        # Newest first in each search: the job triggerers, then the jobless one.
        self.opensearch_io.client.search.side_effect = [
            _build_os_search_response(
                {"event": "job2-second", "trigger_id": 5, "triggerer_job_id": 2, "offset": 4},
                {"event": "job4-only", "trigger_id": 5, "triggerer_job_id": 4, "offset": 3},
                {"event": "job2-first", "trigger_id": 5, "triggerer_job_id": 2, "offset": 1},
            ),
            _build_os_search_response(
                {
                    "event": "jobless-only",
                    "trigger_id": 5,
                    "triggerer_supervisor_id": self.SUPERVISOR_ID,
                    "offset": 2,
                },
            ),
        ]

        sources, logs = self.opensearch_io.read("triggers/trigger_id=5/", None)

        assert sources == [
            self.LOG_DIR,
            self.SUPERVISOR_LOG_DIR,
            "triggers/trigger_id=5/triggerer_job_id=4",
        ]
        assert [[json.loads(line)["event"] for line in log.split("\n")] for log in logs] == [
            ["job2-first", "job2-second"],
            ["jobless-only"],
            ["job4-only"],
        ]

    def test_read_whole_trigger_jobless_lines_survive_a_busy_job_triggerer(self):
        # The job triggerer logged more than size lines after the jobless one. Core drops the job
        # triggerer's source when reading for jobless triggerers, so the jobless lines must still be read.
        def search(*, index, body, size):
            filters = body["query"]["bool"]["filter"]
            if {"exists": {"field": "triggerer_job_id"}} in filters:
                return _build_os_search_response(
                    *(
                        {"event": f"job-{i}", "trigger_id": 5, "triggerer_job_id": 2, "offset": 100 + i}
                        for i in range(size, 0, -1)
                    )
                )
            return _build_os_search_response(
                {
                    "event": "jobless-second",
                    "trigger_id": 5,
                    "triggerer_supervisor_id": self.SUPERVISOR_ID,
                    "offset": 2,
                },
                {
                    "event": "jobless-first",
                    "trigger_id": 5,
                    "triggerer_supervisor_id": self.SUPERVISOR_ID,
                    "offset": 1,
                },
            )

        self.opensearch_io.client.search.side_effect = search

        sources, logs = self.opensearch_io.read("triggers/trigger_id=5/", None, tail_lines=2)

        assert [call.kwargs["size"] for call in self.opensearch_io.client.search.call_args_list] == [2, 2]
        by_source = dict(zip(sources, logs, strict=True))
        assert [json.loads(line)["event"] for line in by_source[self.SUPERVISOR_LOG_DIR].split("\n")] == [
            "jobless-first",
            "jobless-second",
        ]
        job_events = [json.loads(line)["event"] for line in by_source[self.LOG_DIR].split("\n")]
        assert job_events == ["job-1", "job-2"]

    def test_read_whole_trigger_falls_back_to_host_without_triggerer_field(self):
        self.opensearch_io.client.search.return_value = _build_os_search_response(
            {"event": "orphan", "trigger_id": 5, "offset": 1},
        )

        sources, [log] = self.opensearch_io.read("triggers/trigger_id=5/", None)

        assert sources == ["http://localhost:9200"]
        assert json.loads(log) == {"event": "orphan", "trigger_id": 5}

    @pytest.mark.parametrize("log_dir", [LOG_DIR, SUPERVISOR_LOG_DIR, "triggers/trigger_id=5"])
    def test_read_returns_a_line_as_it_was_written(self, bulk, log_dir):
        # Core drops a line it also read from a triggerer's disk only if its fields are the same.
        written = {
            "timestamp": "2026-11-16T10:00:00.123456Z",
            "event": "polling",
            "level": "info",
            "logger": "airflow.triggers.watcher",
            "filename": "watcher.py",
            "lineno": 12,
            "trigger_id": 5,
            "watched_assets": WATCHED_ASSETS,
        }
        upload_dir = self.LOG_DIR if log_dir == "triggers/trigger_id=5" else log_dir
        self._write(f"{upload_dir}/trigger.log", json.dumps(written))
        self.opensearch_io.upload(f"{upload_dir}/trigger.log", None)
        [action] = self._sent(bulk)
        self.opensearch_io.client.search.return_value = _build_os_search_response(action["_source"])

        _, [log] = self.opensearch_io.read(f"{log_dir}/", None)

        assert json.loads(log) == written

    def test_read_of_a_line_that_was_not_json(self, bulk):
        self._write(f"{self.LOG_DIR}/trigger.log", "not json")
        self.opensearch_io.upload(f"{self.LOG_DIR}/trigger.log", None)
        [action] = self._sent(bulk)
        self.opensearch_io.client.search.return_value = _build_os_search_response(action["_source"])

        _, [log] = self.opensearch_io.read(f"{self.LOG_DIR}/", None)

        # Still JSON, or core would take the line for a notice from the store.
        assert json.loads(log) == {"event": "not json", "trigger_id": 5}

    @pytest.mark.parametrize("tail_lines", [1, 10_000])
    def test_read_asks_for_the_newest_tail_lines(self, tail_lines):
        self.opensearch_io.client.search.return_value = _build_os_search_response()

        self.opensearch_io.read(f"{self.LOG_DIR}/", None, tail_lines=tail_lines)

        assert self.opensearch_io.client.search.call_args.kwargs["size"] == tail_lines

    def test_read_passes_no_task_instance_to_index_patterns_callable(self):
        self.opensearch_io.index_patterns_callable = "some.module.patterns"
        self.opensearch_io.client.search.return_value = _build_os_search_response()
        called_with = []

        def patterns(ti):
            called_with.append(ti)
            return "watcher-logs-*"

        with patch(
            "airflow.providers.opensearch.log.os_task_handler.import_string",
            autospec=True,
            return_value=patterns,
        ):
            self.opensearch_io.read(f"{self.LOG_DIR}/", None)

        assert called_with == [None]
        assert self.opensearch_io.client.search.call_args.kwargs["index"] == "watcher-logs-*"

    def test_read_with_nothing_stored(self):
        self.opensearch_io.client.search.return_value = _build_os_search_response()

        assert self.opensearch_io.read(f"{self.LOG_DIR}/", None) == ([], [])

    def test_read_with_no_index_yet(self):
        self.opensearch_io.client.search.side_effect = NotFoundError(404, "index_not_found_exception", {})

        assert self.opensearch_io.read(f"{self.LOG_DIR}/", None) == ([], [])

    def test_read_error_reaches_the_caller(self):
        # Core then reports the remote store as failed and stops asking it about older triggerer jobs.
        self.opensearch_io.client.search.side_effect = OpensearchConnectionError(
            "N/A", "down", Exception("down")
        )

        with pytest.raises(OpensearchConnectionError):
            self.opensearch_io.read(f"{self.LOG_DIR}/", None)

    @pytest.mark.parametrize(
        "relative_path",
        [
            "triggers/trigger_id=5",  # without the slash, it would also start trigger_id=50
            "triggers/trigger_id=5/triggerer_job_id=2/trigger.log",
            "triggers/",
            "triggerer_callbacks/dag/run/1/callback.log",
        ],
    )
    def test_read_other_paths_without_task_instance(self, relative_path):
        assert self.opensearch_io.read(relative_path, None) == ([], [])
        self.opensearch_io.client.search.assert_not_called()


class TestOpensearchRemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "delete_local_logs"): "True",
            ("opensearch", "host"): "https://opensearch.example.com:9200",
            ("opensearch", "port"): "9201",
            ("opensearch", "username"): "admin",
            ("opensearch", "password"): "secret",
            ("opensearch", "write_stdout"): "True",
            ("opensearch", "write_to_os"): "True",
            ("opensearch", "json_format"): "True",
            ("opensearch", "target_index"): "my-logs",
            ("opensearch", "host_field"): "host.name",
            ("opensearch", "offset_field"): "log.offset",
            ("opensearch", "log_id_template"): "{dag_id}-{task_id}-{run_id}",
        }
    )
    def test_from_config(self):
        subject = OpensearchRemoteLogIO.from_config()

        assert subject.base_log_folder == Path(os.path.expanduser("~/airflow/logs"))
        assert subject.delete_local_copy is True
        assert subject.host == "https://opensearch.example.com:9200"
        assert subject.port == 9201
        assert subject.username == "admin"
        assert subject.password == "secret"
        assert subject.write_stdout is True
        assert subject.write_to_opensearch is True
        assert subject.json_format is True
        assert subject.target_index == "my-logs"
        assert subject.host_field == "host.name"
        assert subject.offset_field == "log.offset"
        assert subject.log_id_template == "{dag_id}-{task_id}-{run_id}"

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "delete_local_logs"): "False",
            ("opensearch", "host"): "https://opensearch.example.com:9200",
            ("opensearch", "username"): "admin",
            ("opensearch", "password"): "secret",
            ("logging", "remote_task_handler_kwargs"): '{"delete_local_copy": true, "max_bytes": 1024}',
        }
    )
    def test_from_config_ignores_remote_task_handler_kwargs(self):
        """Unlike the object-storage backends, OpenSearch does not merge IO kwargs (legacy parity)."""
        subject = OpensearchRemoteLogIO.from_config()

        # ``delete_local_copy`` stays at the ``[logging] delete_local_logs`` value.
        assert subject.delete_local_copy is False
        # ``max_bytes`` belongs to FileTaskHandler and must not reach the IO class.
        assert not hasattr(subject, "max_bytes")

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("opensearch", "host"): "https://opensearch.example.com:9201",
            ("opensearch", "port"): "",
            ("opensearch", "username"): "admin",
            ("opensearch", "password"): "secret",
        }
    )
    def test_from_config_defaults_port_when_unset(self):
        """An unset port falls back to 9200 (legacy intent) rather than the host URL's port."""
        subject = OpensearchRemoteLogIO.from_config()

        assert subject.port == 9200

    @conf_vars({("logging", "remote_task_handler_kwargs"): '["not", "a", "dict"]'})
    def test_from_config_rejects_non_dict_remote_task_handler_kwargs(self):
        with pytest.raises(ValueError, match="remote_task_handler_kwargs"):
            OpensearchRemoteLogIO.from_config()

    def test_provider_registers_opensearch_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("opensearch")

        assert info is not None
        assert info.classpath == "airflow.providers.opensearch.log.os_task_handler.OpensearchRemoteLogIO"

    @pytest.mark.parametrize(
        "manager_classpath",
        [
            pytest.param("airflow.providers_manager.ProvidersManager", id="core"),
            pytest.param(
                "airflow.sdk.providers_manager_runtime.ProvidersManagerTaskRuntime", id="task-runtime"
            ),
        ],
    )
    @conf_vars(
        {
            ("logging", "remote_logging"): "True",
            ("logging", "remote_base_log_folder"): "opensearch://",
            ("opensearch", "host"): "https://opensearch.example.com:9200",
            ("opensearch", "username"): "admin",
            ("opensearch", "password"): "secret",
        }
    )
    def test_resolve_remote_task_log_uses_provider_dispatch_not_local_settings(self, manager_classpath):
        factory = pytest.importorskip("airflow._shared.logging.factory")
        from airflow._shared.module_loading import import_string
        from airflow.configuration import conf

        with patch.object(factory, "discover_remote_log_handler", autospec=True) as legacy_discover:
            remote_task_log, _ = factory.resolve_remote_task_log(
                conf=conf,
                providers_manager=import_string(manager_classpath)(),
                import_string=import_string,
            )

        assert isinstance(remote_task_log, OpensearchRemoteLogIO)
        legacy_discover.assert_not_called()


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


class TestSafeBuildStructuredLogMessage:
    def test_string_event_returns_unchanged_and_does_not_log(self):
        hit = {"event": "hello", "level": "info"}
        with patch("airflow.providers.opensearch.log.os_task_handler.logger") as mock_logger:
            result = _safe_build_structured_log_message(hit)
        assert result.event == "hello"
        mock_logger.debug.assert_not_called()

    def test_non_string_event_falls_back_to_stringified_event(self):
        hit = {"event": ["a", "b"], "timestamp": "2024-01-01T00:00:00Z"}
        with patch("airflow.providers.opensearch.log.os_task_handler.logger") as mock_logger:
            result = _safe_build_structured_log_message(hit)
        assert result.event == str(["a", "b"])
        assert result.timestamp is not None
        mock_logger.debug.assert_called_once()
