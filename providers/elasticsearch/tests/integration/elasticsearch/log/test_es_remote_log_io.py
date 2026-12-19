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

import dataclasses
import json
import uuid
from unittest.mock import patch

import elasticsearch
import pytest
import requests

from airflow.providers.elasticsearch.log.es_task_handler import ElasticsearchRemoteLogIO, _render_log_id

from tests_common.test_utils.config import conf_vars

# The ES service hostname as defined in scripts/ci/docker-compose/integration-elasticsearch.yml
ES_HOST = "http://elasticsearch:9200"


@dataclasses.dataclass
class _MockTI:
    """Minimal TaskInstance-like object satisfying the RuntimeTI protocol for log ID rendering."""

    dag_id: str = "integration_test_dag"
    task_id: str = "integration_test_task"
    run_id: str = "integration_test_run"
    try_number: int = 1
    map_index: int = -1
    id: uuid.UUID = dataclasses.field(default_factory=uuid.uuid4)


@pytest.fixture(scope="module")
def es_compat_with() -> str | None:
    """Pin the server major only when it differs from the client's, so a same-major run keeps the default path."""
    response = requests.get(ES_HOST, timeout=30)
    response.raise_for_status()
    server_major = response.json()["version"]["number"].split(".")[0]
    return None if server_major == str(elasticsearch.__version__[0]) else server_major


@pytest.mark.integration("elasticsearch")
class TestElasticsearchRemoteLogIOIntegration:
    """
    Integration tests for ElasticsearchRemoteLogIO using the breeze elasticsearch service.

    These tests require the elasticsearch integration to be running:
        breeze testing providers-integration-tests --integration elasticsearch
    """

    @pytest.fixture(autouse=True)
    def setup(self, tmp_path, es_compat_with):
        # Use a unique index per test to avoid cross-test data pollution
        self.target_index = f"airflow-logs-{uuid.uuid4()}"
        with conf_vars({("elasticsearch", "es_compat_with"): es_compat_with}):
            self.elasticsearch_io = ElasticsearchRemoteLogIO(
                write_to_es=True,
                write_stdout=False,
                delete_local_copy=False,
                host=ES_HOST,
                base_log_folder=tmp_path,
            )
        self.elasticsearch_io.target_index = self.target_index
        # Point index_patterns at the unique index so reads don't scan unrelated indices
        self.elasticsearch_io.index_patterns = self.target_index

    @pytest.fixture
    def ti(self):
        return _MockTI()

    @pytest.fixture
    def tmp_json_log_file(self, tmp_path):
        log_file = tmp_path / "1.log"
        sample_logs = [
            {"message": "start"},
            {"message": "processing"},
            {"message": "end"},
        ]
        with open(log_file, "w") as f:
            for log in sample_logs:
                f.write(json.dumps(log) + "\n")
        return log_file

    @patch(
        "airflow.providers.elasticsearch.log.es_task_handler.TASK_LOG_FIELDS",
        ["message"],
    )
    def test_upload_and_read(self, tmp_json_log_file, ti):
        """Verify that logs uploaded to ES can be retrieved correctly."""
        self.elasticsearch_io.upload(tmp_json_log_file, ti)
        # Force index refresh so the documents are immediately searchable
        self.elasticsearch_io.client.indices.refresh(index=self.target_index)

        log_source_info, log_messages = self.elasticsearch_io.read("", ti)

        assert log_source_info[0] == ES_HOST
        assert len(log_messages) == 3

        expected_messages = ["start", "processing", "end"]
        for expected, log_message in zip(expected_messages, log_messages):
            log_entry = json.loads(log_message)
            assert "event" in log_entry
            assert log_entry["event"] == expected

    def test_read_missing_log(self, ti):
        """Verify that a missing log returns the expected error message.

        The index must exist first — _es_read raises NotFoundError (not returns None)
        when the index itself is absent. We create the index explicitly so ES returns
        count=0 (log not found) rather than a 404 (index not found).
        """
        self.elasticsearch_io.client.indices.create(index=self.target_index)

        log_source_info, log_messages = self.elasticsearch_io.read("", ti)

        assert log_source_info == []
        assert len(log_messages) == 1
        assert "not found in Elasticsearch" in log_messages[0]

    def test_read_error_detail_integration(self, ti):
        """Verify that error_detail is correctly retrieved and formatted in integration tests."""
        # Manually index a log entry with error_detail
        error_detail = [
            {
                "is_cause": False,
                "frames": [{"filename": "/opt/airflow/dags/fail.py", "lineno": 13, "name": "log_and_raise"}],
                "exc_type": "RuntimeError",
                "exc_value": "Woopsie. Something went wrong.",
            }
        ]
        body = {
            "event": "Task failed with exception",
            "log_id": _render_log_id(self.elasticsearch_io.log_id_template, ti, ti.try_number),
            "offset": 1,
            "error_detail": error_detail,
        }
        self.elasticsearch_io.client.index(index=self.target_index, document=body)
        self.elasticsearch_io.client.indices.refresh(index=self.target_index)

        log_source_info, log_messages = self.elasticsearch_io.read("", ti)

        assert len(log_messages) == 1
        log_entry = json.loads(log_messages[0])
        assert "error_detail" in log_entry
        assert log_entry["error_detail"] == error_detail

    @pytest.mark.parametrize(
        ("written", "reader", "expected"),
        [
            pytest.param(["legacy"], "x", ["legacy"], id="pre-upgrade-logs-stay-readable"),
            pytest.param(["x", "y"], "x", ["x"], id="post-upgrade-reader-sees-only-its-try"),
            pytest.param(["x", "y"], "y", ["y"], id="post-upgrade-other-try"),
            pytest.param(["legacy", "x", "y"], "x", ["legacy", "x"], id="mixed-index"),
        ],
    )
    @patch(
        "airflow.providers.elasticsearch.log.es_task_handler.TASK_LOG_FIELDS",
        ["message"],
    )
    def test_read_scopes_to_try_and_keeps_pre_upgrade_logs(self, tmp_path, written, reader, expected):
        """Tries sharing one log_id stay separate, and entries without ti_id stay readable."""
        try_ids = {"x": uuid.uuid4(), "y": uuid.uuid4()}
        log_id = _render_log_id(self.elasticsearch_io.log_id_template, _MockTI(), 1)
        for name in written:
            if name == "legacy":
                legacy_entry = {"message": name, "log_id": log_id, "offset": 1}
                self.elasticsearch_io.client.index(index=self.target_index, document=legacy_entry)
                continue
            log_file = tmp_path / f"{name}.log"
            log_file.write_text(json.dumps({"message": name}) + "\n")
            self.elasticsearch_io.upload(log_file, _MockTI(id=try_ids[name]))
        self.elasticsearch_io.client.indices.refresh(index=self.target_index)

        _, log_messages = self.elasticsearch_io.read("", _MockTI(id=try_ids[reader]))

        assert sorted(json.loads(message)["event"] for message in log_messages) == sorted(expected)

    def _write_watcher_log(self, tmp_path, relative_path, *lines, trigger_id=5):
        log_file = tmp_path / relative_path
        log_file.parent.mkdir(parents=True, exist_ok=True)
        log_file.write_text(
            "".join(
                json.dumps({"timestamp": ts, "event": event, "level": "info", "trigger_id": trigger_id})
                + "\n"
                for ts, event in lines
            )
        )
        return relative_path

    def _read_watcher_events(self, relative_path):
        _, log_messages = self.elasticsearch_io.read(relative_path, None)
        if not log_messages:
            return []
        [log] = log_messages
        return [json.loads(line)["event"] for line in log.splitlines()]

    @pytest.fixture
    def no_expensive_queries(self):
        """Turn off ``search.allow_expensive_queries``, which refuses prefix, wildcard and regexp queries."""
        cluster = self.elasticsearch_io.client.cluster
        cluster.put_settings(transient={"search.allow_expensive_queries": False})
        yield
        cluster.put_settings(transient={"search.allow_expensive_queries": None})

    @pytest.mark.parametrize(
        "expensive_queries", [True, False], ids=["expensive-queries", "no-expensive-queries"]
    )
    @pytest.mark.parametrize("log_id_type", [None, "keyword"], ids=["dynamic-mapping", "log-id-keyword"])
    def test_asset_watcher_log_upload_and_read(self, request, tmp_path, ti, log_id_type, expensive_queries):
        """An asset watcher's files, with no task instance, are stored and read back by trigger id."""
        if not expensive_queries:
            request.getfixturevalue("no_expensive_queries")
        if log_id_type:
            self.elasticsearch_io.client.indices.create(
                index=self.target_index, mappings={"properties": {"log_id": {"type": log_id_type}}}
            )
        job_2 = "triggers/trigger_id=5/triggerer_job_id=2"
        job_4 = "triggers/trigger_id=5/triggerer_job_id=4"
        rotated = self._write_watcher_log(
            tmp_path,
            f"{job_2}/rotated/trigger.log",
            ("2026-11-16T10:00:00.000001Z", "a"),
            ("2026-11-16T10:00:00.000002Z", "b"),
        )
        live = self._write_watcher_log(tmp_path, f"{job_2}/trigger.log", ("2026-11-16T10:00:01Z", "c"))
        moved = self._write_watcher_log(tmp_path, f"{job_4}/trigger.log", ("2026-11-16T11:00:00Z", "d"))
        # A triggerer without a job names its directory after its supervisor's id, which is not a number.
        no_job = "triggers/trigger_id=5/triggerer_job_id=0f8e8b5c-2d4a-4c1e-9b7a-3e6f1d2c4b5a"
        jobless = self._write_watcher_log(tmp_path, f"{no_job}/trigger.log", ("2026-11-16T12:00:00Z", "e"))
        # Another watcher whose id starts with the same digit, and a deferred task's trigger, whose lines can
        # carry a trigger_id and a triggerer job id too but belong to the task's log.
        other = self._write_watcher_log(
            tmp_path,
            "triggers/trigger_id=50/triggerer_job_id=2/trigger.log",
            ("2026-11-16T10:00:00Z", "x"),
            trigger_id=50,
        )
        task_log = tmp_path / "task.log"
        task_log.write_text(
            json.dumps(
                {"timestamp": "2026-11-16T10:00:00Z", "event": "t", "trigger_id": 5, "triggerer_job_id": 2}
            )
            + "\n"
        )

        # The job-less triggerer's file last, once the index has mapped triggerer_job_id as a number.
        for path in (rotated, live, moved, other, jobless):
            self.elasticsearch_io.upload(path, None)
        self.elasticsearch_io.upload(task_log, ti)
        # Sent again, as core does for a file a stopped triggerer left: replaces, does not add.
        self.elasticsearch_io.upload(live, None)
        self.elasticsearch_io.upload(rotated, None)
        self.elasticsearch_io.client.indices.refresh(index=self.target_index)

        assert self._read_watcher_events(f"{job_2}/") == ["a", "b", "c"]
        assert self._read_watcher_events(f"{job_4}/") == ["d"]
        assert self._read_watcher_events(f"{no_job}/") == ["e"]
        assert self._read_watcher_events("triggers/trigger_id=5/") == ["a", "b", "c", "d", "e"]
        assert self._read_watcher_events("triggers/trigger_id=6/") == []
        assert self.elasticsearch_io.client.count(index=self.target_index)["count"] == 7

    def test_asset_watcher_logs_of_any_asset_names_are_stored(self, tmp_path):
        """
        Asset names don't become fields of the index, which task logs share.

        As a map, ``orders`` would be text for one watcher and an object for a watcher of ``orders.daily``, so the
        second one's lines would be refused, and many names would use up the index's limit of 1,000 fields.
        """
        watchers = {
            5: {"orders": "s3://bucket/orders"},
            6: {"orders.daily": "s3://bucket/orders/daily"},
            7: {f"asset_{n}": f"s3://bucket/{n}" for n in range(600)},
        }
        for trigger_id, assets in watchers.items():
            path = f"triggers/trigger_id={trigger_id}/triggerer_job_id=2/trigger.log"
            line = {"timestamp": "2026-11-16T10:00:00Z", "event": "polling", "trigger_id": trigger_id}
            (tmp_path / path).parent.mkdir(parents=True)
            (tmp_path / path).write_text(json.dumps({**line, "watched_assets": assets}) + "\n")
            self.elasticsearch_io.upload(path, None)
        self.elasticsearch_io.client.indices.refresh(index=self.target_index)

        for trigger_id, assets in watchers.items():
            _, [log] = self.elasticsearch_io.read(f"triggers/trigger_id={trigger_id}/", None)
            assert json.loads(log)["watched_assets"] == assets
        mapping = self.elasticsearch_io.client.indices.get_mapping(index=self.target_index)
        [properties] = [index["mappings"]["properties"] for index in mapping.values()]
        assert set(properties["watched_assets"]["properties"]) == {"name", "uri"}

    def test_asset_watcher_log_read_before_any_upload(self):
        """Nothing stored yet, not even the index: no lines, not an error."""
        assert self.elasticsearch_io.read("triggers/trigger_id=5/triggerer_job_id=2/", None) == ([], [])
