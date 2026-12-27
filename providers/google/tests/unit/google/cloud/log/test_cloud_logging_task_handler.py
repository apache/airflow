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
import re
import warnings
from contextlib import nullcontext
from pathlib import Path
from types import GeneratorType, SimpleNamespace
from unittest import mock
from unittest.mock import PropertyMock
from urllib.parse import parse_qs, urlsplit

import pytest
from google.cloud.logging import Resource
from google.cloud.logging.handlers.transports import BackgroundThreadTransport
from google.cloud.logging_v2.services.logging_service_v2 import LoggingServiceV2Client
from google.cloud.logging_v2.types import ListLogEntriesRequest, ListLogEntriesResponse, LogEntry
from google.logging.type import log_severity_pb2

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models.taskinstance import TaskInstance
from airflow.providers.common.compat.sdk import timezone
from airflow.providers.google.cloud.log.cloud_logging_task_handler import (
    CloudLoggingRemoteLogIO,
    CloudLoggingTaskHandler,
    _task_instance_to_labels,
)
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_runs
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_4_PLUS


@pytest.mark.parametrize(
    ("is_airflow_3_4_plus", "expect_ti_id"),
    [(False, False), (True, True)],
)
def test_ti_id_label_is_only_written_from_airflow_3_4(is_airflow_3_4_plus, expect_ti_id):
    now = timezone.utcnow()
    ti = SimpleNamespace(
        id="some-ti-id",
        task_id="t",
        dag_id="d",
        run_id="r",
        map_index=-1,
        try_number=1,
        logical_date=now,
        execution_date=now,
    )

    with mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.AIRFLOW_V_3_4_PLUS",
        is_airflow_3_4_plus,
    ):
        labels = _task_instance_to_labels(ti)

    assert ("ti_id" in labels) is expect_ti_id


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="CloudLoggingRemoteLogIO only writes on Airflow 3")
@pytest.mark.parametrize("map_index", [-1, 0, 3])
@mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.AIRFLOW_V_3_4_PLUS", False)
def test_read_labels_match_labels_written_for_run_without_logical_date(map_index, tmp_path):
    ti = SimpleNamespace(
        id="some-ti-id",
        task_id="t",
        dag_id="d",
        run_id="r",
        map_index=map_index,
        try_number=2,
        logical_date=None,
    )
    transport = mock.MagicMock()
    io = CloudLoggingRemoteLogIO(base_log_folder=str(tmp_path), gcp_log_name="airflow")
    with (
        mock.patch.object(
            CloudLoggingRemoteLogIO, "transport", new_callable=PropertyMock, return_value=transport
        ),
        mock.patch("airflow.sdk.log.relative_path_from_logger", return_value="some/path.log"),
    ):
        io.processors[0](
            mock.MagicMock(),
            "info",
            {
                "event": "msg",
                "ti_id": ti.id,
                "dag_id": ti.dag_id,
                "task_id": ti.task_id,
                "run_id": ti.run_id,
                "try_number": ti.try_number,
                "map_index": ti.map_index,
            },
        )
    written_labels = transport.send.call_args.kwargs["labels"]

    read_labels = _task_instance_to_labels(ti)

    assert read_labels.items() <= written_labels.items()
    assert read_labels["map_index"] == str(map_index)


def _create_list_log_entries_response_mock(messages, token):
    return ListLogEntriesResponse(
        entries=[LogEntry(json_payload={"message": message}) for message in messages], next_page_token=token
    )


@pytest.fixture
def clean_cloud_logging_handlers():
    yield
    for handler_ref in reversed(logging._handlerList[:]):
        handler = handler_ref()
        if isinstance(handler, CloudLoggingTaskHandler):
            logging._removeHandlerRef(handler_ref)
            del handler


class TestCloudLoggingRemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "remote_base_log_folder"): "stackdriver:///airflow-tasks",
            ("logging", "delete_local_logs"): "True",
            ("logging", "google_key_path"): "/tmp/google-key.json",
        }
    )
    def test_from_config(self):
        subject = CloudLoggingRemoteLogIO.from_config()

        assert subject.base_log_folder == Path("~/airflow/logs").expanduser()
        assert subject.gcp_log_name == "airflow-tasks"
        assert subject.gcp_key_path == "/tmp/google-key.json"
        assert subject.delete_local_copy is True

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "remote_base_log_folder"): "stackdriver:///airflow-tasks",
            ("logging", "delete_local_logs"): "False",
            ("logging", "remote_task_handler_kwargs"): '{"delete_local_copy": true, "max_bytes": 1024}',
        }
    )
    def test_from_config_applies_io_kwargs_and_filters_file_handler_kwargs(self):
        subject = CloudLoggingRemoteLogIO.from_config()

        assert subject.delete_local_copy is True
        assert not hasattr(subject, "max_bytes")

    @conf_vars({("logging", "remote_task_handler_kwargs"): '["not", "a", "dict"]'})
    def test_from_config_rejects_non_dict_remote_task_handler_kwargs(self):
        with pytest.raises(ValueError, match="remote_task_handler_kwargs"):
            CloudLoggingRemoteLogIO.from_config()

    @pytest.mark.parametrize(
        "remote_base_log_folder",
        [
            pytest.param("stackdriver://", id="scheme-only"),
            pytest.param("stackdriver://host", id="no-path"),
        ],
    )
    def test_from_config_rejects_remote_base_without_log_name(self, remote_base_log_folder):
        with conf_vars({("logging", "remote_base_log_folder"): remote_base_log_folder}):
            with pytest.raises(ValueError, match="Cloud Logging log name"):
                CloudLoggingRemoteLogIO.from_config()

    def test_provider_registers_stackdriver_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("stackdriver")

        assert info is not None
        assert info.classpath == (
            "airflow.providers.google.cloud.log.cloud_logging_task_handler.CloudLoggingRemoteLogIO"
        )


class TestCloudLoggingRemoteLogIO:
    @pytest.fixture(autouse=True)
    def _setup(self, tmp_path):
        self.local_log_location = str(tmp_path / "local/stackdriver/logs")
        self.io = CloudLoggingRemoteLogIO(
            base_log_folder=self.local_log_location,
            gcp_key_path="KEY_PATH",
            gcp_log_name="airflow",
            delete_local_copy=True,
        )

    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_read_returns_no_logs_when_ti_is_none(self, mock_client):
        assert self.io.read("executor_callbacks/dag/run/cb", None) == ([], None)
        mock_client.assert_not_called()

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client", autospec=True
    )
    def test_stream_returns_no_logs_when_ti_is_none(self, mock_client):
        assert self.io.stream("executor_callbacks/dag/run/cb", None) == ([], [])
        mock_client.assert_not_called()

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_read_logs(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.return_value.pages = iter(
            [_create_list_log_entries_response_mock(["MSG1", "MSG2"], None)]
        )
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        ti = mock.create_autospec(TaskInstance, instance=True)
        ti.id = "abc"
        ti.task_id = "test_task"
        ti.dag_id = "test_dag"
        ti.run_id = "run1"
        ti.map_index = 2
        ti.try_number = 1
        if AIRFLOW_V_3_0_PLUS:
            ti.logical_date = timezone.datetime(2016, 1, 1)
        else:
            ti.execution_date = timezone.datetime(2016, 1, 1)

        messages, logs = self.io.read("dag_id=test_dag/run_id=run1//task_id=test_task/./attempt=1.log", ti)

        assert len(messages) == 1
        assert "Cloud Logging" in messages[0]
        assert logs == ["MSG1\nMSG2"]
        # The reader normalises the path the way the writer's pathlib path does.
        log_filter = mock_client.return_value.list_log_entries.call_args.kwargs["request"].filter
        log_path_condition = (
            r'labels.log_path=~"^dag_id=test_dag/run_id=run1/task_id=test_task/attempt=1\.log'
            r'(\.trigger\.[0-9]+\.log)?$"'
        )
        if not AIRFLOW_V_3_0_PLUS:
            label_conditions = [
                'labels.task_id="test_task"',
                'labels.dag_id="test_dag"',
                'labels.execution_date="2016-01-01T00:00:00+00:00"',
                'labels.try_number="1"',
            ]
        else:
            label_conditions = [
                'labels.task_id="test_task"',
                'labels.dag_id="test_dag"',
                'labels.run_id=~"^run1$"',
                'labels.map_index="2"',
                'labels.try_number="1"',
            ]
        if AIRFLOW_V_3_4_PLUS:
            task_filter = (
                f'(labels.ti_id="abc" OR ({" AND ".join([*label_conditions, "NOT labels.ti_id:*"])}))'
            )
            path_conditions = f"{log_path_condition} AND NOT labels.task_id:* AND NOT labels.ti_id:*"
        else:
            task_filter = f"({' AND '.join(label_conditions)})"
            path_conditions = f"{log_path_condition} AND NOT labels.task_id:*"
        assert log_filter.splitlines()[2:] == [f"({task_filter} OR ({path_conditions}))"]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_read_logs_empty(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.return_value.pages = iter(
            [_create_list_log_entries_response_mock([], None)]
        )
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        ti = mock.MagicMock()
        ti.task_id = "test_task"
        ti.dag_id = "test_dag"
        ti.try_number = 1
        if AIRFLOW_V_3_0_PLUS:
            ti.logical_date = timezone.datetime(2016, 1, 1)
        else:
            ti.execution_date = timezone.datetime(2016, 1, 1)

        messages, logs = self.io.read("test/path", ti)

        assert len(messages) == 1
        assert logs == []

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client", autospec=True
    )
    def test_stream_logs(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.return_value.pages = iter(
            [_create_list_log_entries_response_mock(["MSG1", "MSG2"], None)]
        )
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        ti = mock.create_autospec(TaskInstance, instance=True)
        ti.id = "abc"
        ti.task_id = "test_task"
        ti.dag_id = "test_dag"
        ti.run_id = "run1"
        ti.map_index = 2
        ti.try_number = 1
        if AIRFLOW_V_3_0_PLUS:
            ti.logical_date = timezone.datetime(2016, 1, 1)
        else:
            ti.execution_date = timezone.datetime(2016, 1, 1)

        sources, streams = self.io.stream("dag_id=test_dag/run_id=run1/task_id=test_task/attempt=1.log", ti)

        assert len(sources) == 1
        assert "Cloud Logging" in sources[0]
        assert len(streams) == 1
        assert isinstance(streams[0], GeneratorType)
        assert list(streams[0]) == ["MSG1", "MSG2"]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id",
        autospec=True,
    )
    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client", autospec=True
    )
    def test_stream_logs_empty(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.return_value.pages = iter(
            [_create_list_log_entries_response_mock([], None)]
        )
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        ti = mock.create_autospec(TaskInstance, instance=True)
        ti.id = "abc"
        ti.task_id = "test_task"
        ti.dag_id = "test_dag"
        ti.run_id = "run1"
        ti.map_index = -1
        ti.try_number = 1
        if AIRFLOW_V_3_0_PLUS:
            ti.logical_date = timezone.datetime(2016, 1, 1)
        else:
            ti.execution_date = timezone.datetime(2016, 1, 1)

        sources, streams = self.io.stream("test/path", ti)

        assert len(sources) == 1
        assert streams == []

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    def test_credentials(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        _ = self.io._client

        mock_get_creds_and_project_id.assert_called_once_with(
            disable_logging=True,
            key_path="KEY_PATH",
            scopes=frozenset(
                {
                    "https://www.googleapis.com/auth/logging.write",
                    "https://www.googleapis.com/auth/logging.read",
                }
            ),
        )
        mock_client.assert_called_once_with(credentials="creds", client_info=mock.ANY, project="project_id")

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    def test_transport_init(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        transport_type = mock.MagicMock()
        io = CloudLoggingRemoteLogIO(
            base_log_folder=self.local_log_location,
            gcp_log_name="test-log",
            transport_type=transport_type,
        )
        _ = io.transport
        transport_type.assert_called_once_with(mock_client.return_value, "test-log")

    @mock.patch("shutil.rmtree")
    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.CloudLoggingRemoteLogIO.transport",
        new_callable=PropertyMock,
    )
    def test_upload_flushes_transport_and_deletes_local(self, mock_transport_prop, mock_rmtree):
        io = CloudLoggingRemoteLogIO(
            base_log_folder=self.local_log_location,
            gcp_log_name="airflow",
            delete_local_copy=True,
        )
        mock_transport = mock.MagicMock()
        mock_transport_prop.return_value = mock_transport

        base = Path(self.local_log_location)
        base.mkdir(parents=True, exist_ok=True)
        log_dir = base / "subdir"
        log_dir.mkdir(parents=True, exist_ok=True)
        log_file = log_dir / "test.log"
        log_file.write_text("log content")

        ti = mock.MagicMock()
        io.upload(str(log_file), ti)

        mock_transport.flush.assert_called_once()
        mock_rmtree.assert_called_once_with(log_dir.resolve(), ignore_errors=True)

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.CloudLoggingRemoteLogIO.transport",
        new_callable=PropertyMock,
    )
    def test_upload_no_delete(self, mock_transport_prop):
        io = CloudLoggingRemoteLogIO(
            base_log_folder=self.local_log_location,
            gcp_log_name="airflow",
            delete_local_copy=False,
        )
        mock_transport = mock.MagicMock()
        mock_transport_prop.return_value = mock_transport

        ti = mock.MagicMock()
        io.upload("some/path.log", ti)

        mock_transport.flush.assert_called_once()

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="airflow.sdk.log only exists in Airflow 3+")
    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.CloudLoggingRemoteLogIO.transport",
        new_callable=PropertyMock,
    )
    def test_processors_fallback_to_event_labels(self, mock_transport_prop):
        mock_transport = mock.MagicMock()
        mock_transport_prop.return_value = mock_transport

        io = CloudLoggingRemoteLogIO(
            base_log_folder=self.local_log_location,
            gcp_log_name="airflow",
        )
        logger = mock.MagicMock()
        # Mock relative_path_from_logger to return something truthy
        with mock.patch(
            "airflow.sdk.log.relative_path_from_logger",
            return_value=Path("some/path.py"),
        ):
            proc = io.processors[0]
            event = {
                "event": "Test message",
                "dag_id": "test_dag_id",
                "task_id": "test_task_id",
                "run_id": "test_run_id",
                "try_number": 2,
                "map_index": -1,
                "ti_id": "2a4ab344-e2b8-41c9-808f-2411659ba64f",
            }

            result = proc(logger, "info", event)

            assert result == event

            mock_transport.send.assert_called_once()
            _, kwargs = mock_transport.send.call_args

            labels = kwargs.get("labels", {})
            assert labels == {
                "ti_id": event["ti_id"],
                "dag_id": "test_dag_id",
                "task_id": "test_task_id",
                "run_id": "test_run_id",
                "try_number": "2",
                "map_index": "-1",
                "log_path": "some/path.py",
            }

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    def test_prepare_log_filter(self, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        ti_labels = {
            "task_id": "test_task",
            "dag_id": "test_dag",
            "try_number": "1",
        }
        log_filter = self.io.prepare_log_filter(ti_labels)

        assert 'resource.type="global"' in log_filter
        assert 'logName="projects/project_id/logs/airflow"' in log_filter
        assert 'labels.task_id="test_task"' in log_filter
        assert 'labels.dag_id="test_dag"' in log_filter

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @pytest.mark.parametrize(
        ("is_airflow_3_4_plus", "expected_conditions"),
        [
            pytest.param(
                False,
                ['labels.task_id="test_task"', 'labels.dag_id="test_dag"', 'labels.try_number="1"'],
                id="before-3.4",
            ),
            pytest.param(
                True,
                [
                    '(labels.ti_id="abc" OR (labels.task_id="test_task" AND labels.dag_id="test_dag" '
                    'AND labels.try_number="1" AND NOT labels.ti_id:*))'
                ],
                id="3.4-or-later",
            ),
        ],
    )
    def test_prepare_log_filter_matches_ti_id_or_legacy_labels(
        self, mock_get_creds_and_project_id, is_airflow_3_4_plus, expected_conditions
    ):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        with mock.patch(
            "airflow.providers.google.cloud.log.cloud_logging_task_handler.AIRFLOW_V_3_4_PLUS",
            is_airflow_3_4_plus,
        ):
            log_filter = self.io.prepare_log_filter(
                {"task_id": "test_task", "dag_id": "test_dag", "try_number": "1", "ti_id": "abc"}
            )

        assert log_filter.splitlines()[2:] == expected_conditions

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @pytest.mark.parametrize(
        ("is_airflow_3_4_plus", "expected_condition"),
        [
            pytest.param(
                False,
                '((labels.task_id="test_task" AND labels.try_number="1") '
                r'OR (labels.log_path=~"^dag_id=d/attempt=1\.log(\.trigger\.[0-9]+\.log)?$" '
                "AND NOT labels.task_id:*))",
                id="before-3.4",
            ),
            pytest.param(
                True,
                '((labels.ti_id="abc" OR (labels.task_id="test_task" AND labels.try_number="1" '
                "AND NOT labels.ti_id:*)) "
                r'OR (labels.log_path=~"^dag_id=d/attempt=1\.log(\.trigger\.[0-9]+\.log)?$" '
                "AND NOT labels.task_id:* AND NOT labels.ti_id:*))",
                id="3.4-or-later",
            ),
        ],
    )
    def test_prepare_log_filter_matches_log_path(
        self, mock_get_creds_and_project_id, is_airflow_3_4_plus, expected_condition
    ):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        with mock.patch(
            "airflow.providers.google.cloud.log.cloud_logging_task_handler.AIRFLOW_V_3_4_PLUS",
            is_airflow_3_4_plus,
        ):
            log_filter = self.io.prepare_log_filter(
                {"task_id": "test_task", "try_number": "1", "ti_id": "abc"},
                log_path="dag_id=d/attempt=1.log",
            )

        assert log_filter.splitlines()[2:] == [expected_condition]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    def test_prepare_log_filter_escapes_log_path_regex(self, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        log_filter = self.io.prepare_log_filter({"task_id": "t"}, log_path='run_id=a"b+c/attempt=1.log')

        assert r'labels.log_path=~"^run_id=a\"b\+c/attempt=1\.log(\.trigger\.[0-9]+\.log)?$"' in log_filter

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @pytest.mark.parametrize(
        ("label_value", "matches"),
        [
            ("dag_id=d/attempt=1.log", True),
            ("dag_id=d/attempt=1.log.trigger.12.log", True),
            ("dag_id=d/attempt=11.log", False),
            ("dag_id=d/attempt=1.log.trigger.x.log", False),
            ("dag_id=d/attempt=1xlog", False),
            ("prefix/dag_id=d/attempt=1.log", False),
        ],
    )
    def test_prepare_log_filter_log_path_regex_matches_task_and_trigger_files(
        self, mock_get_creds_and_project_id, label_value, matches
    ):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        log_filter = self.io.prepare_log_filter({"task_id": "t"}, log_path="dag_id=d/attempt=1.log")

        path_regex = re.search(r'labels\.log_path=~"((?:[^"\\]|\\.)*)"', log_filter).group(1)
        assert bool(re.search(path_regex.replace('\\"', '"'), label_value)) is matches

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @pytest.mark.parametrize(
        ("run_id", "expected_condition"),
        [
            ("run1", 'labels.run_id=~"^run1$"'),
            ("manual__2026-01-01T00:00:00+00:00", r'labels.run_id=~"^manual__2026\-01\-01T00:00:00\+00:00$"'),
            ('a"b', r'labels.run_id=~"^a\"b$"'),
        ],
    )
    def test_prepare_log_filter_matches_run_id_with_anchored_regex(
        self, mock_get_creds_and_project_id, run_id, expected_condition
    ):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        log_filter = self.io.prepare_log_filter({"run_id": run_id})

        assert log_filter.splitlines()[2:] == [expected_condition]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @pytest.mark.parametrize(
        ("label_value", "matches"),
        [
            ("Run1", False),
            ("RUN1", False),
            ("run1", True),
            ("run10", False),
            ("xrun1", False),
        ],
    )
    def test_prepare_log_filter_run_id_regex_is_case_sensitive_and_anchored(
        self, mock_get_creds_and_project_id, label_value, matches
    ):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        log_filter = self.io.prepare_log_filter({"run_id": "run1"})

        run_id_regex = re.search(r'labels\.run_id=~"((?:[^"\\]|\\.)*)"', log_filter).group(1)
        assert bool(re.search(run_id_regex.replace('\\"', '"'), label_value)) is matches

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    def test_prepare_log_filter_matches_unlabelled_first_mapped_task(self, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        log_filter = self.io.prepare_log_filter({"task_id": "test_task", "map_index": "0"})

        assert log_filter.splitlines()[2:] == [
            'labels.task_id="test_task"',
            '(labels.map_index="0" OR NOT labels.map_index:*)',
        ]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    def test_prepare_log_filter_with_custom_resource(self, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        io = CloudLoggingRemoteLogIO(
            base_log_folder=self.local_log_location,
            gcp_log_name="airflow",
            resource=Resource(
                type="cloud_composer_environment",
                labels={
                    "environment.name": "test-instance",
                    "location": "europe-west-3",
                },
            ),
        )
        log_filter = io.prepare_log_filter({"task_id": "test"})

        assert 'resource.type="cloud_composer_environment"' in log_filter
        assert 'resource.labels."environment.name"="test-instance"' in log_filter
        assert 'resource.labels.location="europe-west-3"' in log_filter

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="airflow.sdk.log only exists in Airflow 3+")
    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    def test_processors_sends_to_transport(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        mock_transport_type = mock.MagicMock()
        with mock.patch("airflow.sdk.log.relative_path_from_logger", return_value="dag/task/1.log"):
            io = CloudLoggingRemoteLogIO(
                base_log_folder=self.local_log_location,
                gcp_log_name="airflow",
                labels={"env": "test"},
                transport_type=mock_transport_type,
            )
            processors = io.processors
            assert len(processors) == 1

            proc = processors[0]
            mock_logger = mock.MagicMock()

            event = {
                "event": "hello world",
                "logger_name": "airflow.task",
                "timestamp": "2026-01-15T10:30:00+00:00",
            }
            result = proc(mock_logger, "info", event)

        assert result is event
        mock_transport = mock_transport_type.return_value
        mock_transport.send.assert_called_once()
        record = mock_transport.send.call_args[0][0]
        assert record.levelno == logging.INFO

    @pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="airflow.sdk.log only exists in Airflow 3+")
    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    @pytest.mark.parametrize(
        "relative_path_patch",
        [
            pytest.param({"return_value": None}, id="not-a-file-logger"),
            pytest.param(
                {"side_effect": ValueError("'/elsewhere/x.log' is not in the subpath of '/logs'")},
                id="file-outside-base-log-folder",
            ),
        ],
    )
    def test_processors_skips_logger_without_uploadable_path(
        self, mock_client, mock_get_creds_and_project_id, relative_path_patch
    ):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        mock_transport_type = mock.MagicMock()
        with mock.patch("airflow.sdk.log.relative_path_from_logger", **relative_path_patch):
            io = CloudLoggingRemoteLogIO(
                base_log_folder=self.local_log_location,
                gcp_log_name="airflow",
                transport_type=mock_transport_type,
            )
            proc = io.processors[0]

            event = {"event": "should not be sent"}
            result = proc(mock.MagicMock(), "info", event)

        assert result is event
        mock_transport_type.return_value.send.assert_not_called()


WATCHER_LOG = "triggers/trigger_id=5/triggerer_job_id=3/trigger.log"


def _stored_entry(line: dict | str, log_path: str = WATCHER_LOG, **fields) -> LogEntry:
    """Return an entry as Cloud Logging stores it: a JSON payload holds each number as a float."""
    payload = {"json_payload": line} if isinstance(line, dict) else {"text_payload": line}
    return LogEntry(labels={"log_path": log_path}, **payload, **fields)


def _canonical(line: str | dict) -> str:
    """Return a JSON line as text that tells an integer from a float, whatever the order of its keys."""
    return json.dumps(json.loads(line) if isinstance(line, str) else line, sort_keys=True)


class _NotJson:
    def __str__(self):
        return "not json"


@pytest.mark.skipif(not AIRFLOW_V_3_0_PLUS, reason="Asset watchers log to their own files from Airflow 3")
class TestCloudLoggingRemoteLogIOAssetWatcherLogs:
    """An asset watcher has no task instance, so its lines are found by the file they were written to."""

    @pytest.fixture(autouse=True)
    def _setup(self, tmp_path):
        self.transport = mock.create_autospec(BackgroundThreadTransport, instance=True)
        self.client = mock.create_autospec(LoggingServiceV2Client, instance=True)
        self.io = CloudLoggingRemoteLogIO(base_log_folder=str(tmp_path), gcp_log_name="airflow")
        # Set before first use, these cached properties are never built.
        self.io.transport = self.transport
        self.io._logging_service_client = self.client
        self.io.credentials_and_project = ("creds", "project_id")

    def _send(self, event: dict, log_path: str = WATCHER_LOG):
        with mock.patch(
            "airflow.sdk.log.relative_path_from_logger", autospec=True, return_value=Path(log_path)
        ):
            assert self.io.processors[0](mock.sentinel.logger, "info", event) is event
        return self.transport.send.call_args.args[1], self.transport.send.call_args.kwargs["labels"]

    def _store(self, *pages: list[LogEntry]):
        """Make Cloud Logging answer with these pages, newest entries first, as ``stream`` asks for them."""
        self.pages = iter(
            ListLogEntriesResponse(entries=entries, next_page_token="more" if i < len(pages) - 1 else "")
            for i, entries in enumerate(pages)
        )
        self.client.list_log_entries.return_value.pages = self.pages

    def test_a_watchers_line_is_sent_whole(self):
        event = {
            "timestamp": "2026-12-08T10:00:00.000001Z",
            "level": "info",
            "event": "Polling the queue",
            "logger": "airflow.triggers.queue",
            "trigger_id": 5,
            "watched_assets": {"orders": "s3://bucket/orders"},
            "since": _NotJson(),
        }

        message, labels = self._send(event)

        assert message == {**event, "since": "not json"}
        assert labels == {"log_path": WATCHER_LOG}

    @pytest.mark.parametrize(
        ("event", "log_path"),
        [
            pytest.param(
                {"event": "a task's line"}, "dag_id=d/run_id=r/task_id=t/attempt=1.log", id="task-log"
            ),
            pytest.param(
                {"event": "a callback's line"}, "triggerer_callbacks/d/r/cb/callback.log", id="callback"
            ),
            pytest.param({"event": "a watcher's line", ("not", "a key"): 1}, WATCHER_LOG, id="not-json"),
            pytest.param({"event": "a watcher's line", "ratio": float("nan")}, WATCHER_LOG, id="nan"),
        ],
    )
    def test_other_lines_are_sent_as_their_message(self, event, log_path):
        message, labels = self._send(event, log_path)

        assert message == event["event"]
        assert labels == {"log_path": log_path}

    def test_a_watchers_line_is_read_back_as_written_to_its_file(self):
        written = [
            {
                "timestamp": f"2026-12-08T10:00:0{i}.000001Z",
                "level": "info",
                "event": f"Poll {i}",
                "logger": "airflow.triggers.queue",
                "trigger_id": 5,
                "watched_assets": {"orders": "s3://bucket/orders"},
                "attempt": i,
                "ratio": 0.5,
                "error_detail": [{"frames": [{"lineno": 12}]}],
            }
            for i in range(2)
        ]
        payloads = [self._send(event)[0] for event in written]
        self._store([_stored_entry(payload) for payload in reversed(payloads)])

        sources, logs = self.io.read(WATCHER_LOG, None)

        assert sources == [f"Reading remote log from Cloud Logging for {WATCHER_LOG}"]
        # Whole numbers come back as integers, so core sees the same line it reads from the triggerer's disk.
        assert [_canonical(line) for line in logs[0].splitlines()] == [_canonical(e) for e in written]
        request = self.client.list_log_entries.call_args.kwargs["request"]
        assert request.filter.splitlines() == [
            'resource.type="global"',
            'logName="projects/project_id/logs/airflow"',
            f'labels.log_path="{WATCHER_LOG}"',
        ]
        assert request.order_by == "timestamp desc"
        assert request.page_size == 1000

    @pytest.mark.parametrize(
        "fields",
        [
            pytest.param({"offset": 2**53 + 1}, id="integer-past-2**53"),
            pytest.param({"offsets": [-(2**53) - 1]}, id="negative-integer-in-a-list"),
            pytest.param({"size": 10**400}, id="integer-past-a-double"),
            pytest.param({"seconds": 2.0, "stats": {"ratio": -0.0}}, id="whole-floats"),
        ],
    )
    def test_a_number_cloud_logging_cannot_store_exactly_is_read_back_as_written(self, fields):
        event = {
            "timestamp": "2026-12-08T10:00:00.000001Z",
            "level": "info",
            "event": "Poll",
            "trigger_id": 5,
            **fields,
        }
        payload, _ = self._send(event)
        self._store([_stored_entry(payload)])

        _, logs = self.io.read(WATCHER_LOG, None)

        assert _canonical(logs[0]) == _canonical(event)
        # Cloud Logging stores numbers as doubles, so the line also carries its exact text.
        assert payload["airflow_exact_line"] == json.dumps(event)

    def test_a_line_with_a_field_named_as_its_exact_text_is_read_back_as_written(self):
        event = {"event": "Poll", "trigger_id": 5, "airflow_exact_line": "the watcher's own field"}
        payload, _ = self._send(event)
        self._store([_stored_entry(payload)])

        _, logs = self.io.read(WATCHER_LOG, None)

        assert json.loads(logs[0]) == event
        assert payload["airflow_exact_line"] == json.dumps(event)

    def test_a_line_sent_as_its_message_only_is_read_with_its_time_and_level(self):
        self._store(
            [
                _stored_entry(
                    "Polling the queue",
                    timestamp=timezone.datetime(2026, 12, 8, 9, 59),
                    severity=log_severity_pb2.WARNING,
                )
            ]
        )

        _, logs = self.io.read(WATCHER_LOG, None)

        assert json.loads(logs[0]) == {
            "timestamp": "2026-12-08T09:59:00Z",
            "level": "warning",
            "event": "Polling the queue",
            "trigger_id": 5,
        }

    def test_a_watchers_directory_is_read_as_one_log_per_file(self):
        jobless = "triggers/trigger_id=5/triggerer_job_id=0b6a51e4-6c8e-4a0d-9a43-4b4e8f3c2d11/trigger.log"
        self._store(
            [
                _stored_entry({"event": "c", "trigger_id": 5}, jobless),
                _stored_entry({"event": "b", "trigger_id": 5}),
                _stored_entry({"event": "a", "trigger_id": 5}, jobless),
            ]
        )

        sources, logs = self.io.read("triggers/trigger_id=5/", None)

        assert sources == [
            f"Reading remote log from Cloud Logging for {jobless}",
            f"Reading remote log from Cloud Logging for {WATCHER_LOG}",
        ]
        assert [[json.loads(line)["event"] for line in log.splitlines()] for log in logs] == [
            ["a", "c"],
            ["b"],
        ]
        request = self.client.list_log_entries.call_args.kwargs["request"]
        # The trailing slash keeps trigger 5's directory from matching trigger 50's.
        assert request.filter.splitlines()[2:] == [r'labels.log_path=~"^triggers/trigger_id=5/"']

    def test_a_watchers_directory_is_streamed_as_one_stream_per_file(self):
        jobless = "triggers/trigger_id=5/triggerer_job_id=0b6a51e4-6c8e-4a0d-9a43-4b4e8f3c2d11/trigger.log"
        self._store(
            [
                _stored_entry({"event": "c", "trigger_id": 5}, jobless),
                _stored_entry({"event": "b", "trigger_id": 5}),
                _stored_entry({"event": "a", "trigger_id": 5}, jobless),
            ]
        )

        sources, streams = self.io.stream("triggers/trigger_id=5/", None)

        assert sources == [
            f"Reading remote log from Cloud Logging for {jobless}",
            f"Reading remote log from Cloud Logging for {WATCHER_LOG}",
        ]
        assert all(isinstance(stream, GeneratorType) for stream in streams)
        assert [[json.loads(line)["event"] for line in stream] for stream in streams] == [
            ["a", "c"],
            ["b"],
        ]

    def test_stream_stops_at_the_newest_tail_lines(self):
        self._store(
            [_stored_entry({"event": "4", "trigger_id": 5}), _stored_entry({"event": "3", "trigger_id": 5})],
            [_stored_entry({"event": "2", "trigger_id": 5}), _stored_entry({"event": "1", "trigger_id": 5})],
            [_stored_entry({"event": "0", "trigger_id": 5})],
        )

        _, streams = self.io.stream(WATCHER_LOG, None, tail_lines=3)

        assert len(streams) == 1
        assert isinstance(streams[0], GeneratorType)
        assert [json.loads(line)["event"] for line in streams[0]] == ["2", "3", "4"]
        assert self.client.list_log_entries.call_args.kwargs["request"].page_size == 3
        # The page after the one holding the third line is not asked for.
        assert next(self.pages).entries[0].json_payload["event"] == "0"

    def test_stream_reads_multiple_pages_past_page_size(self):
        pages = [
            [_stored_entry({"event": str(i), "trigger_id": 5}) for i in range(start, start - 1000, -1)]
            for start in (4000, 3000, 2000, 1000)
        ]
        self._store(*pages)

        _, streams = self.io.stream(WATCHER_LOG, None, tail_lines=2500)

        assert len(streams) == 1
        assert isinstance(streams[0], GeneratorType)
        events = [json.loads(line)["event"] for line in streams[0]]
        assert events == [str(i) for i in range(1501, 4001)]
        assert self.client.list_log_entries.call_args.kwargs["request"].page_size == 1000
        # The page after the one holding the 2,500th line is not asked for.
        assert next(self.pages).entries[0].json_payload["event"] == "1000"

    @pytest.mark.parametrize(
        "tail_lines",
        [
            pytest.param(0, id="zero"),
            pytest.param(-1, id="negative"),
        ],
    )
    def test_stream_with_non_positive_tail_lines_reads_nothing(self, tail_lines):
        assert self.io.stream(WATCHER_LOG, None, tail_lines=tail_lines) == ([], [])
        self.client.list_log_entries.assert_not_called()

    def test_stream_without_tail_lines_reads_one_page(self):
        newest = [_stored_entry({"event": str(i), "trigger_id": 5}) for i in range(1000, 0, -1)]
        self._store(newest, [_stored_entry({"event": "0", "trigger_id": 5})])

        _, streams = self.io.stream(WATCHER_LOG, None)

        assert len(streams) == 1
        assert isinstance(streams[0], GeneratorType)
        events = [json.loads(line)["event"] for line in streams[0]]
        assert events == [str(i) for i in range(1, 1001)]
        assert self.client.list_log_entries.call_args.kwargs["request"].page_size == 1000
        assert next(self.pages).entries[0].json_payload["event"] == "0"

    def test_read_without_tail_lines_reads_one_page(self):
        newest = [_stored_entry({"event": str(i), "trigger_id": 5}) for i in range(1000, 0, -1)]
        self._store(newest, [_stored_entry({"event": "0", "trigger_id": 5})])

        _, logs = self.io.read(WATCHER_LOG, None)

        events = [json.loads(line)["event"] for line in logs[0].splitlines()]
        assert events == [str(i) for i in range(1, 1001)]
        assert self.client.list_log_entries.call_args.kwargs["request"].page_size == 1000
        assert next(self.pages).entries[0].json_payload["event"] == "0"

    @pytest.mark.parametrize("method_name", ["stream", "read"])
    def test_a_watcher_without_stored_lines_reads_nothing(self, method_name):
        self._store([])

        assert getattr(self.io, method_name)(WATCHER_LOG, None) == ([], [])

    @pytest.mark.parametrize(
        "relative_path",
        [
            "executor_callbacks/dag/run/cb",
            "dag_id=d/run_id=r/task_id=t/attempt=1.log.trigger.3.log",
            "triggers/trigger_id=5",
            "triggers/trigger_id=five/",
            'triggers/trigger_id=5/triggerer_job_id=3"/trigger.log',
        ],
    )
    def test_read_without_a_task_instance_finds_nothing_but_a_watchers_lines(self, relative_path):
        assert self.io.read(relative_path, None) == ([], None)
        assert self.io.stream(relative_path, None) == ([], [])
        self.client.list_log_entries.assert_not_called()


@pytest.mark.usefixtures("clean_cloud_logging_handlers")
@mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id")
@mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
def test_should_pass_message_to_client(mock_client, mock_get_creds_and_project_id):
    mock_get_creds_and_project_id.return_value = ("creds", "project_id")

    transport_type = mock.MagicMock()
    cloud_logging_task_handler = CloudLoggingTaskHandler(transport=transport_type, labels={"key": "value"})
    logger = logging.getLogger("logger")
    logger.setLevel(logging.INFO)
    logger.addHandler(cloud_logging_task_handler)

    logger.info("test-message")
    cloud_logging_task_handler.flush()

    transport_type.assert_called_once_with(mock_client.return_value, "airflow")
    transport_type.return_value.send.assert_called_once_with(
        mock.ANY, "test-message", labels={"key": "value"}, resource=Resource(type="global", labels={})
    )
    mock_client.assert_called_once_with(credentials="creds", client_info=mock.ANY, project="project_id")


@pytest.mark.usefixtures("clean_cloud_logging_handlers")
@mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id")
@mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
def test_should_use_configured_log_name(mock_client, mock_get_creds_and_project_id):
    import importlib

    from airflow import settings
    from airflow.config_templates import airflow_local_settings

    mock_get_creds_and_project_id.return_value = ("creds", "project_id")

    try:
        context_manager = nullcontext()
        with context_manager:
            with conf_vars(
                {
                    ("logging", "remote_logging"): "True",
                    ("logging", "remote_base_log_folder"): "stackdriver://host/path",
                }
            ):
                # Core still instantiates the deprecated classes for stackdriver://
                # (StackdriverRemoteLogIO on main, StackdriverTaskHandler on released cores).
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", AirflowProviderDeprecationWarning)
                    importlib.reload(airflow_local_settings)
                    settings.configure_logging()

                task_log = getattr(airflow_local_settings, "REMOTE_TASK_LOG", None)
                if task_log is not None:
                    # Airflow 3+ uses REMOTE_TASK_LOG instead of handler-based config
                    assert isinstance(task_log, CloudLoggingRemoteLogIO)
                    assert task_log.gcp_log_name == "path"
                    return

                # Older Airflow: stackdriver is wired as a logging handler
                logger = logging.getLogger("airflow.task")
                handler = logger.handlers[0]
                assert isinstance(handler, CloudLoggingTaskHandler)
    finally:
        importlib.reload(airflow_local_settings)
        settings.configure_logging()


@pytest.mark.db_test
class TestCloudLoggingHandlerTask:
    DAG_ID = "dag_for_testing_cloud_logging_task_handler"
    TASK_ID = "task_for_testing_cloud_logging_task_handler"

    @pytest.fixture(autouse=True)
    def task_instance(self, create_task_instance, clean_cloud_logging_handlers):
        self.ti = create_task_instance(
            dag_id=self.DAG_ID,
            task_id=self.TASK_ID,
            logical_date=timezone.datetime(2016, 1, 1),
            state=TaskInstanceState.RUNNING,
        )
        self.ti.try_number = 1
        self.ti.raw = False
        yield
        clear_db_runs()
        clear_db_dags()

    def _ti_id_labels(self) -> dict[str, str]:
        return {"ti_id": str(self.ti.id)} if AIRFLOW_V_3_4_PLUS else {}

    def _run_labels(self) -> dict[str, str]:
        if AIRFLOW_V_3_0_PLUS:
            return {"run_id": self.ti.run_id, "map_index": str(self.ti.map_index)}
        return {"execution_date": "2016-01-01T00:00:00+00:00"}

    def _run_label_conditions(self) -> list[str]:
        return [
            f'labels.{key}=~"^{re.escape(value)}$"' if key == "run_id" else f'labels.{key}="{value}"'
            for key, value in self._run_labels().items()
        ]

    def _expect_label_filter(self, *label_conditions: str) -> str:
        if not AIRFLOW_V_3_4_PLUS:
            return "\n".join(label_conditions)
        legacy_conditions = " AND ".join([*label_conditions, "NOT labels.ti_id:*"])
        return f'(labels.ti_id="{self.ti.id}" OR ({legacy_conditions}))'

    def _setup_handler(self, **handler_kwargs):
        self.transport_mock = mock.MagicMock()
        handler_kwargs = {"transport": self.transport_mock, **handler_kwargs}
        cloud_logging_task_handler = CloudLoggingTaskHandler(**handler_kwargs)
        self.logger = logging.getLogger("logger")
        self.logger.addHandler(cloud_logging_task_handler)
        return cloud_logging_task_handler

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    def test_should_set_labels(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        cloud_logging_task_handler = self._setup_handler()
        cloud_logging_task_handler.set_context(self.ti)

        self.logger.info("test-message")
        cloud_logging_task_handler.flush()

        labels = {
            "task_id": self.TASK_ID,
            "dag_id": self.DAG_ID,
            **self._run_labels(),
            "try_number": "1",
            **self._ti_id_labels(),
        }
        resource = Resource(type="global", labels={})
        self.transport_mock.return_value.send.assert_called_once_with(
            mock.ANY, "test-message", labels=labels, resource=resource
        )

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    def test_should_append_labels(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        cloud_logging_task_handler = self._setup_handler(
            labels={"product.googleapis.com/task_id": "test-value"},
        )
        cloud_logging_task_handler.set_context(self.ti)

        self.logger.info("test-message")
        cloud_logging_task_handler.flush()

        labels = {
            "task_id": self.TASK_ID,
            "dag_id": self.DAG_ID,
            **self._run_labels(),
            "try_number": "1",
            **self._ti_id_labels(),
            "product.googleapis.com/task_id": "test-value",
        }
        resource = Resource(type="global", labels={})
        self.transport_mock.return_value.send.assert_called_once_with(
            mock.ANY, "test-message", labels=labels, resource=resource
        )

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_should_read_logs_for_all_try(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.return_value.pages = iter(
            [_create_list_log_entries_response_mock(["MSG1", "MSG2"], None)]
        )
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        cloud_logging_task_handler = self._setup_handler()
        logs, metadata = cloud_logging_task_handler.read(self.ti)

        filter_str = (
            'resource.type="global"\n'
            'logName="projects/project_id/logs/airflow"\n'
            'labels.task_id="task_for_testing_cloud_logging_task_handler"\n'
            'labels.dag_id="dag_for_testing_cloud_logging_task_handler"\n'
            + "\n".join(self._run_label_conditions())
        )
        mock_client.return_value.list_log_entries.assert_called_once_with(
            request=ListLogEntriesRequest(
                resource_names=["projects/project_id"],
                filter=filter_str,
                order_by="timestamp asc",
                page_size=1000,
                page_token=None,
            )
        )
        assert logs == [(("default-hostname", "MSG1\nMSG2"),)]
        assert metadata == [{"end_of_log": True}]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_should_read_logs_for_task_with_quote(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.return_value.pages = iter(
            [_create_list_log_entries_response_mock(["MSG1", "MSG2"], None)]
        )
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        self.ti.task_id = 'K"OT'
        cloud_logging_task_handler = self._setup_handler()

        logs, metadata = cloud_logging_task_handler.read(self.ti)
        filter_str = (
            'resource.type="global"\n'
            'logName="projects/project_id/logs/airflow"\n'
            'labels.task_id="K\\"OT"\n'
            'labels.dag_id="dag_for_testing_cloud_logging_task_handler"\n'
            + "\n".join(self._run_label_conditions())
        )
        mock_client.return_value.list_log_entries.assert_called_once_with(
            request=ListLogEntriesRequest(
                resource_names=["projects/project_id"],
                filter=filter_str,
                order_by="timestamp asc",
                page_size=1000,
                page_token=None,
            )
        )
        assert logs == [(("default-hostname", "MSG1\nMSG2"),)]
        assert metadata == [{"end_of_log": True}]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_should_read_logs_for_single_try(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.return_value.pages = iter(
            [_create_list_log_entries_response_mock(["MSG1", "MSG2"], None)]
        )
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")
        cloud_logging_task_handler = self._setup_handler()

        logs, metadata = cloud_logging_task_handler.read(self.ti, 3)
        filter_str = (
            'resource.type="global"\n'
            'logName="projects/project_id/logs/airflow"\n'
            + self._expect_label_filter(
                'labels.task_id="task_for_testing_cloud_logging_task_handler"',
                'labels.dag_id="dag_for_testing_cloud_logging_task_handler"',
                *self._run_label_conditions(),
                'labels.try_number="3"',
            )
        )
        mock_client.return_value.list_log_entries.assert_called_once_with(
            request=ListLogEntriesRequest(
                resource_names=["projects/project_id"],
                filter=filter_str,
                order_by="timestamp asc",
                page_size=1000,
                page_token=None,
            )
        )
        assert logs == [(("default-hostname", "MSG1\nMSG2"),)]
        assert metadata == [{"end_of_log": True}]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_should_read_logs_with_pagination(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.side_effect = [
            mock.MagicMock(pages=iter([_create_list_log_entries_response_mock(["MSG1", "MSG2"], "TOKEN1")])),
            mock.MagicMock(pages=iter([_create_list_log_entries_response_mock(["MSG3", "MSG4"], None)])),
        ]
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")
        cloud_logging_task_handler = self._setup_handler()

        logs, metadata1 = cloud_logging_task_handler.read(self.ti, 3)
        filter_str = (
            'resource.type="global"\n'
            'logName="projects/project_id/logs/airflow"\n'
            + self._expect_label_filter(
                'labels.task_id="task_for_testing_cloud_logging_task_handler"',
                'labels.dag_id="dag_for_testing_cloud_logging_task_handler"',
                *self._run_label_conditions(),
                'labels.try_number="3"',
            )
        )
        mock_client.return_value.list_log_entries.assert_called_once_with(
            request=ListLogEntriesRequest(
                resource_names=["projects/project_id"],
                filter=filter_str,
                order_by="timestamp asc",
                page_size=1000,
                page_token=None,
            )
        )
        assert logs == [(("default-hostname", "MSG1\nMSG2"),)]
        assert metadata1 == [{"end_of_log": False, "next_page_token": "TOKEN1"}]

        mock_client.return_value.list_log_entries.return_value.next_page_token = None
        logs, metadata2 = cloud_logging_task_handler.read(self.ti, 3, metadata1[0])

        mock_client.return_value.list_log_entries.assert_called_with(
            request=ListLogEntriesRequest(
                resource_names=["projects/project_id"],
                filter=(
                    'resource.type="global"\n'
                    'logName="projects/project_id/logs/airflow"\n'
                    + self._expect_label_filter(
                        'labels.task_id="task_for_testing_cloud_logging_task_handler"',
                        'labels.dag_id="dag_for_testing_cloud_logging_task_handler"',
                        *self._run_label_conditions(),
                        'labels.try_number="3"',
                    )
                ),
                order_by="timestamp asc",
                page_size=1000,
                page_token="TOKEN1",
            )
        )
        assert logs == [(("default-hostname", "MSG3\nMSG4"),)]
        assert metadata2 == [{"end_of_log": True}]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_should_read_logs_with_download(self, mock_client, mock_get_creds_and_project_id):
        mock_client.return_value.list_log_entries.side_effect = [
            mock.MagicMock(pages=iter([_create_list_log_entries_response_mock(["MSG1", "MSG2"], "TOKEN1")])),
            mock.MagicMock(pages=iter([_create_list_log_entries_response_mock(["MSG3", "MSG4"], None)])),
        ]
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        cloud_logging_task_handler = self._setup_handler()
        logs, metadata1 = cloud_logging_task_handler.read(self.ti, 3, {"download_logs": True})

        assert logs == [(("default-hostname", "MSG1\nMSG2\nMSG3\nMSG4"),)]
        assert metadata1 == [{"end_of_log": True}]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_should_read_logs_with_custom_resources(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")
        resource = Resource(
            type="cloud_composer_environment",
            labels={
                "environment.name": "test-instance",
                "location": "europe-west-3",
                "project_id": "project_id",
            },
        )
        cloud_logging_task_handler = self._setup_handler(resource=resource)

        entry = mock.MagicMock(json_payload={"message": "TEXT"})
        page = mock.MagicMock(entries=[entry, entry], next_page_token=None)
        mock_client.return_value.list_log_entries.return_value.pages = iter([page])

        logs, metadata = cloud_logging_task_handler.read(self.ti)
        filter_str = (
            'resource.type="cloud_composer_environment"\n'
            'logName="projects/project_id/logs/airflow"\n'
            'resource.labels."environment.name"="test-instance"\n'
            'resource.labels.location="europe-west-3"\n'
            'resource.labels.project_id="project_id"\n'
            'labels.task_id="task_for_testing_cloud_logging_task_handler"\n'
            'labels.dag_id="dag_for_testing_cloud_logging_task_handler"\n'
            + "\n".join(self._run_label_conditions())
        )
        mock_client.return_value.list_log_entries.assert_called_once_with(
            request=ListLogEntriesRequest(
                resource_names=["projects/project_id"],
                filter=filter_str,
                order_by="timestamp asc",
                page_size=1000,
                page_token=None,
            )
        )
        assert logs == [(("default-hostname", "TEXT\nTEXT"),)]
        assert metadata == [{"end_of_log": True}]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    def test_should_use_credentials(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")

        cloud_logging_task_handler = CloudLoggingTaskHandler(gcp_key_path="KEY_PATH")
        client = cloud_logging_task_handler.io._client

        mock_get_creds_and_project_id.assert_called_once_with(
            disable_logging=True,
            key_path="KEY_PATH",
            scopes=frozenset(
                {
                    "https://www.googleapis.com/auth/logging.write",
                    "https://www.googleapis.com/auth/logging.read",
                }
            ),
        )
        mock_client.assert_called_once_with(credentials="creds", client_info=mock.ANY, project="project_id")
        assert mock_client.return_value == client

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_should_return_valid_external_url(self, mock_client, mock_get_creds_and_project_id, monkeypatch):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")
        monkeypatch.setenv("GOOGLE_CLOUD_HIGH_VALUE_COOKIE_DOMAIN", "googleapis.cn")

        cloud_logging_task_handler = CloudLoggingTaskHandler(gcp_key_path="KEY_PATH")
        url = cloud_logging_task_handler.get_external_log_url(self.ti, self.ti.try_number)

        parsed_url = urlsplit(url)
        parsed_qs = parse_qs(parsed_url.query)
        assert parsed_url.scheme == "https"
        assert parsed_url.netloc == "console.cloud.googleapis.cn"
        assert parsed_url.path == "/logs/viewer"
        assert {"project", "interval", "resource", "advancedFilter"} == set(parsed_qs.keys())
        assert "global" in parsed_qs["resource"]

        filter_params = parsed_qs["advancedFilter"][0].splitlines()
        expected_filter = [
            'resource.type="global"',
            'logName="projects/project_id/logs/airflow"',
            *self._expect_label_filter(
                f'labels.task_id="{self.ti.task_id}"',
                f'labels.dag_id="{self.DAG_ID}"',
                *self._run_label_conditions(),
                f'labels.try_number="{self.ti.try_number}"',
            ).splitlines(),
        ]
        assert set(expected_filter) == set(filter_params)


class TestCloudLoggingTaskHandlerExceptionHandling:
    """Cloud Logging failures must degrade gracefully, not leak internals."""

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_read_falls_back_when_cloud_logging_unavailable(
        self, mock_client, mock_get_creds_and_project_id, caplog
    ):
        """``read()`` must surface a user-facing message when Cloud Logging raises.

        Without a guard, a gRPC error from ``list_log_entries`` propagates as HTTP 500
        on the log viewer. The fix degrades gracefully and logs the full traceback for
        the operator.
        """
        from google.api_core import exceptions as gapi_exceptions

        mock_get_creds_and_project_id.return_value = ("creds", "project_id")
        mock_client.return_value.list_log_entries.side_effect = gapi_exceptions.ServiceUnavailable(
            "Stackdriver returned an internal error for project secret-project-id"
        )

        handler = CloudLoggingTaskHandler()
        ti = mock.MagicMock()
        ti.task_id = "t"
        ti.dag_id = "d"
        ti.try_number = 1
        ti.logical_date = mock.MagicMock(isoformat=lambda: "2020-01-01T00:00:00+00:00")
        ti.execution_date = ti.logical_date

        with caplog.at_level(logging.ERROR):
            logs, metadata = handler.read(ti, try_number=1)

        # The user-facing message must NOT include the project id / internal details.
        message = logs[0][0][1]
        assert "Cloud Logging is currently unavailable" in message
        assert "secret-project-id" not in message
        assert metadata == [{"end_of_log": True}]

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.LoggingServiceV2Client")
    def test_read_does_not_leak_internals_in_user_facing_message(
        self, mock_client, mock_get_creds_and_project_id
    ):
        """``read()`` must not propagate gRPC error details into user-visible messages.

        A ``PermissionDenied`` from ``list_log_entries`` typically carries the service
        account email + the missing IAM permission. The outer guard in ``read()`` must
        replace it with a generic message so an authenticated user sees no internal
        identifiers.
        """
        from google.api_core import exceptions as gapi_exceptions

        mock_get_creds_and_project_id.return_value = ("creds", "project_id")
        mock_client.return_value.list_log_entries.side_effect = gapi_exceptions.PermissionDenied(
            "service account 'sa@project.iam.gserviceaccount.com' lacks logging.logEntries.list"
        )

        handler = CloudLoggingTaskHandler()
        ti = mock.MagicMock()
        ti.task_id = "t"
        ti.dag_id = "d"
        ti.try_number = 1
        ti.logical_date = mock.MagicMock(isoformat=lambda: "2020-01-01T00:00:00+00:00")
        ti.execution_date = ti.logical_date

        logs, _ = handler.read(ti, try_number=1)

        message = logs[0][0][1]
        assert "Cloud Logging is currently unavailable" in message
        assert "sa@project.iam.gserviceaccount.com" not in message
        assert "logging.logEntries.list" not in message

    @mock.patch(
        "airflow.providers.google.cloud.log.cloud_logging_task_handler.get_credentials_and_project_id"
    )
    @mock.patch("airflow.providers.google.cloud.log.cloud_logging_task_handler.gcp_logging.Client")
    def test_close_does_not_build_unused_transport(self, mock_client, mock_get_creds_and_project_id):
        mock_get_creds_and_project_id.return_value = ("creds", "project_id")
        transport_cls = mock.create_autospec(BackgroundThreadTransport)
        handler = CloudLoggingTaskHandler(transport=transport_cls)

        handler.close()

        transport_cls.assert_not_called()

    def test_close_swallows_transport_flush_errors(self, capsys):
        """``close()`` must never raise — even when transport ``flush()`` fails."""
        handler = CloudLoggingTaskHandler()
        broken_transport = mock.MagicMock()
        broken_transport.flush.side_effect = RuntimeError("flush failed during shutdown")
        # ``transport`` is a cached_property on the slotted attrs class
        # ``CloudLoggingRemoteLogIO``; its value lives in a slot, not ``__dict__``, so
        # assign the attribute directly to pre-seed it without building a real transport.
        handler.io.transport = broken_transport

        # Must not raise.
        handler.close()

        # The failure is surfaced on stderr because the logging machinery may be shutting down.
        captured = capsys.readouterr()
        assert "transport flush failed" in captured.err
        assert "flush failed during shutdown" in captured.err
