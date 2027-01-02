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

import os
from pathlib import Path
from typing import TYPE_CHECKING
from unittest import mock

import pytest
from alibabacloud_oss_v2 import exceptions as oss_exceptions

from airflow.providers.alibaba.cloud.hooks.oss import OSSHook
from airflow.providers.alibaba.cloud.log.oss_task_handler import OSSRemoteLogIO, OSSTaskHandler
from airflow.providers.common.compat.sdk import timezone
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_runs

if TYPE_CHECKING:
    from tests_common.pytest_plugin import CreateTaskInstance, DagMaker

pytestmark = pytest.mark.db_test

OSS_TASK_HANDLER_STRING = "airflow.providers.alibaba.cloud.log.oss_task_handler.{}"
MOCK_OSS_CONN_ID = "mock_id"
MOCK_BUCKET_NAME = "mock_bucket_name"
MOCK_KEY = "mock_key"
MOCK_KEYS = ["mock_key1", "mock_key2", "mock_key3"]
MOCK_CONTENT = "mock_content"
MOCK_FILE_PATH = "mock_file_path"


class TestOSSRemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "remote_base_log_folder"): "oss://bucket/remote/log/location",
            ("logging", "delete_local_logs"): "True",
        }
    )
    def test_from_config(self):
        subject = OSSRemoteLogIO.from_config()

        assert subject.remote_base == "oss://bucket/remote/log/location"
        assert subject.base_log_folder == Path(os.path.expanduser("~/airflow/logs"))
        assert subject.delete_local_copy is True

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "remote_base_log_folder"): "oss://bucket/remote/log/location",
            ("logging", "delete_local_logs"): "False",
            ("logging", "remote_task_handler_kwargs"): '{"delete_local_copy": true, "max_bytes": 1024}',
        }
    )
    def test_from_config_applies_io_kwargs_and_filters_file_handler_kwargs(self):
        subject = OSSRemoteLogIO.from_config()

        assert subject.delete_local_copy is True
        assert not hasattr(subject, "max_bytes")

    @conf_vars({("logging", "remote_task_handler_kwargs"): '["not", "a", "dict"]'})
    def test_from_config_rejects_non_dict_remote_task_handler_kwargs(self):
        with pytest.raises(ValueError, match="remote_task_handler_kwargs"):
            OSSRemoteLogIO.from_config()

    def test_provider_registers_oss_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("oss")

        assert info is not None
        assert info.classpath == "airflow.providers.alibaba.cloud.log.oss_task_handler.OSSRemoteLogIO"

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
            ("logging", "remote_base_log_folder"): "oss://bucket/remote/log/location",
            ("logging", "remote_log_conn_id"): "oss_default",
        }
    )
    def test_resolve_remote_task_log_uses_provider_dispatch_not_local_settings(self, manager_classpath):
        factory = pytest.importorskip("airflow._shared.logging.factory")
        from airflow._shared.module_loading import import_string
        from airflow.configuration import conf

        with mock.patch.object(factory, "discover_remote_log_handler", autospec=True) as legacy_discover:
            remote_task_log, conn_id = factory.resolve_remote_task_log(
                conf=conf,
                providers_manager=import_string(manager_classpath)(),
                import_string=import_string,
            )

        assert isinstance(remote_task_log, OSSRemoteLogIO)
        assert remote_task_log.remote_base == "oss://bucket/remote/log/location"
        assert conn_id == "oss_default"
        legacy_discover.assert_not_called()


class TestOSSTaskHandler:
    def setup_method(self):
        self.base_log_folder = "local/airflow/logs/1.log"
        self.oss_log_folder = f"oss://{MOCK_BUCKET_NAME}/airflow/logs"
        self.oss_task_handler = OSSTaskHandler(self.base_log_folder, self.oss_log_folder)

    @pytest.fixture(autouse=True)
    def task_instance(self, create_task_instance: CreateTaskInstance, dag_maker: DagMaker):
        self.ti = ti = create_task_instance(
            dag_id="dag_for_testing_oss_task_handler",
            task_id="task_for_testing_oss_task_handler",
            logical_date=timezone.datetime(2020, 1, 1),
            state=TaskInstanceState.RUNNING,
        )
        ti.try_number = 1
        ti.raw = False
        dag_maker.session.merge(ti)
        dag_maker.session.commit()
        yield
        clear_db_runs()
        clear_db_dags()

    @mock.patch(OSS_TASK_HANDLER_STRING.format("conf.get"), autospec=True)
    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSHook"), autospec=True)
    def test_hook(self, mock_service, mock_conf_get):
        # Given
        mock_conf_get.return_value = "oss_default"

        # When
        self.oss_task_handler.io.hook

        # Then
        mock_conf_get.assert_called_once_with("logging", "REMOTE_LOG_CONN_ID")
        mock_service.assert_called_once_with(oss_conn_id="oss_default")

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.hook"), spec=OSSHook)
    def test_oss_log_exists(self, mock_service):
        self.oss_task_handler.io.oss_log_exists("1.log")
        mock_service.key_exist.assert_called_once_with(MOCK_BUCKET_NAME, "airflow/logs/1.log")

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.hook"), spec=OSSHook)
    def test_oss_read(self, mock_service):
        self.oss_task_handler.io.oss_read("1.log")
        mock_service.read_key.assert_called_once_with(MOCK_BUCKET_NAME, "airflow/logs/1.log")

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_log_exists"), autospec=True)
    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.hook"), spec=OSSHook)
    def test_oss_write_into_remote_existing_file_via_append(self, mock_service, mock_oss_log_exists):
        # Given
        mock_oss_log_exists.return_value = True
        mock_service.head_key.return_value.content_length = 1

        # When
        self.oss_task_handler.io.oss_write(MOCK_CONTENT, "1.log", append=True)

        # Then
        mock_service.head_key.assert_called_once_with(MOCK_BUCKET_NAME, "airflow/logs/1.log")
        mock_oss_log_exists.assert_called_once_with(mock.ANY, "1.log")
        mock_service.append_string.assert_called_once_with(
            MOCK_BUCKET_NAME, MOCK_CONTENT, "airflow/logs/1.log", 1
        )

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_log_exists"), autospec=True)
    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.hook"), spec=OSSHook)
    def test_oss_write_into_remote_non_existing_file_via_append(self, mock_service, mock_oss_log_exists):
        # Given
        mock_oss_log_exists.return_value = False

        # When
        self.oss_task_handler.io.oss_write(MOCK_CONTENT, "1.log", append=True)

        # Then
        mock_service.head_key.assert_not_called()
        mock_oss_log_exists.assert_called_once_with(mock.ANY, "1.log")
        mock_service.append_string.assert_called_once_with(
            MOCK_BUCKET_NAME, MOCK_CONTENT, "airflow/logs/1.log", 0
        )

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_log_exists"), autospec=True)
    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.hook"), spec=OSSHook)
    def test_oss_write_into_remote_existing_file_not_via_append(self, mock_service, mock_oss_log_exists):
        # Given
        mock_oss_log_exists.return_value = True

        # When
        self.oss_task_handler.io.oss_write(MOCK_CONTENT, "1.log", append=False)

        # Then
        mock_service.head_key.assert_not_called()
        mock_oss_log_exists.assert_not_called()
        mock_service.append_string.assert_called_once_with(
            MOCK_BUCKET_NAME, MOCK_CONTENT, "airflow/logs/1.log", 0
        )

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_log_exists"), autospec=True)
    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.hook"), spec=OSSHook)
    def test_oss_write_into_remote_non_existing_file_not_via_append(self, mock_service, mock_oss_log_exists):
        # Given
        mock_oss_log_exists.return_value = False

        # When
        self.oss_task_handler.io.oss_write(MOCK_CONTENT, "1.log", append=False)

        # Then
        mock_service.head_key.assert_not_called()
        mock_oss_log_exists.assert_not_called()
        mock_service.append_string.assert_called_once_with(
            MOCK_BUCKET_NAME, MOCK_CONTENT, "airflow/logs/1.log", 0
        )

    @pytest.mark.parametrize(
        ("delete_local_copy", "expected_existence_of_local_copy"),
        [(True, False), (False, True)],
    )
    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.hook"), spec=OSSHook)
    def test_close_with_delete_local_copy_conf(
        self,
        mock_service,
        tmp_path_factory,
        delete_local_copy,
        expected_existence_of_local_copy,
    ):
        local_log_path = str(tmp_path_factory.mktemp("local-oss-log-location"))
        with conf_vars({("logging", "delete_local_logs"): str(delete_local_copy)}):
            handler = OSSTaskHandler(local_log_path, self.oss_log_folder)

        handler.log.info("test")
        handler.set_context(self.ti)
        assert handler.upload_on_close

        handler.close()
        assert os.path.exists(handler.handler.baseFilename) == expected_existence_of_local_copy

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_write"), autospec=True)
    def test_upload_passes_relative_path_to_oss_write(self, mock_oss_write, tmp_path):
        """Test that upload() passes only the relative path to oss_write(), not the full OSS URI."""
        mock_oss_write.return_value = True
        log_dir = tmp_path / "dag_id=test" / "run_id=test" / "task_id=test"
        log_dir.mkdir(parents=True)
        log_file = log_dir / "attempt=1.log"
        log_file.write_text("test log content")

        handler = OSSTaskHandler(str(tmp_path), self.oss_log_folder)

        # Test with relative path
        relative_path = "dag_id=test/run_id=test/task_id=test/attempt=1.log"
        handler.io.upload(relative_path, self.ti)
        mock_oss_write.assert_called_once_with(mock.ANY, "test log content", relative_path)

        # Test with absolute path — should also pass relative portion
        mock_oss_write.reset_mock()
        handler.io.upload(str(log_file), self.ti)
        mock_oss_write.assert_called_once_with(mock.ANY, "test log content", relative_path)

    def test_filename_template_for_backward_compatibility(self):
        # filename_template arg support for running the latest provider on airflow 2
        OSSTaskHandler(self.base_log_folder, self.oss_log_folder, filename_template=None)

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_read"), autospec=True)
    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_log_exists"), autospec=True)
    def test_read_calls_oss_methods_via_io(self, mock_log_exists, mock_oss_read):
        mock_log_exists.return_value = True
        mock_oss_read.return_value = "mock log content"

        log, metadata = self.oss_task_handler._read(self.ti, self.ti.try_number)

        mock_log_exists.assert_called_once()
        mock_oss_read.assert_called_once()
        assert "mock log content" in log
        assert metadata == {"end_of_log": True}

    @mock.patch(OSS_TASK_HANDLER_STRING.format("OSSRemoteLogIO.oss_log_exists"), autospec=True)
    def test_read_falls_back_to_local_when_no_remote_log(self, mock_log_exists):
        mock_log_exists.return_value = False

        self.oss_task_handler._read(self.ti, self.ti.try_number)

        mock_log_exists.assert_called_once()


class _AccessDenied(oss_exceptions.BaseError):
    fmt = "AccessDenied"


def _refused(request_id, timestamp):
    denied = oss_exceptions.ServiceError(
        status_code=403,
        code="AccessDenied",
        message="You have no right to access this object.",
        request_id=request_id,
        ec="0026-00000001",
        timestamp=timestamp,
        request_target="GET http://oss/bucket/?list-type=2",
    )
    return oss_exceptions.OperationError(name="ListObjectsV2", error=denied)


class TestOSSRemoteLogIORead:
    STORED = {
        "airflow/logs/dag/1.log": "task\n",
        "airflow/logs/dag/1.log.trigger.4.log": "trigger on job 4\n",
        "airflow/logs/dag/1.log.trigger.7.log": "trigger on job 7\n",
        "airflow/logs/dag/10.log": "another try\n",
    }

    def _read_stored(self, tmp_path, stored, list_error=None):
        io = OSSRemoteLogIO(
            base_log_folder=tmp_path,
            remote_base=f"oss://{MOCK_BUCKET_NAME}/airflow/logs",
            delete_local_copy=False,
        )
        hook = mock.create_autospec(OSSHook, instance=True)
        hook.key_exist.side_effect = lambda bucket, key: key in stored
        hook.list_keys.side_effect = list_error or (
            lambda bucket, prefix: [k for k in reversed(stored) if k.startswith(prefix)]
        )
        hook.read_key.side_effect = lambda bucket, key: stored[key]
        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            return io.read("dag/1.log", None)

    def test_read_includes_the_trigger_logs_stored_beside_the_task_log(self, tmp_path):
        messages, logs = self._read_stored(tmp_path, self.STORED)

        assert messages == ["dag/1.log", "dag/1.log.trigger.4.log", "dag/1.log.trigger.7.log"]
        assert logs == ["task\n", "trigger on job 4\n", "trigger on job 7\n"]

    def test_read_reads_the_task_log_when_listing_fails(self, tmp_path):
        messages, logs = self._read_stored(tmp_path, self.STORED, list_error=_AccessDenied())

        assert messages == ["Could not list OSS objects under dag/1.log: AccessDenied", "dag/1.log"]
        assert logs == ["task\n"]

    def test_a_refused_listing_reads_the_same_on_every_read(self, tmp_path):
        # The request id and time change with every request: the UI sees an unchanged answer as nothing new.
        first, _ = self._read_stored(tmp_path, self.STORED, list_error=_refused("1", "2026-12-02 00:00:01"))
        second, _ = self._read_stored(tmp_path, self.STORED, list_error=_refused("2", "2026-12-02 00:00:06"))

        assert (
            first
            == second
            == [
                "Could not list OSS objects under dag/1.log: Http Status Code: 403, Error Code: AccessDenied, "
                "EC: 0026-00000001, You have no right to access this object.",
                "dag/1.log",
            ]
        )

    @pytest.mark.parametrize("list_error", [None, _AccessDenied()])
    def test_read_of_nothing_stored(self, tmp_path, list_error):
        _, logs = self._read_stored(tmp_path, {}, list_error=list_error)

        assert logs is None

    def test_read_raises_an_error_that_is_not_from_oss(self, tmp_path):
        with pytest.raises(ValueError, match="No auth_type"):
            self._read_stored(tmp_path, self.STORED, list_error=ValueError("No auth_type"))


class TestOSSRemoteLogIOReadFolder:
    STORED = {
        "airflow/logs/triggers/trigger_id=7/triggerer_job_id=3/trigger.log": "job 3\n",
        "airflow/logs/triggers/trigger_id=7/triggerer_job_id=4/trigger.log": "job 4\n",
        "airflow/logs/triggers/trigger_id=70/triggerer_job_id=3/trigger.log": "another trigger\n",
    }

    def _read_stored(self, tmp_path, path, list_error=None):
        io = OSSRemoteLogIO(
            base_log_folder=tmp_path,
            remote_base=f"oss://{MOCK_BUCKET_NAME}/airflow/logs",
            delete_local_copy=False,
        )
        hook = mock.create_autospec(OSSHook, instance=True)
        hook.key_exist.side_effect = lambda bucket, key: key in self.STORED
        hook.list_keys.side_effect = list_error or (
            lambda bucket, prefix: [k for k in reversed(self.STORED) if k.startswith(prefix)]
        )
        hook.read_key.side_effect = lambda bucket, key: self.STORED[key]
        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            return io.read(path, None)

    def test_read_of_a_folder_reads_every_object_under_it(self, tmp_path):
        messages, logs = self._read_stored(tmp_path, "triggers/trigger_id=7/")

        assert messages == [
            "triggers/trigger_id=7/triggerer_job_id=3/trigger.log",
            "triggers/trigger_id=7/triggerer_job_id=4/trigger.log",
        ]
        assert logs == ["job 3\n", "job 4\n"]

    def test_read_of_an_empty_folder(self, tmp_path):
        messages, logs = self._read_stored(tmp_path, "triggers/trigger_id=8/")

        assert messages == ["triggers/trigger_id=8/"]
        assert logs is None

    def test_a_refused_folder_listing_raises_the_same_error_on_every_read(self, tmp_path):
        errors = []
        for request_id, timestamp in (("1", "2026-12-02 00:00:01"), ("2", "2026-12-02 00:00:06")):
            with pytest.raises(RuntimeError) as error:
                self._read_stored(
                    tmp_path, "triggers/trigger_id=7/", list_error=_refused(request_id, timestamp)
                )
            errors.append(str(error.value))

        assert (
            errors[0]
            == errors[1]
            == "Could not list OSS objects under triggers/trigger_id=7/: Http Status Code: 403, "
            "Error Code: AccessDenied, EC: 0026-00000001, You have no right to access this object."
        )

    def test_upload_delete_local_copy_preserves_sibling_attempt_logs(self, tmp_path):
        """Uploading attempt=1.log with delete_local_copy=True must not delete sibling attempt=2.log."""
        attempt_dir = tmp_path / "dag" / "run" / "task"
        attempt_dir.mkdir(parents=True)
        attempt1 = attempt_dir / "attempt=1.log"
        attempt2 = attempt_dir / "attempt=2.log"
        attempt1.write_text("try 1")
        attempt2.write_text("try 2")

        subject = OSSRemoteLogIO(
            remote_base="oss://bucket/remote",
            base_log_folder=tmp_path,
            delete_local_copy=True,
        )
        with mock.patch.object(OSSRemoteLogIO, "oss_write", autospec=True, return_value=True):
            subject.upload(attempt1)

        assert not attempt1.exists()
        assert attempt2.exists()
        assert attempt2.read_text() == "try 2"

    def test_upload_delete_local_copy_removes_empty_parent_and_keeps_base_folder(self, tmp_path):
        """Empty nested attempt dirs are removed, while base_log_folder itself is never removed."""
        attempt_dir = tmp_path / "dag" / "run" / "task"
        attempt_dir.mkdir(parents=True)
        nested_log = attempt_dir / "attempt=1.log"
        nested_log.write_text("nested try 1")

        root_log = tmp_path / "attempt=1.log"
        root_log.write_text("root try 1")

        subject = OSSRemoteLogIO(
            remote_base="oss://bucket/remote",
            base_log_folder=tmp_path,
            delete_local_copy=True,
        )
        with mock.patch.object(OSSRemoteLogIO, "oss_write", autospec=True, return_value=True):
            subject.upload(nested_log)
            assert not nested_log.exists()
            assert not attempt_dir.exists()

            subject.upload(root_log)
            assert not root_log.exists()
            assert tmp_path.exists()


def _lines_of(text: str) -> list[str]:
    if not text:
        return []
    lines = text.split("\n")
    if text.endswith("\n"):
        lines.pop()
    return lines


def _text_from_stream(lines: list[str], original: str) -> str:
    text = "\n".join(lines)
    if original.endswith("\n"):
        return f"{text}\n"
    return text


def _object_body(content: str | bytes, chunk_size: int | None = None):
    data = content.encode() if isinstance(content, str) else content
    body = mock.Mock(spec=["iter_bytes", "close"])
    if chunk_size is None:
        chunks = [data] if data else []
    else:
        chunks = [data[i : i + chunk_size] for i in range(0, len(data), chunk_size)]
    body.iter_bytes.return_value = chunks
    return body


class TestOSSRemoteLogIOStream:
    STORED = {
        "airflow/logs/triggers/trigger_id=7/triggerer_job_id=3/rotated/trigger.000001.log": "part 1\n",
        "airflow/logs/triggers/trigger_id=7/triggerer_job_id=3/rotated/trigger.000002.log": "part 2a\npart 2b\n",
        "airflow/logs/triggers/trigger_id=7/triggerer_job_id=3/trigger.log": "live\n",
    }

    def _io_with_store(self, tmp_path, stored, list_error=None, chunk_size=None):
        io = OSSRemoteLogIO(
            base_log_folder=tmp_path,
            remote_base=f"oss://{MOCK_BUCKET_NAME}/airflow/logs",
            delete_local_copy=False,
        )
        hook = mock.create_autospec(OSSHook, instance=True)
        hook.key_exist.side_effect = lambda bucket, key: key in stored
        hook.list_keys.side_effect = list_error or (
            lambda bucket, prefix: [k for k in reversed(stored) if k.startswith(prefix)]
        )
        hook.read_key.side_effect = lambda bucket, key: stored[key]
        client = mock.Mock(spec=["get_object"])

        def get_object(request):
            result = mock.Mock(spec=["body"])
            result.body = _object_body(stored[request.key], chunk_size=chunk_size)
            return result

        client.get_object.side_effect = get_object
        hook._get_client.return_value = client
        return io, hook, client

    def test_stream_reads_each_object_only_when_its_lines_are_read(self, tmp_path):
        io, hook, client = self._io_with_store(tmp_path, self.STORED)
        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            sources, streams = io.stream("triggers/trigger_id=7/triggerer_job_id=3/", None)
            read_sources, logs = io.read("triggers/trigger_id=7/triggerer_job_id=3/", None)

            assert sources == [
                "triggers/trigger_id=7/triggerer_job_id=3/rotated/trigger.000001.log",
                "triggers/trigger_id=7/triggerer_job_id=3/rotated/trigger.000002.log",
                "triggers/trigger_id=7/triggerer_job_id=3/trigger.log",
            ]
            assert sources == read_sources
            client.get_object.assert_not_called()
            streamed = [list(stream) for stream in streams]
            assert streamed == [["part 1"], ["part 2a", "part 2b"], ["live"]]
            assert client.get_object.call_count == 3
            assert [_text_from_stream(lines, log) for lines, log in zip(streamed, logs, strict=True)] == logs

    def test_stream_does_not_fetch_later_objects_when_the_first_is_consumed(self, tmp_path):
        io, hook, client = self._io_with_store(tmp_path, self.STORED)
        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            _, streams = io.stream("triggers/trigger_id=7/triggerer_job_id=3/", None)
            assert list(streams[0]) == ["part 1"]
            assert client.get_object.call_count == 1

    def test_stream_of_nothing_stored(self, tmp_path):
        io, hook, client = self._io_with_store(tmp_path, {})
        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            sources, streams = io.stream("triggers/trigger_id=8/", None)
            read_sources, logs = io.read("triggers/trigger_id=8/", None)

        assert sources == ["triggers/trigger_id=8/"]
        assert sources == read_sources
        assert streams == []
        assert logs is None
        client.get_object.assert_not_called()

    def test_stream_names_a_failed_listing(self, tmp_path):
        stored = {"airflow/logs/dag/1.log": "task\n"}
        io, hook, client = self._io_with_store(tmp_path, stored, list_error=_AccessDenied())
        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            sources, streams = io.stream("dag/1.log", None)
            read_sources, logs = io.read("dag/1.log", None)

            assert sources == ["Could not list OSS objects under dag/1.log: AccessDenied", "dag/1.log"]
            assert sources == read_sources
            assert [list(stream) for stream in streams] == [["task"]]
            assert [_text_from_stream(["task"], logs[0])] == logs

    def test_a_refused_folder_listing_raises_the_same_error_on_every_stream(self, tmp_path):
        errors = []
        for request_id, timestamp in (("1", "2026-12-02 00:00:01"), ("2", "2026-12-02 00:00:06")):
            io, hook, _ = self._io_with_store(
                tmp_path, self.STORED, list_error=_refused(request_id, timestamp)
            )
            with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
                with pytest.raises(RuntimeError) as error:
                    io.stream("triggers/trigger_id=7/", None)
                errors.append(str(error.value))

        assert (
            errors[0]
            == errors[1]
            == "Could not list OSS objects under triggers/trigger_id=7/: Http Status Code: 403, "
            "Error Code: AccessDenied, EC: 0026-00000001, You have no right to access this object."
        )

    def test_stream_yields_an_error_line_when_the_object_cannot_be_read(self, tmp_path):
        stored = {
            "airflow/logs/dag/1.log": "task\n",
            "airflow/logs/dag/1.log.trigger.4.log": "trigger\n",
        }
        io, hook, client = self._io_with_store(tmp_path, stored)

        def get_object(request):
            if request.key.endswith("1.log"):
                raise RuntimeError("gone")
            result = mock.Mock(spec=["body"])
            result.body = _object_body(stored[request.key])
            return result

        client.get_object.side_effect = get_object

        def read_key(bucket, key):
            if key.endswith("1.log"):
                raise RuntimeError("gone")
            return stored[key]

        hook.read_key.side_effect = read_key

        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            _, streams = io.stream("dag/1.log", None)
            _, logs = io.read("dag/1.log", None)
            streamed = [list(stream) for stream in streams]

        assert streamed == [
            ["Could not read logs from airflow/logs/dag/1.log"],
            ["trigger"],
        ]
        assert logs[0] == "Could not read logs from airflow/logs/dag/1.log"
        assert _lines_of(logs[1]) == ["trigger"]

    def test_stream_keeps_multibyte_characters_intact_across_chunks(self, tmp_path):
        stored = {"airflow/logs/dag/1.log": "첫 번째 줄\n두 번째 줄\n"}
        io, hook, _ = self._io_with_store(tmp_path, stored, chunk_size=3)
        with mock.patch.object(OSSRemoteLogIO, "hook", new=hook):
            _, streams = io.stream("dag/1.log", None)
            assert list(streams[0]) == ["첫 번째 줄", "두 번째 줄"]
