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

import logging
import os
import tempfile
from pathlib import Path
from unittest import mock

import pytest
from hdfs import HdfsError

from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.providers.apache.hdfs.log.hdfs_task_handler import HdfsRemoteLogIO, HdfsTaskHandler
from airflow.providers.common.compat.sdk import timezone
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_runs

pytestmark = pytest.mark.db_test

DEFAULT_DATE = timezone.datetime(2020, 8, 10)


class TestHdfsRemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "remote_base_log_folder"): "hdfs://namenode/remote/log/location",
            ("logging", "delete_local_logs"): "True",
        }
    )
    def test_from_config(self):
        subject = HdfsRemoteLogIO.from_config()

        assert subject.remote_base == "/remote/log/location"
        assert subject.base_log_folder == Path(os.path.expanduser("~/airflow/logs"))
        assert subject.delete_local_copy is True

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "remote_base_log_folder"): "hdfs://namenode/remote/log/location",
            ("logging", "delete_local_logs"): "False",
            ("logging", "remote_task_handler_kwargs"): '{"delete_local_copy": true, "max_bytes": 1024}',
        }
    )
    def test_from_config_applies_io_kwargs_and_filters_file_handler_kwargs(self):
        subject = HdfsRemoteLogIO.from_config()

        assert subject.delete_local_copy is True
        assert not hasattr(subject, "max_bytes")

    @conf_vars({("logging", "remote_task_handler_kwargs"): '["not", "a", "dict"]'})
    def test_from_config_rejects_non_dict_remote_task_handler_kwargs(self):
        with pytest.raises(ValueError, match="remote_task_handler_kwargs"):
            HdfsRemoteLogIO.from_config()

    def test_provider_registers_hdfs_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("hdfs")

        assert info is not None
        assert info.classpath == "airflow.providers.apache.hdfs.log.hdfs_task_handler.HdfsRemoteLogIO"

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
            ("logging", "remote_base_log_folder"): "hdfs://namenode/remote/log/location",
            ("logging", "remote_log_conn_id"): "webhdfs_default",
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

        assert isinstance(remote_task_log, HdfsRemoteLogIO)
        assert remote_task_log.remote_base == "/remote/log/location"
        assert conn_id == "webhdfs_default"
        legacy_discover.assert_not_called()


@pytest.fixture
def hdfs_hook():
    hook = mock.create_autospec(WebHDFSHook, instance=True)
    with mock.patch.object(HdfsRemoteLogIO, "hook", new=hook):
        yield hook


class TestHdfsTaskHandler:
    @pytest.fixture(autouse=True)
    def ti(self, create_task_instance, create_log_template):
        create_log_template("{try_number}.log")
        ti = create_task_instance(
            dag_id="dag_for_testing_hdfs_task_handler",
            task_id="task_for_testing_hdfs_log_handler",
            logical_date=DEFAULT_DATE,
            start_date=DEFAULT_DATE,
            dagrun_state=TaskInstanceState.RUNNING,
            state=TaskInstanceState.RUNNING,
        )
        ti.try_number = 1
        ti.hostname = "localhost"
        ti.raw = False
        yield ti
        clear_db_runs()
        clear_db_dags()

    def setup_method(self):
        self.hdfs_log_folder = "hdfs://namenode/remote/log/location"
        self.remote_log_location = "remote/log/location/1.log"
        self.local_log_location = str(Path(tempfile.gettempdir()) / "local/log/location")
        self.hdfs_task_handler = HdfsTaskHandler(
            base_log_folder=self.local_log_location,
            hdfs_log_folder=self.hdfs_log_folder,
            delete_local_copy=True,
        )

    def test_hook(self):
        assert isinstance(self.hdfs_task_handler.io.hook, WebHDFSHook)

    def test_set_context_raw(self, ti):
        ti.raw = True
        mock_open = mock.mock_open()
        with mock.patch("airflow.providers.apache.hdfs.log.hdfs_task_handler.open", mock_open):
            self.hdfs_task_handler.set_context(ti)

        assert self.hdfs_task_handler.upload_on_close is False
        mock_open.assert_not_called()

    def test_set_context_not_raw(self, ti):
        mock_open = mock.mock_open()
        with mock.patch("airflow.providers.apache.hdfs.log.hdfs_task_handler.open", mock_open):
            self.hdfs_task_handler.io.upload = mock.create_autospec(self.hdfs_task_handler.io.upload)
            self.hdfs_task_handler.set_context(ti)

        assert self.hdfs_task_handler.upload_on_close is True
        mock_open.assert_called_once_with(self.hdfs_task_handler.handler.baseFilename, "w")
        mock_open().write.assert_not_called()

    def test_hdfs_read(self, hdfs_hook):
        expected_file_path = os.path.join(self.hdfs_task_handler.io.remote_base, "1.log")
        hdfs_hook.get_conn.return_value.list.return_value = [("1.log", {"type": "FILE"})]
        hdfs_hook.read_file.return_value = b"mock_content"
        dummy_ti = "dummy_ti"
        messages, logs = self.hdfs_task_handler.io.read("1.log", dummy_ti)
        hdfs_hook.get_conn.return_value.list.assert_called_once_with(
            self.hdfs_task_handler.io.remote_base, status=True
        )
        hdfs_hook.read_file.assert_called_once_with(expected_file_path)
        assert messages == [expected_file_path]
        assert logs == ["mock_content"]

    def test_hdfs_read_not_exists(self, hdfs_hook):
        hdfs_hook.get_conn.return_value.list.return_value = [("10.log", {"type": "FILE"})]
        dummy_ti = "dummy_ti"
        messages, logs = self.hdfs_task_handler.io.read("1.log", dummy_ti)
        hdfs_hook.read_file.assert_not_called()
        assert messages == [f"No logs found on hdfs for ti={dummy_ti}"]
        assert logs == []

    def test_hdfs_read_of_a_directory_reads_the_files_in_its_subdirectories(self, hdfs_hook):
        # An asset watcher's directory on one triggerer: the older parts of its log are in "rotated".
        job_dir = os.path.join(self.hdfs_task_handler.io.remote_base, "triggers", "w")
        listing = {
            job_dir: [("trigger.log", {"type": "FILE"}), ("rotated", {"type": "DIRECTORY"})],
            os.path.join(job_dir, "rotated"): [("trigger.000001.log", {"type": "FILE"})],
        }
        stored = {"trigger.000001.log": b"older", "trigger.log": b"newest"}
        hdfs_hook.check_for_path.side_effect = lambda path: path in listing
        hdfs_hook.get_conn.return_value.list.side_effect = lambda path, status: listing[path]
        hdfs_hook.read_file.side_effect = lambda path: stored[os.path.basename(path)]

        messages, logs = self.hdfs_task_handler.io.read("triggers/w/", "dummy_ti")

        assert messages == [
            os.path.join(job_dir, "rotated", "trigger.000001.log"),
            os.path.join(job_dir, "trigger.log"),
        ]
        assert logs == ["older", "newest"]

    def test_hdfs_read_includes_the_trigger_logs_stored_beside_the_task_log(self, hdfs_hook):
        stored = {"1.log": b"task", "1.log.trigger.4.log": b"trigger on job 4", "10.log": b"another try"}
        hdfs_hook.get_conn.return_value.list.return_value = [
            (name, {"type": "FILE"}) for name in reversed(stored)
        ]
        hdfs_hook.read_file.side_effect = lambda path: stored[os.path.basename(path)]

        messages, logs = self.hdfs_task_handler.io.read("1.log", "dummy_ti")

        remote_base = self.hdfs_task_handler.io.remote_base
        assert messages == [
            os.path.join(remote_base, "1.log"),
            os.path.join(remote_base, "1.log.trigger.4.log"),
        ]
        assert logs == ["task", "trigger on job 4"]

    def test_hdfs_read_skips_a_temp_file_left_by_an_interrupted_overwrite(self, hdfs_hook):
        stored = {"1.log": b"task", "1.log.temp-1796501141636844": b"partial copy of task"}
        hdfs_hook.get_conn.return_value.list.return_value = [(name, {"type": "FILE"}) for name in stored]
        hdfs_hook.read_file.side_effect = lambda path: stored[os.path.basename(path)]

        messages, logs = self.hdfs_task_handler.io.read("1.log", "dummy_ti")

        assert messages == [os.path.join(self.hdfs_task_handler.io.remote_base, "1.log")]
        assert logs == ["task"]

    def test_hdfs_read_when_the_directory_does_not_exist(self, hdfs_hook):
        hdfs_hook.get_conn.return_value.list.side_effect = HdfsError(
            "File does not exist", exception="FileNotFoundException"
        )
        hdfs_hook.check_for_path.return_value = False

        messages, logs = self.hdfs_task_handler.io.read("1.log", "dummy_ti")

        hdfs_hook.read_file.assert_not_called()
        assert messages == ["No logs found on hdfs for ti=dummy_ti"]
        assert logs == []

    @pytest.mark.parametrize(
        ("file_exists", "expected_logs", "no_logs"),
        [(True, ["task"], []), (False, [], ["No logs found on hdfs for ti=dummy_ti"])],
    )
    def test_hdfs_read_when_an_existing_directory_cannot_be_listed(
        self, hdfs_hook, file_exists, expected_logs, no_logs
    ):
        # Such as a permission denied, or a standby namenode: the task log is still read by its exact name.
        file_path = os.path.join(self.hdfs_task_handler.io.remote_base, "1.log")
        hdfs_hook.get_conn.return_value.list.side_effect = HdfsError(
            "Permission denied", exception="AccessControlException"
        )
        hdfs_hook.check_for_path.return_value = file_exists
        hdfs_hook.read_file.return_value = b"task"

        messages, logs = self.hdfs_task_handler.io.read("1.log", "dummy_ti")

        # No more requests than when listing works: only the exact name is looked for.
        hdfs_hook.check_for_path.assert_called_once_with(file_path)
        directory = os.path.dirname(file_path)
        found = [file_path] if file_exists else []
        assert messages == [f"Could not list HDFS directory {directory}: Permission denied", *found, *no_logs]
        assert logs == expected_logs

    def test_hdfs_read_of_a_directory_that_does_not_exist_finds_no_logs(self, hdfs_hook):
        hdfs_hook.check_for_path.return_value = False
        hdfs_hook.get_conn.return_value.list.side_effect = HdfsError("File does not exist")

        messages, logs = self.hdfs_task_handler.io.read("triggers/w/", "dummy_ti")

        assert messages == ["No logs found on hdfs for ti=dummy_ti"]
        assert logs == []

    @staticmethod
    def _chunk_reader(content: bytes, chunk_size: int | None = None):
        reader = mock.MagicMock(spec=["__enter__", "__exit__"])
        if chunk_size is None:
            chunks = [content] if content else []
        else:
            chunks = [content[i : i + chunk_size] for i in range(0, len(content), chunk_size)]
        reader.__enter__.return_value = chunks
        reader.__exit__.return_value = False
        return reader

    @staticmethod
    def _text_from_stream(lines: list[str], original: str) -> str:
        text = "\n".join(lines)
        if original.endswith("\n"):
            return f"{text}\n"
        return text

    def test_hdfs_stream_reads_each_file_only_when_its_lines_are_read(self, hdfs_hook):
        stored = {"1.log": b"task\nline 2\n", "1.log.trigger.4.log": b"trigger on job 4\n"}
        hdfs_hook.get_conn.return_value.list.return_value = [
            (name, {"type": "FILE"}) for name in reversed(stored)
        ]
        hdfs_hook.get_conn.return_value.read.side_effect = lambda path, chunk_size: self._chunk_reader(
            stored[os.path.basename(path)]
        )
        hdfs_hook.read_file.side_effect = lambda path: stored[os.path.basename(path)]

        messages, streams = self.hdfs_task_handler.io.stream("1.log", "dummy_ti")
        read_messages, logs = self.hdfs_task_handler.io.read("1.log", "dummy_ti")

        remote_base = self.hdfs_task_handler.io.remote_base
        assert messages == [
            os.path.join(remote_base, "1.log"),
            os.path.join(remote_base, "1.log.trigger.4.log"),
        ]
        assert messages == read_messages
        hdfs_hook.get_conn.return_value.read.assert_not_called()
        streamed = [list(stream) for stream in streams]
        assert streamed == [["task", "line 2"], ["trigger on job 4"]]
        assert hdfs_hook.get_conn.return_value.read.call_count == 2
        assert [self._text_from_stream(lines, log) for lines, log in zip(streamed, logs, strict=True)] == logs

    def test_hdfs_stream_does_not_fetch_later_files_when_the_first_is_consumed(self, hdfs_hook):
        stored = {"1.log": b"task\n", "1.log.trigger.4.log": b"trigger\n"}
        hdfs_hook.get_conn.return_value.list.return_value = [(name, {"type": "FILE"}) for name in stored]
        hdfs_hook.get_conn.return_value.read.side_effect = lambda path, chunk_size: self._chunk_reader(
            stored[os.path.basename(path)]
        )

        _, streams = self.hdfs_task_handler.io.stream("1.log", "dummy_ti")

        assert list(streams[0]) == ["task"]
        hdfs_hook.get_conn.return_value.read.assert_called_once()

    def test_hdfs_stream_of_a_directory_reads_the_files_in_sorted_order(self, hdfs_hook):
        job_dir = os.path.join(self.hdfs_task_handler.io.remote_base, "triggers", "w")
        listing = {
            job_dir: [("trigger.log", {"type": "FILE"}), ("rotated", {"type": "DIRECTORY"})],
            os.path.join(job_dir, "rotated"): [
                ("trigger.000001.log", {"type": "FILE"}),
                ("trigger.000002.log", {"type": "FILE"}),
            ],
        }
        stored = {
            "trigger.000001.log": b"part 1\n",
            "trigger.000002.log": b"part 2a\npart 2b\n",
            "trigger.log": b"live\n",
        }
        hdfs_hook.check_for_path.side_effect = lambda path: path in listing
        hdfs_hook.get_conn.return_value.list.side_effect = lambda path, status: listing[path]
        hdfs_hook.get_conn.return_value.read.side_effect = lambda path, chunk_size: self._chunk_reader(
            stored[os.path.basename(path)]
        )
        hdfs_hook.read_file.side_effect = lambda path: stored[os.path.basename(path)]

        messages, streams = self.hdfs_task_handler.io.stream("triggers/w/", "dummy_ti")
        _, logs = self.hdfs_task_handler.io.read("triggers/w/", "dummy_ti")

        assert messages == [
            os.path.join(job_dir, "rotated", "trigger.000001.log"),
            os.path.join(job_dir, "rotated", "trigger.000002.log"),
            os.path.join(job_dir, "trigger.log"),
        ]
        hdfs_hook.get_conn.return_value.read.assert_not_called()
        streamed = [list(stream) for stream in streams]
        assert streamed == [["part 1"], ["part 2a", "part 2b"], ["live"]]
        assert [self._text_from_stream(lines, log) for lines, log in zip(streamed, logs, strict=True)] == logs

    def test_hdfs_stream_skips_a_temp_file_left_by_an_interrupted_overwrite(self, hdfs_hook):
        stored = {"1.log": b"task\n", "1.log.temp-1796501141636844": b"partial copy of task\n"}
        hdfs_hook.get_conn.return_value.list.return_value = [(name, {"type": "FILE"}) for name in stored]
        hdfs_hook.get_conn.return_value.read.side_effect = lambda path, chunk_size: self._chunk_reader(
            stored[os.path.basename(path)]
        )

        messages, streams = self.hdfs_task_handler.io.stream("1.log", "dummy_ti")

        assert messages == [os.path.join(self.hdfs_task_handler.io.remote_base, "1.log")]
        assert [list(stream) for stream in streams] == [["task"]]

    def test_hdfs_stream_yields_an_error_line_when_a_file_cannot_be_opened(self, hdfs_hook, caplog):
        file_path = os.path.join(self.hdfs_task_handler.io.remote_base, "1.log")
        hdfs_hook.get_conn.return_value.list.return_value = [("1.log", {"type": "FILE"})]
        hdfs_hook.get_conn.return_value.read.side_effect = HdfsError("Permission denied")
        hdfs_hook.read_file.side_effect = HdfsError("Permission denied")

        _, streams = self.hdfs_task_handler.io.stream("1.log", "dummy_ti")

        with caplog.at_level(logging.ERROR):
            lines = list(streams[0])

        assert len(lines) == 1
        assert lines[0].startswith("Could not read logs from ")
        assert file_path in lines[0]
        assert "Permission denied" in lines[0]
        errors = [record for record in caplog.records if record.levelno == logging.ERROR]
        assert len(errors) == 1
        assert errors[0].getMessage() == f"Could not read logs from {file_path}"
        with pytest.raises(HdfsError, match="Permission denied"):
            self.hdfs_task_handler.io.read("1.log", "dummy_ti")

    def test_hdfs_stream_yields_earlier_lines_and_an_error_when_a_read_fails_partway(self, hdfs_hook):
        first_path = os.path.join(self.hdfs_task_handler.io.remote_base, "1.log")
        error = HdfsError("connection reset")

        def failing_chunks():
            yield b"task\nline 2\n"
            raise error

        def read(path, chunk_size):
            if os.path.basename(path) == "1.log":
                reader = mock.MagicMock(spec=["__enter__", "__exit__"])
                reader.__enter__.return_value = failing_chunks()
                reader.__exit__.return_value = False
                return reader
            return self._chunk_reader(b"trigger\n")

        hdfs_hook.get_conn.return_value.list.return_value = [
            ("1.log", {"type": "FILE"}),
            ("1.log.trigger.4.log", {"type": "FILE"}),
        ]
        hdfs_hook.get_conn.return_value.read.side_effect = read

        _, streams = self.hdfs_task_handler.io.stream("1.log", "dummy_ti")

        assert list(streams[0]) == [
            "task",
            "line 2",
            f"Could not read logs from {first_path}: {error}",
        ]
        assert list(streams[1]) == ["trigger"]

    def test_hdfs_stream_keeps_multibyte_characters_intact_across_chunks(self, hdfs_hook):
        log = "첫 번째 줄\n두 번째 줄\n".encode()
        hdfs_hook.get_conn.return_value.list.return_value = [("1.log", {"type": "FILE"})]
        hdfs_hook.get_conn.return_value.read.side_effect = lambda path, chunk_size: self._chunk_reader(
            log, chunk_size=3
        )

        _, streams = self.hdfs_task_handler.io.stream("1.log", "dummy_ti")

        assert list(streams[0]) == ["첫 번째 줄", "두 번째 줄"]

    def test_hdfs_stream_of_nothing_stored(self, hdfs_hook):
        hdfs_hook.check_for_path.return_value = False

        messages, streams = self.hdfs_task_handler.io.stream("triggers/w/", "dummy_ti")
        read_messages, logs = self.hdfs_task_handler.io.read("triggers/w/", "dummy_ti")

        assert messages == ["No logs found on hdfs for ti=dummy_ti"]
        assert messages == read_messages
        assert streams == []
        assert logs == []
        hdfs_hook.get_conn.return_value.read.assert_not_called()

    @pytest.mark.parametrize(
        ("file_exists", "expected_paths"),
        [(True, ["1.log"]), (False, [])],
    )
    def test_hdfs_stream_when_an_existing_directory_cannot_be_listed(
        self, hdfs_hook, file_exists, expected_paths
    ):
        file_path = os.path.join(self.hdfs_task_handler.io.remote_base, "1.log")
        hdfs_hook.get_conn.return_value.list.side_effect = HdfsError(
            "Permission denied", exception="AccessControlException"
        )
        hdfs_hook.check_for_path.return_value = file_exists
        hdfs_hook.get_conn.return_value.read.side_effect = lambda path, chunk_size: self._chunk_reader(
            b"task\n"
        )
        hdfs_hook.read_file.return_value = b"task\n"

        messages, streams = self.hdfs_task_handler.io.stream("1.log", "dummy_ti")
        read_messages, logs = self.hdfs_task_handler.io.read("1.log", "dummy_ti")

        directory = os.path.dirname(file_path)
        found = [file_path] if file_exists else []
        no_logs = [] if file_exists else ["No logs found on hdfs for ti=dummy_ti"]
        assert messages == [f"Could not list HDFS directory {directory}: Permission denied", *found, *no_logs]
        assert messages == read_messages
        assert [list(stream) for stream in streams] == ([["task"]] if file_exists else [])
        assert logs == (["task\n"] if file_exists else [])
        assert expected_paths == (["1.log"] if file_exists else [])

    def test_upload_absolute_path(self, ti):
        base_path = Path(self.local_log_location)
        base_path.mkdir(parents=True, exist_ok=True)
        test_file = base_path / "test.log"
        test_file.write_text("log content")
        absolute_path = str(test_file.resolve())
        relative_path = test_file.relative_to(base_path)
        expected_remote_loc = os.path.join(self.hdfs_task_handler.io.remote_base, str(relative_path))

        self.hdfs_task_handler.io.hook = mock.MagicMock(spec=WebHDFSHook)
        self.hdfs_task_handler.io.upload(absolute_path, ti)
        self.hdfs_task_handler.io.hook.load_file.assert_called_once_with(test_file, expected_remote_loc)
        assert not test_file.exists()

    def test_upload_relative_path(self, ti):
        base_path = Path(self.local_log_location)
        base_path.mkdir(parents=True, exist_ok=True)
        test_file = base_path / "relative.log"
        test_file.write_text("relative log content")
        relative_path = "relative.log"
        expected_remote_loc = os.path.join(self.hdfs_task_handler.io.remote_base, relative_path)
        self.hdfs_task_handler.io.hook = mock.MagicMock(spec=WebHDFSHook)
        self.hdfs_task_handler.io.upload(relative_path, ti)
        self.hdfs_task_handler.io.hook.load_file.assert_called_once_with(test_file, expected_remote_loc)
        assert not test_file.exists()

    def test_close_uploads_once(self, ti):
        self.hdfs_task_handler.set_context(ti)
        self.hdfs_task_handler.io.upload = mock.create_autospec(self.hdfs_task_handler.io.upload)
        self.hdfs_task_handler.close()
        self.hdfs_task_handler.io.upload.assert_called_once_with(self.hdfs_task_handler.log_relative_path, ti)

        self.hdfs_task_handler.io.upload.reset_mock()
        self.hdfs_task_handler.close()
        self.hdfs_task_handler.io.upload.assert_not_called()

    def test_read_remote_logs_found(self, ti):
        self.hdfs_task_handler._render_filename = lambda ti, try_number: "dummy.log"
        self.hdfs_task_handler.io.read = mock.create_autospec(
            self.hdfs_task_handler.io.read, return_value=([], ["dummy log"])
        )
        messages, logs = self.hdfs_task_handler._read_remote_logs(ti, try_number=1)
        assert messages == []
        assert logs == ["dummy log"]

    def test_read_remote_logs_not_found(self, ti):
        self.hdfs_task_handler._render_filename = lambda ti, try_number: "dummy.log"
        self.hdfs_task_handler.io.read = mock.create_autospec(
            self.hdfs_task_handler.io.read, return_value=([f"No logs found on hdfs for ti={ti}"], [])
        )
        messages, logs = self.hdfs_task_handler._read_remote_logs(ti, try_number=1)
        assert messages == [f"No logs found on hdfs for ti={ti}"]
        assert logs == []

    @pytest.mark.parametrize(
        ("delete_local_copy", "expected_existence_of_local_copy"),
        [(True, False), (False, True)],
    )
    def test_close_with_delete_local_logs_conf(
        self, ti, tmp_path_factory, delete_local_copy, expected_existence_of_local_copy
    ):
        local_log_dir = tmp_path_factory.mktemp("local-hdfs-log-location")
        local_log_file = local_log_dir / "1.log"
        local_log_file.write_text("test")
        with conf_vars({("logging", "delete_local_logs"): str(delete_local_copy)}):
            handler = HdfsTaskHandler(
                base_log_folder=str(local_log_dir),
                hdfs_log_folder=self.hdfs_log_folder,
                delete_local_copy=delete_local_copy,
            )
        handler.log.info("test")
        handler.local_base = local_log_dir
        with mock.patch.object(handler.io, "hook", autospec=True) as mock_hook:
            mock_hook.load_file.return_value = None
            handler.set_context(ti)
            assert handler.upload_on_close
            handler.close()
        assert os.path.exists(handler.handler.baseFilename) == expected_existence_of_local_copy


def test_upload_delete_local_copy_preserves_sibling_attempt_logs(tmp_path):
    """Uploading attempt=1.log with delete_local_copy=True must not delete sibling attempt=2.log."""
    attempt_dir = tmp_path / "dag" / "run" / "task"
    attempt_dir.mkdir(parents=True)
    attempt1 = attempt_dir / "attempt=1.log"
    attempt2 = attempt_dir / "attempt=2.log"
    attempt1.write_text("try 1")
    attempt2.write_text("try 2")

    hook_mock = mock.create_autospec(WebHDFSHook, instance=True)
    subject = HdfsRemoteLogIO(
        remote_base="/remote/logs",
        base_log_folder=tmp_path,
        delete_local_copy=True,
    )
    with mock.patch.object(HdfsRemoteLogIO, "hook", new=hook_mock):
        subject.upload(attempt1)

    assert not attempt1.exists()
    assert attempt2.exists()
    assert attempt2.read_text() == "try 2"


def test_upload_delete_local_copy_removes_empty_parent_and_keeps_base_folder(tmp_path):
    """Empty nested attempt dirs are removed, while base_log_folder itself is never removed."""
    attempt_dir = tmp_path / "dag" / "run" / "task"
    attempt_dir.mkdir(parents=True)
    nested_log = attempt_dir / "attempt=1.log"
    nested_log.write_text("nested try 1")

    root_log = tmp_path / "attempt=1.log"
    root_log.write_text("root try 1")

    hook_mock = mock.create_autospec(WebHDFSHook, instance=True)
    subject = HdfsRemoteLogIO(
        remote_base="/remote/logs",
        base_log_folder=tmp_path,
        delete_local_copy=True,
    )
    with mock.patch.object(HdfsRemoteLogIO, "hook", new=hook_mock):
        subject.upload(nested_log)
        assert not nested_log.exists()
        assert not attempt_dir.exists()

        subject.upload(root_log)
        assert not root_log.exists()
        assert tmp_path.exists()
