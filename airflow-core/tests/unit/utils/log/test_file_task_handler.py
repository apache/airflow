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

from functools import cached_property
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from airflow.utils.log.file_task_handler import FileTaskHandler, fetch_logs_from_service
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.file_task_handler import convert_list_to_stream, extract_events


class TestFileTaskHandlerLogServer:
    """Tests for _read_from_logs_server 404 handling."""

    def setup_method(self):
        self.handler = FileTaskHandler(base_log_folder="/tmp/test_logs")

        self.ti = MagicMock()
        self.ti.hostname = "worker-1"
        self.ti.triggerer_job = None
        self.ti.task = None

    @patch("airflow.utils.log.file_task_handler.fetch_logs_from_service")
    @patch.object(FileTaskHandler, "_get_log_retrieval_url")
    @patch.object(FileTaskHandler, "_read_from_local")
    def test_404_falls_back_to_local_when_available(self, mock_read_local, mock_get_url, mock_fetch):
        """When log server returns 404 and local logs exist, use local logs."""
        mock_get_url.return_value = ("http://worker-1/log", "dag/run/task/1.log")

        mock_response = MagicMock()
        mock_response.status_code = 404
        mock_fetch.return_value = mock_response

        mock_stream = MagicMock()
        mock_read_local.return_value = (["/tmp/test_logs/dag/run/task/1.log"], [mock_stream])

        sources, streams = self.handler._read_from_logs_server(self.ti, "dag/run/task/1.log")

        assert sources == ["/tmp/test_logs/dag/run/task/1.log"]
        assert streams == [mock_stream]
        mock_read_local.assert_called_once_with(Path("/tmp/test_logs", "dag/run/task/1.log"))

    @patch("airflow.utils.log.file_task_handler.fetch_logs_from_service")
    @patch.object(FileTaskHandler, "_get_log_retrieval_url")
    @patch.object(FileTaskHandler, "_read_from_local")
    def test_404_shows_clear_message_when_no_local_fallback(self, mock_read_local, mock_get_url, mock_fetch):
        """When log server returns 404 and no local logs exist, show helpful message."""
        mock_get_url.return_value = ("http://worker-1/log", "dag/run/task/1.log")

        mock_response = MagicMock()
        mock_response.status_code = 404
        mock_fetch.return_value = mock_response

        mock_read_local.return_value = ([], [])

        sources, streams = self.handler._read_from_logs_server(self.ti, "dag/run/task/1.log")

        assert len(sources) == 1
        assert "worker-1" in sources[0]
        assert "no longer accessible" in sources[0]
        assert "remote logging" in sources[0]
        assert streams == []

    @patch("airflow.utils.log.file_task_handler.fetch_logs_from_service")
    @patch.object(FileTaskHandler, "_get_log_retrieval_url")
    def test_403_shows_secret_key_message(self, mock_get_url, mock_fetch):
        """When log server returns 403, show secret key configuration message."""
        mock_get_url.return_value = ("http://worker-1/log", "dag/run/task/1.log")

        mock_response = MagicMock()
        mock_response.status_code = 403
        mock_fetch.return_value = mock_response

        sources, streams = self.handler._read_from_logs_server(self.ti, "dag/run/task/1.log")

        assert len(sources) == 1
        assert "secret_key" in sources[0]
        assert streams == []

    @patch("airflow.utils.log.file_task_handler.fetch_logs_from_service")
    @patch.object(FileTaskHandler, "_get_log_retrieval_url")
    def test_read_from_logs_server_no_hostname(self, mock_get_url, mock_fetch):
        """When hostname is missing, show a clear message instead of attempting log server fetch."""
        mock_get_url.return_value = (None, None)

        sources, streams = self.handler._read_from_logs_server(self.ti, "dag/run/task/1.log")

        assert len(sources) == 1
        assert "Hostname not available" in sources[0]
        assert "worker" in sources[0]
        assert streams == []
        mock_fetch.assert_not_called()

    @patch("airflow.utils.log.file_task_handler.fetch_logs_from_service")
    @patch.object(FileTaskHandler, "_get_log_retrieval_url")
    def test_read_from_logs_server_no_hostname_triggerer(self, mock_get_url, mock_fetch):
        """When hostname is missing for triggerer, show a clear message instead of attempting log server fetch."""
        mock_get_url.return_value = (None, None)
        self.ti.triggerer_job = MagicMock()
        self.ti.triggerer_job.hostname = None
        self.ti.triggerer_job.id = 123

        sources, streams = self.handler._read_from_logs_server(self.ti, "dag/run/task/1.log")

        assert len(sources) == 1
        assert "Hostname not available" in sources[0]
        assert "trigger" in sources[0]
        assert streams == []
        mock_fetch.assert_not_called()


class TestFileTaskHandlerReadFromLocal:
    """Tests for ``FileTaskHandler._read_from_local`` path containment."""

    @staticmethod
    def _drain(stream) -> str:
        return "".join(list(stream))

    def test_reads_regular_log_file_inside_base(self, tmp_path):
        """A regular file under ``base_log_folder`` is streamed as before."""
        log_dir = tmp_path / "dag" / "run" / "task"
        log_dir.mkdir(parents=True)
        log_file = log_dir / "1.log"
        log_file.write_text("legitimate log line\n")

        handler = FileTaskHandler(base_log_folder=str(tmp_path))
        sources, streams = handler._read_from_local(log_file)

        assert sources == [str(log_file)]
        assert len(streams) == 1
        assert "legitimate log line" in self._drain(streams[0])

    def test_skips_symlink_resolving_outside_base_log_folder(self, tmp_path):
        """A glob hit that resolves outside ``base_log_folder`` is not streamed.

        This documents the intended containment behaviour: a file under the
        task's log directory that is actually a symlink whose real path is
        outside the configured base log folder must be skipped, even though
        it matches the glob pattern used to discover the task's log files.
        """
        base_log_folder = tmp_path / "logs"
        log_dir = base_log_folder / "dag" / "run" / "task"
        log_dir.mkdir(parents=True)

        # A regular log file inside the base log folder.
        legit = log_dir / "1.log"
        legit.write_text("legitimate log line\n")

        # A file that lives outside the base log folder.
        external_dir = tmp_path / "external"
        external_dir.mkdir()
        external_file = external_dir / "other.txt"
        external_file.write_text("external content\n")

        # A glob hit that matches ``1.log*`` but resolves outside the base.
        escape_link = log_dir / "1.log.external"
        escape_link.symlink_to(external_file)

        handler = FileTaskHandler(base_log_folder=str(base_log_folder))
        sources, streams = handler._read_from_local(legit)

        assert str(legit) in sources
        assert str(escape_link) not in sources
        content = "".join(self._drain(s) for s in streams)
        assert "legitimate log line" in content
        assert "external content" not in content

    def test_follows_symlink_within_base_log_folder(self, tmp_path):
        """A symlink that resolves back into the base log folder is allowed.

        The containment check compares the realpath of the glob hit to the
        realpath of the base log folder, so a symlink that stays entirely
        inside the log tree (for example from log rotation) still works.
        """
        base_log_folder = tmp_path / "logs"
        log_dir = base_log_folder / "dag" / "run" / "task"
        log_dir.mkdir(parents=True)

        real_file = log_dir / "real.log"
        real_file.write_text("inner content\n")

        link = log_dir / "1.log.link"
        link.symlink_to(real_file)

        handler = FileTaskHandler(base_log_folder=str(base_log_folder))
        sources, streams = handler._read_from_local(log_dir / "1.log")

        assert str(link) in sources
        assert "inner content" in "".join(self._drain(s) for s in streams)

    def test_handles_base_log_folder_that_is_itself_a_symlink(self, tmp_path):
        """``base_log_folder`` itself is realpath'd so a base that is a
        symlink to the actual log directory is treated as contained."""
        real_base = tmp_path / "real_logs"
        real_base.mkdir()
        base_link = tmp_path / "logs"
        base_link.symlink_to(real_base)

        log_dir = base_link / "dag" / "run" / "task"
        log_dir.mkdir(parents=True)
        log_file = log_dir / "1.log"
        log_file.write_text("through-symlink content\n")

        handler = FileTaskHandler(base_log_folder=str(base_link))
        sources, streams = handler._read_from_local(log_file)

        assert len(sources) == 1
        assert "through-symlink content" in self._drain(streams[0])


class TestFileTaskHandlerExecutorLogs:
    """Tests for executor log retrieval selection."""

    @staticmethod
    def _running_ti(executor_name: str) -> MagicMock:
        ti = MagicMock()
        ti.executor = executor_name
        ti.state = TaskInstanceState.RUNNING
        ti.try_number = 1
        return ti

    def test_running_task_prefers_streaming_executor_logs(self):
        """Use executor streaming logs when the executor implements streaming."""
        handler = FileTaskHandler(base_log_folder="")
        executor = MagicMock()
        executor.get_streaming_task_log.return_value = (
            ["streaming source"],
            [convert_list_to_stream(["streaming log"])],
        )
        executor.get_task_log.return_value = (["legacy source"], ["legacy log"])
        handler.executor_instances = {"StreamingExecutor": executor}
        ti = self._running_ti("StreamingExecutor")

        with (
            patch.object(handler, "_render_filename", return_value="dag/run/task/1.log"),
            patch.object(handler, "_read_remote_logs", side_effect=NotImplementedError),
            patch.object(handler, "_read_from_local", return_value=([], [])),
            patch.object(handler, "_read_from_logs_server", return_value=([], [])) as read_from_logs_server,
        ):
            logs, metadata = handler._read(ti=ti, try_number=1)

        executor.get_streaming_task_log.assert_called_once_with(ti, 1)
        executor.get_task_log.assert_not_called()
        read_from_logs_server.assert_not_called()
        assert extract_events(logs, skip_source_info=False) == [
            "::group::Log message source details",
            "streaming source",
            "::endgroup::",
            "streaming log",
        ]
        assert metadata == {"end_of_log": False, "log_pos": 1}

    def test_running_task_falls_back_to_legacy_executor_logs(self):
        """Use legacy executor logs when the executor doesn't implement streaming."""
        handler = FileTaskHandler(base_log_folder="")
        executor = MagicMock()
        executor.get_streaming_task_log.side_effect = NotImplementedError
        executor.get_task_log.return_value = (["legacy source"], ["legacy log"])
        handler.executor_instances = {"LegacyExecutor": executor}
        ti = self._running_ti("LegacyExecutor")

        with (
            patch.object(handler, "_render_filename", return_value="dag/run/task/1.log"),
            patch.object(handler, "_read_remote_logs", side_effect=NotImplementedError),
            patch.object(handler, "_read_from_local", return_value=([], [])),
            patch.object(handler, "_read_from_logs_server", return_value=([], [])) as read_from_logs_server,
        ):
            logs, metadata = handler._read(ti=ti, try_number=1)

        executor.get_streaming_task_log.assert_called_once_with(ti, 1)
        executor.get_task_log.assert_called_once_with(ti, 1)
        read_from_logs_server.assert_not_called()
        assert extract_events(logs, skip_source_info=False) == [
            "::group::Log message source details",
            "legacy source",
            "::endgroup::",
            "legacy log",
        ]
        assert metadata == {"end_of_log": False, "log_pos": 1}


@patch("requests.get", autospec=True)
def test_fetch_logs_from_service_sends_extra_headers_with_its_timeout(requests_get):
    fetch_logs_from_service("http://h:8794/log/f.log", "f.log", headers={"Range": "bytes=-100"}, timeout=2)

    assert requests_get.call_args.kwargs["timeout"] == 2
    headers = requests_get.call_args.kwargs["headers"]
    assert headers["Range"] == "bytes=-100"
    assert headers["Authorization"]


class TestFileTaskHandlerKeptLocalLogs:
    """Tests for reading kept local logs on finished tasks after failed remote uploads (#78875)."""

    @staticmethod
    def _finished_ti(state=TaskInstanceState.SUCCESS):
        return SimpleNamespace(
            state=state,
            try_number=1,
            hostname="worker-1",
            executor=None,
            dag_id="test_dag",
            task_id="test_task",
            run_id="manual__2026-01-01T00:00:00+00:00",
        )

    def test_reads_kept_local_log_when_handler_clears_local_copy(self, tmp_path):
        """Finished task with pre-deferral remote log + kept post-resume local log shows both."""
        log_rel = "dag/run/task/attempt=1.log"
        local_file = tmp_path / log_rel
        local_file.parent.mkdir(parents=True)
        local_file.write_text(
            '{"timestamp":"2026-01-01T00:02:00Z","event":"after resume"}\n',
            encoding="utf-8",
        )
        remote_line = '{"timestamp":"2026-01-01T00:01:00Z","event":"before defer"}\n'
        remote_io = SimpleNamespace(clears_local_copy=True, delete_local_copy=False, processors=())

        handler = FileTaskHandler(base_log_folder=str(tmp_path))
        ti = self._finished_ti()

        with (
            patch.object(handler, "_render_filename", autospec=True, return_value=log_rel),
            patch.object(
                handler,
                "_read_remote_logs",
                autospec=True,
                return_value=(["s3://bucket/" + log_rel], [convert_list_to_stream([remote_line])]),
            ),
            patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=remote_io),
        ):
            logs, metadata = handler._read(ti=ti, try_number=1)

        assert extract_events(logs, skip_source_info=False) == [
            "::group::Log message source details",
            "s3://bucket/" + log_rel,
            str(local_file),
            "::endgroup::",
            "before defer",
            "after resume",
        ]
        assert metadata == {"end_of_log": True}

    def test_reads_kept_local_log_when_delete_local_copy_enabled(self, tmp_path):
        """Handlers without clears_local_copy still merge kept local logs when delete_local_copy=True."""
        log_rel = "dag/run/task/attempt=1.log"
        local_file = tmp_path / log_rel
        local_file.parent.mkdir(parents=True)
        local_file.write_text(
            '{"timestamp":"2026-01-01T00:02:00Z","event":"kept after failed upload"}\n',
            encoding="utf-8",
        )
        remote_line = '{"timestamp":"2026-01-01T00:01:00Z","event":"stored earlier"}\n'
        remote_io = SimpleNamespace(delete_local_copy=True, processors=())

        handler = FileTaskHandler(base_log_folder=str(tmp_path))
        ti = self._finished_ti()

        with (
            patch.object(handler, "_render_filename", autospec=True, return_value=log_rel),
            patch.object(
                handler,
                "_read_remote_logs",
                autospec=True,
                return_value=(["remote://log"], [convert_list_to_stream([remote_line])]),
            ),
            patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=remote_io),
        ):
            logs, _ = handler._read(ti=ti, try_number=1)

        assert extract_events(logs, skip_source_info=True) == [
            "stored earlier",
            "kept after failed upload",
        ]

    def test_skips_empty_truncated_local_file_after_successful_upload(self, tmp_path):
        """0-byte truncated local file must not appear in Log message source details."""
        log_rel = "dag/run/task/attempt=1.log"
        local_file = tmp_path / log_rel
        local_file.parent.mkdir(parents=True)
        local_file.write_text("", encoding="utf-8")
        remote_line = '{"timestamp":"2026-01-01T00:01:00Z","event":"stored log"}\n'
        remote_io = SimpleNamespace(clears_local_copy=True, delete_local_copy=False, processors=())

        handler = FileTaskHandler(base_log_folder=str(tmp_path))
        ti = self._finished_ti()

        with (
            patch.object(handler, "_render_filename", autospec=True, return_value=log_rel),
            patch.object(
                handler,
                "_read_remote_logs",
                autospec=True,
                return_value=(["s3://bucket/" + log_rel], [convert_list_to_stream([remote_line])]),
            ),
            patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=remote_io),
        ):
            logs, _ = handler._read(ti=ti, try_number=1)

        assert extract_events(logs, skip_source_info=False) == [
            "::group::Log message source details",
            "s3://bucket/" + log_rel,
            "::endgroup::",
            "stored log",
        ]

    def test_skips_local_log_for_non_truncating_handler_with_delete_local_copy_false(self, tmp_path):
        """Non-truncating handlers with delete_local_copy=False keep full local logs; skip to avoid dupes."""
        log_rel = "dag/run/task/attempt=1.log"
        local_file = tmp_path / log_rel
        local_file.parent.mkdir(parents=True)
        local_file.write_text("plain untimestamped line\n", encoding="utf-8")
        remote_io = SimpleNamespace(delete_local_copy=False, processors=())

        handler = FileTaskHandler(base_log_folder=str(tmp_path))
        ti = self._finished_ti()

        with (
            patch.object(handler, "_render_filename", autospec=True, return_value=log_rel),
            patch.object(
                handler,
                "_read_remote_logs",
                autospec=True,
                return_value=(["hdfs://log"], [convert_list_to_stream(["plain untimestamped line"])]),
            ),
            patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=remote_io),
        ):
            logs, _ = handler._read(ti=ti, try_number=1)

        assert extract_events(logs, skip_source_info=False) == [
            "::group::Log message source details",
            "hdfs://log",
            "::endgroup::",
            "plain untimestamped line",
        ]

    def test_skips_local_log_for_streaming_handler_without_evaluating_processors(self, tmp_path):
        """Streaming handlers define processors as a cached_property; must not evaluate it on read."""
        accessed = False

        class StreamingRemoteIO:
            delete_local_copy = True

            @cached_property
            def processors(self):
                nonlocal accessed
                accessed = True
                return (object(),)

        log_rel = "dag/run/task/attempt=1.log"
        local_file = tmp_path / log_rel
        local_file.parent.mkdir(parents=True)
        local_file.write_text("local line\n", encoding="utf-8")

        handler = FileTaskHandler(base_log_folder=str(tmp_path))
        ti = self._finished_ti()

        with (
            patch.object(handler, "_render_filename", autospec=True, return_value=log_rel),
            patch.object(
                handler,
                "_read_remote_logs",
                autospec=True,
                return_value=(["cloudwatch://log"], [convert_list_to_stream(["remote line"])]),
            ),
            patch(
                "airflow.logging_config.get_remote_task_log", autospec=True, return_value=StreamingRemoteIO()
            ),
        ):
            logs, _ = handler._read(ti=ti, try_number=1)

        assert accessed is False
        assert extract_events(logs, skip_source_info=True) == ["remote line"]

    def test_skips_local_log_for_log_id_template_handler(self, tmp_path):
        """ES/OpenSearch handlers with log_id_template may ship via stdout without clearing local files."""
        log_rel = "dag/run/task/attempt=1.log"
        local_file = tmp_path / log_rel
        local_file.parent.mkdir(parents=True)
        local_file.write_text("local line\n", encoding="utf-8")
        remote_io = SimpleNamespace(
            delete_local_copy=True,
            processors=(),
            log_id_template="{dag_id}-{task_id}",
        )

        handler = FileTaskHandler(base_log_folder=str(tmp_path))
        ti = self._finished_ti()

        with (
            patch.object(handler, "_render_filename", autospec=True, return_value=log_rel),
            patch.object(
                handler,
                "_read_remote_logs",
                autospec=True,
                return_value=(["es://log"], [convert_list_to_stream(["remote line"])]),
            ),
            patch("airflow.logging_config.get_remote_task_log", autospec=True, return_value=remote_io),
        ):
            logs, _ = handler._read(ti=ti, try_number=1)

        assert extract_events(logs, skip_source_info=True) == ["remote line"]

    def test_read_from_local_skip_empty(self, tmp_path):
        """_read_from_local(skip_empty=True) skips 0-byte files while keeping non-empty files."""
        empty_file = tmp_path / "attempt=1.log"
        non_empty_file = tmp_path / "attempt=1.log.trigger.1.log"
        empty_file.write_text("", encoding="utf-8")
        non_empty_file.write_text("trigger line\n", encoding="utf-8")

        handler = FileTaskHandler(base_log_folder=str(tmp_path))

        sources_default, streams_default = handler._read_from_local(empty_file)
        assert sources_default == [str(empty_file), str(non_empty_file)]
        assert [list(s) for s in streams_default] == [[], ["trigger line"]]

        sources_skipped, streams_skipped = handler._read_from_local(empty_file, skip_empty=True)
        assert sources_skipped == [str(non_empty_file)]
        assert [list(s) for s in streams_skipped] == [["trigger line"]]
