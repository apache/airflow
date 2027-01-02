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
import logging
import os
import tempfile
from pathlib import Path
from unittest import mock

import pytest
from azure.common import AzureHttpError
from azure.core.exceptions import HttpResponseError, ResourceNotFoundError

from airflow.providers.common.compat.sdk import timezone
from airflow.providers.microsoft.azure.hooks.wasb import WasbHook
from airflow.providers.microsoft.azure.log.wasb_task_handler import WasbRemoteLogIO, WasbTaskHandler
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dags, clear_db_runs
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_2_2_PLUS

pytestmark = pytest.mark.db_test


DEFAULT_DATE = timezone.datetime(2020, 8, 10)


class TestWasbRemoteLogIOFromConfig:
    @conf_vars(
        {
            ("logging", "base_log_folder"): "~/airflow/logs",
            ("logging", "remote_base_log_folder"): "wasb://path/to/logs",
            ("logging", "delete_local_logs"): "True",
            ("azure_remote_logging", "remote_wasb_log_container"): "my-container",
        }
    )
    def test_from_config(self):
        subject = WasbRemoteLogIO.from_config()

        assert subject.remote_base == "path/to/logs"
        assert subject.base_log_folder == Path(os.path.expanduser("~/airflow/logs"))
        assert subject.delete_local_copy is True
        assert subject.wasb_container == "my-container"

    @conf_vars(
        {
            ("logging", "base_log_folder"): "/tmp/airflow/logs",
            ("logging", "remote_base_log_folder"): "wasb://path/to/logs",
            ("logging", "delete_local_logs"): "False",
            ("logging", "remote_task_handler_kwargs"): '{"delete_local_copy": true, "max_bytes": 1024}',
        }
    )
    def test_from_config_applies_io_kwargs_and_filters_file_handler_kwargs(self):
        subject = WasbRemoteLogIO.from_config()

        assert subject.delete_local_copy is True
        assert not hasattr(subject, "max_bytes")
        assert subject.wasb_container == "airflow-logs"

    @conf_vars({("logging", "remote_task_handler_kwargs"): '["not", "a", "dict"]'})
    def test_from_config_rejects_non_dict_remote_task_handler_kwargs(self):
        with pytest.raises(ValueError, match="remote_task_handler_kwargs"):
            WasbRemoteLogIO.from_config()

    def test_provider_registers_wasb_scheme(self):
        from airflow.providers_manager import ProvidersManager

        manager = ProvidersManager()
        if not hasattr(manager, "remote_logging_handler_by_scheme"):
            pytest.skip("Airflow core does not support remote logging provider dispatch")

        info = manager.remote_logging_handler_by_scheme("wasb")

        assert info is not None
        assert info.classpath == "airflow.providers.microsoft.azure.log.wasb_task_handler.WasbRemoteLogIO"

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
            ("logging", "remote_base_log_folder"): "wasb://path/to/logs",
            ("logging", "remote_log_conn_id"): "wasb_default",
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

        assert isinstance(remote_task_log, WasbRemoteLogIO)
        assert remote_task_log.remote_base == "path/to/logs"
        assert conn_id == "wasb_default"
        legacy_discover.assert_not_called()


class TestWasbTaskHandler:
    @pytest.fixture(autouse=True)
    def ti(self, create_task_instance, create_log_template):
        create_log_template("{try_number}.log")
        ti = create_task_instance(
            dag_id="dag_for_testing_wasb_task_handler",
            task_id="task_for_testing_wasb_log_handler",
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
        self.wasb_log_folder = "wasb://container/remote/log/location"
        self.remote_log_location = "remote/log/location/1.log"
        self.local_log_location = str(Path(tempfile.tempdir) / "local/log/location")
        self.container_name = "wasb-container"
        self.wasb_task_handler = WasbTaskHandler(
            base_log_folder=self.local_log_location,
            wasb_log_folder=self.wasb_log_folder,
            wasb_container=self.container_name,
            delete_local_copy=True,
        )

    @conf_vars({("logging", "remote_log_conn_id"): "wasb_default"})
    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.BlobServiceClient", autospec=True)
    def test_hook(self, mock_service):
        assert isinstance(self.wasb_task_handler.io.hook, WasbHook)

    @conf_vars({("logging", "remote_log_conn_id"): "wasb_default"})
    def test_hook_warns(self):
        handler = self.wasb_task_handler
        with mock.patch.object(handler.io.log, "exception", autospec=True) as mock_exc:
            with mock.patch(
                "airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True
            ) as mock_hook:
                mock_hook.side_effect = AzureHttpError("failed to connect", 404)
                # Initialize the hook
                handler.io.hook

        assert "Could not create a WasbHook with connection id '%s'" in mock_exc.call_args.args[0]

    def test_set_context_raw(self, ti):
        ti.raw = True
        self.wasb_task_handler.set_context(ti)
        assert self.wasb_task_handler.upload_on_close is False

    def test_set_context_not_raw(self, ti):
        self.wasb_task_handler.set_context(ti)
        assert self.wasb_task_handler.upload_on_close is True

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_wasb_log_exists(self, mock_hook):
        instance = mock_hook.return_value
        instance.check_for_blob.return_value = True
        self.wasb_task_handler.io.wasb_log_exists(self.remote_log_location)
        mock_hook.return_value.check_for_blob.assert_called_once_with(
            self.container_name, self.remote_log_location
        )

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_wasb_read(self, mock_hook_cls, ti):
        mock_hook = mock_hook_cls.return_value
        mock_hook.blob_service_client.primary_endpoint = "https://storage-account.blob.core.windows.net/"
        mock_hook.blob_service_client.account_name = "storage-account"
        mock_hook.get_blobs_list.return_value = ["abc/hello.log"]
        mock_hook.read_file.return_value = "Log line"
        assert self.wasb_task_handler.io.wasb_read(self.remote_log_location) == "Log line"
        ti = copy.copy(ti)
        ti.state = TaskInstanceState.SUCCESS

        logs, metadata = self.wasb_task_handler.read(ti)

        if AIRFLOW_V_3_2_2_PLUS:
            logs = list(logs)
            assert logs[0].event == "::group::Log message source details"
            assert (
                logs[1].event == "https://storage-account.blob.core.windows.net/wasb-container/abc/hello.log"
            )
            assert logs[2].event == "::endgroup::"
            assert logs[3].event == "Log line"
            assert metadata["end_of_log"] is True
        elif AIRFLOW_V_3_0_PLUS:
            logs = list(logs)
            assert logs[0].event == "::group::Log message source details"
            assert logs[0].sources == [
                "https://storage-account.blob.core.windows.net/wasb-container/abc/hello.log"
            ]
            assert logs[1].event == "::endgroup::"
            assert logs[2].event == "Log line"
            assert metadata == {"end_of_log": True, "log_pos": 1}
        else:
            assert logs[0][0][0] == "localhost"
            assert (
                "*** Found remote logs:\n"
                "***   * https://storage-account.blob.core.windows.net/wasb-container/abc/hello.log\n"
                in logs[0][0][1]
            )
            assert "Log line" in logs[0][0][1]
            assert metadata[0] == {
                "end_of_log": True,
                "log_pos": 8,
            }

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_wasb_read_of_a_directory_reads_the_blobs_in_its_folders(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.blob_service_client.primary_endpoint = "https://storage-account.blob.core.windows.net/"
        base = f"{self.wasb_task_handler.io.remote_base}/triggers/7/3"
        # One level deep, a folder is listed as a name of its own.
        mock_hook.get_blobs_list.return_value = [f"{base}/rotated/", f"{base}/trigger.log"]
        mock_hook.get_blobs_list_recursive.return_value = [
            f"{base}/rotated/trigger.000001.log",
            f"{base}/trigger.log",
        ]

        def read_file(container_name, blob_name):
            if blob_name.endswith("/"):
                raise ResourceNotFoundError("The specified blob does not exist.")
            return f"read {blob_name.rsplit('/', 1)[-1]}"

        mock_hook.read_file.side_effect = read_file

        messages, logs = self.wasb_task_handler.io.read("triggers/7/3/", None)

        assert logs == ["read trigger.000001.log", "read trigger.log"]
        assert not any(message.startswith("Unable to read remote blob") for message in messages)

    @staticmethod
    def _blob_downloader(content: str | bytes, chunk_size: int | None = None):
        data = content.encode() if isinstance(content, str) else content
        downloader = mock.Mock(spec=["chunks"])
        if chunk_size is None:
            downloader.chunks.return_value = [data] if data else []
        else:
            downloader.chunks.return_value = [
                data[i : i + chunk_size] for i in range(0, len(data), chunk_size)
            ]
        return downloader

    @staticmethod
    def _lines_of(text: str) -> list[str]:
        if not text:
            return []
        lines = text.split("\n")
        if text.endswith("\n"):
            lines.pop()
        return lines

    @staticmethod
    def _text_from_stream(lines: list[str], original: str) -> str:
        text = "\n".join(lines)
        if original.endswith("\n"):
            return f"{text}\n"
        return text

    def _expected_stream_messages(self, *blob_names: str) -> list[str]:
        uris = [self.wasb_task_handler.io._build_log_source_url(name) for name in blob_names]
        if AIRFLOW_V_3_0_PLUS:
            return uris
        return ["Found remote logs:", *[f"  * {uri}" for uri in uris]]

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_stream_downloads_each_blob_only_when_its_lines_are_read(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.blob_service_client.primary_endpoint = "https://storage-account.blob.core.windows.net/"
        mock_hook.blob_service_client.account_name = "storage-account"
        mock_hook.get_blobs_list.return_value = ["abc/2.log", "abc/1.log"]
        stored = {"abc/1.log": "abc/1.log a\nabc/1.log b\n", "abc/2.log": "abc/2.log a\nabc/2.log b\n"}
        mock_hook.download.side_effect = lambda container_name, blob_name: self._blob_downloader(
            stored[blob_name]
        )

        sources, streams = self.wasb_task_handler.io.stream("abc", None)

        assert sources == self._expected_stream_messages("abc/1.log", "abc/2.log")
        mock_hook.download.assert_not_called()
        mock_hook.read_file.assert_not_called()
        assert list(streams[0]) == ["abc/1.log a", "abc/1.log b"]
        mock_hook.download.assert_called_once_with(self.container_name, "abc/1.log")
        assert list(streams[1]) == ["abc/2.log a", "abc/2.log b"]
        assert mock_hook.download.call_count == 2

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_stream_does_not_fetch_later_blobs_when_the_first_is_consumed(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.get_blobs_list.return_value = ["abc/1.log", "abc/2.log"]
        stored = {"abc/1.log": "first\n", "abc/2.log": "second\n"}
        mock_hook.download.side_effect = lambda container_name, blob_name: self._blob_downloader(
            stored[blob_name]
        )

        _, streams = self.wasb_task_handler.io.stream("abc", None)

        assert list(streams[0]) == ["first"]
        mock_hook.download.assert_called_once_with(self.container_name, "abc/1.log")

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_stream_yields_the_same_text_read_returns(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        log = 'first\n{"event": "second"}\n\nlast'
        mock_hook.get_blobs_list.return_value = ["abc/1.log"]
        mock_hook.read_file.return_value = log
        mock_hook.download.side_effect = lambda container_name, blob_name: self._blob_downloader(log)

        _, logs = self.wasb_task_handler.io.read("abc/1.log", None)
        _, streams = self.wasb_task_handler.io.stream("abc/1.log", None)
        streamed = list(streams[0])

        assert streamed == self._lines_of(logs[0]) == ["first", '{"event": "second"}', "", "last"]
        assert self._text_from_stream(streamed, logs[0]) == logs[0]

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_stream_keeps_multibyte_characters_intact_across_chunks(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        log = "첫 번째 줄\n두 번째 줄\n"
        mock_hook.get_blobs_list.return_value = ["abc/1.log"]
        mock_hook.download.side_effect = lambda container_name, blob_name: self._blob_downloader(
            log, chunk_size=3
        )

        _, streams = self.wasb_task_handler.io.stream("abc/1.log", None)

        assert list(streams[0]) == ["첫 번째 줄", "두 번째 줄"]

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_stream_yields_an_error_line_when_a_blob_cannot_be_read(self, mock_hook_cls, caplog):
        mock_hook = mock_hook_cls.return_value
        mock_hook.get_blobs_list.return_value = ["abc/1.log", "abc/2.log"]

        def download(container_name, blob_name):
            if blob_name == "abc/1.log":
                raise ResourceNotFoundError("gone")
            return self._blob_downloader("line\n")

        mock_hook.download.side_effect = download

        _, streams = self.wasb_task_handler.io.stream("abc", None)

        with caplog.at_level(logging.ERROR):
            assert [list(stream) for stream in streams] == [
                ["Unable to read remote blob 'abc/1.log' in container 'wasb-container'\ngone"],
                ["line"],
            ]
        errors = [record for record in caplog.records if record.levelno == logging.ERROR]
        assert len(errors) == 1
        assert errors[0].getMessage() == "Could not read blob"
        assert errors[0].exc_info is not None

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_stream_of_a_directory_lists_its_blobs_recursively(self, mock_hook_cls):
        mock_hook = mock_hook_cls.return_value
        mock_hook.blob_service_client.primary_endpoint = "https://storage-account.blob.core.windows.net/"
        mock_hook.blob_service_client.account_name = "storage-account"
        base = f"{self.wasb_task_handler.io.remote_base}/triggers/7/3"
        mock_hook.get_blobs_list_recursive.return_value = [
            f"{base}/trigger.log",
            f"{base}/rotated/trigger.000001.log",
        ]
        stored = {
            f"{base}/rotated/trigger.000001.log": "read trigger.000001.log",
            f"{base}/trigger.log": "read trigger.log",
        }
        mock_hook.download.side_effect = lambda container_name, blob_name: self._blob_downloader(
            stored[blob_name]
        )
        mock_hook.read_file.side_effect = lambda container_name, blob_name: stored[blob_name]

        messages, logs = self.wasb_task_handler.io.read("triggers/7/3/", None)
        sources, streams = self.wasb_task_handler.io.stream("triggers/7/3/", None)
        streamed = [list(stream) for stream in streams]

        assert streamed == [["read trigger.000001.log"], ["read trigger.log"]]
        assert [self._text_from_stream(lines, log) for lines, log in zip(streamed, logs, strict=True)] == logs
        mock_hook.get_blobs_list.assert_not_called()
        if AIRFLOW_V_3_0_PLUS:
            assert sources == [
                self.wasb_task_handler.io._build_log_source_url(f"{base}/rotated/trigger.000001.log"),
                self.wasb_task_handler.io._build_log_source_url(f"{base}/trigger.log"),
            ]

    @pytest.mark.parametrize("listing_fails", [True, False])
    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_stream_without_blobs(self, mock_hook_cls, listing_fails):
        mock_hook = mock_hook_cls.return_value
        prefix = os.path.join(self.wasb_task_handler.io.remote_base, "abc/1.log")
        if listing_fails:
            mock_hook.get_blobs_list.side_effect = HttpResponseError("forbidden")
        else:
            mock_hook.get_blobs_list.return_value = []

        sources, streams = self.wasb_task_handler.io.stream("abc/1.log", None)
        messages, logs = self.wasb_task_handler.io.read("abc/1.log", None)

        assert streams == []
        assert logs is None
        assert sources == messages
        mock_hook.download.assert_not_called()
        if listing_fails:
            assert sources == [
                f"tried listing blobs with prefix={prefix} and container={self.container_name}",
                "could not list blobs forbidden",
            ]
        else:
            assert sources == []

    def test_log_source_url_keeps_endpoint_path_and_removes_query_string(self):
        mock_hook = mock.MagicMock(spec=WasbHook)
        mock_hook.blob_service_client.primary_endpoint = "http://127.0.0.1:10000/devstoreaccount1?sastoken"
        mock_hook.blob_service_client.account_name = "devstoreaccount1"

        with mock.patch.object(WasbRemoteLogIO, "hook", new=mock_hook):
            assert (
                self.wasb_task_handler.io._build_log_source_url("abc/hello.log")
                == "http://127.0.0.1:10000/devstoreaccount1/wasb-container/abc/hello.log"
            )

    def test_log_source_url_removes_query_and_fragment_from_primary_endpoint(self):
        mock_hook = mock.MagicMock(spec=WasbHook)
        mock_hook.blob_service_client.primary_endpoint = (
            "https://storage-account.blob.core.windows.net/?sv=2020&sig=secret#fragment"
        )
        mock_hook.blob_service_client.account_name = "storage-account"

        with mock.patch.object(WasbRemoteLogIO, "hook", new=mock_hook):
            assert (
                self.wasb_task_handler.io._build_log_source_url("abc/hello.log")
                == "https://storage-account.blob.core.windows.net/wasb-container/abc/hello.log"
            )

    def test_log_source_url_removes_sas_token_from_endpoint_path(self):
        mock_hook = mock.MagicMock(spec=WasbHook)
        mock_hook.blob_service_client.primary_endpoint = (
            "https://storage-account.blob.core.windows.net/SAStoken/"
        )
        mock_hook.blob_service_client.account_name = "storage-account"

        with mock.patch.object(WasbRemoteLogIO, "hook", new=mock_hook):
            assert (
                self.wasb_task_handler.io._build_log_source_url("abc/hello.log")
                == "https://storage-account.blob.core.windows.net/wasb-container/abc/hello.log"
            )

    def test_log_source_url_uses_account_name_when_primary_endpoint_is_unavailable(self):
        mock_hook = mock.MagicMock(spec=WasbHook)
        mock_hook.blob_service_client.primary_endpoint = None
        mock_hook.blob_service_client.account_name = "storage-account"

        with mock.patch.object(WasbRemoteLogIO, "hook", new=mock_hook):
            assert (
                self.wasb_task_handler.io._build_log_source_url("abc/hello.log")
                == "https://storage-account.blob.core.windows.net/wasb-container/abc/hello.log"
            )

    def test_log_source_url_uses_legacy_url_when_endpoint_and_account_name_are_unavailable(self):
        mock_hook = mock.MagicMock(spec=WasbHook)
        mock_hook.blob_service_client.primary_endpoint = None
        mock_hook.blob_service_client.account_name = None

        with mock.patch.object(WasbRemoteLogIO, "hook", new=mock_hook):
            assert (
                self.wasb_task_handler.io._build_log_source_url("abc/hello.log")
                == "https://wasb-container.blob.core.windows.net/abc/hello.log"
            )

    def test_log_source_url_uses_legacy_url_when_hook_is_unavailable(self):
        with mock.patch.object(WasbRemoteLogIO, "hook", new=None):
            assert (
                self.wasb_task_handler.io._build_log_source_url("abc/hello.log")
                == "https://wasb-container.blob.core.windows.net/abc/hello.log"
            )

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_wasb_read_raises(self, mock_hook, caplog):
        mock_hook.return_value.read_file.side_effect = AzureHttpError("failed to connect", 404)
        handler = self.wasb_task_handler
        with caplog.at_level(logging.ERROR):
            handler.io.wasb_read(self.remote_log_location, return_error=True)
        assert len(caplog.records) == 1
        rec = caplog.records[0]
        assert rec.levelno == logging.ERROR
        assert rec.message == "Could not read logs from remote/log/location/1.log"
        assert rec.exc_info is not None

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_write_log(self, mock_hook):
        mock_hook.return_value.read_file.return_value = ""
        self.wasb_task_handler.io.write("text", self.remote_log_location)
        mock_hook.return_value.load_string.assert_called_once_with(
            "text", self.container_name, self.remote_log_location, overwrite=True
        )

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_write_on_existing_log(self, mock_hook):
        mock_hook.return_value.read_file.return_value = "old log"
        self.wasb_task_handler.io.write("text", self.remote_log_location)
        mock_hook.return_value.load_string.assert_called_once_with(
            "old log\ntext",
            self.container_name,
            self.remote_log_location,
            overwrite=True,
        )

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_write_on_existing_log_already_newline_terminated(self, mock_hook):
        mock_hook.return_value.read_file.return_value = "old log\n"
        self.wasb_task_handler.io.write("text", self.remote_log_location)
        mock_hook.return_value.load_string.assert_called_once_with(
            "old log\ntext",
            self.container_name,
            self.remote_log_location,
            overwrite=True,
        )

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_write_refuses_to_overwrite_when_existing_log_cannot_be_read(self, mock_hook, caplog):
        """A failed read of the existing log must not be uploaded over as if the log were empty."""
        mock_hook.return_value.read_file.side_effect = HttpResponseError(
            message="Operation could not be completed within the specified time. ErrorCode:ServerBusy"
        )

        with caplog.at_level(logging.WARNING):
            assert self.wasb_task_handler.io.write("text", self.remote_log_location) is False

        mock_hook.return_value.load_string.assert_not_called()
        assert (
            "Refusing to overwrite remote log remote/log/location/1.log: could not read existing content"
            in caplog.text
        )
        assert "ServerBusy" in caplog.text

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_write_when_remote_log_does_not_exist(self, mock_hook):
        mock_hook.return_value.read_file.side_effect = ResourceNotFoundError(
            "The specified blob does not exist."
        )

        assert self.wasb_task_handler.io.write("text", self.remote_log_location) is True

        mock_hook.return_value.load_string.assert_called_once_with(
            "text", self.container_name, self.remote_log_location, overwrite=True
        )

    def test_upload_keeps_remote_and_local_log_when_existing_log_cannot_be_read(self, tmp_path):
        """A transient read failure leaves both copies intact, and the next upload appends everything."""
        blobs: dict[str, str] = {}
        fail_reads = {"enabled": False}

        class FakeHook:
            def read_file(self, container, blob_name, **kwargs):
                if fail_reads["enabled"]:
                    raise HttpResponseError(message="ErrorCode:ServerBusy")
                if blob_name not in blobs:
                    raise ResourceNotFoundError("The specified blob does not exist.")
                return blobs[blob_name]

            def load_string(self, string_data, container, blob_name, **kwargs):
                blobs[blob_name] = string_data

        io = WasbRemoteLogIO(
            remote_base="remote/log/location",
            base_log_folder=str(tmp_path),
            delete_local_copy=False,
            wasb_container=self.container_name,
        )
        io.hook = FakeHook()
        remote_key = "remote/log/location/attempt=1.log"
        local_log = tmp_path / "attempt=1.log"

        for cycle in range(1, 5):
            fail_reads["enabled"] = cycle == 3
            with open(local_log, "a") as f:
                f.write(f"cycle {cycle}\n")
            io.upload("attempt=1.log")
            if cycle == 3:
                assert blobs[remote_key] == "cycle 1\ncycle 2\n"
                assert local_log.read_text() == "cycle 3\n"

        assert blobs[remote_key] == "cycle 1\ncycle 2\ncycle 3\ncycle 4\n"
        assert local_log.read_text() == ""

    def test_upload_repeated_appends_no_duplication(self, tmp_path):
        """Each execution lifecycle of one attempt appends to the same local log and uploads it."""
        blobs: dict[str, str] = {}

        class FakeHook:
            def check_for_blob(self, container, blob_name, **kwargs):
                return blob_name in blobs

            def read_file(self, container, blob_name, **kwargs):
                return blobs.get(blob_name, "")

            def load_string(self, string_data, container, blob_name, **kwargs):
                blobs[blob_name] = string_data

        io = WasbRemoteLogIO(
            remote_base="remote/log/location",
            base_log_folder=str(tmp_path),
            delete_local_copy=False,
            wasb_container=self.container_name,
        )
        io.hook = FakeHook()

        local_log = tmp_path / "attempt=1.log"
        for cycle in range(1, 4):
            with open(local_log, "a") as f:
                f.write(f"cycle {cycle}\n")
            io.upload("attempt=1.log")

        assert blobs["remote/log/location/attempt=1.log"] == "cycle 1\ncycle 2\ncycle 3\n"
        assert local_log.read_text() == ""

    @pytest.mark.parametrize(
        ("has_uploaded", "expected_local_content"),
        [(True, ""), (False, "some log\n")],
    )
    @mock.patch.object(WasbRemoteLogIO, "write", autospec=True)
    def test_upload_truncates_local_log_only_after_successful_write(
        self, mock_write, tmp_path, has_uploaded, expected_local_content
    ):
        """A failed upload must leave the local log intact so it can be retried."""
        mock_write.return_value = has_uploaded
        io = WasbRemoteLogIO(
            remote_base="remote/log/location",
            base_log_folder=str(tmp_path),
            delete_local_copy=False,
            wasb_container=self.container_name,
        )
        local_log = tmp_path / "attempt=1.log"
        local_log.write_text("some log\n")

        io.upload("attempt=1.log")

        assert local_log.read_text() == expected_local_content

    @mock.patch("airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True)
    def test_write_when_append_is_false(self, mock_hook):
        self.wasb_task_handler.io.write("text", self.remote_log_location, False)
        mock_hook.return_value.load_string.assert_called_once_with(
            "text", self.container_name, self.remote_log_location, overwrite=True
        )

    def test_write_raises(self, caplog):
        handler = self.wasb_task_handler
        with caplog.at_level(logging.ERROR):
            with mock.patch(
                "airflow.providers.microsoft.azure.hooks.wasb.WasbHook", autospec=True
            ) as mock_hook:
                mock_hook.return_value.load_string.side_effect = AzureHttpError("failed to connect", 404)

                handler.io.write("text", self.remote_log_location, append=False)

        assert len(caplog.records) == 1
        rec = caplog.records[0]
        assert rec.levelno == logging.ERROR
        assert rec.message == "Could not write logs to remote/log/location/1.log"
        assert rec.exc_info is not None

    @pytest.mark.parametrize(
        ("delete_local_copy", "expected_existence_of_local_copy"),
        [(True, False), (False, True)],
    )
    @mock.patch.object(WasbRemoteLogIO, "write", autospec=True)
    def test_close_with_delete_local_logs_conf(
        self,
        wasb_write_mock,
        ti,
        tmp_path_factory,
        delete_local_copy,
        expected_existence_of_local_copy,
    ):
        with conf_vars({("logging", "delete_local_logs"): str(delete_local_copy)}):
            handler = WasbTaskHandler(
                base_log_folder=str(tmp_path_factory.mktemp("local-s3-log-location")),
                wasb_log_folder=self.wasb_log_folder,
                wasb_container=self.container_name,
            )
        wasb_write_mock.return_value = True
        handler.log.info("test")
        handler.set_context(ti)
        assert handler.upload_on_close

        handler.close()
        assert os.path.exists(handler.handler.baseFilename) == expected_existence_of_local_copy

    def test_filename_template_for_backward_compatibility(self):
        # filename_template arg support for running the latest provider on airflow 2
        WasbTaskHandler(
            base_log_folder=self.local_log_location,
            wasb_log_folder=self.wasb_log_folder,
            wasb_container=self.container_name,
            delete_local_copy=True,
            filename_template=None,
        )


def test_upload_skips_path_outside_base_log_folder(tmp_path, caplog):
    """A traversing log path is refused before the file is read or its parent removed.

    ``base_log_folder.joinpath(path)`` is purely lexical, so a ``..``-bearing relative path
    escapes the log folder. Without the containment check the file would be uploaded to the
    remote log store and, with ``delete_local_copy``, its parent directory deleted.
    """
    base = tmp_path / "logs"
    base.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    secret = outside / "secret.log"
    secret.write_text("sensitive")

    subject = WasbRemoteLogIO(
        remote_base="remote/log/location",
        base_log_folder=base,
        delete_local_copy=True,
        wasb_container="container",
    )
    with caplog.at_level(logging.WARNING):
        subject.upload(os.path.join("..", "outside", "secret.log"))

    assert secret.exists()
    assert outside.exists()
    assert "outside base_log_folder" in caplog.text


def test_upload_delete_local_copy_preserves_sibling_attempt_logs(tmp_path):
    """Uploading attempt=1.log with delete_local_copy=True must not delete sibling attempt=2.log."""
    attempt_dir = tmp_path / "dag" / "run" / "task"
    attempt_dir.mkdir(parents=True)
    attempt1 = attempt_dir / "attempt=1.log"
    attempt2 = attempt_dir / "attempt=2.log"
    attempt1.write_text("try 1")
    attempt2.write_text("try 2")

    subject = WasbRemoteLogIO(
        remote_base="remote/log/location",
        base_log_folder=tmp_path,
        delete_local_copy=True,
        wasb_container="container",
    )
    with mock.patch.object(WasbRemoteLogIO, "write", autospec=True, return_value=True):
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

    subject = WasbRemoteLogIO(
        remote_base="remote/log/location",
        base_log_folder=tmp_path,
        delete_local_copy=True,
        wasb_container="container",
    )
    with mock.patch.object(WasbRemoteLogIO, "write", autospec=True, return_value=True):
        subject.upload(nested_log)
        assert not nested_log.exists()
        assert not attempt_dir.exists()

        subject.upload(root_log)
        assert not root_log.exists()
        assert tmp_path.exists()
