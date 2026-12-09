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

import io
import subprocess
import sys
import textwrap
from unittest import mock

import pytest
import structlog

from airflow.sdk import log as sdk_log
from airflow.sdk._shared.secrets_masker import (
    DEFAULT_SENSITIVE_FIELDS,
    _secrets_masker,
    mask_secret,
    reset_secrets_masker,
)
from airflow.sdk.execution_time.comms import MaskSecret

from tests_common.test_utils.config import conf_vars


class TestConfigureLogging:
    @pytest.mark.parametrize("sending_to_supervisor", [True, False])
    @mock.patch("airflow.sdk.log.load_remote_log_handler")
    @mock.patch("airflow.sdk._shared.logging.configure_logging")
    def test_injects_remote_processors_after_dictconfig(
        self, mock_configure_logging, mock_load_remote_log_handler, sending_to_supervisor
    ):
        initial_processor = mock.Mock()
        final_renderer = mock.Mock()
        remote_processor = mock.Mock()
        remote_handler = mock.Mock(spec=["processors"])
        remote_handler.processors = (remote_processor,)
        calls = []

        def configure_structlog(**_):
            calls.append("dictConfig")
            structlog.configure(processors=[initial_processor, final_renderer])

        def load_remote_handler():
            calls.append("load_remote_log_handler")
            return remote_handler

        mock_configure_logging.side_effect = configure_structlog
        mock_load_remote_log_handler.side_effect = load_remote_handler
        original_processors = structlog.get_config()["processors"]
        sdk_log.configure_logging.cache_clear()

        try:
            sdk_log.configure_logging(sending_to_supervisor=sending_to_supervisor)

            assert mock_configure_logging.called
            if sending_to_supervisor:
                assert calls == ["dictConfig"]
                assert structlog.get_config()["processors"] == [initial_processor, final_renderer]
            else:
                assert calls == ["dictConfig", "load_remote_log_handler"]
                assert structlog.get_config()["processors"] == [
                    initial_processor,
                    remote_processor,
                    final_renderer,
                ]
        finally:
            structlog.configure(processors=original_processors)
            sdk_log.configure_logging.cache_clear()

    @mock.patch("airflow.sdk._shared.logging.structlog.structlog_processors")
    @mock.patch("airflow.sdk.log.load_remote_log_handler", return_value=object())
    def test_allows_remote_handler_without_processors(
        self, mock_load_remote_log_handler, mock_structlog_processors
    ):
        initial_processor = mock.Mock()
        final_renderer = mock.Mock()
        mock_structlog_processors.return_value = ([initial_processor], None, final_renderer)
        sdk_log.logging_processors.cache_clear()

        try:
            processors = sdk_log.logging_processors(json_output=False)
        finally:
            sdk_log.logging_processors.cache_clear()

        mock_load_remote_log_handler.assert_called_once_with()
        assert processors == (initial_processor, sdk_log.mask_logs, final_renderer)


class TestRelativePathFromLogger:
    @pytest.mark.parametrize(
        ("file_name", "fileno"),
        [
            pytest.param("/elsewhere/dag_processor/file.log", 5, id="outside-base-folder"),
            pytest.param("<stderr>", 2, id="stderr"),
        ],
    )
    def test_returns_none_outside_base_log_folder(self, tmp_path, file_name, fileno):
        logger = mock.Mock(spec=["_file"])
        logger._file = mock.Mock(spec=["name", "fileno"])
        logger._file.name = file_name
        logger._file.fileno.return_value = fileno

        with conf_vars({("logging", "base_log_folder"): str(tmp_path)}):
            assert sdk_log.relative_path_from_logger(logger) is None


class TestMaskSecret:
    def test_does_not_import_task_runner_outside_task_execution(self):
        code = textwrap.dedent(
            """
            import sys
            from airflow.sdk.log import mask_secret

            mask_secret("s3cr3t")
            print("airflow.sdk.execution_time.task_runner" in sys.modules)
            """
        )

        result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True, check=True)

        assert result.stdout.strip().splitlines()[-1] == "False"

    def test_forwards_to_supervisor_in_task_execution(self, mock_supervisor_comms):
        sdk_log.mask_secret("s3cr3t", name="password")

        mock_supervisor_comms.send.assert_called_once_with(MaskSecret(value="s3cr3t", name="password"))

    @pytest.mark.asyncio
    async def test_async_forwards_to_supervisor_in_task_execution(self, mock_supervisor_comms):
        await sdk_log.amask_secret("s3cr3t", name="password")

        mock_supervisor_comms.asend.assert_awaited_once_with(MaskSecret(value="s3cr3t", name="password"))


class TestGetMaskedLogger:
    @pytest.mark.enable_redact
    @pytest.mark.parametrize(
        "already_has_mask_logs",
        [
            pytest.param(False, id="inserts-mask-logs-when-missing"),
            pytest.param(True, id="avoids-duplicating-mask-logs"),
        ],
    )
    def test_get_masked_logger_masks_sdk_secrets(self, monkeypatch, already_has_mask_logs):
        captured: list[dict[str, object]] = []

        def pass_through(_logger, _method_name, event_dict):
            return event_dict

        def capture_renderer(_logger, _method_name, event_dict):
            captured.append(dict(event_dict))
            return ""

        prev_config = structlog.get_config()
        secret = "sdk-fallback-secret-12345"
        monkeypatch.setattr(_secrets_masker(), "sensitive_variables_fields", list(DEFAULT_SENSITIVE_FIELDS))
        base_processors = (
            [pass_through, sdk_log.mask_logs, capture_renderer]
            if already_has_mask_logs
            else [pass_through, capture_renderer]
        )

        try:
            structlog.configure(
                processors=base_processors,
                wrapper_class=structlog.make_filtering_bound_logger(0),
                logger_factory=structlog.PrintLoggerFactory(file=io.StringIO()),
                cache_logger_on_first_use=False,
            )
            mask_secret(secret)

            logger = sdk_log.get_masked_logger("task")
            message = f"leaked {secret}"
            logger.info(message, api_key="sensitive-api-key")
        finally:
            structlog.configure(**prev_config)
            reset_secrets_masker()

        assert logger._processors == [pass_through, sdk_log.mask_logs, capture_renderer]
        assert captured == [
            {
                "logger_name": "task",
                "event": "leaked ***",
                "api_key": "***",
            }
        ]
