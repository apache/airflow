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

import json
import logging
import os
import sys
import warnings

import pytest
import structlog

from airflow._shared.logging.structlog import LoggerFactory, NamedBytesLogger, NamedWriteLogger
from airflow.cli.utils import (
    deprecated_for_airflowctl,
    get_hidden_entries_warning,
    redirect_stdout_log_handlers_to_stderr,
)

from tests_common.test_utils.config import conf_vars


class TestDeprecatedForAirflowctl:
    def test_records_replacement_without_emitting_a_user_warning(self):
        @deprecated_for_airflowctl("airflowctl dags trigger")
        def command(args):
            return "result"

        # Calling the command emits nothing to users (any warning would become an error here).
        with warnings.catch_warnings():
            warnings.simplefilter("error")
            result = command(args=None)

        assert result == "result"
        # The replacement is recorded for maintainers, not shown to users.
        assert command._migrated_to_airflowctl == "airflowctl dags trigger"

    def test_passes_through_args_and_leaves_function_untouched(self):
        @deprecated_for_airflowctl("airflowctl pools create")
        def command(a, b, *, c):
            """Original docstring."""
            return (a, b, c)

        assert command(1, 2, c=3) == (1, 2, 3)
        # The decorator returns the original function untouched apart from the metadata it records.
        assert command.__name__ == "command"
        assert command.__doc__ == "Original docstring."
        assert command._migrated_to_airflowctl == "airflowctl pools create"


class TestRedirectStdoutLogHandlersToStderr:
    """Tests for the CLI helper that keeps logs off stdout for ``-o``-style commands."""

    @pytest.fixture
    def isolated_root_logger(self):
        """Snapshot and restore root logger handlers so tests don't leak state."""
        root = logging.getLogger()
        original_handlers = root.handlers[:]
        root.handlers = []
        try:
            yield root
        finally:
            root.handlers = original_handlers

    @pytest.mark.parametrize(
        ("make_handler", "expected_stream"),
        [
            pytest.param(
                lambda _tmp_path: logging.StreamHandler(stream=sys.stdout),
                lambda _original: sys.stderr,
                id="stdout-stream-handler-redirected",
            ),
            pytest.param(
                lambda _tmp_path: logging.StreamHandler(stream=sys.stderr),
                lambda _original: sys.stderr,
                id="stderr-stream-handler-untouched",
            ),
            pytest.param(
                lambda tmp_path: logging.FileHandler(tmp_path / "airflow.log"),
                lambda original: original,
                id="file-handler-untouched",
            ),
        ],
    )
    def test_redirect(self, isolated_root_logger, tmp_path, make_handler, expected_stream):
        handler = make_handler(tmp_path)
        isolated_root_logger.addHandler(handler)
        original_stream = handler.stream
        try:
            redirect_stdout_log_handlers_to_stderr()
            assert handler.stream is expected_stream(original_stream)
        finally:
            handler.close()

    @pytest.fixture
    def isolated_structlog_config(self):
        original_config = structlog.get_config()
        try:
            yield
        finally:
            structlog.configure(**original_config)

    @pytest.mark.parametrize(
        ("logger_cls", "renderer"),
        [
            pytest.param(NamedWriteLogger, structlog.processors.KeyValueRenderer(), id="text-logs"),
            pytest.param(
                NamedBytesLogger,
                structlog.processors.JSONRenderer(
                    serializer=lambda obj, **kw: json.dumps(obj, **kw).encode()
                ),
                id="json-logs",
            ),
        ],
    )
    def test_redirect_structlog_logger_factory(self, isolated_structlog_config, capsys, logger_cls, renderer):
        structlog.configure(
            processors=[renderer],
            logger_factory=LoggerFactory(logger_cls),
            cache_logger_on_first_use=False,
        )

        redirect_stdout_log_handlers_to_stderr()
        structlog.get_logger("py.warnings").warning("Could not import graphviz.")

        captured = capsys.readouterr()
        assert captured.out == ""
        assert "Could not import graphviz." in captured.err


class TestGetHiddenEntriesWarning:
    """Tests for the CLI warning about connections/variables hidden from ``list`` output."""

    @pytest.fixture(autouse=True)
    def _clear_ambient_env_prefixes(self, monkeypatch):
        """Strip any ``AIRFLOW_CONN_*``/``AIRFLOW_VAR_*`` vars already present so tests are isolated."""
        for key in list(os.environ):
            if key.startswith(("AIRFLOW_CONN_", "AIRFLOW_VAR_")):
                monkeypatch.delenv(key, raising=False)

    def test_returns_none_when_nothing_is_hidden(self):
        with conf_vars({("secrets", "backend"): "", ("workers", "secrets_backend"): ""}):
            assert get_hidden_entries_warning("connections", "AIRFLOW_CONN_") is None

    def test_warns_about_env_var_defined_entries(self, monkeypatch):
        monkeypatch.setenv("AIRFLOW_CONN_MY_DB", "postgresql://u:p@host/db")
        with conf_vars({("secrets", "backend"): "", ("workers", "secrets_backend"): ""}):
            warning = get_hidden_entries_warning("connections", "AIRFLOW_CONN_")

        assert warning is not None
        assert "AIRFLOW_CONN_" in warning
        assert "secrets backend" not in warning

    def test_warns_about_configured_secrets_backend(self):
        with conf_vars({("secrets", "backend"): "airflow.secrets.local_filesystem.LocalFilesystemBackend"}):
            warning = get_hidden_entries_warning("variables", "AIRFLOW_VAR_")

        assert warning is not None
        assert "secrets backend" in warning
        assert "AIRFLOW_VAR_" not in warning

    def test_warns_about_worker_secrets_backend(self):
        with conf_vars(
            {("workers", "secrets_backend"): "airflow.secrets.local_filesystem.LocalFilesystemBackend"}
        ):
            warning = get_hidden_entries_warning("variables", "AIRFLOW_VAR_")

        assert warning is not None
        assert "secrets backend" in warning
        assert "AIRFLOW_VAR_" not in warning

    def test_warns_about_both_sources_when_both_are_present(self, monkeypatch):
        monkeypatch.setenv("AIRFLOW_VAR_MY_KEY", "value")
        with conf_vars({("secrets", "backend"): "airflow.secrets.local_filesystem.LocalFilesystemBackend"}):
            warning = get_hidden_entries_warning("variables", "AIRFLOW_VAR_")

        assert warning is not None
        assert "AIRFLOW_VAR_" in warning
        assert "secrets backend" in warning
        assert " and " in warning
