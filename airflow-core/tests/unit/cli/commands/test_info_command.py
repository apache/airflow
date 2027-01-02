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

import contextlib
import importlib
import logging
import os
import platform
from io import StringIO
from unittest import mock

import pytest

from airflow.cli import cli_parser
from airflow.cli.commands import info_command
from airflow.config_templates import airflow_local_settings
from airflow.logging_config import configure_logging
from airflow.version import version as airflow_version

from tests_common.test_utils.config import conf_vars


class TestPiiAnonymizer:
    def setup_method(self) -> None:
        self.instance = info_command.PiiAnonymizer()

    def test_should_remove_pii_from_path(self):
        home_path = os.path.expanduser("~/airflow/config")
        assert self.instance.process_path(home_path) == "${HOME}/airflow/config"

    @pytest.mark.parametrize(
        ("before", "after"),
        [
            (
                "postgresql+psycopg2://postgres:airflow@postgres/airflow",
                "postgresql+psycopg2://p...s:PASSWORD@postgres/airflow",
            ),
            (
                "postgresql+psycopg2://postgres@postgres/airflow",
                "postgresql+psycopg2://p...s@postgres/airflow",
            ),
            (
                "postgresql+psycopg2://:airflow@postgres/airflow",
                "postgresql+psycopg2://:PASSWORD@postgres/airflow",
            ),
            (
                "postgresql+psycopg2://postgres/airflow",
                "postgresql+psycopg2://postgres/airflow",
            ),
            (
                f"sqlite:///{os.path.expanduser('~/airflow/airflow.db')}",
                "sqlite:///${HOME}/airflow/airflow.db",
            ),
            (
                "sqlite:///relative.db",
                "sqlite:///relative.db",
            ),
        ],
    )
    def test_should_remove_pii_from_url(self, before, after):
        assert after == self.instance.process_url(before)

    @pytest.mark.parametrize(
        ("username", "home", "before", "after"),
        [
            (
                "lite",
                "/home/lite",
                "sqlite:////home/lite/airflow.db",
                "sqlite:///${HOME}/airflow.db",
            ),
            (
                "db",
                "/home/db",
                "duckdb:////home/db/wh.duckdb",
                "duckdb:///${HOME}/wh.duck${USER}",
            ),
            (
                "AVA",
                "/home/AVA",
                "NOT AVAILABLE",
                "NOT AVAILABLE",
            ),
        ],
    )
    @mock.patch("airflow.cli.commands.info_command.os.path.expanduser", autospec=True)
    @mock.patch("airflow.cli.commands.info_command.getuser", autospec=True)
    def test_should_leave_scheme_out_of_path_masking(
        self, mock_getuser, mock_expanduser, username, home, before, after
    ):
        # The scheme of a netloc-less URL must stay out of reach of the unanchored
        # username substitution: a user named "lite" must not turn "sqlite:" into
        # "sq${USER}:". Anything before the first colon is exempt from masking,
        # which also keeps non-URL fallback values like "NOT AVAILABLE" intact.
        mock_getuser.return_value = username
        mock_expanduser.return_value = home
        assert after == info_command.PiiAnonymizer().process_url(before)


@mock.patch("airflow.cli.commands.info_command.os.path.expanduser", autospec=True, return_value="/home/ava")
@mock.patch("airflow.cli.commands.info_command.getuser", autospec=True, return_value="ava")
class TestPiiAnonymizerHostname:
    @pytest.mark.parametrize(
        ("hostname", "before", "after"),
        [
            pytest.param("ava-mac", "/srv/ava-mac/plugins", "/srv/${HOSTNAME}/plugins", id="path"),
            pytest.param(
                "ava-mac",
                "uname_result(system='Darwin', node='ava-mac', release='25.6.0')",
                "uname_result(system='Darwin', node='${HOSTNAME}', release='25.6.0')",
                id="uname-line",
            ),
            pytest.param("", "/srv/box/plugins", "/srv/box/plugins", id="no-hostname"),
        ],
    )
    def test_should_remove_hostname_from_path(self, _getuser, _expanduser, hostname, before, after):
        with mock.patch(
            "airflow.cli.commands.info_command.socket.gethostname", autospec=True, return_value=hostname
        ):
            assert info_command.PiiAnonymizer().process_path(before) == after

    @pytest.mark.parametrize(
        ("hostname", "before", "after"),
        [
            pytest.param(
                "db-host",
                "postgresql+psycopg2://postgres:airflow@db-host:5432/airflow",
                "postgresql+psycopg2://p...s:PASSWORD@${HOSTNAME}:5432/airflow",
                id="host-with-port",
            ),
            pytest.param(
                "DB-Host",
                "mysql://db-host/airflow",
                "mysql://${HOSTNAME}/airflow",
                id="case-insensitive",
            ),
            # Only the host is compared: a machine named "postgres" must not turn the
            # scheme into "${HOSTNAME}ql+psycopg2://".
            pytest.param(
                "postgres",
                "postgresql+psycopg2://postgres:airflow@postgres/airflow",
                "postgresql+psycopg2://p...s:PASSWORD@${HOSTNAME}/airflow",
                id="scheme-untouched",
            ),
            pytest.param(
                "db-host",
                "postgresql+psycopg2://postgres@db-host.internal/airflow",
                "postgresql+psycopg2://p...s@db-host.internal/airflow",
                id="other-host-untouched",
            ),
        ],
    )
    def test_should_remove_hostname_from_url(self, _getuser, _expanduser, hostname, before, after):
        with mock.patch(
            "airflow.cli.commands.info_command.socket.gethostname", autospec=True, return_value=hostname
        ):
            assert info_command.PiiAnonymizer().process_url(before) == after

    def test_longer_name_is_replaced_first(self, _getuser, _expanduser):
        # The username "ava" is part of the hostname "ava-mac": replacing the username first
        # would leave "${USER}-mac" behind.
        with mock.patch(
            "airflow.cli.commands.info_command.socket.gethostname", autospec=True, return_value="ava-mac"
        ):
            assert info_command.PiiAnonymizer().process_path("/srv/ava-mac") == "/srv/${HOSTNAME}"


class TestAirflowInfo:
    @classmethod
    def setup_class(cls):
        cls.parser = cli_parser.get_parser()

    @classmethod
    def teardown_class(cls) -> None:
        for handler_ref in logging._handlerList[:]:  # type: ignore
            logging._removeHandlerRef(handler_ref)  # type: ignore
        importlib.reload(airflow_local_settings)
        configure_logging()

    @staticmethod
    def unique_items(items):
        return {i[0] for i in items}

    @conf_vars(
        {
            ("core", "executor"): "TEST_EXECUTOR",
            ("core", "dags_folder"): "TEST_DAGS_FOLDER",
            ("core", "plugins_folder"): "TEST_PLUGINS_FOLDER",
            ("logging", "base_log_folder"): "TEST_LOG_FOLDER",
            ("database", "sql_alchemy_conn"): "postgresql+psycopg2://postgres:airflow@postgres/airflow",
            ("logging", "remote_logging"): "True",
            ("logging", "remote_base_log_folder"): "s3://logs-name",
        }
    )
    def test_airflow_info(self):
        importlib.reload(airflow_local_settings)
        configure_logging()

        instance = info_command.AirflowInfo(info_command.NullAnonymizer())
        expected = {
            "executor",
            "version",
            "task_logging_handler",
            "plugins_folder",
            "base_log_folder",
            "remote_base_log_folder",
            "dag_bundle_names",
            "sql_alchemy_conn",
        }
        assert self.unique_items(instance._airflow_info) == expected

    def test_system_info(self):
        instance = info_command.AirflowInfo(info_command.NullAnonymizer())
        expected = {"uname", "architecture", "OS", "python_location", "locale", "python_version"}
        assert self.unique_items(instance._system_info) == expected

    def test_paths_info(self):
        instance = info_command.AirflowInfo(info_command.NullAnonymizer())
        expected = {"airflow_on_path", "airflow_home", "system_path", "python_path"}
        assert self.unique_items(instance._paths_info) == expected

    def test_tools_info(self):
        instance = info_command.AirflowInfo(info_command.NullAnonymizer())
        expected = {
            "cloud_sql_proxy",
            "gcloud",
            "git",
            "kubectl",
            "mysql",
            "psql",
            "sqlite3",
            "ssh",
        }
        assert self.unique_items(instance._tools_info) == expected

    @pytest.mark.db_test
    @conf_vars(
        {
            ("database", "sql_alchemy_conn"): "postgresql+psycopg2://postgres:airflow@postgres/airflow",
        }
    )
    def test_show_info(self, stdout_capture):
        with stdout_capture as stdout:
            info_command.show_info(self.parser.parse_args(["info"]))

        output = stdout.getvalue()
        assert airflow_version in output
        assert "postgresql+psycopg2://postgres:airflow@postgres/airflow" in output

    @pytest.mark.db_test
    @conf_vars(
        {
            ("database", "sql_alchemy_conn"): "postgresql+psycopg2://postgres:airflow@postgres/airflow",
        }
    )
    def test_show_info_anonymize(self, stdout_capture):
        with stdout_capture as stdout:
            info_command.show_info(self.parser.parse_args(["info", "--anonymize"]))

        output = stdout.getvalue()
        assert airflow_version in output
        assert "postgresql+psycopg2://p...s:PASSWORD@postgres/airflow" in output

    @pytest.mark.db_test
    @conf_vars(
        {
            (
                "database",
                "sql_alchemy_conn",
            ): "postgresql+psycopg2://postgres:airflow@kyhost-7f3a:5432/airflow",
            ("core", "plugins_folder"): "/srv/kyhost-7f3a/plugins",
        }
    )
    def test_show_info_anonymize_hides_hostname(self, stdout_capture):
        hostname = "kyhost-7f3a"
        uname = platform.uname()._replace(node=hostname)
        with (
            mock.patch(
                "airflow.cli.commands.info_command.socket.gethostname", autospec=True, return_value=hostname
            ),
            mock.patch("airflow.cli.commands.info_command.platform.uname", autospec=True, return_value=uname),
            stdout_capture as stdout,
        ):
            info_command.show_info(self.parser.parse_args(["info", "--anonymize"]))

        output = stdout.getvalue()
        assert hostname not in output
        assert "node='${HOSTNAME}'" in output
        assert "@${HOSTNAME}:5432/airflow" in output

    def test_file_io_flag_is_rejected(self):
        # --file-io uploaded the report to file.io, which stopped accepting anonymous
        # uploads; the flag is gone rather than failing on every invocation. Pin the
        # message, not just the exit code: argparse exits 2 for a missing subcommand too.
        with contextlib.redirect_stderr(StringIO()) as stderr:
            with pytest.raises(SystemExit) as exc_info:
                self.parser.parse_args(["info", "--file-io"])

        assert exc_info.value.code == 2
        assert "unrecognized arguments: --file-io" in stderr.getvalue()
