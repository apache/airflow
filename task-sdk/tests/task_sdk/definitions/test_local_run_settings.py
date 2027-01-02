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

import base64
import os
from unittest import mock

import pytest

from airflow.sdk.definitions._internal.local_run_settings import (
    build_child_environment,
    parse_setting_name,
    read_or_create_fernet_key,
)
from airflow.sdk.definitions.local_run import prepare_project_home
from airflow.sdk.exceptions import LocalRunConfigError


class TestParseSettingName:
    @pytest.mark.parametrize(
        ("name", "expected"),
        [
            pytest.param(
                "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", ("database", "sql_alchemy_conn"), id="option"
            ),
            pytest.param(
                "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD", ("database", "sql_alchemy_conn"), id="cmd"
            ),
            pytest.param("AIRFLOW__CORE__FERNET_KEY_SECRET", ("core", "fernet_key"), id="secret"),
            pytest.param("AIRFLOW_CONN_WAREHOUSE", None, id="connection"),
            pytest.param("AIRFLOW__CORE", None, id="no-option"),
            pytest.param("PATH", None, id="other"),
        ],
    )
    def test_names_the_option_a_variable_sets(self, name, expected):
        assert parse_setting_name(name) == expected


class TestFernetKey:
    def test_is_created_once(self, tmp_path):
        key = read_or_create_fernet_key(tmp_path)

        assert read_or_create_fernet_key(tmp_path) == key
        assert len(base64.urlsafe_b64decode(key)) == 32
        assert [p.name for p in tmp_path.iterdir()] == ["fernet.key"]

    def test_keeps_concurrent_winner(self, tmp_path):
        (tmp_path / "fernet.key").write_text("winner")

        with mock.patch("pathlib.Path.exists", autospec=True, return_value=False):
            assert read_or_create_fernet_key(tmp_path) == "winner"
        assert [p.name for p in tmp_path.iterdir()] == ["fernet.key"]


class TestInheritedSettings:
    def test_project_settings_replace_the_shells_and_resources_are_kept(self, tmp_path):
        base = {
            "PATH": "/bin",
            "AIRFLOW_HOME": "/ambient",
            "AIRFLOW_CONFIG": "/ambient/airflow.cfg",
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": "postgresql://prod",
            "_AIRFLOW__AS_LIBRARY": "1",
            "__AIRFLOW_SUPERVISOR_FD": "3",
            "AIRFLOW_CONN_WAREHOUSE": "sqlite://",
            "AIRFLOW_VAR_REGION": "eu",
        }

        env = build_child_environment(base, home=prepare_project_home(tmp_path), root=tmp_path)

        assert env["PATH"] == "/bin"
        assert env["AIRFLOW_CONN_WAREHOUSE"] == "sqlite://"
        assert env["AIRFLOW_VAR_REGION"] == "eu"
        assert env["AIRFLOW_HOME"] == str(tmp_path / ".airflow")
        assert (
            env["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] == f"sqlite:///{tmp_path / '.airflow' / 'airflow.db'}"
        )
        assert env["AIRFLOW__CORE__DAGS_FOLDER"] == str(tmp_path)
        assert env["AIRFLOW__CORE__LOAD_EXAMPLES"] == "False"
        assert env["AIRFLOW__CORE__MIN_SERIALIZED_DAG_UPDATE_INTERVAL"] == "0"
        assert env["AIRFLOW__CORE__FERNET_KEY"] == read_or_create_fernet_key(tmp_path / ".airflow")
        assert len(env["AIRFLOW__API_AUTH__JWT_SECRET"]) >= 64
        assert env["AIRFLOW_CONFIG"] == os.devnull
        assert not {"_AIRFLOW__AS_LIBRARY", "__AIRFLOW_SUPERVISOR_FD"} & env.keys()
        assert "AIRFLOW__SECRETS__BACKEND" not in env

    @pytest.mark.parametrize(
        ("name", "value"),
        [
            pytest.param("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN", "postgresql://prod", id="database"),
            pytest.param("AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_SIZE", "50", id="database-engine"),
            pytest.param("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_CMD", "echo postgresql://prod", id="cmd"),
            pytest.param("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN_SECRET", "prod_conn", id="secret"),
            pytest.param("AIRFLOW__CORE__FERNET_KEY", "deployment-key", id="fernet-key"),
            pytest.param("AIRFLOW__CORE__DAGS_FOLDER", "/opt/airflow/dags", id="dags-folder"),
            pytest.param("AIRFLOW__CORE__LOAD_EXAMPLES", "True", id="examples"),
            pytest.param("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", "[]", id="bundles"),
            pytest.param("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_STORAGE_PATH", "/bundles", id="bundle-storage"),
            pytest.param("AIRFLOW__DAG_PROCESSOR__DAG_IMPORTER_CONFIGS", "[]", id="importers"),
            pytest.param(
                "AIRFLOW__CORE__EXECUTION_API_SERVER_URL", "https://airflow/execution/", id="api-url"
            ),
            pytest.param(
                "AIRFLOW__WORKERS__EXECUTION_API_SERVER_URL", "https://airflow/execution/", id="old-url"
            ),
            pytest.param("AIRFLOW__EXECUTION_API__JWT_AUDIENCE", "deployment", id="execution-api"),
            pytest.param("AIRFLOW__API_AUTH__JWT_SECRET", "deployment-secret", id="jwt-secret"),
            pytest.param("AIRFLOW__API_AUTH__JWT_PRIVATE_KEY_PATH", "/keys/private.pem", id="jwt-key"),
            pytest.param("AIRFLOW__SECRETS__BACKEND", "deployment.Backend", id="secrets-backend"),
            pytest.param("AIRFLOW__SECRETS__BACKEND_KWARGS", '{"url": "https://prod"}', id="backend-kwargs"),
            pytest.param("AIRFLOW__WORKERS__SECRETS_BACKEND", "deployment.Backend", id="workers-backend"),
            pytest.param("AIRFLOW__WORKERS__SECRETS_BACKEND_KWARGS", "{}", id="workers-backend-kwargs"),
            pytest.param("AIRFLOW__SECRETS__BACKEND_KWARG__ROLE_ID", "deployment", id="backend-kwarg"),
            pytest.param("AIRFLOW__LOGGING__BASE_LOG_FOLDER", "/var/log/airflow", id="log-folder"),
            pytest.param(
                "AIRFLOW__LOGGING__BASE_LOG_FOLDER_CMD", "echo /var/log/airflow", id="log-folder-cmd"
            ),
            pytest.param("AIRFLOW__LOGGING__REMOTE_LOGGING", "True", id="remote-logging"),
        ],
    )
    def test_settings_a_deployment_makes_for_the_project_do_not_reach_the_run(self, tmp_path, name, value):
        env = build_child_environment({name: value}, home=tmp_path, root=tmp_path)

        assert env.get(name) != value
        assert not [variable for variable in env if variable.startswith(name) and env[variable] == value]

    def test_task_logs_are_kept_in_the_project_and_not_uploaded(self, tmp_path):
        env = build_child_environment(
            {
                "AIRFLOW__LOGGING__BASE_LOG_FOLDER": "/var/log/airflow",
                "AIRFLOW__LOGGING__REMOTE_LOGGING": "True",
            },
            home=tmp_path,
            root=tmp_path,
        )

        assert env["AIRFLOW__LOGGING__BASE_LOG_FOLDER"] == str(tmp_path / "logs")
        assert env["AIRFLOW__LOGGING__REMOTE_LOGGING"] == "False"

    @pytest.mark.parametrize(
        ("name", "value"),
        [
            pytest.param("AIRFLOW__LOGGING__LOGGING_LEVEL", "DEBUG", id="logging"),
            pytest.param("AIRFLOW__CORE__DEFAULT_TIMEZONE", "Europe/Paris", id="timezone"),
            pytest.param("AIRFLOW__CORE__EXECUTE_TASKS_NEW_PYTHON_INTERPRETER", "True", id="interpreter"),
            pytest.param("AIRFLOW__WORKERS__EXECUTION_API_TIMEOUT", "5", id="worker-client"),
            pytest.param("AIRFLOW__SECRETS__USE_CACHE", "True", id="secrets-cache"),
            pytest.param("AIRFLOW__SDK__QUEUE_TO_COORDINATOR", '{"typescript": "ts"}', id="sdk"),
            pytest.param("AIRFLOW__API__PORT", "9000", id="api"),
        ],
    )
    def test_other_settings_are_inherited(self, tmp_path, name, value):
        env = build_child_environment({name: value}, home=tmp_path, root=tmp_path)

        assert env[name] == value

    def test_hostname_callable_is_a_default_that_the_shell_can_replace(self, tmp_path):
        assert (
            build_child_environment({}, home=tmp_path, root=tmp_path)["AIRFLOW__CORE__HOSTNAME_CALLABLE"]
            == "socket.gethostname"
        )
        assert (
            build_child_environment(
                {"AIRFLOW__CORE__HOSTNAME_CALLABLE": "my.hostname"}, home=tmp_path, root=tmp_path
            )["AIRFLOW__CORE__HOSTNAME_CALLABLE"]
            == "my.hostname"
        )

    def test_each_run_gets_a_jwt_secret_of_its_own(self, tmp_path):
        first = build_child_environment({}, home=tmp_path, root=tmp_path)
        second = build_child_environment({}, home=tmp_path, root=tmp_path)

        assert first["AIRFLOW__API_AUTH__JWT_SECRET"] != second["AIRFLOW__API_AUTH__JWT_SECRET"]

    def test_a_home_whose_path_has_a_question_mark_is_refused(self, tmp_path):
        project = tmp_path / "q?mark"
        project.mkdir()

        with pytest.raises(LocalRunConfigError, match=r"cannot hold a '\?' in a path"):
            build_child_environment({}, home=prepare_project_home(project), root=project)
