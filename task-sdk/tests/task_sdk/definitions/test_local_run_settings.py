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
import json
import os
from pathlib import Path
from unittest import mock

import pytest

from airflow.sdk.definitions._internal.local_run_settings import (
    PROJECT_SECRETS_BACKEND,
    build_child_environment,
    format_setting_value,
    parse_setting_name,
    read_or_create_fernet_key,
)
from airflow.sdk.definitions.local_run import prepare_project_home
from airflow.sdk.exceptions import LocalRunConfigError


def write_pyproject(root: Path, text: str) -> None:
    (root / "pyproject.toml").write_text(text)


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


class TestProjectOptions:
    def test_options_of_the_project_take_precedence_over_the_shells(self, tmp_path):
        write_pyproject(
            tmp_path,
            "[tool.airflow.logging]\n"
            'logging_level = "DEBUG"\n'
            "[tool.airflow.core]\n"
            "parallelism = 4\n"
            "dags_are_paused_at_creation = false\n"
            "[tool.airflow.sdk]\n"
            'coordinators = { ts = { classpath = "airflow.sdk.coordinators.node.NodeCoordinator" } }\n'
            'queue_to_coordinator = { typescript = "ts" }\n',
        )
        base = {
            "AIRFLOW__LOGGING__LOGGING_LEVEL": "ERROR",
            "AIRFLOW__CORE__PARALLELISM": "32",
            "AIRFLOW__CORE__DEFAULT_TIMEZONE": "Europe/Paris",
            "AIRFLOW__SDK__QUEUE_TO_COORDINATOR": '{"typescript": "deployment"}',
        }

        env = build_child_environment(base, home=tmp_path, root=tmp_path)

        assert env["AIRFLOW__LOGGING__LOGGING_LEVEL"] == "DEBUG"
        assert env["AIRFLOW__CORE__PARALLELISM"] == "4"
        assert env["AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION"] == "False"
        assert env["AIRFLOW__CORE__DEFAULT_TIMEZONE"] == "Europe/Paris"
        assert json.loads(env["AIRFLOW__SDK__COORDINATORS"]) == {
            "ts": {"classpath": "airflow.sdk.coordinators.node.NodeCoordinator"}
        }
        assert json.loads(env["AIRFLOW__SDK__QUEUE_TO_COORDINATOR"]) == {"typescript": "ts"}

    def test_an_option_replaces_the_cmd_and_secret_forms_the_shell_sets(self, tmp_path):
        write_pyproject(tmp_path, "[tool.airflow.core]\nparallelism = 4\n")
        base = {
            "AIRFLOW__CORE__PARALLELISM_CMD": "echo 32",
            "AIRFLOW__CORE__PARALLELISM_SECRET": "parallelism",
        }

        env = build_child_environment(base, home=tmp_path, root=tmp_path)

        assert env["AIRFLOW__CORE__PARALLELISM"] == "4"
        assert not {"AIRFLOW__CORE__PARALLELISM_CMD", "AIRFLOW__CORE__PARALLELISM_SECRET"} & env.keys()

    @pytest.mark.parametrize(
        "pyproject",
        [
            pytest.param('[tool.airflow.core]\ndags_folder = "/dags"\n', id="dag-discovery"),
            pytest.param("[tool.airflow.core]\nload_examples = true\n", id="examples"),
            pytest.param('[tool.airflow.database]\nsql_alchemy_conn = "postgresql://dev"\n', id="database"),
            pytest.param("[tool.airflow.database]\nsql_alchemy_pool_size = 5\n", id="database-engine"),
            pytest.param("[tool.airflow.Database]\nsql_alchemy_pool_size = 5\n", id="mixed-case-section"),
            pytest.param("[tool.airflow.core]\nLoad_Examples = true\n", id="mixed-case-option"),
            pytest.param("[tool.airflow.core]\nfernet_key_cmd = 'ignored'\n", id="controlled-command"),
            pytest.param('[tool.airflow.api_auth]\njwt_secret = "secret"\n', id="execution-api"),
            pytest.param('[tool.airflow.dag_processor]\ndag_bundle_config_list = "[]"\n', id="bundles"),
            pytest.param('[tool.airflow.workers]\nsecrets_backend = "vault.Backend"\n', id="workers-backend"),
            pytest.param('[tool.airflow.logging]\nbase_log_folder = "/logs"\n', id="log-folder"),
            pytest.param("[tool.airflow.logging]\nremote_logging = true\n", id="remote-logging"),
        ],
    )
    def test_an_option_the_project_controls_is_refused(self, tmp_path, pyproject):
        write_pyproject(tmp_path, pyproject)

        with pytest.raises(LocalRunConfigError, match=r"cannot be set: a local run controls \["):
            build_child_environment({}, home=tmp_path, root=tmp_path)

    def test_a_home_whose_path_has_a_question_mark_is_refused(self, tmp_path):
        project = tmp_path / "q?mark"
        project.mkdir()

        with pytest.raises(LocalRunConfigError, match=r"cannot hold a '\?' in a path"):
            build_child_environment({}, home=prepare_project_home(project), root=project)

    @pytest.mark.parametrize(
        ("pyproject", "error"),
        [
            pytest.param("[tool.airflow.secrets\n", "is not valid TOML", id="invalid-toml"),
            pytest.param(
                '[tool.airflow]\nsdk = "node"\n', "must be a table of the options", id="not-a-table"
            ),
            pytest.param('tool = { airflow = "x" }\n', "must be a table", id="airflow-not-a-table"),
        ],
    )
    def test_a_malformed_project_table_is_refused(self, tmp_path, pyproject, error):
        write_pyproject(tmp_path, pyproject)

        with pytest.raises(LocalRunConfigError, match=error):
            build_child_environment({}, home=tmp_path, root=tmp_path)

    @pytest.mark.parametrize(
        ("value", "expected"),
        [
            pytest.param(True, "True", id="true"),
            pytest.param(False, "False", id="false"),
            pytest.param(4, "4", id="int"),
            pytest.param("text", "text", id="text"),
            pytest.param(["a", "b"], '["a", "b"]', id="list"),
            pytest.param({"a": {"b": 1}}, '{"a": {"b": 1}}', id="table"),
        ],
    )
    def test_values_are_given_as_airflow_reads_them_from_the_environment(self, value, expected):
        assert format_setting_value(value) == expected

    def test_project_classes_are_allowed_on_top_of_airflows_own(self, tmp_path):
        write_pyproject(
            tmp_path,
            '[tool.airflow]\nallowed_deserialization_classes = ["unusual_prefix_*_pipeline.Summary", "models.*"]\n',
        )

        env = build_child_environment({}, home=tmp_path, root=tmp_path)

        assert (
            env["AIRFLOW__CORE__ALLOWED_DESERIALIZATION_CLASSES"]
            == "airflow.* unusual_prefix_*_pipeline.Summary models.*"
        )

    def test_project_classes_are_allowed_on_top_of_those_the_shell_allows(self, tmp_path):
        write_pyproject(tmp_path, '[tool.airflow]\nallowed_deserialization_classes = ["models.*"]\n')

        env = build_child_environment(
            {"AIRFLOW__CORE__ALLOWED_DESERIALIZATION_CLASSES": "airflow.* deployment.*"},
            home=tmp_path,
            root=tmp_path,
        )

        assert env["AIRFLOW__CORE__ALLOWED_DESERIALIZATION_CLASSES"] == "airflow.* deployment.* models.*"

    @pytest.mark.parametrize(
        "value",
        [pytest.param('"models.*"', id="not-a-list"), pytest.param("[1]", id="not-names")],
    )
    def test_invalid_project_classes_are_refused(self, tmp_path, value):
        write_pyproject(tmp_path, f"[tool.airflow]\nallowed_deserialization_classes = {value}\n")

        with pytest.raises(LocalRunConfigError, match="takes a list of class names"):
            build_child_environment({}, home=tmp_path, root=tmp_path)


class TestSecrets:
    @pytest.mark.parametrize(
        ("files", "expected_kwargs"),
        [
            pytest.param(
                {"connections_file": Path("/c.yaml")}, {"connections_file_path": "/c.yaml"}, id="conn"
            ),
            pytest.param({"variables_file": Path("/v.json")}, {"variables_file_path": "/v.json"}, id="var"),
            pytest.param(
                {"connections_file": Path("/c.yaml"), "variables_file": Path("/v.json")},
                {"connections_file_path": "/c.yaml", "variables_file_path": "/v.json"},
                id="both",
            ),
        ],
    )
    def test_resource_files_select_the_run_secrets_backend(self, tmp_path, files, expected_kwargs):
        env = build_child_environment({}, home=tmp_path, root=tmp_path, **files)

        assert env["AIRFLOW__SECRETS__BACKEND"] == PROJECT_SECRETS_BACKEND
        assert json.loads(env["AIRFLOW__SECRETS__BACKEND_KWARGS"]) == expected_kwargs

    @pytest.mark.parametrize(
        ("files", "file_kwargs"),
        [
            pytest.param({}, {}, id="no-files"),
            pytest.param(
                {"connections_file": Path("/c.yaml"), "variables_file": Path("/v.json")},
                {"connections_file_path": "/c.yaml", "variables_file_path": "/v.json"},
                id="files",
            ),
        ],
    )
    def test_project_secrets_backend_replaces_the_shells_and_is_given_the_resource_files(
        self, tmp_path, files, file_kwargs
    ):
        write_pyproject(
            tmp_path,
            '[tool.airflow.secrets]\nbackend = "vault.Backend"\nbackend_kwargs = { url = "https://dev" }\n',
        )
        base = {
            "AIRFLOW__SECRETS__BACKEND": "deployment.Backend",
            "AIRFLOW__SECRETS__BACKEND_KWARGS": '{"url": "https://prod"}',
            "AIRFLOW__SECRETS__BACKEND_KWARG__ROLE_ID": "developer",
        }

        env = build_child_environment(base, home=tmp_path, root=tmp_path, **files)

        assert env["AIRFLOW__SECRETS__BACKEND"] == PROJECT_SECRETS_BACKEND
        assert json.loads(env["AIRFLOW__SECRETS__BACKEND_KWARGS"]) == {
            "backend": "vault.Backend",
            "backend_kwargs": {"url": "https://dev"},
            **file_kwargs,
        }
        assert env["AIRFLOW__SECRETS__BACKEND_KWARG__ROLE_ID"] == "developer"

    def test_other_secrets_options_of_the_project_are_inherited_and_set_like_any_option(self, tmp_path):
        write_pyproject(tmp_path, "[tool.airflow.secrets]\nuse_cache = true\n")

        env = build_child_environment({}, home=tmp_path, root=tmp_path)

        assert env["AIRFLOW__SECRETS__USE_CACHE"] == "True"
        assert "AIRFLOW__SECRETS__BACKEND" not in env

    @pytest.mark.parametrize(
        "pyproject",
        [
            pytest.param('[tool.airflow]\nsecrets = "vault.Backend"\n', id="not-a-table"),
            pytest.param("[tool.airflow.secrets]\nbackend_kwargs = {}\n", id="no-backend"),
            pytest.param("[tool.airflow.secrets]\nbackend = 1\n", id="backend-not-a-string"),
            pytest.param(
                '[tool.airflow.secrets]\nbackend = "vault.Backend"\nbackend_kwargs = "url"\n',
                id="kwargs-not-a-table",
            ),
        ],
    )
    def test_invalid_project_secrets_backend_is_refused(self, tmp_path, pyproject):
        write_pyproject(tmp_path, pyproject)

        with pytest.raises(LocalRunConfigError, match="takes backend|must be a table"):
            build_child_environment({}, home=tmp_path, root=tmp_path)
