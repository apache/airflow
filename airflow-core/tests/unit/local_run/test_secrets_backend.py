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
from unittest import mock

import pytest

from airflow.local_run.secrets_backend import LocalRunSecretsBackend
from airflow.sdk import Connection
from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied
from airflow.secrets.base_secrets import BaseSecretsBackend
from airflow.secrets.environment_variables import EnvironmentVariablesBackend
from airflow.secrets.local_filesystem import LocalFilesystemBackend

RECORDING_BACKEND = "unit.local_run.test_secrets_backend.RecordingBackend"
EMPTY_BACKEND = "unit.local_run.test_secrets_backend.EmptyBackend"
DENYING_BACKEND = "unit.local_run.test_secrets_backend.DenyingBackend"
FAILING_BACKEND = "unit.local_run.test_secrets_backend.FailingBackend"


class RecordingBackend(BaseSecretsBackend):
    """A project's backend that has every secret and keeps what it was created with and asked for."""

    def __init__(self, **kwargs):
        super().__init__()
        self.kwargs = kwargs
        self.team_names: list[str | None] = []

    def get_conn_value(self, conn_id, team_name=None):
        return f"sqlite://project/{conn_id}"

    def get_variable(self, key, team_name=None):
        self.team_names.append(team_name)
        return f"{key} from the project"

    def get_config(self, key):
        return f"{key} from the project"


class EmptyBackend(BaseSecretsBackend):
    """A project's backend that has no secret."""

    def get_conn_value(self, conn_id, team_name=None):
        return None

    def get_variable(self, key, team_name=None):
        return None

    def get_config(self, key):
        return None


class DenyingBackend(BaseSecretsBackend):
    def get_variable(self, key, team_name=None):
        raise AirflowSecretsBackendAccessDenied(key)


class FailingBackend(BaseSecretsBackend):
    def get_conn_value(self, conn_id, team_name=None):
        raise ConnectionError("the backend is down")

    def get_variable(self, key, team_name=None):
        raise ConnectionError("the backend is down")


@pytest.fixture
def files(tmp_path) -> dict[str, str]:
    connections = tmp_path / "connections.json"
    connections.write_text(json.dumps({"in_file": "sqlite://file"}))
    variables = tmp_path / "variables.json"
    variables.write_text(json.dumps({"in_file": "from the file"}))
    return {"connections_file_path": str(connections), "variables_file_path": str(variables)}


def test_project_backend_is_looked_in_before_the_environment_and_the_files(files, monkeypatch):
    monkeypatch.setenv("AIRFLOW_CONN_IN_FILE", "sqlite://env")
    monkeypatch.setenv("AIRFLOW_VAR_IN_FILE", "from the environment")
    backend = LocalRunSecretsBackend(backend=RECORDING_BACKEND, **files)

    assert backend.get_connection("in_file").host == "project"
    assert backend.get_variable("in_file") == "in_file from the project"
    assert backend.get_config("sql_alchemy_conn") == "sql_alchemy_conn from the project"


def test_environment_is_looked_in_before_the_files_when_the_project_backend_has_nothing(files, monkeypatch):
    monkeypatch.setenv("AIRFLOW_CONN_IN_FILE", "sqlite://env")
    monkeypatch.setenv("AIRFLOW_VAR_IN_FILE", "from the environment")
    backend = LocalRunSecretsBackend(backend=EMPTY_BACKEND, **files)

    assert backend.get_connection("in_file").host == "env"
    assert backend.get_variable("in_file") == "from the environment"


def test_files_are_looked_in_when_the_project_backend_and_the_environment_have_nothing(files):
    backend = LocalRunSecretsBackend(backend=EMPTY_BACKEND, **files)

    assert backend.get_connection("in_file").host == "file"
    assert backend.get_variable("in_file") == "from the file"
    assert backend.get_connection("elsewhere") is None
    assert backend.get_variable("elsewhere") is None


def test_backends_are_looked_in_the_order_project_environment_files(files):
    backend = LocalRunSecretsBackend(backend=RECORDING_BACKEND, **files)

    assert [type(b) for b in backend.get_backends()] == [
        RecordingBackend,
        EnvironmentVariablesBackend,
        LocalFilesystemBackend,
    ]


def test_only_the_environment_is_looked_in_without_files_or_a_project_backend():
    backend = LocalRunSecretsBackend()

    assert [type(b) for b in backend.get_backends()] == [EnvironmentVariablesBackend]


def test_per_key_settings_override_the_project_backend_kwargs():
    backend = LocalRunSecretsBackend(
        backend=RECORDING_BACKEND, backend_kwargs={"url": "https://dev", "role_id": "file"}, role_id="env"
    )

    project_backend = backend.get_backends()[0]

    assert project_backend.kwargs == {"url": "https://dev", "role_id": "env"}


def test_project_backend_is_created_on_first_use():
    backend = LocalRunSecretsBackend(backend="missing_provider.secrets.Backend")

    with pytest.raises(ModuleNotFoundError, match="missing_provider"):
        backend.get_backends()


def test_failing_backend_is_skipped(files):
    backend = LocalRunSecretsBackend(backend=FAILING_BACKEND, **files)

    assert backend.get_variable("in_file") == "from the file"


def test_failing_project_backend_lets_the_environment_answer(monkeypatch):
    monkeypatch.setenv("AIRFLOW_CONN_WAREHOUSE", "sqlite://env")
    monkeypatch.setenv("AIRFLOW_VAR_REGION", "from the environment")
    backend = LocalRunSecretsBackend(backend=FAILING_BACKEND)

    assert backend.get_connection("warehouse").host == "env"
    assert backend.get_variable("region") == "from the environment"


@mock.patch("airflow.local_run.secrets_backend.log", autospec=True)
def test_failed_lookups_are_logged_as_a_worker_logs_them(log):
    backend = LocalRunSecretsBackend(backend=FAILING_BACKEND)

    backend.get_variable("region")
    backend.get_connection("warehouse")

    assert [(call.args[0], call.args[2], call.args[3]) for call in log.log.call_args_list] == [
        (logging.ERROR, {"key": "region"}, "FailingBackend"),
        (logging.DEBUG, {"conn_id": "warehouse"}, "FailingBackend"),
    ]


def test_failing_file_is_skipped(tmp_path):
    variables = tmp_path / "variables.json"
    variables.write_text("{not json")
    backend = LocalRunSecretsBackend(variables_file_path=str(variables))

    assert backend.get_variable("region") is None


def test_denial_is_final(files):
    backend = LocalRunSecretsBackend(backend=DENYING_BACKEND, **files)

    with pytest.raises(AirflowSecretsBackendAccessDenied):
        backend.get_variable("in_file")


def test_connection_class_and_team_name_reach_the_project_backend():
    backend = LocalRunSecretsBackend(backend=RECORDING_BACKEND)
    backend._set_connection_class(Connection)

    assert isinstance(backend.get_connection("warehouse"), Connection)
    backend.get_variable("region", team_name="analytics")
    assert backend.get_backends()[0].team_names == ["analytics"]
