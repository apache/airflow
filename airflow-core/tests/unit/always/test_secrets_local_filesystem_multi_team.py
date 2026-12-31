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
from unittest import mock

import pytest
import yaml

from airflow.exceptions import AirflowException
from airflow.models.connection import Connection
from airflow.secrets.local_filesystem import LocalFilesystemBackend, load_connections_dict

from tests_common.test_utils.config import conf_vars

GLOBAL = "mysql://global-host"
SHARED = "mysql://shared-host"
TEAM_A = "mysql://team-a-host"
TEAM_B = "mysql://team-b-host"

# URIs are valid as both connection definitions and variable values.
ENTRIES = {
    "my_db": GLOBAL,
    "shared": SHARED,
    "team_a___my_db": TEAM_A,
    "team_b___my_db": TEAM_B,
    "team_b___only_b": TEAM_B,
}

INVALID_TEAM_NAMES = ["", " ", "\t\n", "___", "team_a___b"]

SERIALIZERS = {
    "env": lambda entries: "\n".join(f"{key}={value}" for key, value in entries.items()),
    "json": json.dumps,
    "yaml": yaml.safe_dump,
}


def make_backend(tmp_path, ext, entries):
    path = tmp_path / f"secrets.{ext}"
    path.write_text(SERIALIZERS[ext](entries))
    return LocalFilesystemBackend(variables_file_path=str(path), connections_file_path=str(path))


def lookup(backend, method, secret_id, team_name=None):
    value = getattr(backend, method)(secret_id, team_name=team_name)
    return value.get_uri() if isinstance(value, Connection) else value


@pytest.fixture(params=["env", "json", "yaml"])
def backend(request, tmp_path):
    return make_backend(tmp_path, request.param, ENTRIES)


@pytest.fixture(params=["get_connection", "get_variable"])
def method(request):
    return request.param


class TestMultiTeamEnabled:
    @pytest.fixture(autouse=True)
    def _multi_team(self):
        with conf_vars({("core", "multi_team"): "True"}):
            yield

    @pytest.mark.parametrize(
        ("secret_id", "team_name", "expected"),
        [
            pytest.param("my_db", "team_a", TEAM_A, id="team-a-specific"),
            pytest.param("my_db", "team_b", TEAM_B, id="team-b-specific"),
            pytest.param("my_db", None, GLOBAL, id="no-team-gets-global"),
            pytest.param("my_db", "team_c", GLOBAL, id="team-without-entry-gets-global"),
            pytest.param("shared", "team_a", SHARED, id="fallback-to-global"),
            pytest.param("only_b", "team_b", TEAM_B, id="team-only-entry"),
            pytest.param("only_b", "team_a", None, id="other-team-entry-is-hidden"),
            pytest.param("only_b", None, None, id="team-entry-is-hidden-without-team"),
            pytest.param("missing", "team_a", None, id="missing"),
        ],
    )
    def test_resolution(self, backend, method, secret_id, team_name, expected):
        assert lookup(backend, method, secret_id, team_name) == expected

    @pytest.mark.parametrize("team_name", [None, "team_a", "team_b"])
    def test_id_containing_separator_is_refused(self, backend, method, team_name):
        with mock.patch.object(LocalFilesystemBackend, "log", autospec=True) as mock_log:
            assert lookup(backend, method, "team_b___my_db", team_name) is None

        mock_log.warning.assert_called_once()

    @pytest.mark.parametrize("team_name", INVALID_TEAM_NAMES)
    def test_invalid_team_name_does_not_fall_back_to_global(self, backend, method, team_name):
        with mock.patch.object(LocalFilesystemBackend, "log", autospec=True) as mock_log:
            assert lookup(backend, method, "my_db", team_name) is None

        mock_log.warning.assert_called_once()

    @pytest.mark.parametrize(
        ("secret_id", "team_name"),
        [("team_b___my_db", None), *(("my_db", team_name) for team_name in INVALID_TEAM_NAMES)],
    )
    def test_refused_lookup_does_not_load_file(self, method, secret_id, team_name):
        backend = LocalFilesystemBackend(variables_file_path="unused", connections_file_path="unused")

        with mock.patch(
            "airflow.secrets.local_filesystem._parse_secret_file", autospec=True, return_value={}
        ) as mock_parse:
            assert lookup(backend, method, secret_id, team_name) is None
            mock_parse.assert_not_called()

            # An allowed lookup goes through the same mock, so the assertion above is meaningful.
            lookup(backend, method, "my_db", "team_a")
            mock_parse.assert_called_once()

    @pytest.mark.parametrize("ext", ["env", "json", "yaml"])
    @pytest.mark.parametrize(
        ("secret_id", "team_name", "expected", "warnings"),
        [
            pytest.param("_x", "team_a", TEAM_A, 0, id="key-belongs-to-team-a"),
            pytest.param("x", "team_a_", GLOBAL, 1, id="trailing-underscore-team-gets-global"),
            pytest.param("_x", "team_a_", SHARED, 1, id="both-underscores-get-global"),
            pytest.param("_x", "team_c", SHARED, 0, id="leading-underscore-falls-back-to-global"),
            pytest.param("_x", None, SHARED, 0, id="leading-underscore-global"),
        ],
    )
    def test_underscore_boundary(self, tmp_path, method, ext, secret_id, team_name, expected, warnings):
        backend = make_backend(tmp_path, ext, {"x": GLOBAL, "_x": SHARED, "team_a____x": TEAM_A})

        with mock.patch.object(LocalFilesystemBackend, "log", autospec=True) as mock_log:
            assert lookup(backend, method, secret_id, team_name) == expected

        assert mock_log.warning.call_count == warnings

    def test_underscore_boundary_without_global_entry(self, tmp_path, method):
        backend = make_backend(tmp_path, "json", {"team_a____x": TEAM_A})

        assert lookup(backend, method, "x", "team_a_") is None

    @pytest.mark.parametrize("team_name", ["team_a", None])
    def test_connection_has_plain_conn_id(self, backend, team_name):
        assert backend.get_connection("my_db", team_name=team_name).conn_id == "my_db"

    def test_connection_keeps_leading_underscore_in_conn_id(self, tmp_path):
        backend = make_backend(tmp_path, "json", {"team_a____x": TEAM_A})

        assert backend.get_connection("_x", team_name="team_a").conn_id == "_x"

    @pytest.mark.parametrize("ext", ["json", "yaml"])
    @pytest.mark.parametrize("extra_fields", [{}, {"conn_id": "my_db"}])
    def test_connection_object(self, tmp_path, ext, extra_fields):
        entry = {"conn_type": "mysql", "host": "team-a-host", **extra_fields}
        backend = make_backend(tmp_path, ext, {"team_a___my_db": entry})

        conn = backend.get_connection("my_db", team_name="team_a")

        assert conn.conn_id == "my_db"
        assert conn.host == "team-a-host"

    @pytest.mark.parametrize("ext", ["json", "yaml"])
    @pytest.mark.parametrize("explicit_conn_id", ["team_a___my_db", "other_db"])
    def test_wrong_explicit_conn_id_raises(self, tmp_path, ext, explicit_conn_id):
        entry = {"conn_type": "mysql", "conn_id": explicit_conn_id}
        backend = make_backend(tmp_path, ext, {"team_a___my_db": entry})

        with pytest.raises(AirflowException, match="Mismatch conn_id"):
            backend.get_connection("my_db", team_name="team_a")

    def test_empty_team_variable_overrides_global(self, tmp_path):
        backend = make_backend(tmp_path, "json", {"flag": "global", "team_a___flag": ""})

        assert backend.get_variable("flag", team_name="team_a") == ""

    @pytest.mark.parametrize(
        ("key", "team_scoped", "expected"),
        [
            # ``airflow connections import`` must not turn a team entry into a global connection.
            pytest.param("team_a___my_db", False, "team_a___my_db", id="not-scoped"),
            pytest.param("team_a___my_db", True, "my_db", id="scoped"),
            pytest.param("a___b___c", True, "a___b___c", id="multiple-separators-are-not-split"),
        ],
    )
    def test_load_connections_dict_conn_id(self, tmp_path, key, team_scoped, expected):
        path = tmp_path / "connections.json"
        path.write_text(json.dumps({key: TEAM_A}))

        assert load_connections_dict(str(path), team_scoped=team_scoped)[key].conn_id == expected


class TestMultiTeamDisabled:
    @pytest.fixture(autouse=True)
    def _single_team(self):
        with conf_vars({("core", "multi_team"): "False"}):
            yield

    @pytest.mark.parametrize(
        ("secret_id", "team_name", "expected"),
        [
            pytest.param("my_db", None, GLOBAL, id="plain-id"),
            pytest.param("my_db", "team_a", GLOBAL, id="team-name-is-ignored"),
            pytest.param("my_db", "", GLOBAL, id="empty-team-name-is-ignored"),
            pytest.param("my_db", "team_a___b", GLOBAL, id="invalid-team-name-is-ignored"),
            pytest.param("team_a___my_db", None, TEAM_A, id="separator-is-an-ordinary-id"),
            pytest.param("only_b", "team_b", None, id="no-team-lookup"),
        ],
    )
    def test_resolution_is_unchanged(self, backend, method, secret_id, team_name, expected):
        assert lookup(backend, method, secret_id, team_name) == expected

    def test_connection_keeps_full_conn_id(self, backend):
        assert backend.get_connection("team_a___my_db").conn_id == "team_a___my_db"

    @pytest.mark.parametrize("ext", ["json", "yaml"])
    def test_mismatched_conn_id_still_raises(self, tmp_path, ext):
        backend = make_backend(tmp_path, ext, {"team_a___my_db": {"conn_id": "my_db", "conn_type": "mysql"}})

        with pytest.raises(AirflowException, match="Mismatch conn_id"):
            backend.get_connection("team_a___my_db")
