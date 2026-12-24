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

import re
import shutil

import pytest
from check_version_consistency import find_alias_inconsistencies, read_project_table
from common_prek_utils import AIRFLOW_ROOT_PATH
from update_versions import REPLACEMENTS, update_version

CORE_PROJECT = {
    "version": "3.5.0",
    "requires-python": ">=3.11,!=3.15.*",
    "scripts": {"airflow": "airflow.__main__:main"},
}
ALIAS_PROJECT = {
    "version": "3.5.0",
    "requires-python": ">=3.11,!=3.15.*",
    "dependencies": ["apache-airflow-core==3.5.0"],
    "scripts": {"airflow": "airflow.__main__:main"},
}


class TestFindAliasInconsistencies:
    def test_alias_released_with_core_is_consistent(self):
        assert find_alias_inconsistencies("3.5.0", CORE_PROJECT, ALIAS_PROJECT) == []

    @pytest.mark.parametrize(
        ("alias_overrides", "expected_message"),
        [
            pytest.param({"version": "3.5.1"}, "version mismatch", id="version"),
            pytest.param(
                {"dependencies": ["apache-airflow-core>=3.5.0"]}, "dependencies mismatch", id="range"
            ),
            pytest.param(
                {"dependencies": ["apache-airflow-core==3.4.0"]}, "dependencies mismatch", id="stale"
            ),
            pytest.param(
                {"dependencies": ["apache-airflow-core==3.5.0", "requests"]},
                "dependencies mismatch",
                id="extra-dependency",
            ),
            pytest.param(
                {"requires-python": ">=3.12,!=3.15.*"}, "requires-python mismatch", id="narrower-python"
            ),
            pytest.param({"requires-python": ">=3.10"}, "requires-python mismatch", id="wider-python"),
            pytest.param({"requires-python": None}, "requires-python mismatch", id="no-python-range"),
            pytest.param({"scripts": {}}, "console script mismatch", id="no-command"),
            pytest.param(
                {"scripts": {"airflow": "airflow_alias:main"}},
                "console script mismatch",
                id="other-entry-point",
            ),
        ],
    )
    def test_differences_from_core_are_reported(self, alias_overrides, expected_message):
        errors = find_alias_inconsistencies("3.5.0", CORE_PROJECT, {**ALIAS_PROJECT, **alias_overrides})

        assert len(errors) == 1
        assert expected_message in errors[0]

    def test_core_without_command_is_reported(self):
        errors = find_alias_inconsistencies(
            "3.5.0", {key: value for key, value in CORE_PROJECT.items() if key != "scripts"}, ALIAS_PROJECT
        )

        assert len(errors) == 1
        assert "console script mismatch" in errors[0]

    def test_repository_alias_matches_core(self):
        core_project = read_project_table(AIRFLOW_ROOT_PATH / "airflow-core" / "pyproject.toml")
        alias_project = read_project_table(AIRFLOW_ROOT_PATH / "airflow-alias" / "pyproject.toml")

        assert find_alias_inconsistencies(core_project["version"], core_project, alias_project) == []


def test_version_update_rewrites_the_alias(tmp_path):
    alias_pyproject = tmp_path / "pyproject.toml"
    shutil.copy(AIRFLOW_ROOT_PATH / "airflow-alias" / "pyproject.toml", alias_pyproject)

    for pattern, files in REPLACEMENTS.items():
        if "airflow-alias/pyproject.toml" in files:
            update_version(re.compile(pattern, flags=re.MULTILINE), "9.8.7", alias_pyproject)

    alias_project = read_project_table(alias_pyproject)
    assert alias_project["version"] == "9.8.7"
    assert alias_project["dependencies"] == ["apache-airflow-core==9.8.7"]
