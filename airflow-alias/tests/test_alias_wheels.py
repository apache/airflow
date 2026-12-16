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
"""The artifacts of the ``airflow`` distribution: what is in the wheel and the sdist, before anything is installed."""

from __future__ import annotations

import tarfile
from pathlib import Path

import pytest
from helpers import (
    ALIAS_DISTRIBUTION,
    CORE_DISTRIBUTION,
    build_alias_sdist,
    find_artifacts,
    find_wheel,
    next_patch_version,
    read_wheel,
    rewrite_wheel,
)


def test_alias_wheel_is_the_version_of_core_and_pins_it(wheels_a: Path):
    alias = read_wheel(find_wheel(wheels_a, ALIAS_DISTRIBUTION))
    core = read_wheel(find_wheel(wheels_a, CORE_DISTRIBUTION))

    assert alias.name == "airflow"
    assert alias.version == core.version
    assert alias.requires == [f"apache-airflow-core=={core.version}"]


def test_alias_wheel_declares_the_command_of_core(wheels_a: Path):
    alias = read_wheel(find_wheel(wheels_a, ALIAS_DISTRIBUTION))
    core = read_wheel(find_wheel(wheels_a, CORE_DISTRIBUTION))

    assert alias.console_scripts == {"airflow": "airflow.__main__:main"}
    assert alias.console_scripts["airflow"] == core.console_scripts["airflow"]


def test_alias_wheel_has_no_code(wheels_a: Path):
    """A module in the alias would shadow, or collide with, the `airflow` package of core."""
    alias = read_wheel(find_wheel(wheels_a, ALIAS_DISTRIBUTION))

    outside_metadata = [
        name
        for name in alias.files
        if not name.startswith(
            f"airflow-{read_wheel(find_wheel(wheels_a, ALIAS_DISTRIBUTION)).version}.dist-info/"
        )
    ]
    assert outside_metadata == []


def test_alias_sdist_holds_what_the_wheel_is_built_from(wheels_a: Path, tmp_path: Path):
    sdists = find_artifacts(wheels_a, ALIAS_DISTRIBUTION, ".tar.gz")
    # The release build in CI makes wheels only.
    sdist_path = sdists[0] if sdists else build_alias_sdist(tmp_path)
    with tarfile.open(sdist_path) as sdist:
        names = {member.name.partition("/")[2] for member in sdist.getmembers() if member.isfile()}

    # hatchling adds the .gitignore on its own. Anything else, such as the README of the tests, is a leak.
    assert names == {"pyproject.toml", "PKG-INFO", "README.md", "LICENSE", "NOTICE", ".gitignore"}


def test_rewritten_wheel_is_consistent(wheels_a: Path, tmp_path: Path):
    """The helper that makes the next release for the upgrade tests keeps the wheel installable."""
    source = find_wheel(wheels_a, ALIAS_DISTRIBUTION)
    rewritten = read_wheel(rewrite_wheel(source, tmp_path, new_version="99.1.2"))

    assert rewritten.version == "99.1.2"
    assert rewritten.requires == ["apache-airflow-core==99.1.2"]
    assert rewritten.console_scripts == {"airflow": "airflow.__main__:main"}
    assert all(name.startswith("airflow-99.1.2.dist-info/") for name in rewritten.files)


@pytest.mark.parametrize(
    ("version", "expected"),
    [
        pytest.param("3.5.0", "3.5.1", id="release"),
        pytest.param("3.5.9", "3.5.10", id="two-digit-patch"),
        pytest.param("3.5.0rc1", "3.5.1", id="release-candidate"),
        pytest.param("3.5.0b2", "3.5.1", id="beta"),
        pytest.param("3.5.0a1", "3.5.1", id="alpha"),
        pytest.param("3.5.0.dev0", "3.5.1", id="dev"),
        pytest.param("3.5.0.post1", "3.5.1", id="post"),
        pytest.param("3.5.0+local.1", "3.5.1", id="local"),
    ],
)
def test_next_release_is_derived_from_any_version_under_test(version: str, expected: str):
    assert next_patch_version(version) == expected


def test_next_release_is_not_derived_from_a_version_that_is_not_a_release():
    with pytest.raises(AssertionError, match="Cannot derive the next version"):
        next_patch_version("main")
