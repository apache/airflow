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

import subprocess
from unittest import mock

import lower_cross_provider_dependencies as lower_deps
import pytest
from packaging.version import Version

P = "apache-airflow-providers-"
TESTED = f"{P}ftp"
COMPAT = f"{P}common-compat"
STANDARD = f"{P}standard"
OPENLINEAGE = f"{P}openlineage"
get_released_versions = lower_deps.get_released_versions


def dist(name, *requires, version="1.0.0", extras=(), source=None):
    return lower_deps.Distribution(name, version, requires, extras, source)


@pytest.fixture
def installed(tmp_path):
    installed = [
        dist(
            TESTED,
            f"{COMPAT}>=1.8.0",
            f'{OPENLINEAGE}; extra == "openlineage"',
            extras=("openlineage",),
            source=tmp_path / "ftp",
        ),
        dist("apache-airflow-core", f"{STANDARD}>=1.9.0", f"{COMPAT}>=1.7.4", source=tmp_path / "core"),
        dist(COMPAT, source=tmp_path / "compat"),
        dist(STANDARD, f"{COMPAT}>=1.24.0", source=tmp_path / "standard"),
        dist(OPENLINEAGE, source=tmp_path / "openlineage"),
        dist(f"{P}from-pypi"),
    ]
    return {d.name: d for d in installed}


RELEASES = [Version(v) for v in ("1.0.0", "1.8.0", "1.9.0", "1.20.0", "1.24.0", "2.0.0")]


@pytest.fixture(autouse=True)
def released():
    with mock.patch.object(lower_deps, "get_released_versions", autospec=True) as get_released:
        get_released.return_value = RELEASES
        yield get_released


def write_pyproject(source, content):
    source.mkdir(parents=True)
    (source / "pyproject.toml").write_text(content)


def test_lowers_workspace_providers_except_the_tested_one(installed):
    assert lower_deps.find_providers_to_lower(TESTED, installed) == {COMPAT, STANDARD, OPENLINEAGE}


def test_keeps_next_version_dependency_on_the_checkout(installed):
    write_pyproject(installed[TESTED].source, f'    "{COMPAT}>=1.8.0",  # use next version\n')

    assert lower_deps.find_providers_to_lower(TESTED, installed) == {STANDARD, OPENLINEAGE}


def test_follows_next_version_of_a_kept_provider(installed):
    write_pyproject(installed[TESTED].source, f'    "{STANDARD}>=1.9.0",  # use next version\n')
    write_pyproject(installed[STANDARD].source, f'    "{COMPAT}>=1.24.0",  # use next version\n')

    assert lower_deps.find_providers_to_lower(TESTED, installed) == {OPENLINEAGE}


def test_keeps_provider_with_an_unreleased_floor_on_the_checkout(installed, released, capsys):
    # standard on the checkout is lowerable, but nothing on PyPI reaches the compat floor it declares
    installed[STANDARD] = dist(STANDARD, f"{COMPAT}>=1.24.0", source=installed[STANDARD].source)
    installed[TESTED] = dist(TESTED, f"{STANDARD}>=1.30.0", source=installed[TESTED].source)
    released.side_effect = lambda name: [Version("1.23.0")]

    assert lower_deps.find_released_providers_to_lower(TESTED, installed) == {OPENLINEAGE}
    output = capsys.readouterr().out
    assert f"Keeping {STANDARD} on the checkout" in output
    assert f"Keeping {COMPAT} on the checkout" in output


def test_keeps_provider_that_was_never_released(installed, released):
    released.side_effect = lambda name: [] if name == OPENLINEAGE else RELEASES

    assert lower_deps.find_released_providers_to_lower(TESTED, installed) == {COMPAT, STANDARD}


def test_bounds_ignore_providers_being_lowered(installed):
    required, combined = lower_deps.get_bounds(TESTED, {COMPAT, STANDARD, OPENLINEAGE}, installed)

    assert required[COMPAT].contains("1.8.0")
    assert not required[COMPAT].contains("1.7.4")
    assert str(required[STANDARD]) == ">=1.9.0"
    assert str(required[OPENLINEAGE]) == str(combined[OPENLINEAGE]) == ""


def test_optional_bound_is_not_treated_as_required(installed):
    installed[TESTED] = dist(TESTED, f'{OPENLINEAGE}>=2.0.0; extra == "openlineage"', extras=("openlineage",))

    required, combined = lower_deps.get_bounds(TESTED, {OPENLINEAGE}, installed)

    assert str(required[OPENLINEAGE]) == ""
    assert str(combined[OPENLINEAGE]) == ">=2.0.0"


@pytest.fixture
def lowered(installed):
    return installed | {
        COMPAT: dist(COMPAT, version="1.8.0"),
        STANDARD: dist(STANDARD, version="1.9.0"),
    }


@mock.patch.object(lower_deps, "get_installed_distributions", autospec=True)
@mock.patch.object(lower_deps.subprocess, "run", autospec=True)
def test_installs_lowest_then_newest_with_pins(run, get_installed, installed, lowered):
    get_installed.side_effect = [installed, lowered, lowered, lowered]

    lower_deps.lower_dependencies(TESTED)

    first, second, check = (c.args[0] for c in run.call_args_list)
    assert "lowest-direct" in first
    assert f"{STANDARD}>=1.9.0" in first
    assert "lowest-direct" not in second
    assert {f"{COMPAT}==1.8.0", f"{STANDARD}==1.9.0", OPENLINEAGE} <= set(second)
    assert check[:3] == ["uv", "pip", "check"]


@mock.patch.object(lower_deps, "get_installed_distributions", autospec=True)
@mock.patch.object(lower_deps.subprocess, "run", autospec=True)
def test_pins_are_relaxed_only_when_nothing_fits(run, get_installed, installed, lowered, capsys):
    raised = lowered | {STANDARD: dist(STANDARD, version="1.20.0")}
    # reads: start, before step two, all pinned, one pinned, floors, chosen release, result
    get_installed.side_effect = [installed, lowered, lowered, lowered, lowered, lowered, raised]
    conflict = subprocess.CalledProcessError(1, "uv")
    done = subprocess.CompletedProcess("uv", 0)
    run.side_effect = [done, conflict, conflict, done, done, done]

    lower_deps.lower_dependencies(TESTED)

    _, _, pinned, relaxed, lowered_again, _ = (c.args[0] for c in run.call_args_list)
    assert f"{STANDARD}==1.9.0" in pinned
    assert f"{STANDARD}>=1.9.0" in relaxed
    assert "lowest-direct" not in relaxed
    assert "lowest-direct" in lowered_again
    assert {f"{OPENLINEAGE}==1.0.0", f"{STANDARD}>=1.9.0"} <= set(lowered_again)
    assert f"Raised {STANDARD} from 1.9.0 to 1.20.0" in capsys.readouterr().out


@mock.patch.object(lower_deps, "get_installed_distributions", autospec=True)
@mock.patch.object(lower_deps.subprocess, "run", autospec=True)
def test_failed_install_is_not_swallowed(run, get_installed, installed):
    get_installed.return_value = installed
    run.side_effect = subprocess.CalledProcessError(1, "uv")

    with pytest.raises(subprocess.CalledProcessError):
        lower_deps.lower_dependencies(TESTED)


@mock.patch.object(lower_deps, "fetch_pypi_metadata", autospec=True)
def test_released_versions_skip_yanked_and_empty_releases(fetch):
    releases = {"1.0.0": [{"yanked": False}], "1.1.0": [{"yanked": True}], "1.2.0": []}
    fetch.return_value.status_code = 200
    fetch.return_value.json.return_value = {"releases": releases}

    assert get_released_versions(COMPAT) == [Version("1.0.0")]


@mock.patch.object(lower_deps, "fetch_pypi_metadata", autospec=True)
def test_unknown_project_has_no_released_versions(fetch):
    fetch.return_value.status_code = 404

    assert get_released_versions(COMPAT) == []
