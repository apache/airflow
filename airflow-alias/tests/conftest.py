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
"""
Fixtures of the ``airflow`` alias tests.

Where the packages come from:

* ``AIRFLOW_ALIAS_WHEELS_DIR``: a directory with the wheels under test (``apache-airflow``, ``-core``,
  ``-task-sdk``, ``-providers-standard``, ``-providers-common-compat`` and ``airflow``), for example the
  ``dist`` directory of ``breeze release-management prepare-airflow-distributions``. Whatever is not in it
  is built from the sources with ``uv build``, and so is everything when the variable is not set.
* ``AIRFLOW_ALIAS_NEXT_WHEELS_DIR``: a directory with a second build (``airflow``, ``apache-airflow`` and
  ``apache-airflow-core`` at a higher version) to upgrade to. Without it, the next patch version is made
  from the first build by rewriting the version in its metadata.
* ``AIRFLOW_ALIAS_MIRROR_DIR``: a directory with the third-party dependencies, which is filled when it is
  empty. Without it, the dependencies are downloaded once per run. This is the only use of PyPI.
* ``AIRFLOW_ALIAS_TEST_PYTHON``: the Python of the environments (default ``3.12``).

Every test installs from a directory that holds the wheels under test and the third-party dependencies, with
the package index switched off. The real PyPI has a placeholder called ``airflow`` from 2018, and nothing
that is installed here may come from it.
"""

from __future__ import annotations

import os
from pathlib import Path

import pytest
from helpers import (
    ALIAS_DISTRIBUTION,
    DEFAULT_TEST_PYTHON,
    WHEEL_PACKAGES,
    NextRelease,
    VirtualEnvironment,
    add_to_pool,
    assert_pool_has_only_local_airflow,
    build_distribution,
    build_mirror,
    create_virtual_environment,
    find_artifacts,
    find_wheel,
    hermetic_environment,
    next_patch_version,
    read_wheel,
    rewrite_wheel,
)

LOCAL_WHEEL_DISTRIBUTIONS = (ALIAS_DISTRIBUTION, *WHEEL_PACKAGES)
# What a second build has to contain for the upgrade tests: the alias, core, and the meta package that pins core.
UPGRADED_DISTRIBUTIONS = (ALIAS_DISTRIBUTION, "apache-airflow", "apache-airflow-core")


@pytest.fixture(scope="session")
def test_python() -> str:
    return os.environ.get("AIRFLOW_ALIAS_TEST_PYTHON", DEFAULT_TEST_PYTHON)


@pytest.fixture(scope="session")
def session_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return tmp_path_factory.mktemp("airflow-alias")


@pytest.fixture(scope="session")
def cache_dir(session_dir: Path) -> Path:
    return session_dir / "caches"


@pytest.fixture(scope="session")
def wheels_a(session_dir: Path) -> Path:
    """The wheels under test: the given ones, and the sources' build of every distribution that is missing."""
    directory = session_dir / "wheels-a"
    directory.mkdir()
    given = os.environ.get("AIRFLOW_ALIAS_WHEELS_DIR")
    for distribution in LOCAL_WHEEL_DISTRIBUTIONS:
        if given:
            artifacts = [
                *find_artifacts(Path(given).resolve(), distribution),
                *find_artifacts(Path(given).resolve(), distribution, ".tar.gz"),
            ]
            add_to_pool(directory, *artifacts)
        if not find_artifacts(directory, distribution):
            build_distribution(distribution, directory)
        find_wheel(directory, distribution)
    return directory


@pytest.fixture(scope="session")
def version_a(wheels_a: Path) -> str:
    return read_wheel(find_wheel(wheels_a, ALIAS_DISTRIBUTION)).version


@pytest.fixture(scope="session")
def next_release(session_dir: Path, wheels_a: Path, version_a: str) -> NextRelease:
    """A second release of the alias and core to upgrade to."""
    given = os.environ.get("AIRFLOW_ALIAS_NEXT_WHEELS_DIR")
    if given:
        directory = Path(given).resolve()
        version = read_wheel(find_wheel(directory, ALIAS_DISTRIBUTION)).version
        for distribution in UPGRADED_DISTRIBUTIONS:
            assert read_wheel(find_wheel(directory, distribution)).version == version
        assert version != version_a
        return NextRelease(directory, version)
    version = next_patch_version(version_a)
    directory = session_dir / "wheels-b"
    for distribution in UPGRADED_DISTRIBUTIONS:
        rewrite_wheel(find_wheel(wheels_a, distribution), directory, new_version=version)
    return NextRelease(directory, version)


@pytest.fixture(scope="session")
def mirror(wheels_a: Path, session_dir: Path, test_python: str, version_a: str) -> Path:
    """Third-party dependencies of the wheels under test, without any distribution of Airflow itself."""
    given = os.environ.get("AIRFLOW_ALIAS_MIRROR_DIR")
    directory = Path(given).resolve() if given else session_dir / "mirror"
    if not any(directory.glob("*.whl")):
        constraints = [
            f"{distribution}=={read_wheel(find_wheel(wheels_a, distribution)).version}"
            for distribution in LOCAL_WHEEL_DISTRIBUTIONS
        ]
        build_mirror(
            directory,
            [wheels_a],
            [f"apache-airflow=={version_a}", f"{ALIAS_DISTRIBUTION}=={version_a}"],
            constraints,
            test_python,
        )
    return directory


@pytest.fixture(scope="session")
def pool_a(session_dir: Path, mirror: Path, wheels_a: Path) -> Path:
    """Everything that installing the wheels under test needs, and no index."""
    local_wheels = [find_wheel(wheels_a, distribution) for distribution in LOCAL_WHEEL_DISTRIBUTIONS]
    pool = add_to_pool(session_dir / "pool-a", mirror, *local_wheels)
    assert_pool_has_only_local_airflow(pool, [wheels_a])
    return pool


@pytest.fixture(scope="session")
def pool_a_and_next(session_dir: Path, pool_a: Path, wheels_a: Path, next_release: NextRelease) -> Path:
    pool = add_to_pool(session_dir / "pool-a-and-next", pool_a, next_release.wheels_dir)
    assert_pool_has_only_local_airflow(pool, [wheels_a, next_release.wheels_dir])
    return pool


@pytest.fixture(scope="session")
def pool_a_with_alias_without_command(session_dir: Path, pool_a: Path, wheels_a: Path) -> Path:
    """The same, but the alias does not declare the `airflow` command: a negative control for `uvx`."""
    stripped = rewrite_wheel(
        find_wheel(wheels_a, ALIAS_DISTRIBUTION),
        session_dir / "alias-without-command",
        drop_entry_points=True,
    )
    return add_to_pool(session_dir / "pool-a-no-command", pool_a, stripped)


@pytest.fixture(params=["pip", "uv"])
def installer(request: pytest.FixtureRequest) -> str:
    return request.param


@pytest.fixture
def venv(tmp_path: Path, cache_dir: Path, installer: str, test_python: str) -> VirtualEnvironment:
    """A new virtual environment with nothing in it, for each test."""
    env = hermetic_environment(tmp_path / "home", cache_dir)
    return create_virtual_environment(tmp_path / "venv", env, installer, test_python)


@pytest.fixture
def tool_env(tmp_path: Path, test_python: str) -> dict[str, str]:
    """An environment for `uv tool` and `uvx`, with a cache and tool directories of its own."""
    env = hermetic_environment(tmp_path / "home", tmp_path / "cache")
    env.update(
        {
            "UV_TOOL_DIR": str(tmp_path / "uv-tools"),
            "UV_TOOL_BIN_DIR": str(tmp_path / "uv-tool-bin"),
            "UV_PYTHON": test_python,
        }
    )
    return env
