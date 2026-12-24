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
Lifecycle of the ``airflow`` distribution in clean environments, installed from the wheels under test only.

Each test starts from an empty virtual environment (or an empty `uv tool` directory) and, after every
transition, checks that the `airflow` command exists, runs, and reports the version of core that is installed.
"""

from __future__ import annotations

import json
import platform
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pytest
from helpers import (
    VirtualEnvironment,
    assert_airflow_command_reports,
    assert_installed,
    hermetic_environment,
    run,
)

if TYPE_CHECKING:
    from helpers import NextRelease

# What `uvx` says when the command it was asked to run is supplied by a dependency of the requested package.
DEPENDENCY_WARNING = "is not provided by package"


def run_uv_tool(tool_env: dict[str, str], pool: Path, *arguments: str):
    """
    Run a `uv tool` subcommand with the pool as its only source of packages.

    ``--no-index`` goes right after the subcommand: for `uv tool run` it has to come before the tool.
    """
    subcommand, *rest = arguments
    index_arguments = [] if subcommand == "uninstall" else ["--no-index"]
    return run(
        ["uv", "tool", subcommand, *index_arguments, *rest],
        env={**tool_env, "UV_FIND_LINKS": str(pool)},
        cwd=Path(tool_env["UV_TOOL_DIR"]).parent,
        check=False,
    )


class TestPipAndUv:
    def test_clean_install(self, venv: VirtualEnvironment, pool_a: Path, version_a: str):
        venv.install(pool_a, f"airflow=={version_a}")

        assert_installed(venv, alias=version_a, core=version_a)
        assert_airflow_command_reports(venv, version_a)

    def test_alias_adds_no_code_next_to_core(self, venv: VirtualEnvironment, pool_a: Path, version_a: str):
        venv.install(pool_a, f"airflow=={version_a}")

        code = (
            "import importlib.metadata as m\n"
            "alias = [str(f) for f in m.files('airflow')]\n"
            "print([f for f in alias if not f.startswith(('airflow-', '../../../bin/', '../../bin/'))])\n"
        )
        result = run([venv.python, "-c", code], env=venv.env, cwd=venv.path.parent)
        assert result.stdout.strip() == "[]"

    def test_upgrade_alias_and_core_together(
        self,
        venv: VirtualEnvironment,
        pool_a_and_next: Path,
        version_a: str,
        next_release: NextRelease,
    ):
        venv.install(pool_a_and_next, f"airflow=={version_a}")
        assert_installed(venv, alias=version_a, core=version_a)
        assert_airflow_command_reports(venv, version_a)

        venv.install(pool_a_and_next, f"airflow=={next_release.version}")

        assert_installed(venv, alias=next_release.version, core=next_release.version)
        assert_airflow_command_reports(venv, next_release.version)

    def test_alias_installs_onto_an_environment_that_has_core(
        self, venv: VirtualEnvironment, pool_a: Path, version_a: str
    ):
        venv.install(pool_a, f"apache-airflow-core=={version_a}")
        assert_installed(venv, alias=None, core=version_a)
        assert_airflow_command_reports(venv, version_a)

        venv.install(pool_a, f"airflow=={version_a}")

        assert_installed(venv, alias=version_a, core=version_a)
        assert_airflow_command_reports(venv, version_a)
        assert venv.check_dependencies().returncode == 0

    def test_upgrading_core_alone_runs_the_new_core_and_the_installer_check_reports_the_alias(
        self,
        venv: VirtualEnvironment,
        pool_a_and_next: Path,
        version_a: str,
        next_release: NextRelease,
    ):
        """
        The alias pins core, but neither pip nor uv refuses to upgrade core on its own.

        What a user is left with is the new core behind the command, and an alias that says otherwise in
        `pip check` and `uv pip check`.
        """
        venv.install(pool_a_and_next, f"airflow=={version_a}")

        venv.install(pool_a_and_next, f"apache-airflow-core=={next_release.version}")

        assert_installed(venv, alias=version_a, core=next_release.version)
        assert_airflow_command_reports(venv, next_release.version)
        check = venv.check_dependencies()
        assert check.returncode != 0
        assert "apache-airflow-core" in check.stdout + check.stderr

    @pytest.mark.xfail(
        strict=True,
        raises=AssertionError,
        reason=(
            "The alias and core install the same file, bin/airflow. Uninstalling the alias removes it, and "
            "pip and uv do not track that core still owns it. uv needs the command in the alias to not warn "
            "in `uvx airflow`, so the alias cannot leave it out. See airflow-alias/README.md."
        ),
    )
    def test_command_survives_uninstalling_the_alias(
        self, venv: VirtualEnvironment, pool_a: Path, version_a: str
    ):
        venv.install(pool_a, f"airflow=={version_a}")

        venv.uninstall("airflow")

        assert_installed(venv, alias=None, core=version_a)
        assert_airflow_command_reports(venv, version_a)

    def test_core_works_as_a_module_after_uninstalling_the_alias(
        self, venv: VirtualEnvironment, pool_a: Path, version_a: str
    ):
        venv.install(pool_a, f"airflow=={version_a}")

        venv.uninstall("airflow")

        assert_installed(venv, alias=None, core=version_a)
        result = run([venv.python, "-m", "airflow", "version"], env=venv.env, cwd=venv.path.parent)
        assert result.stdout.strip().splitlines()[-1] == version_a

    def test_reinstalling_core_restores_the_command_after_uninstalling_the_alias(
        self, venv: VirtualEnvironment, pool_a: Path, version_a: str
    ):
        venv.install(pool_a, f"airflow=={version_a}")
        venv.uninstall("airflow")

        venv.install(pool_a, f"apache-airflow-core=={version_a}", reinstall_without_dependencies=True)

        assert_installed(venv, alias=None, core=version_a)
        assert_airflow_command_reports(venv, version_a)


@dataclass
class UvProject:
    """A uv project whose environment is changed by editing its dependencies and running `uv sync`."""

    directory: Path
    env: dict[str, str]
    pool: Path
    python: str

    @property
    def environment(self) -> VirtualEnvironment:
        return VirtualEnvironment(path=self.directory / ".venv", env=self.env, installer="uv")

    def sync(self, *requirements: str, reinstall_packages: tuple[str, ...] = ()) -> None:
        # One platform and Python, because the locally built wheels cover no more than that.
        marker = f"sys_platform == '{sys.platform}' and platform_machine == '{platform.machine()}'"
        lines = [
            "[project]",
            'name = "alias-project"',
            'version = "0"',
            f'requires-python = "=={self.python}.*"',
            f"dependencies = {json.dumps(list(requirements))}",
            "",
            "[tool.uv]",
            f"environments = [{json.dumps(marker)}]",
        ]
        (self.directory / "pyproject.toml").write_text("\n".join(lines) + "\n")
        reinstall = [argument for name in reinstall_packages for argument in ("--reinstall-package", name)]
        run(
            ["uv", "sync", "--no-index", "--find-links", self.pool, *reinstall],
            env=self.env,
            cwd=self.directory,
        )


@pytest.fixture
def uv_project(tmp_path: Path, cache_dir: Path, pool_a: Path, test_python: str) -> UvProject:
    directory = tmp_path / "project"
    directory.mkdir()
    env = hermetic_environment(tmp_path / "home", cache_dir)
    env["UV_PYTHON"] = test_python
    return UvProject(directory=directory, env=env, pool=pool_a, python=test_python)


class TestUvProject:
    @pytest.mark.xfail(
        strict=True,
        raises=AssertionError,
        reason=(
            "The same file, bin/airflow, as in `uv pip uninstall airflow`: `uv sync` removes the alias from the "
            "environment of a project that no longer lists it, and with it the command that core installed. "
            "See airflow-alias/README.md."
        ),
    )
    def test_command_survives_dropping_the_alias_from_a_project(self, uv_project: UvProject, version_a: str):
        uv_project.sync(f"airflow=={version_a}")
        assert_installed(uv_project.environment, alias=version_a, core=version_a)
        assert_airflow_command_reports(uv_project.environment, version_a)

        uv_project.sync(f"apache-airflow-core=={version_a}")

        assert_installed(uv_project.environment, alias=None, core=version_a)
        assert_airflow_command_reports(uv_project.environment, version_a)

    def test_reinstalling_core_restores_the_command_after_dropping_the_alias_from_a_project(
        self, uv_project: UvProject, version_a: str
    ):
        uv_project.sync(f"airflow=={version_a}")
        uv_project.sync(f"apache-airflow-core=={version_a}")

        uv_project.sync(f"apache-airflow-core=={version_a}", reinstall_packages=("apache-airflow-core",))

        assert_installed(uv_project.environment, alias=None, core=version_a)
        assert_airflow_command_reports(uv_project.environment, version_a)


class TestUvTool:
    def test_uvx_runs_the_command_without_a_warning_about_a_dependency(
        self, tool_env: dict[str, str], pool_a: Path, version_a: str
    ):
        result = run_uv_tool(tool_env, pool_a, "run", "airflow", "version")

        assert result.returncode == 0, result.stderr
        assert DEPENDENCY_WARNING not in result.stderr
        assert result.stdout.strip().splitlines()[-1] == version_a

    def test_uvx_warns_when_the_alias_does_not_declare_the_command(
        self, tool_env: dict[str, str], pool_a_with_alias_without_command: Path, version_a: str
    ):
        """Without this, the test above could pass for the wrong reason."""
        result = run_uv_tool(tool_env, pool_a_with_alias_without_command, "run", "airflow", "version")

        assert result.returncode == 0, result.stderr
        assert DEPENDENCY_WARNING in result.stderr
        assert "apache-airflow-core" in result.stderr

    def test_tool_install_and_uninstall(self, tool_env: dict[str, str], pool_a: Path, version_a: str):
        command = Path(tool_env["UV_TOOL_BIN_DIR"]) / "airflow"

        install = run_uv_tool(tool_env, pool_a, "install", "airflow")
        assert install.returncode == 0, install.stderr
        assert DEPENDENCY_WARNING not in install.stderr
        result = run([command, "version"], env=tool_env)
        assert result.stdout.strip().splitlines()[-1] == version_a

        uninstall = run_uv_tool(tool_env, pool_a, "uninstall", "airflow")
        assert uninstall.returncode == 0, uninstall.stderr
        assert not command.exists()

    def test_tool_upgrade_moves_the_alias_and_core_together(
        self,
        tool_env: dict[str, str],
        pool_a: Path,
        pool_a_and_next: Path,
        version_a: str,
        next_release: NextRelease,
    ):
        command = Path(tool_env["UV_TOOL_BIN_DIR"]) / "airflow"
        assert run_uv_tool(tool_env, pool_a, "install", "airflow").returncode == 0
        assert run([command, "version"], env=tool_env).stdout.strip().splitlines()[-1] == version_a

        upgrade = run_uv_tool(tool_env, pool_a_and_next, "upgrade", "airflow")

        assert upgrade.returncode == 0, upgrade.stderr
        result = run([command, "version"], env=tool_env)
        assert result.stdout.strip().splitlines()[-1] == next_release.version


def test_the_environment_of_the_tests_cannot_reach_pypi(venv: VirtualEnvironment):
    """Everything above installs from a pool: a request to PyPI has to fail rather than succeed quietly."""
    code = "import urllib.request; urllib.request.urlopen('https://pypi.org/simple/airflow/', timeout=10)"

    result = run([venv.python, "-c", code], env=venv.env, cwd=venv.path.parent, check=False)

    assert result.returncode != 0
