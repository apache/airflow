#!/usr/bin/env python3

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
# /// script
# requires-python = ">=3.11"
# dependencies = [
#   "packaging>=25",
#   "click>=8.1.8",
#   "rich-click>=1.7.1",
#   "rich>=13.6.0",
# ]
# ///

from __future__ import annotations

import json
import platform
import sys
from typing import Any

from in_container_utils import AIRFLOW_ROOT_PATH, click, console, run_command
from packaging.requirements import Requirement
from packaging.version import Version


def is_python_version_excluded(excluded_python_versions: list[str], python_version: str) -> bool:
    """Match ``X.Y`` entries against the minor and ``X.Y.Z`` entries against the exact patch release."""
    current = Version(python_version).base_version.split(".")
    return any(current[: len(parts)] == parts for parts in (v.split(".") for v in excluded_python_versions))


def get_providers_devel_dependencies(
    providers_dependencies: dict[str, dict[str, Any]], python_version: str
) -> list[str]:
    devel_dependencies: list[str] = []
    for provider_dependencies in providers_dependencies.values():
        if is_python_version_excluded(
            provider_dependencies.get("excluded-python-versions", []), python_version
        ):
            continue
        devel_dependencies.extend(provider_dependencies["devel-deps"])
    return devel_dependencies


def get_devel_common_dependencies(pyproject_toml: str) -> list[str]:
    development_dependencies: list[str] = []
    in_devel_common_dependencies = False
    for line in pyproject_toml.splitlines():
        stripped_line = line.strip()
        if stripped_line.startswith("dependencies = ["):
            in_devel_common_dependencies = True
            continue
        if in_devel_common_dependencies and stripped_line.startswith("]"):
            break
        if in_devel_common_dependencies:
            if not stripped_line.startswith("#"):
                dependency = stripped_line.strip('",')
                requirement = Requirement(dependency)
                marker = requirement.marker
                if marker and not marker.evaluate():
                    continue
                dep = dependency.split(";")[0]
                if dep.startswith("apache-airflow-shared-"):
                    # Installed from shared/<name> by path below. As a bare name, uv keeps the
                    # CI image's editable install, which the Compat and Lowest Deps jobs then
                    # uninstall together with the other editable packages.
                    continue
                if dep.startswith("apache-airflow-devel-common"):
                    local_dep = dep[len("apache-airflow-") :]
                    dep = f"{AIRFLOW_ROOT_PATH}/{local_dep}"
                development_dependencies.append(dep)
    return development_dependencies


@click.command()
@click.option(
    "--constraint",
    required=True,
    envvar="CONSTRAINT",
    help="Constraints file or url to use for installation",
)
@click.option(
    "--github-actions",
    is_flag=True,
    default=False,
    show_default=True,
    envvar="GITHUB_ACTIONS",
    help="Running in GitHub Actions",
)
def install_development_dependencies(constraint: str, github_actions: bool):
    development_dependencies = get_devel_common_dependencies(
        (AIRFLOW_ROOT_PATH / "devel-common" / "pyproject.toml").read_text()
    )
    providers_dependencies = json.loads(
        (AIRFLOW_ROOT_PATH / "generated" / "provider_dependencies.json").read_text()
    )
    development_dependencies.extend(
        get_providers_devel_dependencies(providers_dependencies, platform.python_version())
    )
    # The shared distributions under shared/<name>/ provide the canonical
    # ``airflow_shared.<name>`` namespace used by devel-common. They are marked
    # ``Private :: Do Not Upload`` so they don't get pulled from PyPI by Airflow's
    # transitive deps; install them explicitly from the local source tree so that
    # ``import airflow_shared.X`` works in Lowest Deps and Compat test images that
    # otherwise only ship the embedded ``airflow._shared.X`` / ``airflow.sdk._shared.X``.
    shared_distributions = sorted(
        path.parent.as_posix() for path in (AIRFLOW_ROOT_PATH / "shared").glob("*/pyproject.toml")
    )
    development_dependencies.extend(shared_distributions)
    command = ["uv", "pip", "install", *development_dependencies, "--constraints", constraint]
    result = run_command(command, check=False, github_actions=github_actions)
    if result.returncode != 0:
        console.print("[yellow]Failed to install development dependencies with constraints[/]\n")
        console.print("Trying without constraints\n")
        command = ["uv", "pip", "install", *development_dependencies]
        result = run_command(command, check=False, github_actions=github_actions)
        if result.returncode != 0:
            console.print("[red]Failed to install development dependencies even without constraints[/]")
            sys.exit(1)


if __name__ == "__main__":
    install_development_dependencies()
