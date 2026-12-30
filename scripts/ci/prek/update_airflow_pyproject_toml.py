#!/usr/bin/env python
#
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
# requires-python = ">=3.11,<3.12"
# dependencies = [
#   "packaging>=25",
#   "rich>=13.6.0",
#   "pyyaml",
# ]
# ///
"""
Test for an order of dependencies in setup.py
"""

from __future__ import annotations

import json
import sys
import tomllib
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

from common_prek_utils import (
    AIRFLOW_ROOT_PATH,
    EXCLUDED_PLATFORM_MACHINES,
    console,
    get_all_provider_ids,
    insert_documentation,
)
from packaging.version import Version, parse as parse_version

AIRFLOW_PYPROJECT_TOML_FILE = AIRFLOW_ROOT_PATH / "pyproject.toml"
AIRFLOW_CORE_ROOT_PATH = AIRFLOW_ROOT_PATH / "airflow-core"
AIRFLOW_CORE_PYPROJECT_TOML_FILE = AIRFLOW_CORE_ROOT_PATH / "pyproject.toml"

AIRFLOW_TASK_SDK_ROOT_PATH = AIRFLOW_ROOT_PATH / "task-sdk"
AIRFLOW_TASK_SDK_PYPROJECT_TOML_FILE = AIRFLOW_TASK_SDK_ROOT_PATH / "pyproject.toml"

PROVIDERS_DIR = AIRFLOW_ROOT_PATH / "providers"
DEPRECATED_PROVIDERS_DIR = AIRFLOW_ROOT_PATH / "deprecated-providers"

START_OPTIONAL_DEPENDENCIES = (
    "# Automatically generated airflow optional dependencies (update_airflow_pyproject_toml.py)"
)
END_OPTIONAL_DEPENDENCIES = "# End of automatically generated airflow optional dependencies"

START_MYPY_PATHS = "    # Automatically generated mypy paths (update_airflow_pyproject_toml.py)"
END_MYPY_PATHS = "    # End of automatically generated mypy paths"

START_WORKSPACE_ITEMS = (
    "# Automatically generated provider workspace items (update_airflow_pyproject_toml.py)"
)
END_WORKSPACE_ITEMS = "# End of automatically generated provider workspace items"

START_PROVIDER_WORKSPACE_MEMBERS = (
    "    # Automatically generated provider workspace members (update_airflow_pyproject_toml.py)"
)
END_PROVIDER_WORKSPACE_MEMBERS = "    # End of automatically generated provider workspace members"

START_EXCLUDE_NEWER_PACKAGE = (
    "# Automatically generated exclude-newer-package entries (update_airflow_pyproject_toml.py)"
)
END_EXCLUDE_NEWER_PACKAGE = "# End of automatically generated exclude-newer-package entries"

START_EXCLUDE_NEWER_PACKAGE_PIP = (
    "# Automatically generated exclude-newer-package-pip entries (update_airflow_pyproject_toml.py)"
)
END_EXCLUDE_NEWER_PACKAGE_PIP = "# End of automatically generated exclude-newer-package-pip entries"

CUT_OFF_TIMEDELTA = timedelta(days=6 * 30)


# Temporary override for providers that are not yet included in constraints or when they need
# minimum versions for compatibility with Airflow 3
MIN_VERSION_OVERRIDE: dict[str, Version] = {
    "amazon": parse_version("2.1.3"),
    # This script does not generate the fab-oauth, github-enterprise and google-auth extras in
    # pyproject.toml. When you change this fab minimum, set the same minimum in those extras by hand.
    "fab": parse_version("3.10.2"),
    "openlineage": parse_version("2.3.0"),
    "git": parse_version("0.0.2"),
    "common.messaging": parse_version("2.0.0"),
    "elasticsearch": parse_version("6.6.0"),
    "opensearch": parse_version("1.9.3"),
}


def get_optional_dependencies(pyproject_toml_path: Path) -> list[str]:
    airflow_core_toml_dict = tomllib.loads(pyproject_toml_path.read_text())
    return airflow_core_toml_dict["project"]["optional-dependencies"].keys()


def provider_distribution_name(provider_id: str) -> str:
    return f"apache-airflow-providers-{provider_id.replace('.', '-')}"


def provider_path(provider_id: str) -> str:
    return f"{provider_id.replace('.', '/')}"


PROVIDER_METADATA_FILE_PATH = AIRFLOW_ROOT_PATH / "generated" / "provider_metadata.json"
PROVIDER_DEPENDENCIES_FILE_PATH = AIRFLOW_ROOT_PATH / "generated" / "provider_dependencies.json"

file_list = sys.argv[1:]


def _read_toml(path: Path) -> dict[str, Any]:
    return tomllib.loads(path.read_text())


def get_deprecated_provider_ids() -> set[str]:
    return {
        path.parent.relative_to(DEPRECATED_PROVIDERS_DIR).as_posix().replace("/", ".")
        for path in DEPRECATED_PROVIDERS_DIR.glob("**/provider.yaml")
    }


def get_all_workspace_component_names() -> list[str]:
    """Get all workspace component names from [tool.uv.sources] in pyproject.toml."""
    toml_dict = _read_toml(AIRFLOW_PYPROJECT_TOML_FILE)
    sources = toml_dict.get("tool", {}).get("uv", {}).get("sources", {})
    return sorted(
        name for name, value in sources.items() if isinstance(value, dict) and value.get("workspace")
    )


def get_local_provider_version(provider_id: str) -> Version | None:
    provider_pyproject = PROVIDERS_DIR / provider_path(provider_id) / "pyproject.toml"
    if not provider_pyproject.exists():
        return None
    try:
        provider_toml = _read_toml(provider_pyproject)
    except Exception:
        return None
    version_str = provider_toml.get("project", {}).get("version")
    if not version_str:
        return None
    return parse_version(version_str)


def _fallback_provider_version(
    provider_id: str, min_version_override: Version | None
) -> tuple[Version | None, str]:
    if min_version_override:
        console.print(
            f"[yellow]Provider id {provider_id} min version fallback:[/] "
            f"MIN_VERSION_OVERRIDE -> {min_version_override}"
        )
        return min_version_override, f" # Set from MIN_VERSION_OVERRIDE in {Path(__file__).name}"
    local_version = get_local_provider_version(provider_id)
    if local_version:
        console.print(
            f"[yellow]Provider id {provider_id} min version fallback:[/] "
            f"local provider pyproject.toml -> {local_version}"
        )
        # No trailing comment: a local-fallback version flips to a real PyPI release
        # without any other change to the pin, and a stale comment would then trigger
        # the update-pyproject-toml prek hook on unrelated PRs / on main.
        return local_version, ""
    return None, ""


def find_min_provider_version(
    provider_id: str, provider_metadata: dict[str, Any]
) -> tuple[Version | None, str]:
    console.print(f"[bright_blue]Finding min version for provider id:[/] {provider_id}")
    metadata = provider_metadata.get(provider_id)
    # We should periodically update the starting date to avoid pip install resolution issues
    cut_off_date = datetime.fromisoformat("2024-10-12T00:00:00Z")
    last_version_newer_than_cutoff: Version | None = None
    date_released: datetime | None = None
    min_version_override = MIN_VERSION_OVERRIDE.get(provider_id)
    override_comment = ""
    if not metadata:
        last_version_newer_than_cutoff, override_comment = _fallback_provider_version(
            provider_id, min_version_override
        )
    else:
        versions: list[Version] = sorted([parse_version(version) for version in metadata], reverse=True)
        for version in versions:
            provider_info = metadata[str(version)]
            date_released = datetime.strptime(provider_info["date_released"], "%Y-%m-%dT%H:%M:%SZ").replace(
                tzinfo=UTC
            )
            if date_released < cut_off_date:
                break
            last_version_newer_than_cutoff = version
        if not last_version_newer_than_cutoff:
            last_version_newer_than_cutoff, override_comment = _fallback_provider_version(
                provider_id, min_version_override
            )
    if date_released:
        console.print(
            f"[bright_blue]Provider id {provider_id} min version found:[/] "
            f"{last_version_newer_than_cutoff} (date {date_released})"
        )
    else:
        console.print(
            f"[yellow]Provider id {provider_id} has no released versions newer than cutoff date {cut_off_date}![/]"
        )
    if last_version_newer_than_cutoff:
        if min_version_override and min_version_override > last_version_newer_than_cutoff:
            console.print(
                f"[yellow]Overriding provider id {provider_id} min version:[/] {min_version_override} "
                f"set from hard-coded versions.\n\n"
                f"[yellow]Modify MIN_VERSION_OVERRIDE in {__file__} to set different version![/]\n"
            )
            last_version_newer_than_cutoff = min_version_override
            override_comment = f" # Set from MIN_VERSION_OVERRIDE in {Path(__file__).name}"
    return last_version_newer_than_cutoff, override_comment


PROVIDER_MIN_VERSIONS: dict[str, str | None] = {}


def get_exclusion_marker(provider_dependencies: dict[str, Any]) -> str:
    """
    Return an environment marker string for a provider's supported environments.

    Combines ``excluded-python-versions`` and ``excluded-platforms`` from the
    provider metadata into a single PEP 508 marker.

    If none is set, it returns an empty str.
    """
    if not provider_dependencies:
        return ""
    conditions = []
    for version in provider_dependencies.get("excluded-python-versions", []):
        if version.count(".") == 2:
            conditions.append(f'python_full_version !=\\"{version}.*\\"')
        else:
            conditions.append(f'python_version !=\\"{version}\\"')
    for platform in provider_dependencies.get("excluded-platforms", []):
        conditions.extend(
            f'platform_machine !=\\"{machine}\\"' for machine in EXCLUDED_PLATFORM_MACHINES.get(platform, [])
        )
    if conditions:
        return f"; {' and '.join(conditions)}"
    return ""


def build_provider_dependency_entries(
    provider_id: str,
    distribution_name: str,
    min_provider_version: Version | None,
    comment: str,
    exclusion_marker: str,
) -> tuple[str, str]:
    """Return the provider's own extra and its line in the ``all`` extra, both carrying the marker."""
    if min_provider_version:
        requirement = f"{distribution_name}>={min_provider_version}{exclusion_marker}"
        return (
            f'"{provider_id}" = [\n    "{requirement}"{comment}\n]\n',
            f'    "{requirement}",{comment}\n',
        )
    requirement = f"{distribution_name}{exclusion_marker}"
    return f'"{provider_id}" = [\n    "{requirement}"\n]\n', f'    "{requirement}",\n'


if __name__ == "__main__":
    console.print("[bright_blue]Updating min-provider versions in apache-airflow\n")
    all_providers_metadata = json.loads(PROVIDER_METADATA_FILE_PATH.read_text())
    all_providers_dependencies = json.loads(PROVIDER_DEPENDENCIES_FILE_PATH.read_text())

    all_optional_dependencies = []
    optional_airflow_core_dependencies = get_optional_dependencies(AIRFLOW_CORE_PYPROJECT_TOML_FILE)
    for optional in sorted(optional_airflow_core_dependencies):
        if optional == "all":
            all_optional_dependencies.append('"all-core" = [\n    "apache-airflow-core[all]"\n]\n')
        else:
            all_optional_dependencies.append(f'"{optional}" = [\n    "apache-airflow-core[{optional}]"\n]\n')
    optional_airflow_task_sdk_dependencies = get_optional_dependencies(AIRFLOW_TASK_SDK_PYPROJECT_TOML_FILE)
    all_optional_dependencies.append('"all-task-sdk" = [\n    "apache-airflow-task-sdk[all]"\n]\n')
    # Two lists, because the sections below describe two different things.
    #
    # `all_providers` describes the source tree: mypy has to type-check a not-ready provider and uv
    # has to keep it in the workspace, which is how CI installs it. Only suspended providers drop out.
    #
    # `released_providers` describes what is installable from PyPI. A not-ready provider has never
    # been published, so naming it in an extra makes that extra unsatisfiable - there is no version
    # of it to resolve to.
    all_providers = sorted(get_all_provider_ids(exclude_suspended_providers=True))
    released_providers = sorted(
        get_all_provider_ids(exclude_suspended_providers=True, exclude_not_ready_providers=True)
    )
    all_provider_lines = []
    for provider_id in released_providers:
        distribution_name = provider_distribution_name(provider_id)
        min_provider_version, comment = find_min_provider_version(provider_id, all_providers_metadata)
        exclusion_marker = get_exclusion_marker(all_providers_dependencies.get(provider_id, {}))

        provider_extra, all_provider_line = build_provider_dependency_entries(
            provider_id, distribution_name, min_provider_version, comment, exclusion_marker
        )
        all_optional_dependencies.append(provider_extra)
        all_provider_lines.append(all_provider_line)
    all_optional_dependencies.append('"all" = [\n')
    optional_apache_airflow_dependencies = get_optional_dependencies(AIRFLOW_PYPROJECT_TOML_FILE)
    # Filtered against every provider id rather than against `all_providers`: a provider left out of
    # `all_providers` still has an extra named after it, and testing only against the included ones
    # would sweep that extra in here instead of dropping it - which is how a not-ready provider would
    # come back into `all` through the side door.
    # Deprecated providers keep a hand-maintained extra, which must not get into `all` either.
    every_provider_id = set(get_all_provider_ids()) | get_deprecated_provider_ids()
    all_local_extras = [
        extra
        for extra in sorted(optional_apache_airflow_dependencies)
        if extra not in every_provider_id and not extra.startswith("all")
    ]
    all_optional_dependencies.append(f'    "apache-airflow[{",".join(all_local_extras)}]",\n')
    all_optional_dependencies.append('    "apache-airflow-core[all]",\n')
    all_optional_dependencies.extend(all_provider_lines)
    all_optional_dependencies.append("]\n")
    insert_documentation(
        AIRFLOW_PYPROJECT_TOML_FILE,
        all_optional_dependencies,
        START_OPTIONAL_DEPENDENCIES,
        END_OPTIONAL_DEPENDENCIES,
        False,
        "optional dependencies",
    )
    all_mypy_paths = []
    for provider_id in all_providers:
        provider_mypy_path = f"$MYPY_CONFIG_FILE_DIR/providers/{provider_path(provider_id)}"
        all_mypy_paths.append(f'    "{provider_mypy_path}/src",\n')
        all_mypy_paths.append(f'    "{provider_mypy_path}/tests",\n')
    insert_documentation(
        AIRFLOW_PYPROJECT_TOML_FILE, all_mypy_paths, START_MYPY_PATHS, END_MYPY_PATHS, False, "mypy paths"
    )
    all_workspace_items = []
    for provider_id in all_providers:
        all_workspace_items.append(f"{provider_distribution_name(provider_id)} = {{ workspace = true }}\n")
    insert_documentation(
        AIRFLOW_PYPROJECT_TOML_FILE,
        all_workspace_items,
        START_WORKSPACE_ITEMS,
        END_WORKSPACE_ITEMS,
        False,
        "workspace items",
    )
    all_workspace_members = []
    for provider_id in all_providers:
        all_workspace_members.append(f'    "providers/{provider_path(provider_id)}",\n')
    insert_documentation(
        AIRFLOW_PYPROJECT_TOML_FILE,
        all_workspace_members,
        START_PROVIDER_WORKSPACE_MEMBERS,
        END_PROVIDER_WORKSPACE_MEMBERS,
        False,
        "provider workspace members",
    )
    all_workspace_components = get_all_workspace_component_names()
    exclude_newer_entries = []
    for component in all_workspace_components:
        exclude_newer_entries.append(f"{component} = false\n")
    insert_documentation(
        AIRFLOW_PYPROJECT_TOML_FILE,
        exclude_newer_entries,
        START_EXCLUDE_NEWER_PACKAGE,
        END_EXCLUDE_NEWER_PACKAGE,
        False,
        "exclude-newer-package entries",
    )
    insert_documentation(
        AIRFLOW_PYPROJECT_TOML_FILE,
        exclude_newer_entries,
        START_EXCLUDE_NEWER_PACKAGE_PIP,
        END_EXCLUDE_NEWER_PACKAGE_PIP,
        False,
        "exclude-newer-package-pip entries",
    )
