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
import re
import shutil
import subprocess
import sys
import urllib.error
import urllib.request
from collections.abc import Generator
from functools import cache, partial
from multiprocessing import get_context
from pathlib import Path
from threading import Lock
from typing import NamedTuple

from airflow_breeze.global_constants import (
    ALL_HISTORICAL_PYTHON_VERSIONS,
    ALL_PYPROJECT_TOML_FILES,
    UPDATE_PROVIDER_DEPENDENCIES_SCRIPT,
)
from airflow_breeze.utils.ci_group import ci_group
from airflow_breeze.utils.console import console_print
from airflow_breeze.utils.github import (
    download_constraints_file,
    format_github_token_scope_guidance,
    get_active_airflow_versions,
    get_tag_date,
    retrieve_github_token,
)
from airflow_breeze.utils.packages import get_provider_distributions_metadata
from airflow_breeze.utils.path_utils import (
    AIRFLOW_PYPROJECT_TOML_FILE_PATH,
    AIRFLOW_ROOT_PATH,
    CONSTRAINTS_CACHE_PATH,
    PROVIDER_DEPENDENCIES_JSON_HASH_PATH,
    PROVIDER_DEPENDENCIES_JSON_PATH,
)
from airflow_breeze.utils.shared_options import get_verbose

_regenerate_provider_deps_lock = Lock()


def get_all_provider_pyproject_toml_provider_yaml_files() -> Generator[Path, None, None]:
    pyproject_toml_content = AIRFLOW_PYPROJECT_TOML_FILE_PATH.read_text().splitlines()
    in_workspace = False
    for line in pyproject_toml_content:
        trimmed_line = line.strip()
        if not in_workspace and trimmed_line.startswith("[tool.uv.workspace]"):
            in_workspace = True
        elif in_workspace:
            if trimmed_line.startswith("#"):
                continue
            if trimmed_line.startswith('"'):
                path = trimmed_line.split('"')[1]
                ALL_PYPROJECT_TOML_FILES.append(AIRFLOW_ROOT_PATH / path / "pyproject.toml")
                if trimmed_line.startswith('"providers/'):
                    yield AIRFLOW_ROOT_PATH / path / "pyproject.toml"
                    yield AIRFLOW_ROOT_PATH / path / "provider.yaml"
            elif trimmed_line.startswith("]"):
                break


@cache  # Note: using functools.cache to avoid multiple dumps in the same run
def regenerate_provider_dependencies_once() -> None:
    """Run provider dependencies regeneration once per interpreter execution.

    This function is safe to call multiple times from different modules; the
    underlying command will only run once. If the underlying command fails the
    CalledProcessError is propagated to the caller.
    """
    with _regenerate_provider_deps_lock:
        # Run the regeneration command from the repository root to ensure correct
        # relative paths if the script expects to be run from AIRFLOW_ROOT_PATH.
        # CI runs this while deciding which jobs run, from the pull request's checkout: --no-config
        # keeps a `[tool.uv]` index the pull request adds to pyproject.toml or uv.toml from choosing
        # where the script's dependencies come from.
        subprocess.check_call(
            ["uv", "run", "--no-config", UPDATE_PROVIDER_DEPENDENCIES_SCRIPT.as_posix()],
            cwd=AIRFLOW_ROOT_PATH,
        )


def _fetch_pypi_released_versions(package_name: str) -> set[str] | None:
    """
    Fetch the set of versions of ``package_name`` released on PyPI.

    Returns ``None`` on network/HTTP error so the caller can skip pruning
    rather than crash a long batch run.
    """
    pypi_url = f"https://pypi.org/pypi/{package_name}/json"
    try:
        with urllib.request.urlopen(pypi_url, timeout=30) as resp:
            data = json.loads(resp.read().decode("utf-8"))
    except (urllib.error.URLError, urllib.error.HTTPError, TimeoutError) as e:
        console_print(f"[warning]Could not fetch PyPI data for {package_name}: {e}")
        return None
    return set((data.get("releases") or {}).keys())


def prune_unreleased_versions_from_provider_yaml(provider_id: str) -> list[str]:
    """
    Check ``versions[1:]`` in a provider's ``provider.yaml`` against PyPI.

    The first entry is intentionally skipped — it is the in-progress next
    release, which is allowed to predate its PyPI publication. For every
    other entry, if PyPI does not list that exact version, the entry is
    removed from the file in place.

    Returns the list of versions that were removed, in original order.
    Returns ``[]`` if nothing was pruned (or PyPI lookup failed).
    """
    import yaml

    # Local import to avoid a circular import: packages.py already depends on
    # provider_dependencies.py via get_provider_dependencies() lookups.
    from airflow_breeze.utils.packages import get_provider_yaml

    provider_yaml_path = get_provider_yaml(provider_id)
    provider_yaml_text = provider_yaml_path.read_text()
    provider_yaml_dict = yaml.safe_load(provider_yaml_text)
    versions: list[str] = provider_yaml_dict.get("versions") or []
    if len(versions) <= 1:
        return []

    package_name = "apache-airflow-providers-" + provider_id.replace(".", "-")
    pypi_released = _fetch_pypi_released_versions(package_name)
    if pypi_released is None:
        # On network failure, leave the file alone — better than deleting
        # entries based on incomplete data.
        return []

    to_prune = [v for v in versions[1:] if v not in pypi_released]
    if not to_prune:
        return []

    new_text = provider_yaml_text
    for v in to_prune:
        # Match the exact line shape produced by _update_version_in_provider_yaml
        # in provider_documentation.py: two-space indent, "- ", version, EOL.
        # `[ \t]*\n` (not `\s*\n`) avoids consuming the next line's newline.
        new_text = re.sub(
            rf"^[ \t]+-[ \t]+{re.escape(v)}[ \t]*\n",
            "",
            new_text,
            count=1,
            flags=re.MULTILINE,
        )

    if new_text != provider_yaml_text:
        provider_yaml_path.write_text(new_text)
    return to_prune


def _calculate_provider_deps_hash():
    import hashlib

    hasher = hashlib.sha256()
    for file in sorted(get_all_provider_pyproject_toml_provider_yaml_files()):
        hasher.update(file.read_bytes())
    return hasher.hexdigest()


@cache
def get_provider_dependencies() -> dict:
    if not PROVIDER_DEPENDENCIES_JSON_PATH.exists():
        calculated_hash = _calculate_provider_deps_hash()
        # We use regular print there as rich console might not be initialized yet here
        print("Regenerating provider dependencies file")
        regenerate_provider_dependencies_once()
        # Only record the hash once regeneration succeeded, otherwise a failed run would
        # leave a sidecar claiming that a missing/stale file is up to date.
        PROVIDER_DEPENDENCIES_JSON_HASH_PATH.write_text(calculated_hash + "\n")
    return json.loads(PROVIDER_DEPENDENCIES_JSON_PATH.read_text())


def _force_regenerate_provider_dependencies() -> None:
    # get_provider_dependencies() only regenerates when the JSON is absent, so the file has
    # to be removed for it to pick up changed provider.yaml/pyproject.toml contents.
    PROVIDER_DEPENDENCIES_JSON_PATH.unlink(missing_ok=True)
    get_provider_dependencies.cache_clear()
    get_provider_dependencies()


def generate_provider_dependencies_if_needed():
    if not PROVIDER_DEPENDENCIES_JSON_PATH.exists() or not PROVIDER_DEPENDENCIES_JSON_HASH_PATH.exists():
        _force_regenerate_provider_dependencies()
    else:
        calculated_hash = _calculate_provider_deps_hash()
        if calculated_hash.strip() != PROVIDER_DEPENDENCIES_JSON_HASH_PATH.read_text().strip():
            _force_regenerate_provider_dependencies()


def get_cross_provider_dependencies(provider_id: str) -> list[str]:
    """Return ids of the providers that the provider depends on."""
    # Lazy import: packages.py depends on this module
    from airflow_breeze.utils.packages import (
        LONG_PROVIDERS_PREFIX,
        get_deprecated_provider_ids,
        get_provider_requirements,
        get_short_package_name,
    )

    if provider_id not in get_deprecated_provider_ids():
        return get_provider_dependencies()[provider_id]["cross-providers-deps"]
    # The generated dependencies cover only the providers in the workspace.
    from packaging.requirements import Requirement

    required_packages = {Requirement(dep).name for dep in get_provider_requirements(provider_id)}
    return sorted(
        get_short_package_name(name) for name in required_packages if name.startswith(LONG_PROVIDERS_PREFIX)
    )


def get_related_providers(
    provider_to_check: str,
    upstream_dependencies: bool,
    downstream_dependencies: bool,
) -> set[str]:
    """
    Gets cross dependencies of a provider.

    :param provider_to_check: id of the provider to check
    :param upstream_dependencies: whether to include providers that depend on it
    :param downstream_dependencies: whether to include providers it depends on
    :return: set of dependent provider ids
    """
    if not upstream_dependencies and not downstream_dependencies:
        raise ValueError("At least one of upstream_dependencies or downstream_dependencies must be True")
    related_providers = set()
    if upstream_dependencies:
        # Providers that use this provider
        for provider, provider_info in get_provider_dependencies().items():
            if provider_to_check in provider_info["cross-providers-deps"]:
                related_providers.add(provider)
    # and providers we use directly
    if downstream_dependencies:
        related_providers.update(get_cross_provider_dependencies(provider_to_check))
    return related_providers


def get_all_constraint_files_and_airflow_releases(
    refresh_constraints_and_airflow_releases: bool,
    airflow_constraints_mode: str,
    github_token: str | None,
) -> tuple[list[str], dict[str, str]]:
    all_airflow_versions_path = CONSTRAINTS_CACHE_PATH / "all_airflow_versions.json"
    airflow_release_dates_path = CONSTRAINTS_CACHE_PATH / "airflow_release_dates.json"
    if not all_airflow_versions_path.exists() or not airflow_release_dates_path.exists():
        console_print(
            "\n[warning]Airflow version cache does not exist. "
            "Forcing refreshing constraints and airflow versions.[/]\n"
        )
        refresh_constraints_and_airflow_releases = True
    if refresh_constraints_and_airflow_releases:
        shutil.rmtree(CONSTRAINTS_CACHE_PATH, ignore_errors=True)
    if not CONSTRAINTS_CACHE_PATH.exists():
        if not github_token:
            github_token = retrieve_github_token(
                description="airflow-refresh-constraints", scopes="public_repo"
            )
            if github_token:
                console_print("\n[info]Resolved GitHub token for constraints refresh[/]\n")
            else:
                console_print(
                    "[error]You need to provide GITHUB_TOKEN to generate providers metadata.[/]\n\n"
                    f"{format_github_token_scope_guidance(description='airflow-refresh-constraints', scopes='public_repo')} "
                    "You can create one by clicking the URL:\n\n"
                    "https://github.com/settings/tokens/new?scopes=public_repo&description=airflow-refresh-constraints\n\n"
                    "Once you have the token you can prepend prek command with GITHUB_TOKEN='<your token>' or"
                    "set it in your environment with export GITHUB_TOKEN='<your token>'\n\n"
                )
                sys.exit(1)
        all_python_versions = ALL_HISTORICAL_PYTHON_VERSIONS
        CONSTRAINTS_CACHE_PATH.mkdir(parents=True, exist_ok=True)
        all_airflow_versions, airflow_release_dates = get_active_airflow_versions(confirm=False)
        all_airflow_versions_path.write_text(json.dumps(all_airflow_versions, indent=2))
        console_print(f"[info]All Airflow versions saved in: {all_airflow_versions_path}[/]")
        airflow_release_dates_path.write_text(json.dumps(airflow_release_dates, indent=2))
        console_print(f"[info]Airflow release dates saved in: {airflow_release_dates_path}[/]")
        with ci_group("Downloading constraints for all Airflow versions for all historical Python versions"):
            # Use the "spawn" start method rather than the platform default: GitPython
            # (used in the workers via get_tag_date) opens persistent `git cat-file --batch`
            # subprocesses and is not fork-safe, and the parent already holds open network
            # sockets from the version/constraints downloads. Forking that state into workers
            # deadlocks; spawn gives each worker a clean interpreter.
            with get_context("spawn").Pool() as pool:
                # We use partial to pass the common parameters to the function
                get_constraints_for_python_version_partial = partial(
                    get_constraints_for_python_version,
                    airflow_constraints_mode=airflow_constraints_mode,
                    all_airflow_versions=all_airflow_versions,
                    github_token=github_token,
                )
                pool.map(get_constraints_for_python_version_partial, all_python_versions)
    else:
        console_print("[info]Retrieving airflow versions and using constraint files from cache.[/]")
        all_airflow_versions = json.loads(all_airflow_versions_path.read_text())
        airflow_release_dates = json.loads(airflow_release_dates_path.read_text())
    return all_airflow_versions, airflow_release_dates


def get_constraints_for_python_version(
    python_version: str, airflow_constraints_mode: str, all_airflow_versions: list[str], github_token: str
):
    for airflow_version in all_airflow_versions:
        if not download_constraints_file(
            constraints_reference=f"constraints-{airflow_version}",
            python_version=python_version,
            github_token=github_token,
            airflow_constraints_mode=airflow_constraints_mode,
            output_file=CONSTRAINTS_CACHE_PATH / f"constraints-{airflow_version}-python-{python_version}.txt",
        ):
            console_print(
                "[info]Could not download constraints for "
                f"Airflow {airflow_version} and Python {python_version}[/]"
            )


MATCH_CONSTRAINTS_FILE_REGEX = re.compile(r"constraints-(.*)-python-(.*).txt")


class PackageInfo(NamedTuple):
    package_name: str
    version: str


class ConstraintsForPython(NamedTuple):
    python_version: str
    packages: dict[str, PackageInfo]


class AirflowVersionConstraints(NamedTuple):
    airflow_version: str
    constraints_files: list[ConstraintsForPython]


def load_constraints() -> dict[str, AirflowVersionConstraints]:
    console_print("[info]Loading constraints for all Airflow versions[/]")
    all_constraints: dict[str, AirflowVersionConstraints] = {}
    for filename in sorted(CONSTRAINTS_CACHE_PATH.glob("constraints-*-python-*.txt")):
        filename_match = MATCH_CONSTRAINTS_FILE_REGEX.match(filename.name)
        if filename_match:
            airflow_version = filename_match.group(1)
            python_version = filename_match.group(2)
            if airflow_version not in all_constraints:
                airflow_version_constraints = AirflowVersionConstraints(
                    airflow_version=airflow_version, constraints_files=[]
                )
                all_constraints[airflow_version] = airflow_version_constraints
            else:
                airflow_version_constraints = all_constraints[airflow_version]
            package_dict: dict[str, PackageInfo] = {}
            for line in filename.read_text().splitlines():
                if line and not line.startswith("#"):
                    package_name, version = line.split("==")
                    package_dict[package_name] = PackageInfo(package_name=package_name, version=version)
            airflow_version_constraints.constraints_files.append(
                ConstraintsForPython(python_version=python_version, packages=package_dict)
            )
    console_print("[info]Constraints loaded[/]\n")
    if get_verbose():
        console_print("[info]All constraints loaded:\n")
        for airflow_version, constraints in all_constraints.items():
            console_print(f"[info]Airflow version: {airflow_version}[/]")
            for constraints_file in constraints.constraints_files:
                console_print(f"  Python version: {constraints_file.python_version}")
    return all_constraints


START_AIRFLOW_VERSION_FROM = "0.0.0"


def generate_providers_metadata_for_provider(
    provider_id: str,
    provider_version: str | None,
    constraints: dict[str, AirflowVersionConstraints],
    all_airflow_releases: list[str],
    airflow_release_dates: dict[str, str],
    current_metadata: dict[str, dict[str, dict[str, str]]],
) -> dict[str, dict[str, str]]:
    console_print(f"[info]Generating metadata for {provider_id}")
    provider_yaml_dict = get_provider_distributions_metadata()[provider_id]
    provider_metadata: dict[str, dict[str, str]] = {}
    package_name = "apache-airflow-providers-" + provider_id.replace(".", "-")
    provider_versions = list(reversed(provider_yaml_dict["versions"]))
    provider_metadata_found = False
    if get_verbose():
        console_print(f"[info]Provider {provider_id} versions:")
        console_print(provider_versions)
    if provider_version and provider_version not in provider_versions:
        console_print(
            f"[error]Provider {provider_id} version {provider_version} is not in the list of versions: "
            f"{provider_versions}. Skipping it."
        )
        sys.exit(1)
    old_provider_metadata = current_metadata.get(provider_id, {})
    for current_provider_version in provider_versions:
        if provider_version and current_provider_version != provider_version:
            continue
        exact_provider_version_found_in_constraints = False
        provider_date_released = get_tag_date(
            tag="providers-" + provider_id.replace(".", "-") + "/" + current_provider_version
        )
        if not provider_date_released:
            continue
        if get_verbose():
            console_print(
                f"[info]Checking provider {provider_id} version {current_provider_version} released on {provider_date_released}"
            )
        # For providers released after May 2025, skip Airflow 2.x constraint files —
        # those providers only target Airflow 3.  The fab provider 1.5.* series is exempt
        # because it still ships backport fixes for Airflow 2.
        skip_airflow_2 = provider_date_released >= "2025-05-01" and not (
            provider_id == "fab" and current_provider_version.startswith("1.5.")
        )
        effective_airflow_releases = (
            [v for v in all_airflow_releases if not v.startswith("2.")]
            if skip_airflow_2
            else all_airflow_releases
        )
        airflow_date_released = airflow_release_dates[effective_airflow_releases[0]]
        last_airflow_version = START_AIRFLOW_VERSION_FROM
        for airflow_version in effective_airflow_releases:
            airflow_date_released = airflow_release_dates[airflow_version]
            if get_verbose():
                console_print(
                    f"[info]Checking airflow_version {airflow_version} released on {airflow_date_released}"
                )
            for python_version_constraint_file in constraints[airflow_version].constraints_files:
                if get_verbose():
                    console_print(
                        f"[info]Checking constraints for Python {python_version_constraint_file.python_version}"
                    )
                package_info = python_version_constraint_file.packages.get(package_name)
                if not package_info:
                    if get_verbose():
                        console_print(
                            f"[info]Package {package_name} not found in constraints for Airflow {airflow_version} "
                            f"and Python version {python_version_constraint_file.python_version}"
                        )
                else:
                    if get_verbose():
                        console_print(
                            f"[info]Package {package_name} found in constraints for Airflow {airflow_version} "
                            f"and Python version {python_version_constraint_file.python_version}: {package_info}"
                        )
                if package_info and package_info.version == current_provider_version:
                    last_airflow_version = airflow_version
                    exact_provider_version_found_in_constraints = True
                    if get_verbose():
                        console_print(
                            f"[success]Package {package_name} in version {current_provider_version} "
                            f"found in constraints for Airflow {airflow_version} and "
                            f"Python version {python_version_constraint_file.python_version}"
                        )
                    break
                if (
                    airflow_date_released > provider_date_released
                    and last_airflow_version == START_AIRFLOW_VERSION_FROM
                ):
                    # released before first Airflow version so it should be associated with the
                    # first "real" Airflow version released after it - but in case it was actually
                    # mentioned later in constraints, we will override it later
                    last_airflow_version = airflow_version
                    if get_verbose():
                        console_print(
                            f"[warning]Provider {provider_id} version {current_provider_version} released on "
                            f"{provider_date_released} could be associated with {airflow_version} that "
                            f"was released on {airflow_date_released}. Setting it as candidate."
                        )
            if exact_provider_version_found_in_constraints:
                break
        if last_airflow_version == START_AIRFLOW_VERSION_FROM:
            # If we did not find any Airflow version that is associated with this provider version
            # we will add the latest released Airflow version
            last_airflow_version = effective_airflow_releases[-1]
        old_provider_metadata_for_version = old_provider_metadata.get(current_provider_version, {})
        new_provider_metadata_for_version = {
            "associated_airflow_version": last_airflow_version,
            "date_released": provider_date_released,
        }
        provider_metadata[current_provider_version] = new_provider_metadata_for_version
        provider_version_metadata_changed_or_added = False
        if old_provider_metadata_for_version:
            if (
                old_provider_metadata_for_version["associated_airflow_version"] != last_airflow_version
                or old_provider_metadata_for_version["date_released"] != provider_date_released
            ):
                console_print(
                    f"[warning]Old provider metadata for {provider_id} version {current_provider_version} "
                    f"released on {provider_date_released} differs: "
                    f"Old metadata: {old_provider_metadata_for_version}. "
                    f"New metadata: {new_provider_metadata_for_version}."
                )
                provider_version_metadata_changed_or_added = True
        else:
            provider_version_metadata_changed_or_added = True
        if exact_provider_version_found_in_constraints:
            provider_metadata_found = True
            if get_verbose() or provider_version_metadata_changed_or_added:
                console_print(
                    f"[success]Provider {provider_id} version {current_provider_version} released on {provider_date_released} "
                    f"is associated with Airflow {last_airflow_version} released on {airflow_date_released}"
                )
        else:
            if get_verbose() or provider_version_metadata_changed_or_added:
                console_print(
                    f"[warning]Provider {provider_id} version {current_provider_version} released on {provider_date_released} "
                    f"was not mentioned in any Airflow version in constraints. Assuming {last_airflow_version} "
                    f"released on {airflow_date_released} that was released after it."
                )
            provider_metadata_found = True
    if not provider_metadata_found:
        console_print(
            f"[warning]No constraints mention {provider_id} in any Airflow version in any Python version. "
            f"Skipping it altogether."
        )
        return {}
    if get_verbose():
        console_print(f"[success]Metadata for {provider_id} found:\n")
        console_print(provider_metadata)
    return provider_metadata
