#!/usr/bin/env python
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
Replace the workspace providers around a tested provider with old releases from PyPI.

``uv sync --resolution lowest-direct`` always installs workspace members from the checkout,
so minimum versions declared between providers are never tested. This runs after the sync.

Required dependencies get the lowest release that works. Providers that are only optional,
or have no lower bound, get the newest release compatible with those. If an optional one
has no such release, the lowest versions are raised just enough for it. A dependency marked
``# use next version``, or with no suitable release on PyPI yet, stays on the checkout.
"""

from __future__ import annotations

import json
import subprocess
import sys
from dataclasses import dataclass
from importlib import metadata
from pathlib import Path
from urllib.parse import unquote, urlparse

from packaging.requirements import Requirement
from packaging.specifiers import SpecifierSet
from packaging.utils import canonicalize_name
from packaging.version import Version
from pypi_metadata import fetch_pypi_metadata

PROVIDER_PREFIX = "apache-airflow-providers-"
NEXT_VERSION_MARKER = "# use next version"


@dataclass(frozen=True)
class Distribution:
    name: str
    version: str
    requires: tuple[str, ...]
    extras: tuple[str, ...]
    source: Path | None


def get_installed_distributions() -> dict[str, Distribution]:
    result: dict[str, Distribution] = {}
    for dist in metadata.distributions():
        direct_url = json.loads(dist.read_text("direct_url.json") or "{}")
        source = None
        if direct_url.get("dir_info", {}).get("editable"):
            source = Path(unquote(urlparse(direct_url["url"]).path))
        name = canonicalize_name(dist.metadata["Name"])
        result[name] = Distribution(
            name=name,
            version=dist.version,
            requires=tuple(dist.requires or ()),
            extras=tuple(dist.metadata.get_all("Provides-Extra") or ()),
            source=source,
        )
    return result


def get_next_version_dependencies(source: Path) -> set[str]:
    pyproject = source / "pyproject.toml"
    if not pyproject.exists():
        return set()
    names: set[str] = set()
    for line in pyproject.read_text().splitlines():
        requirement, marker, _ = line.partition(NEXT_VERSION_MARKER)
        requirement = requirement.strip().rstrip(",").strip("\"'")
        if marker and requirement.startswith(PROVIDER_PREFIX):
            names.add(canonicalize_name(Requirement(requirement).name))
    return names


def find_providers_to_lower(
    tested: str, installed: dict[str, Distribution], keep: frozenset[str] = frozenset()
) -> set[str]:
    lower = {
        name
        for name, dist in installed.items()
        if name.startswith(PROVIDER_PREFIX) and dist.source and name != tested and name not in keep
    }
    # A provider kept on the checkout can itself mark more dependencies, so repeat until stable.
    while True:
        kept = set()
        for name, dist in installed.items():
            if name not in lower and dist.source:
                kept |= get_next_version_dependencies(dist.source)
        if not kept & lower:
            return lower
        lower -= kept


def get_bounds(
    tested: str, lower: set[str], installed: dict[str, Distribution]
) -> tuple[dict[str, SpecifierSet], dict[str, SpecifierSet]]:
    """
    Combine what everything staying installed requires from the providers being lowered.

    Returns the bounds of required dependencies and, separately, of all dependencies
    including the optional ones. Extras only count for the tested provider, as all of them
    are synced for it.
    """
    required = {name: SpecifierSet() for name in lower}
    combined = {name: SpecifierSet() for name in lower}
    for name, dist in installed.items():
        if name in lower:
            continue
        extras = dist.extras if name == tested else ()
        for entry in dist.requires:
            requirement = Requirement(entry)
            dependency = canonicalize_name(requirement.name)
            if dependency not in lower:
                continue
            marker = requirement.marker
            if not marker or marker.evaluate({"extra": ""}):
                required[dependency] &= requirement.specifier
            elif not any(marker.evaluate({"extra": extra}) for extra in extras):
                continue
            combined[dependency] &= requirement.specifier
    return required, combined


def get_released_versions(name: str) -> list[Version]:
    response = fetch_pypi_metadata(name)
    if response.status_code == 404:
        return []
    response.raise_for_status()
    return [
        Version(version)
        for version, files in response.json()["releases"].items()
        if any(not file["yanked"] for file in files)
    ]


def find_released_providers_to_lower(tested: str, installed: dict[str, Distribution]) -> set[str]:
    """
    Leave on the checkout what PyPI can not provide yet.

    A release PR bumps the bounds days before the new versions are published. Keeping a provider
    adds its own requirements to the bounds, so repeat until stable.
    """
    releases: dict[str, list[Version]] = {}
    keep: set[str] = set()
    while True:
        lower = find_providers_to_lower(tested, installed, frozenset(keep))
        _, combined = get_bounds(tested, lower, installed)
        unreleased = []
        for name in sorted(lower):
            if name not in releases:
                releases[name] = get_released_versions(name)
            if not any(combined[name].contains(version) for version in releases[name]):
                unreleased.append(name)
        if not unreleased:
            return lower
        for name in unreleased:
            print(f"Keeping {name} on the checkout, PyPI has no release for '{name}{combined[name]}'.")
        keep.update(unreleased)


def has_lower_bound(specifier: SpecifierSet) -> bool:
    return any(spec.operator in (">=", ">", "==", "~=") for spec in specifier)


def uv_pip(*args: str) -> None:
    command = ["uv", "pip", *args, "--python", sys.executable]
    print(f"+ {' '.join(command)}", flush=True)
    subprocess.run(command, check=True)


def reinstall_args(names: list[str]) -> list[str]:
    return [arg for name in names for arg in ("--reinstall-package", name)]


def get_versions(names: list[str]) -> dict[str, str]:
    installed = get_installed_distributions()
    return {name: installed[name].version for name in names}


def install_newest(
    newest: list[str], lowest: list[str], combined: dict[str, SpecifierSet], build_args: list[str]
) -> None:
    """Install the newest releases that fit the lowered ones, raising those only if nothing fits."""

    def install(names: list[str], others: list[str]) -> None:
        uv_pip(
            "install",
            *build_args,
            *reinstall_args(names),
            *others,
            *(f"{name}{combined[name]}" for name in names),
        )

    def pins() -> list[str]:
        return [f"{name}=={version}" for name, version in get_versions(lowest).items()]

    def raise_for(name: str) -> None:
        floors = [
            f"{other}{combined[other] & SpecifierSet(f'>={version}')}"
            for other, version in get_versions(lowest).items()
        ]
        # Let uv choose the release of the optional provider, then lower the others again around it,
        # as the first resolution takes the newest release of whatever it has to raise.
        install([name], floors)
        uv_pip(
            "install",
            "--resolution",
            "lowest-direct",
            *build_args,
            *reinstall_args(lowest),
            f"{name}=={get_versions([name])[name]}",
            *floors,
        )

    try:
        install(newest, pins())
    except subprocess.CalledProcessError:
        # One at a time, so that a single provider which does not fit can not raise versions for the rest.
        for name in newest:
            try:
                install([name], pins())
            except subprocess.CalledProcessError:
                raise_for(name)


def lower_dependencies(tested: str) -> None:
    installed = get_installed_distributions()
    lower = find_released_providers_to_lower(tested, installed)
    required, combined = get_bounds(tested, lower, installed)
    lowest = sorted(name for name in lower if has_lower_bound(required[name]))
    newest = sorted(lower - set(lowest))
    build_args = ["--no-binary", "lxml", "--no-binary", "xmlsec"]

    if lowest:
        uv_pip(
            "install",
            "--resolution",
            "lowest-direct",
            *build_args,
            *reinstall_args(lowest),
            *(f"{name}{combined[name]}" for name in lowest),
        )
    if newest:
        lowered = get_versions(lowest)
        install_newest(newest, lowest, combined, build_args)
        for name, version in get_versions(lowest).items():
            if version != lowered[name]:
                print(f"Raised {name} from {lowered[name]} to {version}, an optional provider needs it.")
    if lower:
        uv_pip("check")


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit(f"Usage: {sys.argv[0]} <provider_id>")
    lower_dependencies(PROVIDER_PREFIX + sys.argv[1].replace(".", "-"))
