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
Install Airflow and Python dependencies while building the PROD and CI images.

    python -I install_airflow.py airflow                 # Airflow from PyPI (or from sources in CI)
    python -I install_airflow.py docker-context-files    # distributions from /docker-context-files
    python -I install_airflow.py additional-dependencies # ADDITIONAL_PYTHON_DEPS

It runs with the base image's Python before Airflow is installed, so it uses the standard library only;
the packages go into the active environment through the "pip", "uv" and "python" found on PATH. The
inputs are the environment variables the images set from their build args (AIRFLOW_USE_UV,
AIRFLOW_EXTRAS, AIRFLOW_VERSION, AIRFLOW_CONSTRAINTS_*, ADDITIONAL_*, ...).
"""

from __future__ import annotations

import glob
import os
import re
import shlex
import shutil
import subprocess
import sys
import tempfile
from collections.abc import Mapping, MutableMapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

COLOR_BLUE = "\033[34m"
COLOR_RED = "\033[31m"
COLOR_RESET = "\033[0m"
COLOR_YELLOW = "\033[33m"

SCRIPTS_DIR = Path(__file__).resolve().parent
DOCKER_CONTEXT_FILES = Path("/docker-context-files")
# The user Dockerfile's empty docker-context-files stage holds only this file; "--build-context" replaces it.
DOCKER_CONTEXT_FILES_PLACEHOLDER = ".airflow-docker-context-files-placeholder"


class InstallationError(Exception):
    """The installation cannot continue; the message says why."""

    def __init__(self, message: str, exit_code: int = 1):
        super().__init__(message)
        self.exit_code = exit_code


def announce(message: str, color: str = COLOR_BLUE) -> None:
    print(f"\n{color}{message}{COLOR_RESET}\n", flush=True)


def run(command: Sequence[str], *, check: bool = True, **kwargs) -> subprocess.CompletedProcess:
    """Run a command, echoing it first like "set -x" did in the shell scripts."""
    print(f"+ {shlex.join(command)}", file=sys.stderr, flush=True)
    return subprocess.run(list(command), check=check, **kwargs)


def split_flags(value: str | None) -> list[str]:
    """Split a build arg holding several flags or packages on whitespace, as the shell did."""
    return (value or "").split()


@dataclass
class PackagingTool:
    name: str
    command: list[str]
    extra_install_flags: list[str]
    extra_uninstall_flags: list[str]
    upgrade_to_highest_resolution: list[str]
    upgrade_if_needed: list[str]
    environment: dict[str, str] = field(default_factory=dict)


def get_packaging_tool(environ: Mapping[str, str]) -> PackagingTool:
    use_uv = environ.get("AIRFLOW_USE_UV")
    if not use_uv:
        raise InstallationError("AIRFLOW_USE_UV: Should be set")
    # --no-binary is needed in order to avoid libxml and xmlsec using different version of libxml2
    # (binary lxml embeds its own libxml2, while xmlsec uses system one).
    # See https://bugs.launchpad.net/lxml/+bug/2110068
    if use_uv == "true":
        announce("Using 'uv' to install Airflow")
        extra_install_flags = ["--no-binary", "lxml", "--no-binary", "xmlsec"]
        # [START user-dockerfile-skip]
        if environ.get("AIRFLOW_INSTALLATION_METHOD") == "." and Path("pyproject.toml").is_file():
            # for uv only install dev group when we install from sources
            extra_install_flags.insert(0, "--group=dev")
        # [END user-dockerfile-skip]
        if environ.get("INCLUDE_PRE_RELEASE") == "true":
            extra_install_flags += ["--prerelease", "if-necessary"]
        return PackagingTool(
            name="uv",
            command=["uv", "pip"],
            extra_install_flags=extra_install_flags,
            extra_uninstall_flags=[],
            upgrade_to_highest_resolution=["--upgrade", "--resolution", "highest"],
            upgrade_if_needed=["--upgrade"],
            environment={"UV_CONCURRENT_DOWNLOADS": str(os.cpu_count() or 1)},
        )
    announce("Using 'pip' to install Airflow")
    extra_install_flags = ["--root-user-action", "ignore", "--no-binary", "lxml,xmlsec"]
    if environ.get("INCLUDE_PRE_RELEASE") == "true":
        extra_install_flags.append("--pre")
    return PackagingTool(
        name="pip",
        command=["pip"],
        extra_install_flags=extra_install_flags,
        extra_uninstall_flags=["--yes"],
        upgrade_to_highest_resolution=["--upgrade", "--upgrade-strategy", "eager"],
        upgrade_if_needed=["--upgrade", "--upgrade-strategy", "only-if-needed"],
    )


def get_airflow_version_specification(environ: Mapping[str, str]) -> str:
    specification = environ.get("AIRFLOW_VERSION_SPECIFICATION", "")
    airflow_version = environ.get("AIRFLOW_VERSION", "")
    if not specification and airflow_version and environ.get("AIRFLOW_INSTALLATION_METHOD") != ".":
        specification = f"=={airflow_version}"
    return specification


def get_python_major_minor() -> str:
    return f"{sys.version_info.major}.{sys.version_info.minor}"


def get_constraints_location(environ: Mapping[str, str], home: Path) -> str:
    """Write the constraints to ~/constraints.txt and return where they came from ("" without them)."""
    constraints_file = home / "constraints.txt"
    # [START user-dockerfile-skip]
    if environ.get("AIRFLOW_INSTALLATION_METHOD") == "." and not environ.get(
        "UPGRADE_RANDOM_INDICATOR_STRING"
    ):
        announce("Installing from sources with uv.lock - generating constraints from uv.lock")
        with constraints_file.open("w") as output:
            subprocess.run(
                [
                    "uv",
                    "export",
                    "--frozen",
                    "--no-hashes",
                    "--no-emit-project",
                    "--no-editable",
                    "--no-header",
                    "--no-annotate",
                ],
                stdout=output,
                stderr=subprocess.DEVNULL,
                check=False,
            )
        return environ.get("AIRFLOW_CONSTRAINTS_LOCATION", "")
    # [END user-dockerfile-skip]
    airflow_version = environ.get("AIRFLOW_VERSION", "")
    reference = environ.get("AIRFLOW_CONSTRAINTS_REFERENCE", "")
    if not reference:
        # The same unanchored match as the shell scripts had: any version mentioning 2 or 3.
        if re.search(r"v?2.*", airflow_version) or re.search(r"v?3.*", airflow_version):
            reference = f"constraints-{airflow_version}"
        else:
            reference = environ.get("DEFAULT_CONSTRAINTS_BRANCH", "")
    location = environ.get("AIRFLOW_CONSTRAINTS_LOCATION", "")
    if not location:
        constraints_base = f"https://raw.githubusercontent.com/{environ.get('CONSTRAINTS_GITHUB_REPOSITORY', '')}/{reference}"
        location = (
            f"{constraints_base}/{environ.get('AIRFLOW_CONSTRAINTS_MODE', '')}-{get_python_major_minor()}.txt"
        )
    if location.startswith("http"):
        announce(f"Downloading constraints from {location} to {constraints_file} ")
        result = subprocess.run(["curl", "-sSf", "-o", str(constraints_file), location], check=False)
        if result.returncode != 0:
            print(
                f"\n{COLOR_YELLOW}Constraints file not found at {location} "
                f"(new Python version being bootstrapped?).{COLOR_RESET}"
            )
            print(f"{COLOR_YELLOW}Falling back to no-constraints installation.{COLOR_RESET}\n", flush=True)
            # An empty constraints file, so that the --constraint flag still works
            constraints_file.touch()
            return ""
        return location
    announce(f"Copying constraints from {location} to {constraints_file} ")
    shutil.copyfile(location, constraints_file)
    return location


def get_command_output(command: Sequence[str]) -> str:
    try:
        return subprocess.run(list(command), capture_output=True, text=True, check=False).stdout.strip()
    except OSError:
        return ""


def show_packaging_tool_version_and_location(tool: PackagingTool, environ: Mapping[str, str]) -> None:
    print(f"PATH={environ.get('PATH', '')}")
    print(f"Installed pip: {get_command_output(['pip', '--version'])}: {shutil.which('pip') or ''}")
    if tool.name == "pip":
        print(f"{COLOR_BLUE}Using 'pip' to install Airflow{COLOR_RESET}")
    else:
        print(f"{COLOR_BLUE}Using 'uv' to install Airflow{COLOR_RESET}")
        uv_version = get_command_output(["uv", "--version"]) or "Not installed yet"
        print(f"Installed uv: {uv_version}: {shutil.which('uv') or ''}", flush=True)


def install_packaging_tools() -> None:
    """Keep pip, uv (and prek in CI) at the pinned versions - shared with the image builds in bash."""
    run(["bash", str(SCRIPTS_DIR / "install_packaging_tools.sh")])


def run_pip_check() -> None:
    announce("Running 'pip check'")
    # We use pip check here to make sure that whatever `uv` installs, is also "correct" according to `pip`
    run(["pip", "check"])


def get_airflow_extras_without_disabled_clients(environ: Mapping[str, str], *, verbose: bool) -> str:
    extras = [extra.strip() for extra in environ.get("AIRFLOW_EXTRAS", "").split(",") if extra.strip()]
    if environ.get("INSTALL_MYSQL_CLIENT") != "true":
        extras = [extra for extra in extras if extra != "mysql"]
        if verbose:
            print(
                f"{COLOR_YELLOW}MYSQL client installation is disabled. "
                f"Extra 'mysql' installations were therefore omitted.{COLOR_RESET}"
            )
    if environ.get("INSTALL_POSTGRES_CLIENT") != "true":
        extras = [extra for extra in extras if extra != "postgres"]
        if verbose:
            print(
                f"{COLOR_YELLOW}Postgres client installation is disabled. "
                f"Extra 'postgres' installations were therefore omitted.{COLOR_RESET}"
            )
    return ",".join(extras)


# [START user-dockerfile-skip]
FILTER_CI_INSTALL_SET = SCRIPTS_DIR / "filter_ci_install_set.py"
# The two answers of the helper's --probe.
EXIT_HAS_EXCLUDED_MEMBERS = 0
EXIT_NO_EXCLUDED_MEMBERS = 10
NO_PYTHON_DOWNLOADS = ["--no-python-downloads", "--no-managed-python"]


def has_providers_excluded_for_python() -> bool:
    # The helper evaluates the providers' requires-python against the interpreter running it, which is
    # the image's own; the AIRFLOW_PYTHON_VERSION build argument may be empty or name only the minor.
    status = run(
        ["python3", str(FILTER_CI_INSTALL_SET), "--root", os.getcwd(), "--probe"], check=False
    ).returncode
    # Anything but the probe's two answers is the probe itself failing, and must not read as "nothing is
    # excluded" - that would silently install the set this whole path avoids.
    if status == EXIT_HAS_EXCLUDED_MEMBERS:
        return True
    if status == EXIT_NO_EXCLUDED_MEMBERS:
        return False
    raise InstallationError(f"Could not determine excluded providers (exit {status}).", exit_code=status)


def get_target_python(environ: Mapping[str, str]) -> str:
    # The PROD build stage puts the base interpreter (/usr/python/bin) ahead of the venv on PATH, so
    # python3 from PATH would point the install at the base interpreter instead of VIRTUAL_ENV. The CI
    # image sets no VIRTUAL_ENV and keeps resolving python3 from PATH.
    if environ.get("VIRTUAL_ENV"):
        return f"{environ['VIRTUAL_ENV']}/bin/python"
    return shutil.which("python3", path=environ.get("PATH")) or "python3"


def prepare_filtered_install_set(work_dir: Path) -> list[str]:
    """Export the lock for the workspace members that are kept; return the members to install editable.

    uv sync --all-packages installs every workspace member, including providers excluded for this Python
    version and the third-party packages only they reach. Exporting the lock for the members that are kept
    installs the same pins without them: uv emits their closure with the hashes and the markers that
    already encode each provider's exclusions, so no second resolution runs and the install cannot drift
    from uv.lock.
    """
    run(
        [
            "python3",
            str(FILTER_CI_INSTALL_SET),
            "--root",
            os.getcwd(),
            "--packages",
            str(work_dir / "packages.txt"),
            "--editables",
            str(work_dir / "editables.txt"),
            "--uv-pip-config",
            str(work_dir / "uv.toml"),
        ]
    )
    kept_packages = [line for line in (work_dir / "packages.txt").read_text().splitlines() if line]
    run(
        [
            "uv",
            "export",
            "--frozen",
            *NO_PYTHON_DOWNLOADS,
            *[flag for package in kept_packages for flag in ("--package", package)],
            "--group",
            "ci-image",
            "--no-emit-workspace",
            "--output-file",
            str(work_dir / "requirements.txt"),
        ]
    )
    return [line for line in (work_dir / "editables.txt").read_text().splitlines() if line]


def install_workspace_without_excluded_providers(environ: Mapping[str, str], *, allow_relock: bool) -> None:
    """Install the workspace without the providers excluded for this Python version.

    Pass allow_relock when installing the committed lock: uv export --frozen exports it as it stands, so
    a lock that no longer matches the manifests is re-resolved first when fallback is allowed, and fails
    the build otherwise. Without the check, a dependency added without relocking would only surface when
    `uv pip check` finds it missing after the install.
    """
    python_bin = get_target_python(environ)
    announce("Installing the workspace without the providers excluded for this Python version.")
    lock_status = 0
    if allow_relock:
        lock_status = run(
            ["uv", "lock", "--check", "--python", python_bin, *NO_PYTHON_DOWNLOADS], check=False
        ).returncode
    # uv lock --check exits 1 for a lock that does not match the manifests and 2 when it cannot check at
    # all. Only a stale lock can be fixed by re-locking; anything else must not read as one.
    if lock_status not in (0, 1):
        raise InstallationError(
            "Failing because uv.lock could not be checked against the dependency manifests "
            f"(exit {lock_status}).",
            exit_code=lock_status,
        )
    if lock_status == 1:
        if environ.get("AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION") != "true":
            raise InstallationError(
                "Failing because uv.lock does not match the dependency manifests and fallback is disabled.",
                exit_code=lock_status,
            )
        announce(
            "uv.lock does not match the dependency manifests; likely pyproject.toml has new dependencies "
            "not reflected in uv.lock.",
            COLOR_YELLOW,
        )
        announce("Falling back to re-resolving dependencies (uv lock, then filtered install).")
        run(["uv", "lock", "--python", python_bin, *NO_PYTHON_DOWNLOADS])
    with tempfile.TemporaryDirectory() as directory:
        work_dir = Path(directory)
        editables = prepare_filtered_install_set(work_dir)
        # --exact removes what an earlier cached layer installed and the set no longer contains; plain
        # `uv pip install` would leave an excluded provider's dependencies behind in an incremental build.
        # The dedicated uv.toml keeps the cooldown for isolated source builds and the build isolation
        # exceptions. Workspace constraints can contain unpinned requirements that --require-hashes
        # rejects.
        run(
            [
                "uv",
                "pip",
                "install",
                "--python",
                python_bin,
                "--exact",
                "--no-deps",
                *NO_PYTHON_DOWNLOADS,
                "--require-hashes",
                "--config-file",
                str(work_dir / "uv.toml"),
                "--no-binary",
                "lxml",
                "--no-binary",
                "xmlsec",
                "--requirement",
                str(work_dir / "requirements.txt"),
            ]
        )
    run(
        [
            "uv",
            "pip",
            "install",
            "--python",
            python_bin,
            "--no-deps",
            *NO_PYTHON_DOWNLOADS,
            "--no-binary",
            "lxml",
            "--no-binary",
            "xmlsec",
            *[flag for member_dir in editables for flag in ("--editable", member_dir)],
        ]
    )
    run(["uv", "pip", "check", "--python", python_bin])


def install_from_sources(environ: Mapping[str, str], tool: PackagingTool) -> None:
    extra_sync_flags = ["--active"] if environ.get("VIRTUAL_ENV") else []
    locked_third_party_only = environ.get("INSTALL_LOCKED_THIRD_PARTY_ONLY") == "true"
    upgrade = bool(environ.get("UPGRADE_RANDOM_INDICATOR_STRING"))
    if locked_third_party_only:
        if upgrade:
            announce(
                "Upgrade builds resolve dependencies anew; skipping the locked third-party installation.",
                COLOR_YELLOW,
            )
            return
        # The filtered installation needs the workspace sources, which this layer does not have yet.
        if has_providers_excluded_for_python():
            announce(
                "Providers are excluded for this Python version; skipping the locked third-party "
                "installation.",
                COLOR_YELLOW,
            )
            return
        extra_sync_flags.append("--no-install-workspace")
    # --no-binary-package is needed in order to avoid libxml and xmlsec using different version of
    # libxml2 (binary lxml embeds its own libxml2, while xmlsec uses system one).
    # See https://bugs.launchpad.net/lxml/+bug/2110068
    common_sync_flags = [
        *extra_sync_flags,
        "--no-binary-package",
        "lxml",
        "--no-binary-package",
        "xmlsec",
        "--no-python-downloads",
        "--no-managed-python",
    ]
    if upgrade:
        if tool.name == "pip":
            raise InstallationError("We only support uv not pip installation for upgrading dependencies!.")
        announce("Attempting to upgrade all packages to highest versions.")
        if has_providers_excluded_for_python():
            python3 = shutil.which("python3", path=environ.get("PATH")) or "python3"
            run(["uv", "lock", "--resolution", "highest", "--python", python3, *NO_PYTHON_DOWNLOADS])
            install_workspace_without_excluded_providers(environ, allow_relock=False)
            return
        run(
            [
                "uv",
                "sync",
                "--all-packages",
                "--resolution",
                "highest",
                "--group",
                "ci-image",
                *common_sync_flags,
            ]
        )
        return
    if has_providers_excluded_for_python():
        install_workspace_without_excluded_providers(environ, allow_relock=True)
        return
    # Use uv sync --frozen to install exactly what is pinned in uv.lock without re-resolving.
    frozen_sync = ["uv", "sync", "--all-packages", "--frozen", "--group", "ci-image", *common_sync_flags]
    # Without the workspace sources a lock that does not match the manifests cannot be re-resolved;
    # the installation that adds the workspace packages does that later.
    if locked_third_party_only and run([*frozen_sync, "--dry-run"], check=False).returncode != 0:
        announce(
            "uv.lock does not match the dependency manifests; skipping the locked third-party installation.",
            COLOR_YELLOW,
        )
        return
    announce("Installing all packages from uv.lock (frozen).")
    if run(frozen_sync, check=False).returncode == 0:
        return
    if locked_third_party_only:
        raise InstallationError(
            "Failing because the locked third-party installation failed although uv.lock matches the "
            "dependency manifests."
        )
    if environ.get("AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION") != "true":
        raise InstallationError(
            "Failing because frozen uv.lock installation failed and fallback is disabled."
        )
    announce("Likely pyproject.toml has new dependencies not reflected in uv.lock.", COLOR_YELLOW)
    announce("Falling back to re-resolving dependencies (uv sync without --frozen).")
    run(["uv", "sync", "--all-packages", "--group", "ci-image", *common_sync_flags])


# [END user-dockerfile-skip]
def install_from_external_spec(
    environ: Mapping[str, str], tool: PackagingTool, extras: str, version_specification: str, home: Path
) -> None:
    method = environ.get("AIRFLOW_INSTALLATION_METHOD", "")
    if method != "apache-airflow":
        print(f"\n{COLOR_RED}The '{method}' installation method is not supported{COLOR_RESET}\n")
        raise InstallationError("Supported methods are ('.', 'apache-airflow')")
    requirement = f"apache-airflow[{extras}]{version_specification}"
    additional_flags = split_flags(environ.get("ADDITIONAL_PIP_INSTALL_FLAGS"))
    if environ.get("UPGRADE_RANDOM_INDICATOR_STRING"):
        announce("Remove airflow and all provider distributions installed before potentially")
        installed = get_command_output([*tool.command, "freeze"]).splitlines()
        airflow_distributions = [
            re.split(r"[=@ ]", line)[0] for line in installed if "apache-airflow" in line
        ]
        if airflow_distributions:
            run(
                [*tool.command, "uninstall", *tool.extra_uninstall_flags, *airflow_distributions],
                check=False,
                stderr=subprocess.DEVNULL,
            )
        announce(f"Installing all packages with highest resolutions. Installation method: {method}")
        run(
            [
                *tool.command,
                "install",
                *tool.extra_install_flags,
                *tool.upgrade_to_highest_resolution,
                *additional_flags,
                requirement,
            ]
        )
        return
    announce(f"Installing all packages with constraints. Installation method: {method}")
    constrained = [
        *tool.command,
        "install",
        *tool.extra_install_flags,
        *additional_flags,
        requirement,
        "--constraint",
        str(home / "constraints.txt"),
    ]
    if run(constrained, check=False).returncode == 0:
        return
    if environ.get("AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION") != "true":
        raise InstallationError("Failing because constraints installation failed and fallback is disabled.")
    announce("Likely pyproject.toml has new dependencies conflicting with constraints.", COLOR_YELLOW)
    announce("Falling back to no-constraints installation.")
    run(
        [
            *tool.command,
            "install",
            *tool.extra_install_flags,
            *tool.upgrade_if_needed,
            *additional_flags,
            requirement,
        ]
    )


def install_airflow(
    environ: Mapping[str, str], tool: PackagingTool, version_specification: str, home: Path
) -> None:
    extras = get_airflow_extras_without_disabled_clients(environ, verbose=True)
    installed_from_sources = False
    # [START user-dockerfile-skip]
    if environ.get("AIRFLOW_INSTALLATION_METHOD") == ".":
        install_from_sources(environ, tool)
        installed_from_sources = True
    # [END user-dockerfile-skip]
    if not installed_from_sources:
        install_from_external_spec(environ, tool, extras, version_specification, home)
    # [START user-dockerfile-skip]
    if environ.get("INSTALL_LOCKED_THIRD_PARTY_ONLY") == "true":
        # Packaging tools and 'pip check' are handled by the installation that adds the workspace packages
        return
    # [END user-dockerfile-skip]
    install_packaging_tools()
    run_pip_check()


def find_distribution_specs(patterns: Sequence[str], extras: str = "") -> list[str]:
    """Return "name[extras] @ file://..." specs of the distributions matching the shell-style patterns."""
    files = [path for pattern in patterns for path in sorted(glob.glob(pattern))]
    if not files:
        return []
    result = subprocess.run(
        ["python", str(SCRIPTS_DIR / "get_distribution_specs.py"), *files],
        capture_output=True,
        text=True,
        check=False,
        env={**os.environ, "EXTRAS": extras},
    )
    return [line for line in result.stdout.splitlines() if line]


def get_patterns(*prefixes: str) -> list[str]:
    return [
        f"{DOCKER_CONTEXT_FILES}/{prefix}.{suffix}" for prefix in prefixes for suffix in ("whl", "tar.gz")
    ]


def install_from_docker_context_files(environ: Mapping[str, str], tool: PackagingTool, home: Path) -> None:
    extras = get_airflow_extras_without_disabled_clients(environ, verbose=False)
    if not DOCKER_CONTEXT_FILES.is_dir():
        raise InstallationError(
            "You must provide the docker-context-files folder (--build-context docker-context-files=<FOLDER>, "
            "or --build-arg DOCKER_CONTEXT_FILES=<FOLDER> for Dockerfile.PROD) and you missed it!"
        )
    if (DOCKER_CONTEXT_FILES / DOCKER_CONTEXT_FILES_PLACEHOLDER).exists():
        if environ.get("INSTALL_DISTRIBUTIONS_FROM_CONTEXT") == "true":
            raise InstallationError(
                "INSTALL_DISTRIBUTIONS_FROM_CONTEXT is 'true', but no docker-context-files folder was passed - "
                "pass the folder with your packages with --build-context docker-context-files=<folder>."
            )
        return
    additional_flags = split_flags(environ.get("ADDITIONAL_PIP_INSTALL_FLAGS"))
    constraints_file = home / "constraints.txt"
    # This is needed to get distribution names for local context distributions
    constraint_flags = ["--constraint", str(constraints_file)] if constraints_file.is_file() else []
    run(
        [
            *tool.command,
            "install",
            *tool.extra_install_flags,
            *additional_flags,
            *constraint_flags,
            "packaging",
        ]
    )

    airflow_version = environ.get("AIRFLOW_VERSION", "")
    airflow = find_distribution_specs(get_patterns("apache?airflow?[0-9]*"), f"[{extras}]" if extras else "")
    announce(f"Found apache-airflow distributions in docker-context-files folder: {' '.join(airflow)}")
    if not airflow and airflow_version:
        # When we install only provider distributions from docker-context files, we need to still
        # install airflow from PyPI when AIRFLOW_VERSION is set. This handles the case where
        # pre-release dockerhub image of airflow is built, but we want to install some providers from
        # docker-context files
        airflow = [f"apache-airflow[{extras}]=={airflow_version}"]
    airflow_core = find_distribution_specs(get_patterns("apache?airflow?core?[0-9]*"))
    announce(
        f"Found apache-airflow-core distributions in docker-context-files folder: {' '.join(airflow_core)}"
    )
    if not airflow_core and airflow_version:
        airflow_core = [f"apache-airflow-core=={airflow_version}"]
    # The ctl wheel is named ``apache_airflow_ctl-*.whl`` (distribution ``apache-airflow-ctl``).
    others = find_distribution_specs(
        get_patterns("apache?airflow?providers*", "apache?airflow?task?sdk*", "apache?airflow?ctl*")
    )
    announce(f"Found provider distributions in docker-context-files folder: {' '.join(others)}")

    flags: list[str] = []
    if environ.get("USE_CONSTRAINTS_FOR_CONTEXT_DISTRIBUTIONS") == "true":
        python_version = get_python_major_minor()
        local_constraints_file = (
            DOCKER_CONTEXT_FILES
            / f"constraints-{python_version}"
            / f"{environ.get('AIRFLOW_CONSTRAINTS_MODE', '')}-{python_version}.txt"
        )
        if local_constraints_file.is_file():
            announce(
                f"Installing docker-context-files distributions with constraints found in {local_constraints_file}"
            )
            # force reinstall all airflow + provider distributions with constraints found in
            flags = ["--upgrade", "--constraint", str(local_constraints_file)]
            announce(f"Copying {local_constraints_file} to {constraints_file}")
            shutil.copyfile(local_constraints_file, constraints_file)
        else:
            announce("Installing docker-context-files distributions with constraints from GitHub")
            flags = ["--constraint", str(constraints_file)]
    else:
        announce("Installing docker-context-files distributions without constraints")

    distributions = [*airflow, *airflow_core, *others]
    install = [*tool.command, "install", *tool.extra_install_flags, *additional_flags]
    if run([*install, *flags, *distributions], check=False).returncode != 0:
        if environ.get("AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION") != "true":
            raise InstallationError(
                "Failing because constraints installation failed and fallback is disabled."
            )
        announce("Likely there are new dependencies conflicting with constraints.", COLOR_YELLOW)
        announce("Falling back to no-constraints installation.")
        run([*install, *distributions])
    install_packaging_tools()
    run_pip_check()


def install_all_other_distributions_from_docker_context_files(
    tool: PackagingTool, environ: Mapping[str, str]
) -> None:
    """
    Install all non-Airflow distributions placed in docker-context-files without their dependencies.

    Useful on air-gapped systems, where nothing may be downloaded from remote hosts.
    """
    announce("Force re-installing all other distributions from local files without dependencies")
    other_distributions = [
        path
        for pattern in get_patterns("*")
        for path in sorted(glob.glob(pattern))
        if "apache_airflow" not in path and "apache-airflow" not in path
    ]
    if not other_distributions:
        return
    run(
        [
            *tool.command,
            "install",
            *tool.extra_install_flags,
            *split_flags(environ.get("ADDITIONAL_PIP_INSTALL_FLAGS")),
            "--force-reinstall",
            "--no-deps",
            "--no-index",
            *other_distributions,
        ]
    )
    install_packaging_tools()


def install_additional_dependencies(environ: Mapping[str, str], tool: PackagingTool) -> None:
    dependencies = split_flags(environ.get("ADDITIONAL_PYTHON_DEPS"))
    if not dependencies:
        raise InstallationError("ADDITIONAL_PYTHON_DEPS: Should be set")
    if environ.get("UPGRADE_RANDOM_INDICATOR_STRING"):
        announce("Installing additional dependencies while upgrading to newer dependencies")
        upgrade_flags = tool.upgrade_to_highest_resolution
    else:
        announce("Installing additional dependencies upgrading only if needed")
        upgrade_flags = tool.upgrade_if_needed
    run(
        [
            *tool.command,
            "install",
            *tool.extra_install_flags,
            *upgrade_flags,
            *split_flags(environ.get("ADDITIONAL_PIP_INSTALL_FLAGS")),
            *dependencies,
        ]
    )
    install_packaging_tools()
    run_pip_check()


COMMANDS = ("airflow", "docker-context-files", "additional-dependencies")


def main(argv: Sequence[str], environ: MutableMapping[str, str]) -> int:
    if len(argv) != 1 or argv[0] not in COMMANDS:
        print(f"Usage: install_airflow.py {{{','.join(COMMANDS)}}}", file=sys.stderr)
        return 2
    home = Path(environ.get("HOME") or Path.home())
    try:
        tool = get_packaging_tool(environ)
        environ.update(tool.environment)
        version_specification = get_airflow_version_specification(environ)
        get_constraints_location(environ, home)
        show_packaging_tool_version_and_location(tool, environ)
        if argv[0] == "airflow":
            install_airflow(environ, tool, version_specification, home)
        elif argv[0] == "docker-context-files":
            install_from_docker_context_files(environ, tool, home)
            install_all_other_distributions_from_docker_context_files(tool, environ)
        else:
            install_additional_dependencies(environ, tool)
    except InstallationError as error:
        print(f"\n{COLOR_RED}{error}{COLOR_RESET}\n", file=sys.stderr)
        return error.exit_code
    except subprocess.CalledProcessError as error:
        return error.returncode or 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
