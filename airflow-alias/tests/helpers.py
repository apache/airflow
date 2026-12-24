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
"""Helpers of the ``airflow`` alias tests: building wheels, a package pool without PyPI, virtual environments."""

from __future__ import annotations

import base64
import configparser
import csv
import email.parser
import hashlib
import io
import json
import os
import re
import shutil
import subprocess
import zipfile
from dataclasses import dataclass
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]
ALIAS_DIR = REPO_ROOT / "airflow-alias"
SMOKE_SCRIPT = REPO_ROOT / "dev" / "verify_airflow_alias.py"

# The distributions a release candidate is made of, as the demo of `airflow bootstrap` needs them.
WHEEL_PACKAGES = (
    "apache-airflow",
    "apache-airflow-core",
    "apache-airflow-task-sdk",
    "apache-airflow-providers-standard",
    "apache-airflow-providers-common-compat",
)
ALIAS_DISTRIBUTION = "airflow"
CORE_DISTRIBUTION = "apache-airflow-core"
# Distributions that are only ever taken from the wheels under test: the real PyPI has a project called
# `airflow` (a placeholder from 2018) and `apache-airflow` releases, which must never end up in a test.
LOCAL_DISTRIBUTIONS = frozenset({ALIAS_DISTRIBUTION, *WHEEL_PACKAGES})
# The Python of the environments the tests create: the alias and core need 3.11 or later.
DEFAULT_TEST_PYTHON = "3.12"
UNREACHABLE_PROXY = "http://127.0.0.1:9"


def normalize_name(name: str) -> str:
    return re.sub(r"[-_.]+", "-", name).lower()


def run(
    command: list[str | Path],
    *,
    env: dict[str, str] | None = None,
    cwd: Path | None = None,
    check: bool = True,
    timeout: int = 1800,
) -> subprocess.CompletedProcess[str]:
    printable = " ".join(str(part) for part in command)
    print(f"\n$ {printable}", flush=True)
    result = subprocess.run(
        [str(part) for part in command],
        env=env,
        cwd=cwd,
        text=True,
        capture_output=True,
        timeout=timeout,
        check=False,
    )
    for stream in (result.stdout, result.stderr):
        if stream.strip():
            print(stream.rstrip(), flush=True)
    if check and result.returncode != 0:
        raise AssertionError(f"`{printable}` exited with {result.returncode}\n{result.stderr}")
    return result


def hermetic_environment(home: Path, cache_dir: Path) -> dict[str, str]:
    """
    Environment for commands that install and run packages without PyPI.

    The proxy points nowhere, so that a command that tries to reach the network fails instead of installing
    something from PyPI by accident. uv has no environment variable that switches the index off: its commands
    get ``--no-index`` as an argument, and ``--find-links`` from ``UV_FIND_LINKS`` or as an argument.
    """
    dropped_prefixes = ("PIP_", "PYTHON", "AIRFLOW", "VIRTUAL_ENV")
    dropped_names = {
        "UV_FIND_LINKS",
        "UV_INDEX",
        "UV_INDEX_URL",
        "UV_DEFAULT_INDEX",
        "UV_EXTRA_INDEX_URL",
        "UV_PYTHON",
        "UV_TOOL_DIR",
        "UV_TOOL_BIN_DIR",
        "UV_PRERELEASE",
        "UV_RESOLUTION",
        "UV_CONFIG_FILE",
    }
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in dropped_names and not key.startswith(dropped_prefixes)
    }
    home.mkdir(parents=True, exist_ok=True)
    env.update(
        {
            "AIRFLOW_HOME": str(home / "airflow-home"),
            "UV_CACHE_DIR": str(cache_dir / "uv"),
            "UV_NO_CONFIG": "1",
            "UV_NO_PROGRESS": "1",
            "UV_PYTHON_DOWNLOADS": "never",
            "PIP_CACHE_DIR": str(cache_dir / "pip"),
            "PIP_CONFIG_FILE": os.devnull,
            "PIP_DISABLE_PIP_VERSION_CHECK": "1",
            "PIP_NO_INDEX": "1",
            "PYTHONWARNINGS": "ignore::DeprecationWarning",
            "NO_COLOR": "1",
            "NO_PROXY": "",
        }
    )
    for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
        env[name] = UNREACHABLE_PROXY
        env[name.lower()] = UNREACHABLE_PROXY
    return env


@dataclass
class NextRelease:
    wheels_dir: Path
    version: str


# Wheels ----------------------------------------------------------------------------------------------------


def build_distribution(distribution: str, out_dir: Path) -> None:
    """Build one distribution of the release from the sources, as `uv build` does for a user."""
    out_dir.mkdir(parents=True, exist_ok=True)
    if distribution == ALIAS_DISTRIBUTION:
        # The alias is not part of the workspace, and its sdist is checked as well.
        run(["uv", "build", "--out-dir", out_dir, ALIAS_DIR], cwd=REPO_ROOT)
    else:
        run(["uv", "build", "--wheel", "--package", distribution, "--out-dir", out_dir], cwd=REPO_ROOT)


def build_alias_sdist(out_dir: Path) -> Path:
    """Build the sdist of the alias, for a wheels directory that came from a build of wheels only."""
    out_dir.mkdir(parents=True, exist_ok=True)
    run(["uv", "build", "--sdist", "--out-dir", out_dir, ALIAS_DIR], cwd=REPO_ROOT)
    (sdist,) = find_artifacts(out_dir, ALIAS_DISTRIBUTION, ".tar.gz")
    return sdist


def split_artifact_name(path: Path) -> tuple[str, str]:
    """Return the normalized distribution name and the version of a wheel or sdist file name."""
    stem = path.name.removesuffix(".whl").removesuffix(".tar.gz")
    name, _, rest = stem.partition("-")
    return normalize_name(name), rest.split("-")[0]


def find_artifacts(directory: Path, distribution: str, suffix: str = ".whl") -> list[Path]:
    return sorted(
        path
        for path in directory.iterdir()
        if path.name.endswith(suffix) and split_artifact_name(path)[0] == normalize_name(distribution)
    )


def find_wheel(directory: Path, distribution: str) -> Path:
    wheels = find_artifacts(directory, distribution)
    if len(wheels) != 1:
        raise AssertionError(f"Expected one wheel of {distribution} in {directory}, found {wheels}")
    return wheels[0]


@dataclass
class WheelMetadata:
    name: str
    version: str
    requires: list[str]
    console_scripts: dict[str, str]
    files: list[str]


def read_wheel(path: Path) -> WheelMetadata:
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
        metadata_name = next(name for name in names if name.endswith(".dist-info/METADATA"))
        message = email.parser.Parser().parsestr(wheel.read(metadata_name).decode())
        entry_points = configparser.ConfigParser(delimiters=("=",))
        entry_points_name = next(
            (name for name in names if name.endswith(".dist-info/entry_points.txt")), None
        )
        if entry_points_name:
            entry_points.read_string(wheel.read(entry_points_name).decode())
    scripts = dict(entry_points["console_scripts"]) if entry_points.has_section("console_scripts") else {}
    return WheelMetadata(
        name=message["Name"],
        version=message["Version"],
        requires=message.get_all("Requires-Dist") or [],
        console_scripts=scripts,
        files=names,
    )


def build_record(entries: dict[str, bytes], record_name: str) -> bytes:
    output = io.StringIO()
    writer = csv.writer(output, lineterminator="\n")
    for name, content in entries.items():
        digest = base64.urlsafe_b64encode(hashlib.sha256(content).digest()).rstrip(b"=").decode()
        writer.writerow([name, f"sha256={digest}", len(content)])
    writer.writerow([record_name, "", ""])
    return output.getvalue().encode()


def rewrite_wheel(
    source: Path,
    out_dir: Path,
    *,
    new_version: str | None = None,
    drop_entry_points: bool = False,
) -> Path:
    """
    Write a copy of a wheel with another version, or without its console scripts.

    The version appears in the name of the wheel and of its ``.dist-info``, in ``METADATA``, in the exact
    pin of core (``apache-airflow-core==X``) that the meta package and the alias carry, and in
    ``airflow/__init__.py`` of core. ``RECORD`` is written again.
    """
    metadata = read_wheel(source)
    old_version = metadata.version
    version = new_version or old_version
    old_dist_info = f"{metadata.name.replace('-', '_')}-{old_version}.dist-info"
    new_dist_info = f"{metadata.name.replace('-', '_')}-{version}.dist-info"
    entries: dict[str, bytes] = {}
    with zipfile.ZipFile(source) as wheel:
        for name in wheel.namelist():
            if name == f"{old_dist_info}/RECORD":
                continue
            if drop_entry_points and name == f"{old_dist_info}/entry_points.txt":
                continue
            content = wheel.read(name)
            if name == f"{old_dist_info}/METADATA" and new_version:
                text = content.decode()
                text = re.sub(r"^Version: .*$", f"Version: {version}", text, count=1, flags=re.MULTILINE)
                text = text.replace(
                    f"Requires-Dist: apache-airflow-core=={old_version}",
                    f"Requires-Dist: apache-airflow-core=={version}",
                )
                content = text.encode()
            if name == "airflow/__init__.py" and new_version:
                text = content.decode()
                if text.count(f'__version__ = "{old_version}"') != 1:
                    raise AssertionError(f"{name} of {source.name} does not set __version__ once")
                content = text.replace(
                    f'__version__ = "{old_version}"', f'__version__ = "{version}"'
                ).encode()
            target = name.replace(old_dist_info, new_dist_info, 1) if name.startswith(old_dist_info) else name
            entries[target] = content
    entries[f"{new_dist_info}/RECORD"] = build_record(entries, f"{new_dist_info}/RECORD")
    destination = out_dir / source.name.replace(f"-{old_version}-", f"-{version}-", 1)
    out_dir.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(destination, "w", zipfile.ZIP_DEFLATED) as wheel:
        for name, content in entries.items():
            wheel.writestr(name, content)
    return destination


def next_patch_version(version: str) -> str:
    """The version of the release after `version`, which sorts after it also for a candidate or a dev build."""
    match = re.fullmatch(r"(\d+)\.(\d+)\.(\d+)(?:\.?(?:a|b|rc|dev|post)\d+)*(?:\+[a-z0-9.]+)?", version)
    if not match:
        raise AssertionError(f"Cannot derive the next version from {version}")
    major, minor, patch = (int(part) for part in match.groups())
    return f"{major}.{minor}.{patch + 1}"


# The pool of packages --------------------------------------------------------------------------------------


def add_to_pool(pool: Path, *sources: Path) -> Path:
    """Put the files of the source directories (or the source files) in one directory, later ones win."""
    pool.mkdir(parents=True, exist_ok=True)
    for source in sources:
        for path in [source] if source.is_file() else sorted(source.iterdir()):
            if not path.is_file():
                continue
            target = pool / path.name
            target.unlink(missing_ok=True)
            try:
                os.link(path, target)
            except OSError:
                shutil.copy2(path, target)
    return pool


def build_mirror(
    mirror_dir: Path,
    wheel_dirs: list[Path],
    requirements: list[str],
    constraints: list[str],
    python: str,
) -> None:
    """
    Download the third-party dependencies that installing the requirements needs, once, from PyPI.

    The wheels of the distributions under test are used for the resolution, and are removed from the result
    again: the mirror holds the rest of the world, and tests add the wheels they want to install.
    """
    mirror_dir.mkdir(parents=True, exist_ok=True)
    scratch = mirror_dir.parent / f"{mirror_dir.name}-venv"
    run(["uv", "venv", "--seed", "--python", python, scratch])
    command: list[str | Path] = [scratch / "bin" / "python", "-m", "pip", "download", "--dest", mirror_dir]
    command += ["--disable-pip-version-check", "--only-binary", ":all:"]
    constraints_file = mirror_dir.parent / f"{mirror_dir.name}-constraints.txt"
    # Without the pins, a newer release of a provider on PyPI would be resolved instead of the local wheel
    # and bring dependencies that the local one does not need.
    constraints_file.write_text("\n".join(constraints) + "\n")
    command += ["--constraint", constraints_file]
    for directory in wheel_dirs:
        command += ["--find-links", directory]
    run([*command, *requirements])
    for path in mirror_dir.iterdir():
        if split_artifact_name(path)[0] in LOCAL_DISTRIBUTIONS:
            path.unlink()
    shutil.rmtree(scratch)


def assert_pool_has_only_local_airflow(pool: Path, local_wheel_dirs: list[Path]) -> None:
    """No file of the distributions under test may come from anywhere but the wheels that were built."""
    local_files = {path.name for directory in local_wheel_dirs for path in directory.iterdir()}
    foreign = [
        path.name
        for path in pool.iterdir()
        if split_artifact_name(path)[0] in LOCAL_DISTRIBUTIONS and path.name not in local_files
    ]
    assert not foreign, f"Files of the distributions under test that are not from the local builds: {foreign}"


# Virtual environments --------------------------------------------------------------------------------------


@dataclass
class VirtualEnvironment:
    path: Path
    env: dict[str, str]
    installer: str

    @property
    def python(self) -> Path:
        return self.path / "bin" / "python"

    @property
    def airflow(self) -> Path:
        return self.path / "bin" / "airflow"

    def install(
        self, pool: Path, *requirements: str, reinstall_without_dependencies: bool = False
    ) -> subprocess.CompletedProcess[str]:
        if self.installer == "pip":
            command: list[str | Path] = [self.python, "-m", "pip", "install", "--no-index"]
            if reinstall_without_dependencies:
                command += ["--force-reinstall", "--no-deps"]
        else:
            command = ["uv", "pip", "install", "--python", self.python, "--no-index"]
            if reinstall_without_dependencies:
                command += ["--reinstall", "--no-deps"]
        return run([*command, "--find-links", pool, *requirements], env=self.env, cwd=self.path.parent)

    def uninstall(self, distribution: str) -> subprocess.CompletedProcess[str]:
        if self.installer == "pip":
            return run(
                [self.python, "-m", "pip", "uninstall", "--yes", distribution],
                env=self.env,
                cwd=self.path.parent,
            )
        return run(
            ["uv", "pip", "uninstall", "--python", self.python, distribution],
            env=self.env,
            cwd=self.path.parent,
        )

    def check_dependencies(self) -> subprocess.CompletedProcess[str]:
        """Run the installer's consistency check (`pip check`, `uv pip check`) without raising on a failure."""
        if self.installer == "pip":
            command: list[str | Path] = [self.python, "-m", "pip", "check"]
        else:
            command = ["uv", "pip", "check", "--python", self.python]
        return run(command, env=self.env, cwd=self.path.parent, check=False)

    def get_installed_versions(self, *distributions: str) -> dict[str, str | None]:
        code = (
            "import importlib.metadata as m, json, sys\n"
            "out = {}\n"
            "for name in sys.argv[1:]:\n"
            "    try:\n"
            "        out[name] = m.version(name)\n"
            "    except m.PackageNotFoundError:\n"
            "        out[name] = None\n"
            "print(json.dumps(out))\n"
        )
        result = run([self.python, "-c", code, *distributions], env=self.env, cwd=self.path.parent)
        return json.loads(result.stdout)

    def run_airflow(self, *arguments: str) -> subprocess.CompletedProcess[str]:
        return run([self.airflow, *arguments], env=self.env, cwd=self.path.parent, check=False)


def create_virtual_environment(
    path: Path, env: dict[str, str], installer: str, python: str
) -> VirtualEnvironment:
    # Outside of the repository, where uv would pick up the `.venv` of a checkout as the Python to use.
    cwd = path.parent
    if installer == "pip":
        # `uv venv --seed` would download pip, and the index is off. The pip that comes with Python is enough.
        interpreter = run(["uv", "python", "find", python], env=env, cwd=cwd).stdout.strip()
        run([interpreter, "-m", "venv", path], env=env, cwd=cwd)
    else:
        run(["uv", "venv", "--python", python, path], env=env, cwd=cwd)
    return VirtualEnvironment(path=path, env=env, installer=installer)


def assert_airflow_command_reports(venv: VirtualEnvironment, version: str) -> None:
    """The `airflow` command exists, runs, and says which core it belongs to."""
    assert venv.airflow.exists(), f"{venv.airflow} does not exist"
    result = venv.run_airflow("version")
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip().splitlines()[-1] == version


def assert_installed(venv: VirtualEnvironment, *, alias: str | None, core: str | None) -> None:
    versions = venv.get_installed_versions(ALIAS_DISTRIBUTION, CORE_DISTRIBUTION)
    assert versions == {ALIAS_DISTRIBUTION: alias, CORE_DISTRIBUTION: core}
