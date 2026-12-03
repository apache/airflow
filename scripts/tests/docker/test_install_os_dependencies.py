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

import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "docker" / "install_os_dependencies.sh"

APT_STUB = """#!/usr/bin/env bash
if [[ $1 == list && $2 == --installed ]]; then
    current_version=$(cat "${STUB_APT_VERSION_FILE}")
    if [[ "${current_version}" == "3.0.4+dhi0" ]]; then
        echo "apt/now 3.0.4+dhi0 amd64 [installed,local]"
    else
        echo "apt/trixie,now ${current_version} amd64 [installed]"
    fi
fi
"""

APT_CACHE_STUB = """#!/usr/bin/env bash
if [[ $1 == madison ]]; then
    echo " $2 | 3.0.4+deb13u0+dhi0 | http://dhi.io/deb/debian/main trixie/main amd64 Packages"
    echo " $2 |      3.0.4 | http://deb.debian.org/debian trixie/main amd64 Packages"
fi
"""

APT_GET_STUB = """#!/usr/bin/env bash
echo "apt-get $*" >> "${STUB_LOG}"
if [[ $1 == update ]]; then
    exit 0
fi
if [[ $1 == install ]]; then
    if [[ " $* " == *" --allow-downgrades "* && " $* " == *" apt=3.0.4+deb13u0+dhi0 "* ]]; then
        printf '%s' "3.0.4+deb13u0+dhi0" > "${STUB_APT_VERSION_FILE}"
        exit 0
    fi
    current_version=$(cat "${STUB_APT_VERSION_FILE}")
    if [[ " $* " == *" apt-utils=${current_version} "* && "${current_version}" == "3.0.4+deb13u0+dhi0" ]]; then
        exit 0
    fi
    echo "E: Unable to correct problems, you have held broken packages." >&2
    exit 100
fi
exit 0
"""

DPKG_QUERY_STUB = """#!/usr/bin/env bash
cat "${STUB_APT_VERSION_FILE}"
"""


def _extract_functions(script_path: Path) -> str:
    lines = script_path.read_text().splitlines()
    start = next(i for i, line in enumerate(lines) if line.startswith("function "))
    end = next(i for i, line in enumerate(lines) if line.startswith('if [[ "${INSTALLATION_TYPE}"'))
    return "\n".join(lines[start:end]) + "\n"


@pytest.mark.parametrize(
    "entrypoint",
    [
        pytest.param("install_debian_dev_dependencies", id="dev"),
        pytest.param("install_debian_runtime_dependencies", id="runtime"),
    ],
)
def test_hardened_apt_is_aligned_before_installing_apt_utils(tmp_path, entrypoint):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in (
        ("apt", APT_STUB),
        ("apt-cache", APT_CACHE_STUB),
        ("apt-get", APT_GET_STUB),
        ("dpkg-query", DPKG_QUERY_STUB),
    ):
        stub = bin_dir / name
        stub.write_text(body)
        stub.chmod(0o755)
    for tool in ("awk", "bash", "cat", "mktemp", "rm"):
        (bin_dir / tool).symlink_to(shutil.which(tool))

    functions_file = tmp_path / "functions.sh"
    functions_file.write_text(_extract_functions(SCRIPT_PATH))
    log = tmp_path / "calls.log"
    log.touch()
    apt_version_file = tmp_path / "apt_version"
    apt_version_file.write_text("3.0.4+dhi0")

    env = {
        "PATH": str(bin_dir),
        "AIRFLOW_IMAGE_FLAVOR": "hardened",
        "STUB_LOG": str(log),
        "STUB_APT_VERSION_FILE": str(apt_version_file),
    }
    script = (
        f'set -euo pipefail; source "{functions_file}"; '
        "keep_image_conffiles() { :; }; "
        "prefer_hardened_apt_repository() { :; }; "
        "refresh_ldconfig_after_dpkg() { :; }; "
        "restore_debian_base_files() { exit 0; }; "
        f"{entrypoint}"
    )
    result = subprocess.run(
        [shutil.which("bash"), "-c", script], env=env, capture_output=True, text=True, check=False
    )

    assert result.returncode == 0, f"stdout:\n{result.stdout}\nstderr:\n{result.stderr}"
    assert log.read_text().splitlines() == [
        "apt-get update",
        "apt-get install -y --no-install-recommends --allow-downgrades apt=3.0.4+deb13u0+dhi0",
        "apt-get install -yqq --no-install-recommends apt-utils=3.0.4+deb13u0+dhi0",
    ]
