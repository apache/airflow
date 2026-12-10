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

import os
import shutil
import subprocess
from pathlib import Path

import pytest

SCRIPT_PATH = Path(__file__).resolve().parents[2] / "docker" / "install_postgres.sh"

# Stubs replace apt and dpkg; PATH holds only them and the few real tools the script needs, so a
# psql or PGDG setup on the machine running the tests cannot leak in.
APT_CACHE_STUB = """#!/usr/bin/env bash
if [[ $1 == pkgnames ]]; then
    for name in ${STUB_PKGNAMES}; do echo "${name}"; done
elif [[ $1 == madison ]]; then
    for name in ${STUB_DHI_PACKAGES}; do
        [[ ${name} == "$2" ]] && echo " $2 | 1+dhi | http://dhi.io/deb/debian/main trixie/main amd64 Packages"
    done
    echo " $2 | 1 | http://deb.debian.org/debian trixie/main amd64 Packages"
fi
"""

APT_GET_STUB = """#!/usr/bin/env bash
echo "apt-get $*" >> "${STUB_LOG}"
if [[ $1 == install ]]; then
    [[ ${STUB_INSTALL_FAILS} == true ]] && exit 100
    if [[ ${STUB_INSTALL_PROVIDES_PSQL} == true ]]; then
        printf '#!/usr/bin/env bash\\n' > "${STUB_BIN}/psql"
        chmod +x "${STUB_BIN}/psql"
    fi
fi
exit 0
"""

DPKG_QUERY_STUB = """#!/usr/bin/env bash
printf '%b' "${STUB_DPKG_STATUS}"
"""


@pytest.fixture
def run_function(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for name, body in (
        ("apt-cache", APT_CACHE_STUB),
        ("apt-get", APT_GET_STUB),
        ("dpkg-query", DPKG_QUERY_STUB),
    ):
        stub = bin_dir / name
        stub.write_text(body)
        stub.chmod(0o755)
    for tool in ("awk", "bash", "chmod", "dirname", "sort", "tail"):
        (bin_dir / tool).symlink_to(shutil.which(tool))
    log = tmp_path / "calls.log"
    log.touch()
    pgdg_list = tmp_path / "pgdg.list"

    def run(function, packages, *, pgdg_configured=False, source="hardened", **stub_env):
        if pgdg_configured:
            pgdg_list.write_text("deb https://apt.postgresql.org/pub/repos/apt/ trixie-pgdg main\n")
        env = {
            "PATH": str(bin_dir),
            "INSTALL_POSTGRES_CLIENT": "false",
            "INSTALL_POSTGRES_CLIENT_SOURCE": source,
            "STUB_BIN": str(bin_dir),
            "STUB_LOG": str(log),
            "STUB_PKGNAMES": "",
            "STUB_DHI_PACKAGES": "",
            "STUB_DPKG_STATUS": "",
            "STUB_INSTALL_FAILS": "false",
            "STUB_INSTALL_PROVIDES_PSQL": "true",
            **stub_env,
        }
        script = (
            f'source "{SCRIPT_PATH}"; pgdg_sources_list="{pgdg_list}"; '
            f"packages=({' '.join(packages)}); {function}"
        )
        result = subprocess.run(
            [shutil.which("bash"), "-c", script], env=env, capture_output=True, text=True, check=False
        )
        return result, log.read_text().splitlines()

    return run


DHI_CLIENTS = {
    "STUB_PKGNAMES": "postgresql-client-17 postgresql-client-18 postgresql-client-19 postgresql-client-common",
    "STUB_DHI_PACKAGES": "postgresql-client-17 postgresql-client-18 libpq-dev",
}


@pytest.mark.parametrize(
    ("packages", "expected_install"),
    [
        pytest.param(["postgresql-client"], "postgresql-client-18", id="prod"),
        pytest.param(["libpq-dev", "postgresql-client"], "postgresql-client-18 libpq-dev", id="dev"),
    ],
)
def test_hardened_install_takes_the_newest_versioned_dhi_client(run_function, packages, expected_install):
    result, calls = run_function("install_from_hardened_repository", packages, **DHI_CLIENTS)

    assert result.returncode == 0, result.stderr
    assert calls == [f"apt-get install --no-install-recommends -y {expected_install}"]


@pytest.mark.parametrize(
    ("packages", "stub_env", "pgdg_configured"),
    [
        pytest.param(
            ["postgresql-client"], {"STUB_PKGNAMES": "postgresql-client-19"}, False, id="no-dhi-client"
        ),
        pytest.param(
            ["libpq-dev", "postgresql-client"],
            {**DHI_CLIENTS, "STUB_DHI_PACKAGES": "postgresql-client-18"},
            False,
            id="no-dhi-libpq-dev",
        ),
        pytest.param(["postgresql-client"], DHI_CLIENTS, True, id="pgdg-already-configured"),
    ],
)
def test_hardened_install_is_skipped_when_dhi_cannot_provide_the_client(
    run_function, packages, stub_env, pgdg_configured
):
    result, calls = run_function(
        "install_from_hardened_repository", packages, pgdg_configured=pgdg_configured, **stub_env
    )

    assert result.returncode != 0
    assert calls == []


@pytest.mark.parametrize(
    "stub_env",
    [
        pytest.param({"STUB_INSTALL_FAILS": "true"}, id="install-fails"),
        pytest.param({"STUB_INSTALL_PROVIDES_PSQL": "false"}, id="no-psql-on-path"),
    ],
)
def test_hardened_install_reports_failure_so_the_caller_falls_back_to_pgdg(run_function, stub_env):
    result, calls = run_function(
        "install_from_hardened_repository", ["postgresql-client"], **DHI_CLIENTS, **stub_env
    )

    assert result.returncode != 0
    assert calls == ["apt-get install --no-install-recommends -y postgresql-client-18"]


def test_pgdg_cleanup_removes_every_dhi_client_with_files_on_disk(run_function):
    status = (
        "installed postgresql-client-18 18.7-3+dhi\\n"
        "unpacked postgresql-client-17 17.12-3+dhi\\n"
        "half-configured postgresql-client-16 16.9-1+dhi\\n"
        "config-files postgresql-client-15 15.1-1+dhi\\n"
        "not-installed postgresql-client-14 \\n"
        "installed postgresql-client-19 19.0-2.pgdg13+1\\n"
        "installed postgresql-client-common 278+deb13u1+dhi0\\n"
    )

    result, calls = run_function("remove_hardened_postgres_clients", [], STUB_DPKG_STATUS=status)

    assert result.returncode == 0, result.stderr
    assert calls == [
        "apt-get remove --purge -y postgresql-client-18 postgresql-client-17 postgresql-client-16"
    ]


def test_pgdg_cleanup_does_nothing_without_dhi_clients(run_function):
    result, calls = run_function(
        "remove_hardened_postgres_clients",
        [],
        STUB_DPKG_STATUS="installed postgresql-client-19 19.0-2.pgdg13+1\\n",
    )

    assert result.returncode == 0, result.stderr
    assert calls == []


def test_unknown_client_source_is_rejected():
    env = {**os.environ, "INSTALL_POSTGRES_CLIENT": "true", "INSTALL_POSTGRES_CLIENT_SOURCE": "debian"}

    result = subprocess.run(
        [shutil.which("bash"), str(SCRIPT_PATH), "prod"], env=env, capture_output=True, text=True, check=False
    )

    assert result.returncode == 1
    assert "INSTALL_POSTGRES_CLIENT_SOURCE must be either hardened or pgdg" in result.stdout
