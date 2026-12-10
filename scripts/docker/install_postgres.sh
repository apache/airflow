#!/usr/bin/env bash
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
# shellcheck shell=bash
# shellcheck source=scripts/docker/common.sh
. "$( dirname "${BASH_SOURCE[0]}" )/common.sh"
set -euo pipefail

common::get_colors
declare -a packages

: "${INSTALL_POSTGRES_CLIENT:?Should be true or false}"
INSTALL_POSTGRES_CLIENT_SOURCE=${INSTALL_POSTGRES_CLIENT_SOURCE:-hardened}
pgdg_sources_list="/etc/apt/sources.list.d/pgdg.list"

if [[ "${INSTALL_POSTGRES_CLIENT_SOURCE}" != "hardened" && "${INSTALL_POSTGRES_CLIENT_SOURCE}" != "pgdg" ]]; then
    echo
    echo "${COLOR_RED}INSTALL_POSTGRES_CLIENT_SOURCE must be either hardened or pgdg${COLOR_RESET}"
    echo
    exit 1
fi

# The hardened images' dhi.io repository publishes its own postgresql-client and libpq builds, and they
# must not be mixed with PGDG's: dhi.io's postgresql-client-18 puts psql, clusterdb etc. straight into
# /usr/bin, where PGDG's postgresql-client-common installs its wrappers, so dpkg refuses to unpack one
# over the other. dhi.io's unversioned postgresql-client depends on postgresql-client-17, which keeps its
# binaries in /usr/lib/postgresql/17/bin only, so the newest versioned client is installed instead. If
# psql is then on the PATH the client is complete; if not, /usr/bin holds nothing of dhi.io's and the
# caller can fall back to PGDG without a conflict. A failed install falls back the same way. An image an
# earlier build already set up from PGDG stays on PGDG: its priority-1001 pin would make apt resolve the
# "dhi.io" client from PGDG anyway, and PGDG's wrappers already own the /usr/bin paths.
install_from_hardened_repository() {
    if [[ -f "${pgdg_sources_list}" ]]; then
        echo "${COLOR_YELLOW}PGDG is already configured by an earlier build - keeping its postgres client${COLOR_RESET}"
        return 1
    fi
    local name
    local client=""
    while read -r name; do
        if [[ "${name}" =~ ^postgresql-client-[0-9]+$ && "$(apt-cache madison "${name}")" == *dhi.io* ]]; then
            client=$(printf '%s\n%s\n' "${client}" "${name}" | sort -V | tail -n 1)
        fi
    done < <(apt-cache pkgnames postgresql-client-)
    if [[ -z "${client}" ]]; then
        return 1
    fi
    local -a hardened_packages=("${client}")
    if [[ " ${packages[*]} " == *" libpq-dev "* ]]; then
        if [[ "$(apt-cache madison libpq-dev)" != *dhi.io* ]]; then
            return 1
        fi
        hardened_packages+=("libpq-dev")
    fi
    echo "${COLOR_BLUE}Installing ${hardened_packages[*]} from the hardened image's dhi.io repository${COLOR_RESET}"
    apt-get install --no-install-recommends -y "${hardened_packages[@]}" && command -v psql >/dev/null
}

# Clears the way for PGDG when it is requested, or when the dhi.io install failed part-way: earlier steps
# (the CI image's dev apt deps) or a partial install may have left dhi.io's postgresql-client-N in /usr/bin.
# Any state other than not-installed or config-files means its files are on disk - a failed install can
# leave it unpacked or half-configured. Packages depending on them, such as dhi.io's libpq-dev, go too and
# are reinstalled from PGDG.
remove_hardened_postgres_clients() {
    local -a installed=()
    local package version
    while read -r package version; do
        if [[ "${package}" =~ ^postgresql-client-[0-9]+$ && "${version}" == *dhi* ]]; then
            installed+=("${package}")
        fi
    done < <(dpkg-query -W -f='${db:Status-Status} ${Package} ${Version}\n' 'postgresql-client-*' 2>/dev/null \
        | awk '$1 != "not-installed" && $1 != "config-files" {print $2, $3}')
    if [[ ${#installed[@]} -gt 0 ]]; then
        echo "${COLOR_BLUE}Removing ${installed[*]} from dhi.io before installing from PGDG${COLOR_RESET}"
        apt-get remove --purge -y "${installed[@]}"
    fi
}

install_postgres_client() {
    echo
    echo "${COLOR_BLUE}Installing postgres client${COLOR_RESET}"
    echo

    if [[ "${1}" == "dev" ]]; then
        packages=("libpq-dev" "postgresql-client")
    elif [[ "${1}" == "prod" ]]; then
        packages=("postgresql-client")
    else
        echo
        echo "Specify either prod or dev"
        echo
        exit 1
    fi

    apt-get update
    if [[ "${INSTALL_POSTGRES_CLIENT_SOURCE}" == "hardened" ]] && install_from_hardened_repository; then
        apt-get autoremove -yqq --purge
        apt-get clean && rm -rf /var/lib/apt/lists/*
        return
    fi
    remove_hardened_postgres_clients

    common::import_trusted_gpg "7FCC7D46ACCC4CF8" "postgres"

    echo "deb [arch=amd64,arm64] https://apt.postgresql.org/pub/repos/apt/ $(common::debian_codename)-pgdg main" > \
        "${pgdg_sources_list}"
    # The hardened image's airflow-prefer-dhi pin outranks Debian's default, so apt would otherwise keep
    # dhi.io's libpq (e.g. 17.11) and postgresql-client (which needs a matching, newer libpq5) could not
    # install. PostgreSQL's own repository is the authority for its packages - rank it above the dhi.io
    # preference so apt takes libpq from PGDG.
    mkdir -p /etc/apt/preferences.d
    printf 'Package: *\nPin: origin "apt.postgresql.org"\nPin-Priority: 1001\n' > /etc/apt/preferences.d/airflow-prefer-pgdg
    apt-get update
    apt-get install --no-install-recommends -y "${packages[@]}"
    apt-get autoremove -yqq --purge
    apt-get clean && rm -rf /var/lib/apt/lists/*
}

# Install Postgres client from Postgres repositories
# But only if it is not disabled
if [[ ${INSTALL_POSTGRES_CLIENT:="true"} == "true" ]]; then
    install_postgres_client "${@}"
fi
