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
set -euo pipefail

if [[ "$#" != 1 ]]; then
    echo
    echo "ERROR! There should be 'runtime', 'ci' or 'dev' parameter passed as argument.".
    echo
    exit 1
fi

# [START user-dockerfile-skip]
# The images built on a pinned OS-dependencies image (see "breeze release-management
# build-os-deps-images") start from a layer this script already ran in. The marker records what it
# ran with: this script, the MSSQL client script it runs with common.sh and the keys it uses, the
# installation type and every environment variable that changes what gets installed - read before the
# defaults below are applied, as those are part of the script. The CI image's DEPENDENCIES_EPOCH_NUMBER
# is among them, so bumping it reinstalls on a pinned image too. When nothing differs there is nothing
# left to install. When anything does - a PR changing one of the scripts, the apt dependencies or the
# database clients - all of the installation runs again on top, so the change is exercised.
# [END user-dockerfile-skip]
OS_DEPENDENCIES_SCRIPTS_DIR="$(dirname "${BASH_SOURCE[0]}")"
# [START user-dockerfile-skip]
OS_DEPENDENCIES_MARKER=/usr/share/airflow/os-dependencies.sha256
OS_DEPENDENCIES_INPUTS_HASH=$(
    {
        echo "${1}"
        for file in "${BASH_SOURCE[0]}" "${OS_DEPENDENCIES_SCRIPTS_DIR}/common.sh" \
                "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_mssql.sh" "${OS_DEPENDENCIES_SCRIPTS_DIR}"/keys/*; do
            sha256sum "${file}" | cut -d ' ' -f 1
        done
        for variable in AIRFLOW_IMAGE_FLAVOR AIRFLOW_PYTHON_VERSION PYTHON_HOME \
                DEV_APT_DEPS ADDITIONAL_DEV_APT_DEPS DEV_APT_COMMAND ADDITIONAL_DEV_APT_COMMAND \
                ADDITIONAL_DEV_APT_ENV RUNTIME_APT_DEPS ADDITIONAL_RUNTIME_APT_DEPS RUNTIME_APT_COMMAND \
                ADDITIONAL_RUNTIME_APT_COMMAND ADDITIONAL_RUNTIME_APT_ENV GOLANG_MAJOR_MINOR_VERSION \
                TEMURIN_VERSION NODEJS_VERSION PNPM_VERSION RUSTUP_DEFAULT_TOOLCHAIN RUSTUP_VERSION \
                RUSTUP_HOME CARGO_HOME DEPENDENCIES_EPOCH_NUMBER \
                INSTALL_MYSQL_CLIENT INSTALL_MSSQL_CLIENT INSTALL_POSTGRES_CLIENT; do
            printf '%s=%s\n' "${variable}" "${!variable-}"
        done
    } | sha256sum | cut -d ' ' -f 1
)
if [[ -f "${OS_DEPENDENCIES_MARKER}" && "$(cat "${OS_DEPENDENCIES_MARKER}")" == "${OS_DEPENDENCIES_INPUTS_HASH}" ]]; then
    echo
    echo "The base image already has the OS dependencies for these inputs (${OS_DEPENDENCIES_INPUTS_HASH}) - nothing to install."
    echo
    exit 0
fi

GOLANG_MAJOR_MINOR_VERSION=${GOLANG_MAJOR_MINOR_VERSION:-1.24.4}
TEMURIN_VERSION=${TEMURIN_VERSION:-11}
NODEJS_VERSION=${NODEJS_VERSION:-22.23.1}
# Keep in sync with the "packageManager" pin in ts-sdk/package.json so the version corepack
# resolves for ts-sdk is the one baked into the image.
PNPM_VERSION=${PNPM_VERSION:-10.28.1}
# [END user-dockerfile-skip]
RUSTUP_DEFAULT_TOOLCHAIN=${RUSTUP_DEFAULT_TOOLCHAIN:-stable}
RUSTUP_VERSION=${RUSTUP_VERSION:-1.29.0}
# Whether to install each of the database clients - they all are, unless the build turns one off.
INSTALL_MYSQL_CLIENT=${INSTALL_MYSQL_CLIENT:-true}
INSTALL_MSSQL_CLIENT=${INSTALL_MSSQL_CLIENT:-true}
INSTALL_POSTGRES_CLIENT=${INSTALL_POSTGRES_CLIENT:-true}
for variable in INSTALL_MYSQL_CLIENT INSTALL_MSSQL_CLIENT INSTALL_POSTGRES_CLIENT; do
    if [[ "${!variable}" != "true" && "${!variable}" != "false" ]]; then
        echo
        echo "ERROR! ${variable} should be 'true' or 'false', not '${!variable}'."
        echo
        exit 1
    fi
done
# The kind of BASE_IMAGE: "hardened" - a Docker Hardened Image for Python (the default) - or "official" -
# a Docker Official Image "python" (for example "python:3.14-slim-trixie"). Both take Python from
# BASE_IMAGE; only the hardened ones need the steps that adapt Docker's hardened OS (its apt repository,
# held Python packages, stripped /etc, small thread stacks).
AIRFLOW_IMAGE_FLAVOR=${AIRFLOW_IMAGE_FLAVOR:-hardened}
# Empty by default: Python comes from the base image, and a version passed here must match it.
AIRFLOW_PYTHON_VERSION=${AIRFLOW_PYTHON_VERSION:-}
# Where the base image's root is - only tests point it elsewhere.
BASE_IMAGE_ROOT=${BASE_IMAGE_ROOT:-}
if [[ "${AIRFLOW_IMAGE_FLAVOR}" != "hardened" && "${AIRFLOW_IMAGE_FLAVOR}" != "official" ]]; then
    echo
    echo "ERROR! AIRFLOW_IMAGE_FLAVOR should be 'hardened' or 'official', not '${AIRFLOW_IMAGE_FLAVOR}'."
    echo "The 'legacy' flavor (Python compiled from sources on Debian bookworm) is not built since Airflow 3.5.0."
    echo
    exit 1
fi
if ! command -v python3 >/dev/null; then
    echo
    echo "ERROR! The ${AIRFLOW_IMAGE_FLAVOR} flavor takes Python from BASE_IMAGE, but this base image has no python3."
    echo "Pick a BASE_IMAGE with Python."
    echo
    exit 1
fi
# The flavor is not guessed from the image name: it is checked against the base image, so a mismatch
# fails here with a hint instead of half-way through the apt steps meant for the other kind of image.
# The hardened images identify themselves in /etc/os-release, and the Debian 13 ones also configure
# Docker's apt repository.
if grep -qs "Docker Hardened Images" "${BASE_IMAGE_ROOT}/etc/os-release" \
        || [[ -f "${BASE_IMAGE_ROOT}/etc/apt/sources.list.d/dhi.sources" ]]; then
    DETECTED_IMAGE_FLAVOR="hardened"
else
    DETECTED_IMAGE_FLAVOR="official"
fi
if [[ "${DETECTED_IMAGE_FLAVOR}" != "${AIRFLOW_IMAGE_FLAVOR}" ]]; then
    echo
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        echo "ERROR! AIRFLOW_IMAGE_FLAVOR is 'hardened', but BASE_IMAGE is not a Docker Hardened Image."
        echo "Set AIRFLOW_IMAGE_FLAVOR to 'official' to build on a Docker Official 'python' image."
    else
        echo "ERROR! AIRFLOW_IMAGE_FLAVOR is 'official', but BASE_IMAGE is a Docker Hardened Image."
        echo "Set AIRFLOW_IMAGE_FLAVOR to 'hardened' (the default) to build on it."
    fi
    echo
    exit 1
fi
# The Debian 12 hardened images ship Python under /opt/python, the Debian 13 ones install it as Debian
# packages under /usr, and the official images build it into /usr/local - so ask the base image's Python
# where it lives.
PYTHON_HOME=${PYTHON_HOME:-$(python3 -c 'import sys; print(sys.base_prefix)')}
if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "official" && "${PYTHON_HOME}" != "/usr/local" ]]; then
    echo
    echo "ERROR! The official flavor expects the Python of a Docker Official 'python' image in /usr/local,"
    echo "but the Python of BASE_IMAGE lives in ${PYTHON_HOME}."
    echo
    exit 1
fi
# Read before apt runs: a package depending on python3 can pull another Python version in.
BASE_PYTHON_MAJOR_MINOR=$(python3 -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')
if [[ -n "${AIRFLOW_PYTHON_VERSION}" && "${AIRFLOW_PYTHON_VERSION}." != "${BASE_PYTHON_MAJOR_MINOR}."* ]]; then
    echo
    echo "ERROR! AIRFLOW_PYTHON_VERSION is ${AIRFLOW_PYTHON_VERSION}, but the base image has Python ${BASE_PYTHON_MAJOR_MINOR}."
    echo "Python comes from BASE_IMAGE: leave AIRFLOW_PYTHON_VERSION empty or pick a BASE_IMAGE with that Python."
    echo
    exit 1
fi

if [[ "${1}" == "runtime" ]]; then
    INSTALLATION_TYPE="RUNTIME"
elif   [[ "${1}" == "dev" ]]; then
    INSTALLATION_TYPE="DEV"
# [START user-dockerfile-skip]
elif   [[ "${1}" == "ci" ]]; then
    INSTALLATION_TYPE="CI"
# [END user-dockerfile-skip]
else
    echo
    echo "ERROR! Wrong argument. Passed ${1} and it should be one of 'runtime', 'ci' or 'dev'.".
    echo
    exit 1
fi

function get_dev_apt_deps() {
    if [[ "${DEV_APT_DEPS=}" == "" ]]; then
        DEV_APT_DEPS="\
apt-transport-https \
apt-utils \
build-essential \
dirmngr \
freetds-bin \
freetds-dev \
git \
graphviz \
graphviz-dev \
gzip \
krb5-user \
ldap-utils \
libc6-dev \
libev-dev \
libev4 \
libffi-dev \
libgeos-dev \
libkrb5-dev \
libldap2-dev \
libleveldb-dev \
libleveldb1d \
libsasl2-2 \
libsasl2-dev \
libsasl2-modules \
libssl-dev \
libxmlsec1 \
libxmlsec1-dev \
locales \
openssh-client \
openssl \
pkg-config \
pkgconf \
sasl2-bin \
sqlite3 \
sudo \
tdsodbc \
unixodbc \
unixodbc-dev \
wget \
xz-utils \
zlib1g-dev \
"
        export DEV_APT_DEPS
    fi
}

function get_runtime_apt_deps() {
    local debian_version
    local debian_version_apt_deps
    # Get debian version without installing lsb_release
    # shellcheck disable=SC1091
    debian_version=$(. /etc/os-release;   printf '%s\n' "$VERSION_CODENAME";)
    echo
    echo "DEBIAN CODENAME: ${debian_version}"
    echo
    if [[ "${debian_version}" == "bookworm" ]]; then
        debian_version_apt_deps="\
libffi8 \
libldap-2.5-0 \
libssl3 \
netcat-openbsd\
"
    else
        # trixie renamed the libraries that moved to a 64-bit time_t (libssl3 -> libssl3t64) and
        # dropped the soname from the LDAP library package name.
        debian_version_apt_deps="\
libffi8 \
libldap2 \
libssl3t64 \
netcat-openbsd\
"
    fi
    echo
    echo "APPLIED INSTALLATION CONFIGURATION FOR DEBIAN VERSION: ${debian_version}"
    echo
    # libxmlsec1-openssl was added because libxmlsec1 ships no crypto engine of its own - the engines
    # are separate packages - so the "xmlsec" module (pulled in by python3-saml) imported with
    # "libxmlsec1-openssl.so.1: cannot open shared object file" without it.
    if [[ "${RUNTIME_APT_DEPS=}" == "" ]]; then
        RUNTIME_APT_DEPS="\
${debian_version_apt_deps} \
apt-transport-https \
apt-utils \
curl \
dumb-init \
freetds-bin \
git \
gnupg \
iputils-ping \
krb5-user \
ldap-utils \
libev4 \
libgeos-dev \
libsasl2-2 \
libsasl2-modules \
libxmlsec1 \
libxmlsec1-openssl \
locales \
openssh-client \
rsync \
sasl2-bin \
sqlite3 \
sudo \
tdsodbc \
unixodbc \
wget\
"
        export RUNTIME_APT_DEPS
    fi
}

function install_docker_cli() {
    apt-get update
    apt-get install ca-certificates curl
    install -m 0755 -d /etc/apt/keyrings
    curl -fsSL --retry 3 --retry-delay 5 https://download.docker.com/linux/debian/gpg -o /etc/apt/keyrings/docker.asc
    chmod a+r /etc/apt/keyrings/docker.asc
    # shellcheck disable=SC1091
    echo \
      "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/docker.asc] https://download.docker.com/linux/debian \
      $(. /etc/os-release && echo "$VERSION_CODENAME") stable" | \
      tee /etc/apt/sources.list.d/docker.list > /dev/null
    apt-get update
    apt-get install -y --no-install-recommends docker-ce-cli
}

function keep_image_conffiles() {
    # The hardened base images ship a modified /etc/debian_version, so any apt run that upgrades
    # base-files stops at dpkg's interactive conffile prompt and fails a non-interactive build. Making
    # dpkg keep the image's copy by default covers every apt run - this build's and those of images
    # extending it - so no install command has to remember the flags.
    mkdir -p /etc/dpkg/dpkg.cfg.d
    printf '%s\n' force-confdef force-confold > /etc/dpkg/dpkg.cfg.d/airflow-keep-conffiles
}

function prefer_hardened_apt_repository() {
    # The hardened base images take their packages from dhi.io, but stock Debian's sources stay
    # configured beside it and apt installs whichever repository offers the higher version. Debian's
    # build of a package then replaces Docker's, and its dependencies no longer match the packages the
    # image ships (docker-hardened-images/catalog#610). Ranking dhi.io above the default priority of
    # 500 makes apt take Docker's build whenever dhi.io publishes the package, and fall back to Debian
    # only when it does not.
    # The priority stays below 1000 so the preference never forces a downgrade: apt still favors
    # dhi.io's build of a package it publishes, but may take a newer version from another repository
    # when a dependency requires it. The renumbered builds that sort below the image's own copy are
    # handled by align_image_packages_with_hardened_repository instead.
    # The preference covers every apt run - this build's and those of images extending it.
    mkdir -p /etc/apt/preferences.d
    printf 'Package: *\nPin: origin "dhi.io"\nPin-Priority: 999\n' > /etc/apt/preferences.d/airflow-prefer-dhi
    # dhi.io's curl 8.14.1-2+deb13u7+dhi2 needs libssl3t64 >= 3.5.10 while dhi.io only publishes 3.5.9,
    # so curl cannot install (docker-hardened-images/catalog#774). Until dhi.io publishes 3.5.10, the
    # OpenSSL packages come from Debian's security repository, all from the same source version.
    # Remove this pin once https://github.com/docker-hardened-images/catalog/issues/774 is fixed.
    printf 'Package: libssl3t64 libssl-dev openssl openssl-provider-legacy\nPin: release l=Debian-Security\nPin-Priority: 1000\n' \
        > /etc/apt/preferences.d/airflow-openssl-from-debian-security
}

function align_image_packages_with_hardened_repository() {
    # The dhi.io apt repository is live, so it moves on even under a base image pinned to a digest.
    # Docker renumbered its builds ("14.2.0-19+dhi5" became "14.2.0-19+deb13u0+dhi5", which sorts
    # lower) and the repository dropped the old numbers, while the image still ships them. Packages
    # depending on the exact new version (gcc-14 on gcc-14-base, libgmp-dev on libgmp10) are then
    # uninstallable, because apt will not downgrade the image's copy at a priority below 1000
    # (docker-hardened-images/catalog#689). Only installed versions no repository offers any more
    # ("local" ones) are moved to dhi.io's build, so newer packages from other repositories are left
    # alone.
    local package
    local dhi_version
    local -a downgrades=()
    while read -r package; do
        dhi_version=$(apt-cache madison "${package}" | awk -F' [|] ' '$3 ~ /dhi\.io/ {print $2; exit}')
        if [[ -n "${dhi_version}" ]]; then
            downgrades+=("${package}=${dhi_version}")
        fi
    done < <(apt list --installed 2>/dev/null | awk -F/ '/\[installed,local\]/ {print $1}')
    if (( ${#downgrades[@]} )); then
        echo "Aligning image packages with the dhi.io repository: ${downgrades[*]}"
        apt-get install -y --no-install-recommends --allow-downgrades "${downgrades[@]}"
    fi
}

function refresh_ldconfig_after_dpkg() {
    # The hardened base images ship libc-bin without its dpkg trigger, so installing a shared library
    # does not refresh the ldconfig cache and ctypes.util.find_library() - which reads that cache -
    # cannot find it (for example pyenchant's "The 'enchant' C library was not found"). The hook covers
    # every apt run - this build's and those of images extending it.
    mkdir -p /etc/apt/apt.conf.d
    echo 'DPkg::Post-Invoke { "if [ -x /sbin/ldconfig ]; then /sbin/ldconfig; fi"; };' \
        > /etc/apt/apt.conf.d/99airflow-ldconfig
}

function drop_superseded_dpkg_status_records_after_dpkg() {
    # The hardened base images record their packages in per-package files under
    # /var/lib/dpkg/status.d, which image scanners read alongside /var/lib/dpkg/status. When apt
    # upgrades one of those packages, dpkg records the new version in status and leaves the status.d
    # file in place, so scanners report the version the image no longer has - with its fixed CVEs -
    # next to the installed one. A record is dropped only when dpkg tracks every package it lists, so
    # packages apt never touched keep theirs. The hook covers every apt run - this build's and those
    # of images extending it.
    mkdir -p /usr/local/sbin
    cat > /usr/local/sbin/airflow-drop-superseded-dpkg-status-records <<"DROP_RECORDS"
#!/bin/sh
[ -d /var/lib/dpkg/status.d ] || exit 0
for record in /var/lib/dpkg/status.d/*; do
    [ -f "${record}" ] || continue
    superseded=no
    for package in $(sed -n 's/^Package: //p' "${record}"); do
        if ! grep -qx "Package: ${package}" /var/lib/dpkg/status; then
            superseded=no
            break
        fi
        superseded=yes
    done
    if [ "${superseded}" = yes ]; then
        rm -f "${record}"
    fi
done
DROP_RECORDS
    chmod 0755 /usr/local/sbin/airflow-drop-superseded-dpkg-status-records
    mkdir -p /etc/apt/apt.conf.d
    echo 'DPkg::Post-Invoke { "if [ -x /usr/local/sbin/airflow-drop-superseded-dpkg-status-records ]; then /usr/local/sbin/airflow-drop-superseded-dpkg-status-records; fi"; };' \
        > /etc/apt/apt.conf.d/99airflow-dpkg-status-records
}

function restore_debian_base_files() {
    # The hardened base images ship a minimal /etc, but Debian maintainer scripts assume the files
    # a stock Debian has: sasl2-bin chowns its run directory to the "sasl" group from base-passwd,
    # and tmux registers its shell with add-shell, which reads /etc/shells. The base-passwd package
    # only ships the reference copies of the account files - update-passwd is what merges them
    # into /etc.
    # libpam-runtime generates the /etc/pam.d/common-* files that the PAM configs already in the
    # image "@include" - without them "adduser --gecos" aborts with a PAM error from chfn.
    # Debian Policy lets a maintainer script rely on any essential package without declaring it, and
    # libgcrypt20 takes that up: its postinst runs a helper with a "#!/bin/dash" shebang. The hardened
    # images ship /bin/sh as a symlink to bash and no dash at all, so configuring the package aborts
    # with exit 127 and takes the whole apt transaction with it. Installing it first restores the
    # assumption, and hands /bin/sh back to dash the way a stock Debian has it.
    apt-get install -y --no-install-recommends dash
    apt-get install -y --no-install-recommends base-passwd libpam-runtime
    update-passwd
    # The Debian 13 hardened images strip /etc/pam.d further: libpam-runtime and passwd are already
    # installed there, so installing them generates nothing, and passwd, chpasswd and chfn abort with
    # "pam_start() failed". Reinstalling passwd brings back its deleted PAM configs, and
    # pam-auth-update - which treats the deleted common-* files as local changes - needs --force.
    apt-get install -y --no-install-recommends --reinstall -o Dpkg::Options::=--force-confmiss passwd
    if [[ ! -e /etc/pam.d/common-auth ]]; then
        pam-auth-update --package --force
    fi
    if [[ ! -e /etc/shells ]]; then
        printf '%s\n' "# /etc/shells: valid login shells" /bin/sh /bin/bash > /etc/shells
    fi
    align_perl_base_with_perl
}

function align_perl_base_with_perl() {
    # The hardened images ship their own build of perl-base, but the hardened apt repository does not
    # always publish the matching perl - while it still publishes packages that depend on perl, such
    # as git. Debian's perl depends on exactly its own perl-base version, so apt refuses to install
    # git at all. Moving perl-base to the version of the perl apt can install keeps the two in step;
    # when the repository does publish a matching perl, the versions already agree and this does nothing.
    local perl_version
    local perl_base_version
    perl_version=$(apt-cache policy perl | awk '/Candidate:/ {print $2}')
    perl_base_version=$(dpkg-query -W -f='${Version}' perl-base 2>/dev/null || true)
    if [[ -n "${perl_version}" && "${perl_version}" != "(none)" && -n "${perl_base_version}" \
            && "${perl_base_version}" != "${perl_version}" ]]; then
        apt-get install -y --no-install-recommends --allow-downgrades "perl-base=${perl_version}"
    fi
}

function install_apt_utils() {
    # apt-utils depends on exactly its own apt version. The hardened images can ship an apt newer than
    # the one dhi.io publishes, and with dhi.io preferred apt then picks an apt-utils it cannot install
    # beside the image's apt, so ask for the version matching apt whenever a repository carries it.
    # Callers on hardened images must run align_image_packages_with_hardened_repository first so a
    # renumbered apt (e.g. 3.0.4+dhi0 -> 3.0.4+deb13u0+dhi0) is aligned before its version is matched.
    local apt_version apt_utils_package apt_utils_log
    apt_version=$(dpkg-query -W -f='${Version}' apt)
    apt_utils_package="apt-utils"
    if apt-cache madison apt-utils | awk -v version="${apt_version}" '$3 == version {found = 1} END {exit !found}'; then
        apt_utils_package="apt-utils=${apt_version}"
    fi
    apt_utils_log=$(mktemp)
    if ! apt-get install -yqq --no-install-recommends "${apt_utils_package}" > "${apt_utils_log}" 2>&1; then
        echo
        echo "ERROR! Installing ${apt_utils_package} failed. Output:"
        echo
        cat "${apt_utils_log}"
        rm -f "${apt_utils_log}"
        exit 1
    fi
    rm -f "${apt_utils_log}"
}

function install_debian_dev_dependencies() {
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        keep_image_conffiles
        prefer_hardened_apt_repository
        refresh_ldconfig_after_dpkg
        drop_superseded_dpkg_status_records_after_dpkg
    fi
    apt-get update
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        align_image_packages_with_hardened_repository
    fi
    install_apt_utils
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        restore_debian_base_files
    fi
    apt-get install -y --no-install-recommends wget curl gnupg2 ca-certificates
    # [START user-dockerfile-skip]
    # shellcheck disable=SC2086
    export ${ADDITIONAL_DEV_APT_ENV?}
    if [[ ${DEV_APT_COMMAND} != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${DEV_APT_COMMAND}"
    fi
    if [[ ${ADDITIONAL_DEV_APT_COMMAND} != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${ADDITIONAL_DEV_APT_COMMAND}"
    fi
    apt-get update
    # [END user-dockerfile-skip]
    local debian_version
    local debian_version_apt_deps
    # Get debian version without installing lsb_release
    # shellcheck disable=SC1091
    debian_version=$(. /etc/os-release;   printf '%s\n' "$VERSION_CODENAME";)
    echo
    echo "DEBIAN CODENAME: ${debian_version}"
    echo
    # shellcheck disable=SC2086
    apt-get install -y --no-install-recommends ${DEV_APT_DEPS}
}

function install_additional_dev_dependencies() {
    if [[ "${ADDITIONAL_DEV_APT_DEPS=}" != "" ]]; then
        # shellcheck disable=SC2086
        apt-get install -y --no-install-recommends ${ADDITIONAL_DEV_APT_DEPS}
    fi
}

function link_python() {
    # Airflow images have always exposed Python under /usr/python - documentation, volume mounts and
    # user customizations refer to that path - while the hardened base images ship it in /opt/python
    # (Debian 12) or /usr (Debian 13), so keep the historical location working as a symlink.
    if [[ ! -e /usr/python ]]; then
        ln -sv "${PYTHON_HOME}" /usr/python
    fi
    # The official images already install Python in /usr/local with its python/pip links there, and
    # their libraries are where the dynamic linker looks - linking /usr/python into /usr/local would
    # make links point at themselves.
    if [[ "$(readlink -f "${PYTHON_HOME}")" == "/usr/local" ]]; then
        ldconfig
        return
    fi
    # The hardened base images have no /usr/local tree at all
    mkdir -p /usr/local/bin /usr/local/lib
    # link python binaries to /usr/local/bin and /usr/python/bin with and without 3 suffix
    # Links in /usr/local/bin are needed for tools that expect python to be there
    # Links in /usr/python/bin are needed for tools that are detecting home of python installation including
    # lib/site-packages. The /usr/python/bin should be first in PATH in order to help with the last part.
    for dst in pip3 python3 python3-config; do
        src="$(echo "${dst}" | tr -d 3)"
        if [[ ! -e "/usr/python/bin/${dst}" ]]; then
            continue
        fi
        echo "Linking ${dst} in /usr/local/bin and /usr/python/bin"
        ln -sfv "/usr/python/bin/${dst}" "/usr/local/bin/${dst}"
        for dir in /usr/local/bin /usr/python/bin; do
            if [[ ! -e "${dir}/${src}" ]]; then
                echo "Creating ${src} - > ${dst} link in ${dir}"
                ln -sv "${dir}/${dst}" "${dir}/${src}"
            fi
        done
    done
    # A Python installed under /usr already has its libraries where the dynamic linker looks, and
    # linking all of /usr/lib into /usr/local/lib would only shadow the system libraries.
    if [[ "$(readlink -f "${PYTHON_HOME}")" != "/usr" ]]; then
        for dst in /usr/python/lib/*
        do
            src="/usr/local/lib/$(basename "${dst}")"
            if [[ -e "${src}" ]]; then
                rm -rf "${src}"
            fi
            echo "Linking ${dst} to ${src}"
            ln -sv "${dst}" "${src}"
        done
    fi
    ldconfig
}

function restore_thread_stack_size() {
    # The hardened base images build Python with -DTHREAD_STACK_SIZE=0x100000, so every thread Python
    # starts gets a 1 MiB stack instead of glibc's default (the 8 MiB "ulimit -s" the previous images
    # used). On Python 3.12 and 3.13 the C recursion guard is a fixed depth count sized for the larger
    # stack, so deeply nested input - e.g. a JSON body parsed in a web server worker thread - overflows
    # the stack and kills the process instead of raising RecursionError. A .pth file runs at every
    # interpreter start-up without taking the sitecustomize module name users may already rely on.
    local site_packages
    site_packages="$(/usr/python/bin/python -c 'import sysconfig; print(sysconfig.get_paths()["purelib"])')"
    echo "Restoring the 8 MiB default thread stack size in ${site_packages}"
    echo "import threading; threading.stack_size(8 * 1024 * 1024)" > "${site_packages}/airflow-thread-stack-size.pth"
}

function compile_python_stdlib() {
    # The hardened base images ship the standard library with no .pyc files at all. Python then misses
    # the bytecode cache on every stdlib import, and in a read-only or non-writable directory it cannot
    # create one - each miss leaves a negative dentry in the kernel, which grows without bound in a
    # long-running container and can exhaust memory on the host. Compiling the standard library here
    # restores what the previously compiled-in-image Python shipped. Where .pyc files are already
    # there - an official image may ship some - compiling again only keeps them.
    # See https://github.com/apache/airflow/pull/58944 and https://lwn.net/Articles/814535/
    local stdlib
    stdlib="$(/usr/python/bin/python -c 'import sysconfig; print(sysconfig.get_paths()["stdlib"])')"
    echo "Compiling Python standard library in ${stdlib}"
    # compileall exits non-zero when any file fails to compile, and the standard library ships files
    # that are meant not to compile (deliberately broken syntax used by the test suite).
    /usr/python/bin/python -m compileall -q -j "$(nproc)" -o 0 -o 1 -o 2 "${stdlib}" || true
}

function hold_hardened_python() {
    # The Debian 13 hardened images install their Python as packages that conflict with Debian's own
    # python3. A package depending on python3 - for example NodeSource's nodejs - therefore makes apt
    # remove the image's Python and install Debian's, without asking. Holding the packages turns that
    # into an apt error instead, in this build and in images extending it.
    local packages
    packages=$(dpkg-query -W -f='${db:Status-Abbrev} ${Package}\n' 'python-3.*' 'libpython-3.*' 2>/dev/null \
        | awk '$1 == "ii" {print $2}' || true)
    if [[ -n "${packages}" ]]; then
        # shellcheck disable=SC2086
        apt-mark hold ${packages}
    fi
}

function check_no_system_python() {
    # Python - from the hardened base image or compiled from sources - must stay the only Python in the
    # image. A system Python pulled in as a dependency of an apt package shares its shared libraries
    # with ours and leads to errors such as:
    # /usr/python/lib/python3.11/lib-dynload/_ssl.cpython-311-aarch64-linux-gnu.so: undefined symbol: _PyModule_Add
    # Debian names its Python libraries "libpython3.13". The trixie hardened images register their own
    # Python with dpkg as "libpython-3.13", which is the Python we want, so it must not match.
    # Debian 13 hardened images package their Python as "python-3.13" and serve other versions from
    # their apt repository, so a package depending on python3 can also pull in a hardened Python of a
    # different version than the image's own.
    local other_hardened_python=""
    if [[ -n "${BASE_PYTHON_MAJOR_MINOR=}" ]]; then
        other_hardened_python=$(dpkg -l | awk '/^ii  (lib)?python-3\.[0-9]+/ {print $2}' \
            | grep -v -E "python-${BASE_PYTHON_MAJOR_MINOR//./\\.}(-|:|$)" || true)
    fi
    if [[ -n "${other_hardened_python}" ]]; then
        echo
        echo "ERROR! A Python other than the image's ${BASE_PYTHON_MAJOR_MINOR} was installed: ${other_hardened_python//$'\n'/ }"
        echo
        apt-get install -yqq aptitude >/dev/null
        aptitude why "$(echo "${other_hardened_python}" | head -1 | cut -d: -f1)"
        echo
        exit 1
    fi
    if dpkg -l | grep -E '^ii  libpython3\.[0-9]+' >/dev/null; then
        echo
        echo "ERROR! System python is installed by one of the previous steps"
        echo
        echo "Please make sure that no python packages are installed by default. Displaying the reason why libpython is installed:"
        echo
        apt-get install -yqq aptitude >/dev/null
        aptitude why "$(dpkg -l | grep -E '^ii  libpython3\.[0-9]+' | head -1 | awk '{print $2}')"
        echo
        exit 1
    else
        echo
        echo "GOOD! System python is not installed - OK"
        echo
    fi
}

function install_debian_runtime_dependencies() {
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        keep_image_conffiles
        prefer_hardened_apt_repository
        refresh_ldconfig_after_dpkg
        drop_superseded_dpkg_status_records_after_dpkg
    fi
    apt-get update
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        align_image_packages_with_hardened_repository
    fi
    install_apt_utils
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        restore_debian_base_files
    fi
    apt-get install -y --no-install-recommends wget curl gnupg2 ca-certificates
    # [START user-dockerfile-skip]
    # shellcheck disable=SC2086
    export ${ADDITIONAL_RUNTIME_APT_ENV?}
    if [[ "${RUNTIME_APT_COMMAND}" != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${RUNTIME_APT_COMMAND}"
    fi
    if [[ "${ADDITIONAL_RUNTIME_APT_COMMAND}" != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${ADDITIONAL_RUNTIME_APT_COMMAND}"
    fi
    apt-get update
    # [END user-dockerfile-skip]
    # shellcheck disable=SC2086
    apt-get install -y --no-install-recommends ${RUNTIME_APT_DEPS} ${ADDITIONAL_RUNTIME_APT_DEPS=}
    apt-get autoremove -yqq --purge
    apt-get clean
    check_no_system_python
    link_python
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        hold_hardened_python
        restore_thread_stack_size
    fi
    compile_python_stdlib
    rm -rf /var/lib/apt/lists/* /var/log/*
}

# [START user-dockerfile-skip]
function install_golang() {
    curl --retry 3 --retry-delay 5 "https://dl.google.com/go/go${GOLANG_MAJOR_MINOR_VERSION}.linux-$(dpkg --print-architecture).tar.gz" -o "go${GOLANG_MAJOR_MINOR_VERSION}.linux.tar.gz"
    rm -rf /usr/local/go && tar -C /usr/local -xzf go"${GOLANG_MAJOR_MINOR_VERSION}".linux.tar.gz
    rm -f go"${GOLANG_MAJOR_MINOR_VERSION}".linux.tar.gz
}

function install_jdk() {
    # Install Eclipse Temurin JDK from the Adoptium apt repository (https://adoptium.net/installation/linux/).
    apt-get update -qq
    apt-get install -y --no-install-recommends wget gnupg apt-transport-https ca-certificates
    mkdir -p /etc/apt/keyrings
    wget -qO - https://packages.adoptium.net/artifactory/api/gpg/key/public \
        | tee /etc/apt/keyrings/adoptium.asc > /dev/null
    # shellcheck disable=SC1091
    DISTRO_CODENAME=$(. /etc/os-release; echo "${VERSION_CODENAME}")
    echo "deb [signed-by=/etc/apt/keyrings/adoptium.asc] \
https://packages.adoptium.net/artifactory/deb ${DISTRO_CODENAME} main" \
        | tee /etc/apt/sources.list.d/adoptium.list > /dev/null
    apt-get update -qq
    apt-get install -y --no-install-recommends "temurin-${TEMURIN_VERSION}-jdk"
    apt-get clean
    rm -rf /var/lib/apt/lists/*
}

function install_nodejs() {
    local arch
    arch="$(dpkg --print-architecture)"
    declare -A nodejs_targets=(
        [amd64]="linux-x64"
        [arm64]="linux-arm64"
    )
    declare -A nodejs_sha256s=(
        # https://nodejs.org/dist/v${NODEJS_VERSION}/SHASUMS256.txt
        [amd64]="9749e988f437343b7fa832c69ded82a312e41a03116d766797ac14f6f9eee578"
        [arm64]="0294e8b915ab75f92c7513d2fcb830ae06e10684e6c603e99a87dbf8835389c1"
    )
    local target="${nodejs_targets[${arch}]}"
    local nodejs_sha256="${nodejs_sha256s[${arch}]}"
    if [[ -z "${target}" ]]; then
        echo "Unsupported architecture for nodejs: ${arch}"
        exit 1
    fi
    curl --retry 3 --retry-delay 5 \
        "https://nodejs.org/dist/v${NODEJS_VERSION}/node-v${NODEJS_VERSION}-${target}.tar.xz" \
        -o /tmp/nodejs.tar.xz
    echo "${nodejs_sha256}  /tmp/nodejs.tar.xz" | sha256sum --check
    tar -xJf /tmp/nodejs.tar.xz --strip-components=1 -C /usr/local --no-same-owner
    rm -f /tmp/nodejs.tar.xz
    corepack enable --install-directory /usr/local/bin
    # corepack enable only writes shims; prepare downloads and caches the pnpm binary into the
    # image so it is available offline and matches the version ts-sdk pins.
    corepack prepare "pnpm@${PNPM_VERSION}" --activate
}
# [END user-dockerfile-skip]

function install_rustup() {
    local arch
    arch="$(dpkg --print-architecture)"
    declare -A rustup_targets=(
        [amd64]="x86_64-unknown-linux-gnu"
        [arm64]="aarch64-unknown-linux-gnu"
    )
    declare -A rustup_sha256s=(
        # https://static.rust-lang.org/rustup/archive/${RUSTUP_VERSION}/{target}/rustup-init.sha256
        [amd64]="4acc9acc76d5079515b46346a485974457b5a79893cfb01112423c89aeb5aa10"
        [arm64]="9732d6c5e2a098d3521fca8145d826ae0aaa067ef2385ead08e6feac88fa5792"
    )
    local target="${rustup_targets[${arch}]}"
    local rustup_sha256="${rustup_sha256s[${arch}]}"
    if [[ -z "${target}" ]]; then
        echo "Unsupported architecture for rustup: ${arch}"
        exit 1
    fi
    curl --proto '=https' --tlsv1.2 -sSf --retry 3 --retry-delay 5 \
        "https://static.rust-lang.org/rustup/archive/${RUSTUP_VERSION}/${target}/rustup-init" \
        -o /tmp/rustup-init
    echo "${rustup_sha256}  /tmp/rustup-init" | sha256sum --check
    chmod +x /tmp/rustup-init
    # On a pinned OS-dependencies image rustup is already installed, and updating its toolchain fails on
    # overlayfs (EXDEV) when rustup renames the directories of the lower layer, so remove it first.
    if command -v rustup >/dev/null; then
        rustup self uninstall -y
    fi
    # Building wheels from source needs only rustc and cargo. The default profile also adds
    # rust-docs, clippy and rustfmt, which add tens of thousands of files to the image.
    /tmp/rustup-init -y --profile minimal --default-toolchain "${RUSTUP_DEFAULT_TOOLCHAIN}"
    rm -f /tmp/rustup-init
}

function install_database_clients() {
    # The MariaDB (MySQL-compatible) and PostgreSQL clients come from the base image's apt repositories -
    # Debian's, and on the hardened images Docker's dhi.io as well. Microsoft's ODBC driver for MSSQL is in
    # none of them, so install_mssql.sh adds Microsoft's repository for it.
    local -a packages=()
    if [[ "${INSTALL_MYSQL_CLIENT}" == "true" ]]; then
        if [[ "${INSTALLATION_TYPE}" == "RUNTIME" ]]; then
            packages+=(libmariadb3 mariadb-client)
        else
            packages+=(libmariadb-dev-compat mariadb-client)
        fi
    fi
    if [[ "${INSTALL_POSTGRES_CLIENT}" == "true" ]]; then
        if [[ "${INSTALLATION_TYPE}" == "RUNTIME" ]]; then
            packages+=(postgresql-client)
        else
            packages+=(libpq-dev postgresql-client)
        fi
    fi
    if (( ${#packages[@]} )); then
        apt-get update
        # From MariaDB 11 the "mysql"-named commands are in a package of their own.
        if [[ "${INSTALL_MYSQL_CLIENT}" == "true" ]] && apt-cache show mariadb-client-compat >/dev/null 2>&1; then
            packages+=(mariadb-client-compat)
        fi
        apt-get install -y --no-install-recommends "${packages[@]}"
        # The hardened images' postgresql-client keeps psql in /usr/lib/postgresql/<version>/bin only.
        if [[ "${INSTALL_POSTGRES_CLIENT}" == "true" ]] && ! command -v psql >/dev/null; then
            ln -sv "$(find /usr/lib/postgresql -path '*/bin/psql' | sort -V | tail -n 1)" /usr/local/bin/psql
        fi
        apt_clean
    fi
    INSTALL_MSSQL_CLIENT="${INSTALL_MSSQL_CLIENT}" bash "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_mssql.sh"
}

function remove_dropped_dev_packages() {
    # Packages earlier versions of this script installed and no longer do. A rerun on a pinned
    # OS-dependencies image still has them, and gdb pulls in Debian's libpython3.13 (on trixie even
    # gdb-minimal depends on gdb).
    local package
    local -a installed=()
    for package in gdb gdb-minimal; do
        if [[ "$(dpkg-query -W -f='${db:Status-Abbrev}' "${package}" 2>/dev/null)" == ii* ]]; then
            installed+=("${package}")
        fi
    done
    if (( ${#installed[@]} )); then
        apt-get purge -y "${installed[@]}"
    fi
}

function install_dev_os_dependencies() {
    get_dev_apt_deps
    install_debian_dev_dependencies
    link_python
    if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "hardened" ]]; then
        hold_hardened_python
        restore_thread_stack_size
    fi
    compile_python_stdlib
    install_additional_dev_dependencies
    install_rustup
# [START user-dockerfile-skip]
    if [[ "${INSTALLATION_TYPE}" == "CI" ]]; then
        install_golang
        install_jdk
        install_nodejs
    fi
# [END user-dockerfile-skip]
    install_docker_cli
    # On a pinned OS-dependencies image this runs again over packages an earlier run installed, so a
    # package since dropped from the dependencies - and a system libpython it pulled in - is still
    # there until it is purged and apt has removed what nothing needs any more. Checking only now also
    # covers every apt install above, not just the base dependencies.
    remove_dropped_dev_packages
    apt-get autoremove -y --purge
    check_no_system_python
    apt_clean
}

function apt_clean() {
    apt-get purge -y --auto-remove -o APT::AutoRemove::RecommendsImportant=false
    rm -rf /var/lib/apt/lists/* /var/log/*
}

if [[ "${INSTALLATION_TYPE}" == "RUNTIME" ]]; then
    get_runtime_apt_deps
    install_debian_runtime_dependencies
    install_docker_cli
    apt_clean
else
    install_dev_os_dependencies
fi
install_database_clients

# [START user-dockerfile-skip]
mkdir -p "$(dirname "${OS_DEPENDENCIES_MARKER}")"
echo "${OS_DEPENDENCIES_INPUTS_HASH}" > "${OS_DEPENDENCIES_MARKER}"
# The base image the OS dependencies were first installed on. An image built on a pinned OS-dependencies
# image records its own BASE_IMAGE, but its layers come from this one, which may be an older digest. An
# installation on top keeps the record, as the layers underneath still come from that image.
OS_DEPENDENCIES_BASE_IMAGE_FILE="$(dirname "${OS_DEPENDENCIES_MARKER}")/os-dependencies.base-image"
if [[ ! -f "${OS_DEPENDENCIES_BASE_IMAGE_FILE}" ]]; then
    echo "${BASE_IMAGE:-unknown}" > "${OS_DEPENDENCIES_BASE_IMAGE_FILE}"
fi
# [END user-dockerfile-skip]
