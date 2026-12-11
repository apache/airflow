# syntax=docker/dockerfile:1.4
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
#
# THIS FILE IS GENERATED FROM "Dockerfile.PROD" BY THE "generate-user-dockerfile" PREK HOOK.
# DO NOT EDIT IT BY HAND - CHANGE "Dockerfile.PROD" (AND THE SCRIPTS IN "scripts/docker/") INSTEAD.
#
# This Dockerfile builds the Apache Airflow image. Download just this file to an empty directory and
# run "docker build ." - no other file is needed. A handful of build arguments ("--build-arg NAME=value")
# cover the common changes - the Airflow version, extras, Python packages and apt packages. For
# anything else, edit this file: that is what it is for. See
# https://airflow.apache.org/docs/docker-stack/build.html for the build arguments and examples.
#
# The images Airflow publishes on Docker Hub are built from "Dockerfile.PROD" in the Airflow sources,
# which this file is generated from.
#
# This is a multi-stage build. It contains two images:
#
# airflow-build-image  - there all airflow dependencies can be installed (and
#                        built - for those dependencies that require
#                        build essentials). Airflow is installed there with
#                        ${HOME}/.local virtualenv which is also considered
#                        As --user folder by python when creating venv with
#                        --system-site-packages
#
# main                 - this is the actual production image that is much
#                        smaller because it does not contain all the build
#                        essentials. Instead the ${HOME}/.local folder
#                        is copied from the build-image - this way we have
#                        only result of installation and we do not need
#                        all the build essentials. This makes the image
#                        much smaller.
#
ARG AIRFLOW_EXTRAS="aiobotocore,amazon,async,celery,cncf-kubernetes,common-io,common-messaging,docker,elasticsearch,fab,ftp,git,google,google-auth,graphviz,grpc,hashicorp,http,ldap,microsoft-azure,mysql,odbc,openlineage,opensearch,pandas,postgres,redis,sendgrid,sftp,slack,snowflake,ssh,statsd,uv"
ARG ADDITIONAL_AIRFLOW_EXTRAS=""
ARG ADDITIONAL_PYTHON_DEPS=""

ARG AIRFLOW_HOME=/opt/airflow
ARG AIRFLOW_UID="50000"
ARG AIRFLOW_USER_HOME_DIR=/home/airflow

# latest released version here
ARG AIRFLOW_VERSION="3.4.0"

# BASE_IMAGE: the image that Python comes from - a Docker Hardened Image by default. Both the build stage
# and the final image are based on it, so Python is never compiled during the build.
#
# The default is Airflow's public mirror of the upstream "dhi.io/python" image, so building needs no
# registry credentials. The upstream image itself requires a "docker login dhi.io". It is pinned to a
# digest, because the mirror's tags move several times a day: "breeze ci upgrade" moves the pin once
# the full CI has passed on the new image.
#
# The FIPS-validated variants require a paid Docker subscription and cannot be mirrored or made the
# default, but you can build a FIPS-compliant image by pointing the build at one:
#   docker build . --build-arg BASE_IMAGE="dhi.io/python:3.14.10-debian13-fips-dev"
#
# AIRFLOW_IMAGE_FLAVOR selects the kind of BASE_IMAGE. "hardened" (the default) is a Docker Hardened
# Image. "official" is a Docker Official Image "python", built by Docker from the docker-library/python
# definitions - pass it together with the image, which is not pinned by default:
#   docker build . --build-arg AIRFLOW_IMAGE_FLAVOR="official" --build-arg BASE_IMAGE="python:3.14-slim-trixie"
# The build checks that the flavor matches BASE_IMAGE and fails otherwise. The "legacy" flavor - Python
# compiled from sources on Debian bookworm - is not built since Airflow 3.5.0; use the Dockerfile of
# Airflow 3.4 if you need it.
ARG AIRFLOW_IMAGE_FLAVOR="hardened"
ARG BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.14.10-debian13-dev@sha256:7bf1aa8dfe7e482756010c0eb3c343b51fb0d88492c73019d08ee314ed316f0e"

# The pip and uv versions installed in the image.
ARG AIRFLOW_PIP_VERSION=26.3
ARG AIRFLOW_UV_VERSION=0.13.13

##############################################################################################
# This is the script image where we keep all inlined bash scripts needed in other segments
##############################################################################################
FROM scratch as scripts

##############################################################################################
# The helper scripts below are inlined so that this Dockerfile is standalone: it needs no other
# file to build. Their sources are in the "scripts/docker/" folder of the Airflow sources. To see
# how the image is built, skip to the "dev-os-deps" stage after them.
##############################################################################################

# The content below is automatically copied from scripts/docker/install_os_dependencies.sh
COPY <<"EOF" /install_os_dependencies.sh
#!/usr/bin/env bash
set -euo pipefail

if [[ "$#" != 1 ]]; then
    echo
    echo "ERROR! There should be 'runtime', 'ci' or 'dev' parameter passed as argument.".
    echo
    exit 1
fi

OS_DEPENDENCIES_SCRIPTS_DIR="$(dirname "${BASH_SOURCE[0]}")"
RUSTUP_DEFAULT_TOOLCHAIN=${RUSTUP_DEFAULT_TOOLCHAIN:-stable}
RUSTUP_VERSION=${RUSTUP_VERSION:-1.29.0}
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
AIRFLOW_IMAGE_FLAVOR=${AIRFLOW_IMAGE_FLAVOR:-hardened}
AIRFLOW_PYTHON_VERSION=${AIRFLOW_PYTHON_VERSION:-}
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
PYTHON_HOME=${PYTHON_HOME:-$(python3 -c 'import sys; print(sys.base_prefix)')}
if [[ "${AIRFLOW_IMAGE_FLAVOR}" == "official" && "${PYTHON_HOME}" != "/usr/local" ]]; then
    echo
    echo "ERROR! The official flavor expects the Python of a Docker Official 'python' image in /usr/local,"
    echo "but the Python of BASE_IMAGE lives in ${PYTHON_HOME}."
    echo
    exit 1
fi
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

EOF

# The content below is automatically copied from scripts/docker/install_mssql.sh
COPY <<"EOF" /install_mssql.sh
#!/usr/bin/env bash
. "$( dirname "${BASH_SOURCE[0]}" )/common.sh"

set -euo pipefail

common::get_colors
declare -a packages

: "${INSTALL_MSSQL_CLIENT:?Should be true or false}"

function install_mssql_client() {
    # Install MsSQL client from Microsoft repositories
    if [[ ${INSTALL_MSSQL_CLIENT:="true"} != "true" ]]; then
        echo
        echo "${COLOR_BLUE}Skip installing mssql client${COLOR_RESET}"
        echo
        return
    fi
    packages=("msodbcsql18")

    common::import_trusted_gpg "EB3E94ADBE1229CF" "microsoft"
    # The Debian 13 repository is signed with Microsoft's newer key, the older releases with the one above.
    common::import_trusted_gpg "EE4D7792F748182B" "microsoft-2025"

    echo
    echo "${COLOR_BLUE}Installing mssql client${COLOR_RESET}"
    echo

    echo "deb [arch=amd64,arm64] https://packages.microsoft.com/debian/$(common::debian_release)/prod $(common::debian_codename) main" > \
        /etc/apt/sources.list.d/mssql-release.list &&
    mkdir -p /opt/microsoft/msodbcsql18 &&
    touch /opt/microsoft/msodbcsql18/ACCEPT_EULA &&
    apt-get update -yqq &&
    apt-get upgrade -yqq &&
    apt-get -yqq install --no-install-recommends "${packages[@]}" &&
    apt-get autoremove -yqq --purge &&
    apt-get clean &&
    rm -rf /var/lib/apt/lists/*
}

install_mssql_client "${@}"
EOF

# The content below is automatically copied from scripts/docker/common.sh
COPY <<"EOF" /common.sh
#!/usr/bin/env bash
set -euo pipefail

function common::get_colors() {
    COLOR_BLUE=$'\e[34m'
    COLOR_GREEN=$'\e[32m'
    COLOR_RED=$'\e[31m'
    COLOR_RESET=$'\e[0m'
    COLOR_YELLOW=$'\e[33m'
    export COLOR_BLUE
    export COLOR_GREEN
    export COLOR_RED
    export COLOR_RESET
    export COLOR_YELLOW
}

function common::debian_codename() {
    # shellcheck disable=SC1091
    (. /etc/os-release; printf '%s\n' "${VERSION_CODENAME}")
}

function common::debian_release() {
    # shellcheck disable=SC1091
    (. /etc/os-release; printf '%s\n' "${VERSION_ID}")
}

function common::import_trusted_gpg() {
    common::get_colors

    local key=${1:?${COLOR_RED}First argument expects OpenPGP Key ID${COLOR_RESET}}
    local name=${2:?${COLOR_RED}Second argument expected trust storage name${COLOR_RESET}}
    local key_file="/scripts/docker/keys/${name}.asc"

    echo "${COLOR_BLUE}Installing GPG public key ${key} from ${key_file}${COLOR_RESET}"
    gpg --dearmor < "${key_file}" > "/etc/apt/trusted.gpg.d/${name}.gpg"
}
EOF

# The content below is automatically copied from scripts/docker/pip
COPY <<"EOF" /pip
#!/usr/bin/env bash
COLOR_RED=$'\e[31m'
COLOR_RESET=$'\e[0m'
COLOR_YELLOW=$'\e[33m'

if [[ $(id -u) == "0" ]]; then
    echo
    echo "${COLOR_RED}You are running pip as root. Please use 'airflow' user to run pip!${COLOR_RESET}"
    echo
    echo "${COLOR_YELLOW}See: https://airflow.apache.org/docs/docker-stack/build.html#adding-new-pypi-packages-individually${COLOR_RESET}"
    echo
    exit 1
fi
exec "${HOME}"/.local/bin/pip "${@}"
EOF

# The content below is automatically copied from scripts/docker/entrypoint_prod.py
COPY <<"EOF" /entrypoint_prod.py
#!/usr/python/bin/python -I
"""
Entrypoint of the Airflow PROD image (/entrypoint) - see docker-stack-docs/entrypoint.rst.

It runs with the base image's Python in isolated mode and uses the standard library only. It prepares
the container (user, umask, PYTHONPATH for root), optionally waits for the database and the Celery
broker, migrates the database, creates the admin user and installs additional requirements, and then
replaces itself with the command - "bash", "python" or an "airflow" command - so that dumb-init
delivers the signals straight to it.
"""

from __future__ import annotations

import os
import platform
import pwd
import re
import signal
import socket
import subprocess
import sys
import time
from collections.abc import Callable, MutableMapping, Sequence
from urllib.parse import urlsplit

AIRFLOW_COMPONENTS_WITH_DB_CHECK = ("scheduler", "dag-processor", "triggerer", "api-server")
BASH_C_AIRFLOW_COMPONENT = re.compile(
    r"(^|\s)(exec\s+)?airflow\s+(scheduler|dag-processor|triggerer|api-server)(\s|$)"
)
DEFAULT_PORTS = {"postgres": 5432, "mysql": 3306, "mssql": 1433, "redis": 6379, "amqp": 5672}
DOCS_URL = "https://airflow.apache.org/docs/docker-stack/entrypoint.html"

class EntrypointExit(Exception):
    def __init__(self, code: int):
        super().__init__(code)
        self.code = code

def eprint(*lines: str) -> None:
    for line in lines:
        print(line, file=sys.stderr, flush=True)

def shell_quote(value: str) -> str:
    """Quote like bash's ${VAR@Q}, which the error messages always showed."""
    return "'" + value.replace("'", "'\\''") + "'"

def get_airflow_command_to_run(args: Sequence[str]) -> str:
    command = args[0] if args else ""
    if command == "airflow":
        return args[1] if len(args) > 1 else ""
    if command in ("bash", "sh") and len(args) > 2 and args[1] == "-c":
        match = BASH_C_AIRFLOW_COMPONENT.search(args[2])
        if match:
            return match.group(3)
    return command

def run_check_with_retries(
    description: str, check: Callable[[], tuple[bool, str]], max_count: int, sleep_time: float
) -> None:
    countdown = max_count
    while True:
        succeeded, last_check_result = check()
        if succeeded:
            print(flush=True)
            return
        print(".", end="", flush=True)
        countdown -= 1
        if countdown == 0:
            print()
            print(f"ERROR! Maximum number of retries ({max_count}) reached.")
            print()
            print("Last check result:")
            print(f"$ {description}")
            print(last_check_result)
            print(flush=True)
            raise EntrypointExit(1)
        time.sleep(sleep_time)

def check_command(command: Sequence[str]) -> Callable[[], tuple[bool, str]]:
    def check() -> tuple[bool, str]:
        result = subprocess.run(list(command), capture_output=True, text=True, check=False)
        return result.returncode == 0, (result.stdout + result.stderr).rstrip("\n")

    return check

def check_nc(host: str, port: str) -> Callable[[], tuple[bool, str]]:
    def check() -> tuple[bool, str]:
        # Only a forward lookup: netcat without -n also does a reverse one, and fails when the name it
        # gets back differs, even though the host is reachable - which misleads when a service is slow
        # to start.
        try:
            ip = socket.gethostbyname(host)
        except OSError as error:
            return False, str(error)
        return check_command(["nc", "-zvvn", ip, port])()

    return check

def wait_for_connection(
    connection_url: str, environ: MutableMapping[str, str], max_count: int, sleep: float
) -> None:
    """Wait until the host and port of the backend in the URL accept connections."""
    url = urlsplit(connection_url)
    backend = environ.get("BACKEND") or url.scheme
    print(f"BACKEND={backend}")
    detected_port = str(url.port or "")
    if not detected_port:
        detected_port = next(
            (str(port) for prefix, port in DEFAULT_PORTS.items() if backend.startswith(prefix)), ""
        )
    # The DB parameters can be overridden by environment variables
    db_host = environ.get("DB_HOST") or url.hostname or "localhost"
    print(f"DB_HOST={db_host}")
    db_port = environ.get("DB_PORT") or detected_port
    print(f"DB_PORT={db_port}", flush=True)
    if db_host and db_port:
        run_check_with_retries(
            f"run_nc {shell_quote(db_host)} {shell_quote(db_port)}",
            check_nc(db_host, db_port),
            max_count,
            sleep,
        )
    else:
        eprint(
            "The connection details to the broker could not be determined. Connectivity checks were skipped."
        )

def get_airflow_config(section: str, key: str) -> str:
    # Only stdout is captured, as by the shell's $(...): errors go straight to the container's stderr.
    return subprocess.run(
        ["airflow", "config", "get-value", section, key], stdout=subprocess.PIPE, text=True, check=True
    ).stdout.strip()

def create_www_user(environ: MutableMapping[str, str]) -> None:
    # The command variables (*_CMD) have priority over the plain ones for sensitive values.
    password = ""
    if environ.get("_AIRFLOW_WWW_USER_PASSWORD_CMD"):
        # The command may hold a secret, so neither it nor its output is ever printed. Only stdout is
        # captured; its stderr goes straight to the container's stderr, as in the shell's $(...). It runs
        # in bash, as the bash entrypoint's "eval" did - /bin/sh is dash, which rejects bash syntax.
        result = subprocess.run(
            ["/bin/bash", "-c", environ.pop("_AIRFLOW_WWW_USER_PASSWORD_CMD")],
            stdout=subprocess.PIPE,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            eprint(f"ERROR! _AIRFLOW_WWW_USER_PASSWORD_CMD failed with exit code {result.returncode}")
            raise EntrypointExit(result.returncode)
        password = result.stdout.rstrip("\n")
    elif environ.get("_AIRFLOW_WWW_USER_PASSWORD"):
        password = environ.pop("_AIRFLOW_WWW_USER_PASSWORD")
    if not password:
        print()
        print(
            "ERROR! Airflow Admin password not set via _AIRFLOW_WWW_USER_PASSWORD or "
            "_AIRFLOW_WWW_USER_PASSWORD_CMD variables!"
        )
        print(flush=True)
        raise EntrypointExit(1)
    if "FabAuthManager" in get_airflow_config("core", "auth_manager"):
        subprocess.run(
            [
                "airflow",
                "users",
                "create",
                "--username",
                environ.get("_AIRFLOW_WWW_USER_USERNAME", "admin"),
                "--firstname",
                environ.get("_AIRFLOW_WWW_USER_FIRSTNAME", "Airflow"),
                "--lastname",
                environ.get("_AIRFLOW_WWW_USER_LASTNAME", "Admin"),
                "--email",
                environ.get("_AIRFLOW_WWW_USER_EMAIL", "airflowadmin@example.com"),
                "--role",
                environ.get("_AIRFLOW_WWW_USER_ROLE", "Admin"),
                "--password",
                password,
            ],
            check=False,
        )
    else:
        print("Skipping user creation as auth manager different from Fab is used", flush=True)

def create_system_user_if_missing(environ: MutableMapping[str, str]) -> None:
    """
    Add the arbitrary UID OpenShift starts the container with to /etc/passwd, with /home/airflow as HOME.

    The image gives group 0 the same permissions as the "airflow" user, so any UID with GID 0 works once
    it has a user - and the HOME where Airflow's packages are installed.
    """
    try:
        pwd.getpwuid(os.getuid())
        return
    except KeyError:
        pass
    user_home = environ.get("AIRFLOW_USER_HOME_DIR", "")
    if os.access("/etc/passwd", os.W_OK):
        user_name = environ.get("USER_NAME") or "default"
        with open("/etc/passwd", "a") as passwd:
            passwd.write(f"{user_name}:x:{os.getuid()}:0:{user_name} user:{user_home}:/sbin/nologin\n")
    environ["HOME"] = user_home

def set_pythonpath_for_root_user(environ: MutableMapping[str, str]) -> None:
    # Airflow is installed for the "airflow" user, so root only sees it on PYTHONPATH.
    if os.getuid() != 0:
        return
    python_version = f"{sys.version_info.major}.{sys.version_info.minor}"
    site_packages = (
        f"{environ.get('AIRFLOW_USER_HOME_DIR', '')}/.local/lib/python{python_version}/site-packages"
    )
    environ["PYTHONPATH"] = f"{site_packages}:{environ.get('PYTHONPATH', '')}"
    eprint("The container is run as root user. For security, consider using a regular user account.")

def check_uid_gid() -> None:
    if os.getegid() == 0:
        return
    uid, gid = os.geteuid(), os.getegid()
    if uid == 50000:
        eprint(
            "",
            "WARNING! You should run the image with GID (Group ID) set to 0",
            "         even if you use 'airflow' user (UID=50000)",
            "",
            f" You started the image with UID={uid} and GID={gid}",
            "",
            " This is to make sure you can run the image with an arbitrary UID in the future.",
            "",
            " See more about it in the Airflow's docker image documentation",
            f"     {DOCS_URL}",
            "",
        )
        return
    eprint(
        "",
        "ERROR! You should run the image with GID=0",
        "",
        f" You started the image with UID={uid} and GID={gid}",
        "",
        "The image should always be run with GID (Group ID) set to 0 regardless of the UID used.",
        " This is to make sure you can run the image with an arbitrary UID.",
        "",
        " See more about it in the Airflow's docker image documentation",
        f"     {DOCS_URL}",
    )
    raise EntrypointExit(1)

def install_additional_requirements(requirements: str) -> None:
    eprint(
        "",
        f"!!!!!  Installing additional requirements: '{requirements}' !!!!!!!!!!!!",
        "",
        "WARNING: This is a development/test feature only. NEVER use it in production!",
        "         Instead, build a custom image as described in",
        "",
        "         https://airflow.apache.org/docs/docker-stack/build.html",
        "",
        "         Adding requirements at container startup is fragile and is done every time",
        "         the container starts, so it is only useful for testing and trying out",
        "         of adding dependencies.",
        "",
    )
    result = subprocess.run(
        ["pip", "install", "--root-user-action", "ignore", *requirements.split()], check=False
    )
    if result.returncode != 0:
        raise EntrypointExit(result.returncode)

def get_int(environ: MutableMapping[str, str], name: str, default: str) -> int:
    value = environ.get(name) or default
    try:
        return int(value)
    except ValueError:
        eprint(f"ERROR! {name} should be an integer, not '{value}'.")
        raise EntrypointExit(1) from None

def exec_command(command: str, args: Sequence[str]) -> None:
    sys.stdout.flush()
    sys.stderr.flush()
    # Python ignores SIGPIPE and SIGXFSZ at startup and exec keeps ignored signals ignored, so without
    # this the command would not get the default dispositions it had under the bash entrypoint - and a
    # shell cannot trap a signal that was ignored when it started.
    for signal_number in (signal.SIGPIPE, signal.SIGXFSZ):
        signal.signal(signal_number, signal.SIG_DFL)
    os.execvp(command, [command, *args])

def run(args: list[str], environ: MutableMapping[str, str]) -> None:
    airflow_command = args[0] if args else ""
    airflow_command_to_run = get_airflow_command_to_run(args)
    # Works around https://github.com/apache/airflow/issues/17546 - "libstdc++.so.6: cannot allocate
    # memory in static TLS block" - at the cost of a slightly slower start of every binary.
    environ["LD_PRELOAD"] = f"/usr/lib/{platform.machine()}-linux-gnu/libstdc++.so.6"
    # PythonVirtualenvOperator creates virtualenvs, which pip's --user default would break.
    environ.pop("PIP_USER", None)
    check_uid_gid()
    # Group-writable files, so that a volume stays writable when it is reused with another UID (and GID 0).
    os.umask(0o002)
    max_count = get_int(environ, "CONNECTION_CHECK_MAX_COUNT", "20")
    sleep_time = get_int(environ, "CONNECTION_CHECK_SLEEP_TIME", "3")
    create_system_user_if_missing(environ)
    set_pythonpath_for_root_user(environ)
    if max_count > 0 and airflow_command_to_run in AIRFLOW_COMPONENTS_WITH_DB_CHECK:
        run_check_with_retries(
            "airflow db check", check_command(["airflow", "db", "check"]), max_count, sleep_time
        )
    if environ.get("_AIRFLOW_DB_UPGRADE") or environ.get("_AIRFLOW_DB_MIGRATE"):
        subprocess.run(["airflow", "db", "migrate"], check=False)
    if environ.get("_AIRFLOW_DB_UPGRADE"):
        eprint(
            "WARNING: Environment variable '_AIRFLOW_DB_UPGRADE' is deprecated please use '_AIRFLOW_DB_MIGRATE' instead"
        )
    if environ.get("_AIRFLOW_WWW_USER_CREATE"):
        create_www_user(environ)
    if environ.get("_PIP_ADDITIONAL_REQUIREMENTS"):
        install_additional_requirements(environ["_PIP_ADDITIONAL_REQUIREMENTS"])
    if airflow_command == "bash":
        exec_command("/bin/bash", args[1:])
    if airflow_command == "python":
        exec_command("python", args[1:])
    # "docker run IMAGE airflow scheduler" and "docker run IMAGE scheduler" work the same way.
    if airflow_command == "airflow":
        args = args[1:]
        airflow_command = args[0] if args else ""
    # Only a subset of the components use the broker.
    if airflow_command in ("scheduler", "celery") and max_count > 0:
        if get_airflow_config("core", "executor") == "CeleryExecutor":
            wait_for_connection(get_airflow_config("celery", "broker_url"), environ, max_count, sleep_time)
    if not args and environ.get("_AIRFLOW_DB_MIGRATE") == "true":
        print(
            "[INFO] No commands passed and _AIRFLOW_DB_MIGRATE=true. Exiting script with code 0.", flush=True
        )
        raise EntrypointExit(0)
    exec_command("airflow", args)

def main(args: list[str], environ: MutableMapping[str, str]) -> int:
    try:
        run(args, environ)
    except EntrypointExit as exit_:
        return exit_.code
    except subprocess.CalledProcessError as error:
        # Like "set -e" in the shell version: the failed command already wrote its errors to stderr, and
        # neither the command nor its output is repeated, as a command may hold a secret.
        return error.returncode or 1
    return 0

if __name__ == "__main__":
    sys.exit(main(sys.argv[1:], os.environ))
EOF

# The content below is automatically copied from scripts/docker/clean-logs.sh
COPY <<"EOF" /clean-logs.sh
#!/usr/bin/env bash

set -euo pipefail

readonly DIRECTORY="${AIRFLOW_HOME:-/usr/local/airflow}"
readonly RETENTION_DAYS="${AIRFLOW__LOG_RETENTION_DAYS:-15}"
readonly RETENTION_MINUTES="${AIRFLOW__LOG_RETENTION_MINUTES:-0}"
readonly FREQUENCY="${AIRFLOW__LOG_CLEANUP_FREQUENCY_MINUTES:-15}"
readonly MAX_PERCENT="${AIRFLOW__LOG_MAX_SIZE_PERCENT:-0}"

trap "exit" INT TERM

MAX_SIZE_BYTES="${AIRFLOW__LOG_MAX_SIZE_BYTES:-0}"
if [[ "$MAX_SIZE_BYTES" -eq 0 && "$MAX_PERCENT" -gt 0 ]]; then
  total_space=$(df -k "${DIRECTORY}"/logs 2>/dev/null | tail -1 | awk '{print $2}' || echo "0")
  MAX_SIZE_BYTES=$(( total_space * 1024 * MAX_PERCENT / 100 ))
  echo "Computed MAX_SIZE_BYTES from ${MAX_PERCENT}% of disk: ${MAX_SIZE_BYTES} bytes"
fi

readonly MAX_SIZE_BYTES

readonly EVERY=$((FREQUENCY*60))

echo "Cleaning logs every $EVERY seconds"
if [[ "$MAX_SIZE_BYTES" -gt 0 ]]; then
  echo "Max log size limit: $MAX_SIZE_BYTES bytes"
fi

retention_days="${RETENTION_DAYS}"

while true; do
  total_retention_minutes=$(( (retention_days * 1440) + RETENTION_MINUTES ))
  echo "Trimming airflow logs older than ${total_retention_minutes} minutes."

  find "${DIRECTORY}"/logs \
    -type d -name 'lost+found' -prune -o \
    -type f -mmin +"${total_retention_minutes}" -name '*.log' -print0 | \
    xargs -0 rm -f || true

  if [[ "$MAX_SIZE_BYTES" -gt 0 && "$retention_days" -ge 0 ]]; then
    current_size=$(df -k "${DIRECTORY}"/logs 2>/dev/null | tail -1 | awk '{print $3}' || echo "0")
    current_size=$(( current_size * 1024 ))

    if [[ "$current_size" -gt "$MAX_SIZE_BYTES" ]]; then
      retention_days=$((retention_days - 1))
      echo "Size ($current_size bytes) exceeds limit ($MAX_SIZE_BYTES bytes). Reducing retention to ${retention_days} days."
      continue
    fi
  fi

  find "${DIRECTORY}"/logs -mindepth 1 -type d -empty -delete || true

  retention_days="${RETENTION_DAYS}"

  seconds=$(( $(date -u +%s) % EVERY))
  (( seconds < 1 )) || sleep $((EVERY - seconds - 1))
  sleep 1
done
EOF

# The content below is automatically copied from scripts/docker/airflow-scheduler-autorestart.sh
COPY <<"EOF" /airflow-scheduler-autorestart.sh
#!/usr/bin/env bash

while echo "Running"; do
    airflow scheduler -n 5
    return_code=$?
    if (( return_code != 0 )); then
        echo "Scheduler crashed with exit code $return_code. Respawning.." >&2
        date >> /tmp/airflow_scheduler_errors.txt
    fi

    sleep 1
done
EOF

# The content below is automatically copied from scripts/docker/keys/microsoft-2025.asc
COPY <<"EOF" /keys/microsoft-2025.asc
-----BEGIN PGP PUBLIC KEY BLOCK-----

mQINBGVUhiwBEADF3TWX0HMi2+BdQfJrSdQkZTE4qk4vV2ooAMn8vWA2DGI88JOl
k1LwhZGEqJv5TsKTyNEMWb3NXhR1ZZ5uQPvf6iN0806cq83s096F85GUtjzfGLQj
Zo3FhDSKeHz3mhthQ4QP4bwYUmSpWs6e+/ZSFYYc3yU8mInDM4SNzrqr4x2ltmf+
3RWkoYYo1SpG521A9+1zi7xzz6IHpAk6MdIcTj7mHxXd6ovmXkvHUhKbXGkybHPn
iupWokDaJZgV4+q6kc7zVgTVnwmXV7NHQhWSyOm/BmYVcpmrkCSgSH18SArFjR6Q
KyJ9VuUo1mJEUGnEakQSaOn1UAYtO8Mh4cXXD4833G0BLjiFNOL0XRUNh35pKvcT
my/HnXvRXtpzAzTtANPxIbjli/veagU+JRWhtjtfONz0wQ5Bv1zFjnM9ewxFNPPo
7Jp9WCVeUKFZcZJo8r/k7Y4d0Y1WINOPniSCNhKcD0pva3gXLcxfdnZjdMSj++ba
XlAstjw0Oyty0EXoHXCMpelMoa+DQ7KSDGKrOtm5YFAP6Ki4go1Tt2q8nmul36cZ
Zot6eoPG/qKxW+dvmSrWhQCcfd74VbhECbzXiCFLHadq85C1K5rrLM6oVr1u7K6O
jlc1aitGgZECi6fvu61QhpUvHjCegRWzMIhah9qrv4lvxFFcA+a1jwXlnwARAQAB
tEJNaWNyb3NvZnQgQ29ycG9yYXRpb24gLSBHZW5lcmFsIEdQRyBTaWduZXIgPGdw
Z3NpZ25AbWljcm9zb2Z0LmNvbT6JAjgEEwEIACIFAmVUhiwCGwMGCwkIBwMCBhUI
AgkKCwQWAgMBAh4BAheAAAoJEO5Nd5L3SBgrDc0P/0Ubx0vqD/DgyhiP0bIs8euO
iA5BQvOCiroIkhSkFbAw8rT9a/XtRTRM2l4I8c2M1ZX9i/0wWihmFUJhiVHyRxkl
ZcEFv+ieBuhvD1gPOVLZg3To8yOTrcOnHe+FuKqA6u+3xBn2AmAWeck9o0NKhtnm
5ckweos+Qj9NoxaZX8UeGFstOiTBJeyhuJjthQ+3M0BvTxEaRcLXGSXSGSgZ00ii
YSLNgOMPF+C22bXBL/erClEYkIGCctqPvyrhV/GVNnGk2ALyJqdK+BaJeGh9mBJa
ZrP3l6vFxsAI0RNCNU1s5QaFzfFzFkiUnG/aoyuwh4xmsB+uyVkR+KigPK9gfF3S
nU7AqcdhSbUA6A0DGDRkHauHM5Wtc7730LdjiNDXbYwG/yXmDYNasoszmItZzh77
HiQxYA5dNB9r9QJS2rHV/qe+heAJ5Rub5kxcu33DGL30qG7Q9+HRTu0oSEOIUFyT
aOJJnNUiB2D4hoKKnr5U8FYOZ7KvDcG7cDvInqYtGpNfrnIf94VeB9WJY6DbDQSA
F5yHb6X8FS0x3lMT2H1l6RRyr0278kyO18VBudtlnonC+Y1UT7eqAk6WjS5CitPX
T3Hc7jCURugXrc51igKa+p67yAaybEIuVyWF6JaINKRqiUqEPVXnHELXPbBmiHW5
1HwdbKTMzgF8bu1JI+tQ
=lIzW
-----END PGP PUBLIC KEY BLOCK-----
EOF

# The content below is automatically copied from scripts/docker/keys/microsoft.asc
COPY <<"EOF" /keys/microsoft.asc
-----BEGIN PGP PUBLIC KEY BLOCK-----

mQENBFYxWIwBCADAKoZhZlJxGNGWzqV+1OG1xiQeoowKhssGAKvd+buXCGISZJwT
LXZqIcIiLP7pqdcZWtE9bSc7yBY2MalDp9Liu0KekywQ6VVX1T72NPf5Ev6x6DLV
7aVWsCzUAF+eb7DC9fPuFLEdxmOEYoPjzrQ7cCnSV4JQxAqhU4T6OjbvRazGl3ag
OeizPXmRljMtUUttHQZnRhtlzkmwIrUivbfFPD+fEoHJ1+uIdfOzZX8/oKHKLe2j
H632kvsNzJFlROVvGLYAk2WRcLu+RjjggixhwiB+Mu/A8Tf4V6b+YppS44q8EvVr
M+QvY7LNSOffSO6Slsy9oisGTdfE39nC7pVRABEBAAG0N01pY3Jvc29mdCAoUmVs
ZWFzZSBzaWduaW5nKSA8Z3Bnc2VjdXJpdHlAbWljcm9zb2Z0LmNvbT6JATUEEwEC
AB8FAlYxWIwCGwMGCwkIBwMCBBUCCAMDFgIBAh4BAheAAAoJEOs+lK2+EinPGpsH
/32vKy29Hg51H9dfFJMx0/a/F+5vKeCeVqimvyTM04C+XENNuSbYZ3eRPHGHFLqe
MNGxsfb7C7ZxEeW7J/vSzRgHxm7ZvESisUYRFq2sgkJ+HFERNrqfci45bdhmrUsy
7SWw9ybxdFOkuQoyKD3tBmiGfONQMlBaOMWdAsic965rvJsd5zYaZZFI1UwTkFXV
KJt3bp3Ngn1vEYXwijGTa+FXz6GLHueJwF0I7ug34DgUkAFvAs8Hacr2DRYxL5RJ
XdNgj4Jd2/g6T9InmWT0hASljur+dJnzNiNCkbn9KbX7J/qK1IbR8y560yRmFsU+
NdCFTW7wY0Fb1fWJ+/KTsC6JATQEEwEIAB4FAlYxWIwCGwMGCwkIBwMCAxUIAwMW
AgECHgECF4AACgkQ6z6Urb4SKc+P9gf/diY2900wvWEgV7iMgrtGzx79W/PbwWiO
kKoD9sdzhARXWiP8Q5teL/t5TUH6TZ3BENboDjwr705jLLPwuEDtPI9jz4kvdT86
JwwG6N8gnWM8Ldi56SdJEtXrzwtlB/Fe6tyfMT1E/PrJfgALUG9MWTIJkc0GhRJo
yPpGZ6YWSLGXnk4c0HltYKDFR7q4wtI84cBu4mjZHZbxIO6r8Cci+xxuJkpOTIpr
4pdpQKpECM6x5SaT2gVnscbN0PE19KK9nPsBxyK4wW0AvAhed2qldBPTipgzPhqB
2gu0jSryil95bKrSmlYJd1Y1XfNHno5Dxfn5JwgySBIdWWvtOI05gw==
=dfGw
-----END PGP PUBLIC KEY BLOCK-----
EOF

##############################################################################################
# This is the build image where we build all dependencies
##############################################################################################
FROM ${BASE_IMAGE} as dev-os-deps

# Installing from local packages (the docker-context-files folder) is not supported by this
# Dockerfile since Airflow 3.5.0. A build that still asks for it fails here, rather than silently
# installing Airflow from PyPI.
ARG DOCKER_CONTEXT_FILES=""
ARG INSTALL_DISTRIBUTIONS_FROM_CONTEXT=""
RUN if [ -n "${DOCKER_CONTEXT_FILES}${INSTALL_DISTRIBUTIONS_FROM_CONTEXT}" ]; then \
        echo "ERROR! Installing from docker-context-files is not supported by this Dockerfile since Airflow 3.5.0." >&2; \
        echo "Extend the image or edit this Dockerfile instead - see the 3.5.0 entry of" >&2; \
        echo "https://airflow.apache.org/docs/docker-stack/changelog.html" >&2; \
        exit 1; \
    fi

# Nolog bash flag is currently ignored - but you can replace it with
# xtrace - to show commands executed)
SHELL ["/bin/bash", "-o", "pipefail", "-o", "errexit", "-o", "nounset", "-o", "nolog", "-c"]

ARG BASE_IMAGE

# Make sure noninteractive debian install is used and language variables set
ENV BASE_IMAGE=${BASE_IMAGE} \
    DEBIAN_FRONTEND=noninteractive LANGUAGE=C.UTF-8 LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    LC_CTYPE=C.UTF-8 LC_MESSAGES=C.UTF-8 \
    PIP_CACHE_DIR=/tmp/.cache/pip \
    UV_CACHE_DIR=/tmp/.cache/uv

# Extra apt packages for the build stage only - for example the headers a Python package compiles against.
ARG ADDITIONAL_DEV_APT_DEPS=""
ARG AIRFLOW_IMAGE_FLAVOR

ENV ADDITIONAL_DEV_APT_DEPS=${ADDITIONAL_DEV_APT_DEPS} \
    AIRFLOW_IMAGE_FLAVOR=${AIRFLOW_IMAGE_FLAVOR}

ENV RUSTUP_HOME="/usr/local/rustup"
ENV CARGO_HOME="/home/airflow/.cargo"
ENV PATH="${CARGO_HOME}/bin:${PATH}"

COPY --from=scripts install_os_dependencies.sh common.sh install_mssql.sh /scripts/docker/
COPY --from=scripts /keys/ /scripts/docker/keys/
RUN bash /scripts/docker/install_os_dependencies.sh dev

FROM dev-os-deps as airflow-build-image

SHELL ["/bin/bash", "-o", "pipefail", "-o", "errexit", "-o", "nounset", "-o", "nolog", "-c"]

# In case system python is installed, setting LD_LIBRARY_PATH prevents any case the system python
# libraries will be accidentally used before the libraries of the base image's Python.
ENV LD_LIBRARY_PATH="/usr/python/lib"

ENV PATH=${PATH}:/opt/mssql-tools/bin

ARG AIRFLOW_HOME
ARG AIRFLOW_USER_HOME_DIR
ARG AIRFLOW_UID

RUN adduser --gecos "First Last,RoomNumber,WorkPhone,HomePhone" --disabled-password \
       --quiet "airflow" --uid "${AIRFLOW_UID}" --gid "0" --home "${AIRFLOW_USER_HOME_DIR}" && \
    mkdir -p ${AIRFLOW_HOME} && chown -R "airflow:0" "${AIRFLOW_USER_HOME_DIR}" ${AIRFLOW_HOME}

USER airflow
WORKDIR ${AIRFLOW_HOME}

# What to install: the Airflow version, its extras and the Python packages to add on top of them.
# Airflow and the extras are installed with the constraints of that Airflow version, and
# ADDITIONAL_PYTHON_DEPS without them, so that they can upgrade a constrained package.
ARG AIRFLOW_VERSION
ARG AIRFLOW_EXTRAS
ARG ADDITIONAL_AIRFLOW_EXTRAS
ARG ADDITIONAL_PYTHON_DEPS
ARG AIRFLOW_PIP_VERSION
ARG AIRFLOW_UV_VERSION

# Airflow is installed in a virtual environment in ~/.local - the final image copies just that folder.
ENV VIRTUAL_ENV="${AIRFLOW_USER_HOME_DIR}/.local"
ENV PATH="${AIRFLOW_USER_HOME_DIR}/.local/bin:/usr/python/bin:${PATH}"

# lxml and xmlsec are built from sources: the lxml wheels bundle their own libxml2, which must be the
# system one that xmlsec links to (https://bugs.launchpad.net/lxml/+bug/2110068). pip and uv are
# installed again at the end, as an extra can pull in other versions of them.
# hadolint ignore=DL3042
RUN --mount=type=cache,target=/tmp/.cache/,uid=${AIRFLOW_UID} \
    /usr/python/bin/python -m venv "${VIRTUAL_ENV}" \
    && pip install --disable-pip-version-check "pip==${AIRFLOW_PIP_VERSION}" "uv==${AIRFLOW_UV_VERSION}" \
    && python_version="$(python -c 'import sys; print(f"{sys.version_info[0]}.{sys.version_info[1]}")')" \
    && curl -fsSL -o "${AIRFLOW_USER_HOME_DIR}/constraints.txt" \
        "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${python_version}.txt" \
    && extras="${AIRFLOW_EXTRAS}${ADDITIONAL_AIRFLOW_EXTRAS:+,${ADDITIONAL_AIRFLOW_EXTRAS}}" \
    && uv pip install --no-binary lxml --no-binary xmlsec \
        --constraint "${AIRFLOW_USER_HOME_DIR}/constraints.txt" \
        "apache-airflow${extras:+[${extras#,}]}==${AIRFLOW_VERSION}" \
    && if [[ -n "${ADDITIONAL_PYTHON_DEPS}" ]]; then \
        uv pip install --no-binary lxml --no-binary xmlsec --upgrade ${ADDITIONAL_PYTHON_DEPS}; \
    fi \
    && uv pip install "pip==${AIRFLOW_PIP_VERSION}" "uv==${AIRFLOW_UV_VERSION}" \
    && pip check \
    && find "${AIRFLOW_USER_HOME_DIR}/.local/" -name '*.pyc' -print0 | xargs -0 rm -f \
    && find "${AIRFLOW_USER_HOME_DIR}/.local/" -type d -name '__pycache__' -print0 | xargs -0 rm -rf \
    && find "${AIRFLOW_USER_HOME_DIR}/.local" -executable ! -type l -print0 | xargs --null chmod g+x \
    && find "${AIRFLOW_USER_HOME_DIR}/.local" ! -type l -print0 | xargs --null chmod g+rw

##############################################################################################
# This is the actual Airflow image - much smaller than the build one. We copy
# installed Airflow and all its dependencies from the build image to make it smaller.
##############################################################################################
FROM ${BASE_IMAGE} as runtime-os-deps

# Nolog bash flag is currently ignored - but you can replace it with other flags (for example
# xtrace - to show commands executed)
SHELL ["/bin/bash", "-o", "pipefail", "-o", "errexit", "-o", "nounset", "-o", "nolog", "-c"]

ARG BASE_IMAGE

# Make sure noninteractive debian install is used and language variables set
ENV BASE_IMAGE=${BASE_IMAGE} \
    DEBIAN_FRONTEND=noninteractive LANGUAGE=C.UTF-8 LANG=C.UTF-8 LC_ALL=C.UTF-8 \
    LC_CTYPE=C.UTF-8 LC_MESSAGES=C.UTF-8 \
    PIP_CACHE_DIR=/tmp/.cache/pip \
    UV_CACHE_DIR=/tmp/.cache/uv

# Extra apt packages for the final image - for example the libraries a compiled package needs at runtime.
ARG ADDITIONAL_RUNTIME_APT_DEPS=""
ARG AIRFLOW_IMAGE_FLAVOR

ENV ADDITIONAL_RUNTIME_APT_DEPS=${ADDITIONAL_RUNTIME_APT_DEPS} \
    GUNICORN_CMD_ARGS="--worker-tmp-dir /dev/shm" \
    AIRFLOW_IMAGE_FLAVOR=${AIRFLOW_IMAGE_FLAVOR}

COPY --from=scripts install_os_dependencies.sh common.sh install_mssql.sh /scripts/docker/
COPY --from=scripts /keys/ /scripts/docker/keys/
RUN bash /scripts/docker/install_os_dependencies.sh runtime

FROM runtime-os-deps as main

SHELL ["/bin/bash", "-o", "pipefail", "-o", "errexit", "-o", "nounset", "-o", "nolog", "-c"]

ARG AIRFLOW_UID

LABEL org.apache.airflow.distro="debian" \
  org.apache.airflow.module="airflow" \
  org.apache.airflow.component="airflow" \
  org.apache.airflow.image="airflow" \
  org.apache.airflow.uid="${AIRFLOW_UID}"

ARG AIRFLOW_USER_HOME_DIR
ARG AIRFLOW_HOME

# The virtual environment in ~/.local is active for every command
ENV PATH="${AIRFLOW_USER_HOME_DIR}/.local/bin:/usr/python/bin:${PATH}" \
    VIRTUAL_ENV="${AIRFLOW_USER_HOME_DIR}/.local" \
    AIRFLOW_UID=${AIRFLOW_UID} \
    AIRFLOW_USER_HOME_DIR=${AIRFLOW_USER_HOME_DIR} \
    AIRFLOW_HOME=${AIRFLOW_HOME}

RUN adduser --gecos "First Last,RoomNumber,WorkPhone,HomePhone" --disabled-password \
           --quiet "airflow" --uid "${AIRFLOW_UID}" --gid "0" --home "${AIRFLOW_USER_HOME_DIR}" \
# Make Airflow files belong to the root group and are accessible. This is to accommodate the guidelines from
# OpenShift https://docs.openshift.com/enterprise/3.0/creating_images/guidelines.html
    && mkdir -pv "${AIRFLOW_HOME}" \
    && mkdir -pv "${AIRFLOW_HOME}/dags" \
    && mkdir -pv "${AIRFLOW_HOME}/logs" \
    && chown -R airflow:0 "${AIRFLOW_USER_HOME_DIR}" "${AIRFLOW_HOME}" \
    && chmod -R g+rw "${AIRFLOW_USER_HOME_DIR}" "${AIRFLOW_HOME}" \
    && find "${AIRFLOW_USER_HOME_DIR}" -name '*.pyc' -print0 | xargs -0 rm -f || true \
    && find "${AIRFLOW_USER_HOME_DIR}" -type d -name '__pycache__' -print0 | xargs -0 rm -rf || true \
    && find "${AIRFLOW_HOME}" -executable ! -type l -print0 | xargs --null chmod g+x \
    && find "${AIRFLOW_USER_HOME_DIR}" -executable ! -type l -print0 | xargs --null chmod g+x

COPY --from=airflow-build-image --chown=airflow:0 \
     "${AIRFLOW_USER_HOME_DIR}/.local" "${AIRFLOW_USER_HOME_DIR}/.local"
COPY --from=airflow-build-image --chown=airflow:0 \
     "${AIRFLOW_USER_HOME_DIR}/constraints.txt" "${AIRFLOW_USER_HOME_DIR}/constraints.txt"

COPY --from=scripts entrypoint_prod.py /entrypoint
COPY --from=scripts clean-logs.sh /clean-logs
COPY --from=scripts airflow-scheduler-autorestart.sh /airflow-scheduler-autorestart

# Make /etc/passwd root-group-writeable so that user can be dynamically added by OpenShift
# See https://github.com/apache/airflow/issues/9248
# Set default groups for airflow and root user

RUN chmod a+rx /entrypoint /clean-logs \
    && chmod g=u /etc/passwd \
    && chmod g+w "${AIRFLOW_USER_HOME_DIR}/.local" \
    && usermod -g 0 airflow -G 0

# make sure that the venv is activated for all users
# including plain sudo, sudo with --interactive flag
RUN sed --in-place=.bak "s/secure_path=\"/secure_path=\"$(echo -n ${AIRFLOW_USER_HOME_DIR} | \
        sed 's/\//\\\//g')\/.local\/bin:/" /etc/sudoers

ARG AIRFLOW_VERSION
ARG AIRFLOW_PIP_VERSION
ARG AIRFLOW_UV_VERSION

# See https://airflow.apache.org/docs/docker-stack/entrypoint.html#signal-propagation
# to learn more about the way how signals are handled by the image
# Also set airflow as nice PROMPT message.
ENV DUMB_INIT_SETSID="1" \
    PS1="(airflow)" \
    AIRFLOW_VERSION=${AIRFLOW_VERSION} \
    AIRFLOW__CORE__LOAD_EXAMPLES="false" \
    PATH="/root/bin:${PATH}" \
    AIRFLOW_PIP_VERSION=${AIRFLOW_PIP_VERSION} \
    AIRFLOW_UV_VERSION=${AIRFLOW_UV_VERSION}

# Add protection against running pip as root user
RUN mkdir -pv /root/bin
COPY --from=scripts pip /root/bin/pip
RUN chmod u+x /root/bin/pip

WORKDIR ${AIRFLOW_HOME}

EXPOSE 8080

USER ${AIRFLOW_UID}

LABEL org.apache.airflow.distro="debian" \
  org.apache.airflow.module="airflow" \
  org.apache.airflow.component="airflow" \
  org.apache.airflow.image="airflow" \
  org.apache.airflow.version="${AIRFLOW_VERSION}" \
  org.apache.airflow.image.flavor="${AIRFLOW_IMAGE_FLAVOR}" \
  org.apache.airflow.uid="${AIRFLOW_UID}" \
  org.opencontainers.image.url="https://airflow.apache.org" \
  org.opencontainers.image.documentation="https://airflow.apache.org/docs/docker-stack/index.html" \
  org.opencontainers.image.version="${AIRFLOW_VERSION}" \
  org.opencontainers.image.licenses="Apache-2.0" \
  org.opencontainers.image.title="Apache Airflow"

ENTRYPOINT ["/usr/bin/dumb-init", "--", "/entrypoint"]
CMD []
