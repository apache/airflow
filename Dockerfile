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
# This Dockerfile builds the Apache Airflow reference image. Download just this file to an empty
# directory and run "docker build ." to get the same image Airflow publishes on Docker Hub - no other
# file is needed. Change what goes into the image with "--build-arg NAME=value" - see
# https://airflow.apache.org/docs/docker-stack/build.html for the build arguments and examples.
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
ARG AIRFLOW_IMAGE_TYPE="prod"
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
#
# AIRFLOW_PYTHON_VERSION is empty by default: Python comes from BASE_IMAGE, and the build fails if a
# version passed here does not match it. Breeze passes the Python patchlevel of the pinned base image,
# which the image labels record.
ARG AIRFLOW_IMAGE_FLAVOR="hardened"
ARG BASE_IMAGE="ghcr.io/apache/airflow/base/python:3.14.10-debian13-dev@sha256:7bf1aa8dfe7e482756010c0eb3c343b51fb0d88492c73019d08ee314ed316f0e"

ARG AIRFLOW_PYTHON_VERSION=""

ARG AIRFLOW_PIP_VERSION=26.3
ARG AIRFLOW_UV_VERSION=0.13.13
ARG AIRFLOW_USE_UV="false"
ARG AIRFLOW_IMAGE_REPOSITORY="https://github.com/apache/airflow"
ARG AIRFLOW_IMAGE_README_URL="https://raw.githubusercontent.com/apache/airflow/main/docs/docker-stack/README.md"

# By default latest released version of airflow is installed (when empty) but this value can be overridden
# and we can install version according to specification (For example ==2.0.2 or <3.0.0).
ARG AIRFLOW_VERSION_SPECIFICATION=""

# By default PIP has progress bar but you can disable it.
ARG PIP_PROGRESS_BAR="on"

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
    # when a dependency requires it - for example PGDG's libpq5, which postgresql-client-18 needs at
    # ">= 18.6" and dhi.io does not carry. The renumbered builds that sort below the image's own copy
    # are handled by align_image_packages_with_hardened_repository instead.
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
    # ("local" ones) are moved to dhi.io's build, so newer packages from other repositories - such as
    # PGDG's libpq5 - are left alone.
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
    # shellcheck disable=SC2086
    export ${ADDITIONAL_DEV_APT_ENV?}
    if [[ ${DEV_APT_COMMAND} != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${DEV_APT_COMMAND}"
    fi
    if [[ ${ADDITIONAL_DEV_APT_COMMAND} != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${ADDITIONAL_DEV_APT_COMMAND}"
    fi
    apt-get update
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
    export ${ADDITIONAL_RUNTIME_APT_ENV?}
    if [[ "${RUNTIME_APT_COMMAND}" != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${RUNTIME_APT_COMMAND}"
    fi
    if [[ "${ADDITIONAL_RUNTIME_APT_COMMAND}" != "" ]]; then
        bash -o pipefail -o errexit -o nounset -o nolog -c "${ADDITIONAL_RUNTIME_APT_COMMAND}"
    fi
    apt-get update
    # shellcheck disable=SC2086
    apt-get install -y --no-install-recommends ${RUNTIME_APT_DEPS} ${ADDITIONAL_RUNTIME_APT_DEPS}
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
    # Part of the OS dependencies, so the pinned OS-dependencies images carry the clients too and an
    # image built on one does not install them from the live apt repositories. They run in the same
    # order as before they moved here: after the rest of the OS dependencies, each cleaning up after apt.
    if [[ "${INSTALLATION_TYPE}" == "RUNTIME" ]]; then
        bash "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_mysql.sh" prod
        bash "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_mssql.sh" prod
        bash "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_postgres.sh" prod
        return
    fi
    bash "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_mysql.sh" dev
    bash "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_mssql.sh" dev
    bash "${OS_DEPENDENCIES_SCRIPTS_DIR}/install_postgres.sh" dev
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

# The content below is automatically copied from scripts/docker/install_mysql.sh
COPY <<"EOF" /install_mysql.sh
#!/usr/bin/env bash
. "$( dirname "${BASH_SOURCE[0]}" )/common.sh"

set -euo pipefail

common::get_colors
declare -a packages

: "${INSTALL_MYSQL_CLIENT:?Should be true or false}"
: "${INSTALL_MYSQL_CLIENT_TYPE:-mariadb}"

if [[ "${INSTALL_MYSQL_CLIENT}" != "true" && "${INSTALL_MYSQL_CLIENT}" != "false" ]]; then
    echo
    echo "${COLOR_RED}INSTALL_MYSQL_CLIENT must be either true or false${COLOR_RESET}"
    echo
    exit 1
fi

if [[ "${INSTALL_MYSQL_CLIENT_TYPE}" != "mysql" && "${INSTALL_MYSQL_CLIENT_TYPE}" != "mariadb" ]]; then
    echo
    echo "${COLOR_RED}INSTALL_MYSQL_CLIENT_TYPE must be either mysql or mariadb${COLOR_RESET}"
    echo
    exit 1
fi

if [[ "${INSTALL_MYSQL_CLIENT_TYPE}" == "mysql" ]]; then
    echo
    echo "${COLOR_RED}The 'mysql' client type is not supported any more. Use 'mariadb' instead.${COLOR_RESET}"
    echo
    echo "The MySQL drivers are wrongly packaged and released by Oracle with an expiration date on their GPG keys,"
    echo "which causes builds to fail after the expiration date. MariaDB client is protocol-compatible with MySQL client."
    echo ""
    echo "Every two years the MySQL packages fail and Oracle team is always surprised and struggling"
    echo "with fixes and re-signing the packages which lasts few days"
    echo "See https://bugs.mysql.com/bug.php?id=113432 for more details."
    echo "As a community we are not able to support this broken packaging practice from Oracle"
    echo "Feel free however to install MySQL drivers on your own as extension of the image."
    echo
    exit 1
fi

retry() {
    local retries=3
    local count=0
    # adding delay of 10 seconds
    local delay=10
    until "$@"; do
        exit_code=$?
        count=$((count + 1))
        if [[ $count -lt $retries ]]; then
            echo "Command failed. Attempt $count/$retries. Retrying in ${delay}s..."
            sleep $delay
        else
            echo "Command failed after $retries attempts."
            return $exit_code
        fi
    done
}

install_mariadb_client() {
    # https://mariadb.org/about/#maintenance-policy
    # MariaDB publishes each LTS series only for the Debian releases current when it came out - 10.11
    # has no trixie repository and 11.8 is the first LTS that does.
    local mariadb_lts_version="10.11"
    if [[ "$(common::debian_codename)" != "bookworm" ]]; then
        mariadb_lts_version="11.8"
    fi
    # List of compatible package Oracle MySQL -> MariaDB:
    # `mysql-client` -> `mariadb-client` or `mariadb-client-compat` (11+)
    # `libmysqlclientXX` (where XX is a number) -> `libmariadb3-compat`
    # `libmysqlclient-dev` -> `libmariadb-dev-compat`
    #
    # Different naming against Debian repo which we used before
    # that some of packages might contains `-compat` suffix, Debian repo -> MariaDB repo:
    # `libmariadb-dev` -> `libmariadb-dev-compat`
    # `mariadb-client-core` -> `mariadb-client` or `mariadb-client-compat` (11+)
    if [[ "${1}" == "dev" ]]; then
        packages=("libmariadb-dev-compat" "mariadb-client")
    elif [[ "${1}" == "prod" ]]; then
        packages=("libmariadb3-compat" "mariadb-client")
    else
        echo
        echo "${COLOR_RED}Specify either prod or dev${COLOR_RESET}"
        echo
        exit 1
    fi
    if [[ "${mariadb_lts_version%%.*}" -ge 11 ]]; then
        # From 11.0 mariadb-client no longer ships the "mysql" named commands
        packages+=("mariadb-client-compat")
    fi

    common::import_trusted_gpg "0xF1656F24C74CD1D8" "mariadb"

    echo
    echo "${COLOR_BLUE}Installing MariaDB client version ${mariadb_lts_version}: ${1}${COLOR_RESET}"
    echo "${COLOR_YELLOW}MariaDB client protocol-compatible with MySQL client.${COLOR_RESET}"
    echo

    echo "deb [arch=amd64,arm64] https://archive.mariadb.org/mariadb-${mariadb_lts_version}/repo/debian/ $(common::debian_codename) main" > \
        /etc/apt/sources.list.d/mariadb.list
    # Make sure that dependencies from MariaDB repo are preferred over Debian dependencies
    printf "Package: *\nPin: release o=MariaDB\nPin-Priority: 999\n" > /etc/apt/preferences.d/mariadb
    retry apt-get update
    retry apt-get install --no-install-recommends -y "${packages[@]}"
    apt-get autoremove -yqq --purge
    apt-get clean && rm -rf /var/lib/apt/lists/*
}

if [[ ${INSTALL_MYSQL_CLIENT:="true"} == "true" ]]; then
    install_mariadb_client "${@}"
fi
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

# The content below is automatically copied from scripts/docker/install_postgres.sh
COPY <<"EOF" /install_postgres.sh
#!/usr/bin/env bash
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

if [[ ${INSTALL_POSTGRES_CLIENT:="true"} == "true" ]]; then
    install_postgres_client "${@}"
fi
EOF

# The content below is automatically copied from scripts/docker/install_packaging_tools.sh
COPY <<"EOF" /install_packaging_tools.sh
#!/usr/bin/env bash
. "$( dirname "${BASH_SOURCE[0]}" )/common.sh"

common::get_colors
common::get_packaging_tool
common::show_packaging_tool_version_and_location
common::install_packaging_tools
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

function common::get_packaging_tool() {
    : "${AIRFLOW_USE_UV:?Should be set}"

    ## IMPORTANT: IF YOU MODIFY THIS FUNCTION YOU SHOULD ALSO MODIFY CORRESPONDING FUNCTION IN
    ## `scripts/in_container/_in_container_utils.sh`
    if [[ ${AIRFLOW_USE_UV} == "true" ]]; then
        echo
        echo "${COLOR_BLUE}Using 'uv' to install Airflow${COLOR_RESET}"
        echo
        export PACKAGING_TOOL="uv"
        export PACKAGING_TOOL_CMD="uv pip"
        # --no-binary  is needed in order to avoid libxml and xmlsec using different version of libxml2
         # (binary lxml embeds its own libxml2, while xmlsec uses system one).
         # See https://bugs.launchpad.net/lxml/+bug/2110068
         if [[ ${AIRFLOW_INSTALLATION_METHOD=} == "." && -f "./pyproject.toml" ]]; then
            # for uv only install dev group when we install from sources
            export EXTRA_INSTALL_FLAGS="--group=dev --no-binary lxml --no-binary xmlsec"
        else
            export EXTRA_INSTALL_FLAGS="--no-binary lxml --no-binary xmlsec"
        fi
        export EXTRA_UNINSTALL_FLAGS=""
        export UPGRADE_TO_HIGHEST_RESOLUTION="--upgrade --resolution highest"
        export UPGRADE_IF_NEEDED="--upgrade"
        UV_CONCURRENT_DOWNLOADS=$(nproc --all)
        export UV_CONCURRENT_DOWNLOADS
        if [[ ${INCLUDE_PRE_RELEASE=} == "true" ]]; then
            EXTRA_INSTALL_FLAGS="${EXTRA_INSTALL_FLAGS} --prerelease if-necessary"
        fi
    else
        echo
        echo "${COLOR_BLUE}Using 'pip' to install Airflow${COLOR_RESET}"
        echo
        export PACKAGING_TOOL="pip"
        export PACKAGING_TOOL_CMD="pip"
        # --no-binary  is needed in order to avoid libxml and xmlsec using different version of libxml2
        # (binary lxml embeds its own libxml2, while xmlsec uses system one).
        # See https://bugs.launchpad.net/lxml/+bug/2110068
        export EXTRA_INSTALL_FLAGS="--root-user-action ignore --no-binary lxml,xmlsec"
        export EXTRA_UNINSTALL_FLAGS="--yes"
        export UPGRADE_TO_HIGHEST_RESOLUTION="--upgrade --upgrade-strategy eager"
        export UPGRADE_IF_NEEDED="--upgrade --upgrade-strategy only-if-needed"
        if [[ ${INCLUDE_PRE_RELEASE=} == "true" ]]; then
            EXTRA_INSTALL_FLAGS="${EXTRA_INSTALL_FLAGS} --pre"
        fi
    fi
}

function common::show_packaging_tool_version_and_location() {
   echo "PATH=${PATH}"
   echo "Installed pip: $(pip --version): $(command -v pip)"
   if [[ ${PACKAGING_TOOL} == "pip" ]]; then
       echo "${COLOR_BLUE}Using 'pip' to install Airflow${COLOR_RESET}"
   else
       echo "${COLOR_BLUE}Using 'uv' to install Airflow${COLOR_RESET}"
       echo "Installed uv: $(uv --version 2>/dev/null || echo "Not installed yet"): $(command -v uv 2>/dev/null)"
   fi
}

function common::install_packaging_tools() {
    : "${AIRFLOW_USE_UV:?Should be set}"
    if [[ "${VIRTUAL_ENV=}" != "" ]]; then
        echo
        echo "${COLOR_BLUE}Checking packaging tools in venv: ${VIRTUAL_ENV}${COLOR_RESET}"
        echo
    else
        echo
        echo "${COLOR_BLUE}Checking packaging tools for system Python installation: $(command -v python)${COLOR_RESET}"
        echo
    fi
    if [[ ${AIRFLOW_PIP_VERSION=} == "" ]]; then
        echo
        echo "${COLOR_BLUE}Installing latest pip version${COLOR_RESET}"
        echo
        pip install --root-user-action ignore --disable-pip-version-check --upgrade pip
    elif [[ ! ${AIRFLOW_PIP_VERSION} =~ ^[0-9].* ]]; then
        echo
        echo "${COLOR_BLUE}Installing pip version from spec ${AIRFLOW_PIP_VERSION}${COLOR_RESET}"
        echo
        # shellcheck disable=SC2086
        pip install --root-user-action ignore --disable-pip-version-check "pip @ ${AIRFLOW_PIP_VERSION}"
    else
        local installed_pip_version
        installed_pip_version=$(python -c 'from importlib.metadata import version; print(version("pip"))')
        if [[ ${installed_pip_version} != "${AIRFLOW_PIP_VERSION}" ]]; then
            echo
            echo "${COLOR_BLUE}(Re)Installing pip version: ${AIRFLOW_PIP_VERSION}${COLOR_RESET}"
            echo
            pip install --root-user-action ignore --disable-pip-version-check "pip==${AIRFLOW_PIP_VERSION}"
        fi
    fi
    if [[ ${AIRFLOW_UV_VERSION=} == "" ]]; then
        echo
        echo "${COLOR_BLUE}Installing latest uv version${COLOR_RESET}"
        echo
        pip install --root-user-action ignore --disable-pip-version-check --upgrade uv
    elif [[ ! ${AIRFLOW_UV_VERSION} =~ ^[0-9].* ]]; then
        echo
        echo "${COLOR_BLUE}Installing uv version from spec ${AIRFLOW_UV_VERSION}${COLOR_RESET}"
        echo
        # shellcheck disable=SC2086
        pip install --root-user-action ignore --disable-pip-version-check "uv @ ${AIRFLOW_UV_VERSION}"
    else
        local installed_uv_version
        installed_uv_version=$(python -c 'from importlib.metadata import version; print(version("uv"))' 2>/dev/null || echo "Not installed yet")
        if [[ ${installed_uv_version} != "${AIRFLOW_UV_VERSION}" ]]; then
            echo
            echo "${COLOR_BLUE}(Re)Installing uv version: ${AIRFLOW_UV_VERSION}${COLOR_RESET}"
            echo
            # shellcheck disable=SC2086
            pip install --root-user-action ignore --disable-pip-version-check "uv==${AIRFLOW_UV_VERSION}"
        fi
    fi
    # make sure that the venv/user in .local exists
    mkdir -p "${HOME}/.local/bin"
    # Only the CI image runs the static checks. In the PROD image prek and the second uv its tool
    # environment carries would only add tens of MB and a few thousand entries to the image's SBOM.
    if [[ ${AIRFLOW_IMAGE_TYPE=} != "ci" ]]; then
        return
    fi
    if  [[ ${AIRFLOW_PREK_VERSION=} == "" ]]; then
        echo
        echo "${COLOR_BLUE}Installing latest prek, uv${COLOR_RESET}"
        echo
        uv tool install prek --with uv
    else
        echo
        echo "${COLOR_BLUE}Installing predefined versions of prek, uv:${COLOR_RESET}"
        echo "${COLOR_BLUE}prek(${AIRFLOW_PREK_VERSION}) uv(${AIRFLOW_UV_VERSION})${COLOR_RESET}"
        echo
        uv tool install "prek==${AIRFLOW_PREK_VERSION}" --with "uv==${AIRFLOW_UV_VERSION}"
    fi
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

# The content below is automatically copied from scripts/docker/get_distribution_specs.py
COPY <<"EOF" /get_distribution_specs.py
#!/usr/bin/env python
from __future__ import annotations

import os
import sys
import zipfile
from email.parser import HeaderParser
from pathlib import Path

from packaging.specifiers import InvalidSpecifier, SpecifierSet
from packaging.utils import (
    InvalidSdistFilename,
    InvalidWheelFilename,
    parse_sdist_filename,
    parse_wheel_filename,
)

_CURRENT_PYTHON = f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"

def _compatible_with_current_python(wheel_path: str) -> bool:
    """Return False if the wheel's Requires-Python excludes the running interpreter."""
    try:
        with zipfile.ZipFile(wheel_path) as zf:
            for name in zf.namelist():
                if name.endswith(".dist-info/METADATA"):
                    requires = HeaderParser().parsestr(zf.read(name).decode("utf-8")).get("Requires-Python")
                    if requires:
                        return _CURRENT_PYTHON in SpecifierSet(requires)
                    return True
    except (zipfile.BadZipFile, InvalidSpecifier, KeyError) as exc:
        print(f"Warning: could not check Requires-Python for {wheel_path}: {exc}", file=sys.stderr)
    return True

def print_package_specs(extras: str = "") -> None:
    for package_path in sys.argv[1:]:
        try:
            package, _, _, _ = parse_wheel_filename(Path(package_path).name)
        except InvalidWheelFilename:
            try:
                package, _ = parse_sdist_filename(Path(package_path).name)
            except InvalidSdistFilename:
                print(f"Could not parse package name from {package_path}", file=sys.stderr)
                continue
        if package_path.endswith(".whl") and not _compatible_with_current_python(package_path):
            print(
                f"Skipping {package} (Requires-Python not satisfied by {_CURRENT_PYTHON})",
                file=sys.stderr,
            )
            continue
        print(f"{package}{extras} @ file://{package_path}")

if __name__ == "__main__":
    print_package_specs(extras=os.environ.get("EXTRAS", ""))
EOF

# The content below is automatically copied from scripts/docker/install_airflow.py
COPY <<"EOF" /install_airflow.py
#!/usr/bin/env python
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
    if not installed_from_sources:
        install_from_external_spec(environ, tool, extras, version_specification, home)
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
EOF

# The content below is automatically copied from scripts/docker/filter_ci_install_set.py
COPY <<"EOF" /filter_ci_install_set.py
#!/usr/bin/env python
"""
Select the workspace members the CI image installs for the Python interpreter running this script.

A provider is excluded when its ``requires-python`` rejects the interpreter. Breeze writes that field
from ``excluded-python-versions`` in ``provider.yaml``, and every ``pyproject.toml`` is in the build
context, including the stage that carries only the dependency manifests. Only the clauses Breeze writes
are understood; any other clause fails the build rather than being guessed at. Only providers are
evaluated, so a core distribution can never drop out of the install set by accident.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import tomllib
from pathlib import Path

PROVIDER_DISTRIBUTION_PREFIX = "apache-airflow-providers-"
LOWER_BOUND_CLAUSE = re.compile(r">=\s*(?P<release>\d+(?:\.\d+)*)")
EXCLUSION_CLAUSE = re.compile(r"!=\s*(?P<release>\d+(?:\.\d+)*)\.\*")
EXIT_HAS_EXCLUDED_MEMBERS = 0
EXIT_NO_EXCLUDED_MEMBERS = 10

def find_workspace_members(root: Path, entries: list[str]) -> list[Path]:
    """Resolve the ``[tool.uv.workspace] members`` entries, which the root lists one directory each."""
    members: set[Path] = set()
    for entry in entries:
        member = root / entry
        if not member.is_dir():
            raise ValueError(f"Workspace member {entry!r} does not exist under {root}")
        if not (member / "pyproject.toml").is_file():
            raise ValueError(f"Workspace member {entry!r} has no pyproject.toml")
        members.add(member)
    return sorted(members)

def load_manifest(directory: Path) -> dict:
    path = directory / "pyproject.toml"
    try:
        return tomllib.loads(path.read_text(encoding="utf-8"))
    except tomllib.TOMLDecodeError as error:
        raise ValueError(f"Cannot parse {path}: {error}") from None

def write_uv_pip_config(root: Path, path: Path) -> None:
    """Keep the workspace's build settings for the hash-checked pip install."""
    uv_settings = load_manifest(root).get("tool", {}).get("uv", {})
    pip_settings = uv_settings.get("pip", {})
    lines = ["[pip]"]
    for key in ("exclude-newer", "no-build-isolation-package"):
        value = pip_settings.get(key, uv_settings.get(key))
        if value is not None:
            lines.append(f"{key} = {json.dumps(value, ensure_ascii=False)}")
    overrides = uv_settings.get("exclude-newer-package", {}) | pip_settings.get("exclude-newer-package", {})
    if overrides:
        lines.append("[pip.exclude-newer-package]")
        lines.extend(
            f"{json.dumps(name)} = {json.dumps(cutoff, ensure_ascii=False)}"
            for name, cutoff in overrides.items()
        )
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")

def parse_release(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split("."))

def pad_release(release: tuple[int, ...], length: int) -> tuple[int, ...]:
    return release + (0,) * (length - len(release))

def is_python_version_allowed(requires_python: str, python_version: tuple[int, ...]) -> bool:
    """Evaluate ``requires-python`` for ``python_version`` as PEP 440 does, for the clauses Breeze writes."""
    allowed = True
    for clause in (clause.strip() for clause in requires_python.split(",")):
        if lower_bound := LOWER_BOUND_CLAUSE.fullmatch(clause):
            release = parse_release(lower_bound["release"])
            length = max(len(release), len(python_version))
            if pad_release(python_version, length) < pad_release(release, length):
                allowed = False
        elif exclusion := EXCLUSION_CLAUSE.fullmatch(clause):
            prefix = parse_release(exclusion["release"])
            if pad_release(python_version, len(prefix))[: len(prefix)] == prefix:
                allowed = False
        else:
            raise ValueError(f"Unsupported requires-python clause {clause!r}")
    return allowed

def split_members(root: Path, python_version: tuple[int, ...]) -> tuple[dict[str, Path], set[str]]:
    """Split the workspace into the members kept for ``python_version`` and the excluded provider names."""
    entries = load_manifest(root).get("tool", {}).get("uv", {}).get("workspace", {}).get("members", [])
    kept: dict[str, Path] = {}
    excluded: set[str] = set()
    for member in find_workspace_members(root, entries):
        project = load_manifest(member).get("project", {})
        name = project.get("name")
        if not name:
            raise ValueError(f"No project.name in {member / 'pyproject.toml'}")
        requires_python = project.get("requires-python")
        if name.startswith(PROVIDER_DISTRIBUTION_PREFIX) and requires_python:
            try:
                allowed = is_python_version_allowed(requires_python, python_version)
            except ValueError as error:
                raise ValueError(f"{member / 'pyproject.toml'}: {error}") from None
            if not allowed:
                excluded.add(name)
                continue
        kept[name] = member
    return kept, excluded

def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--root", type=Path, required=True, help="Workspace root")
    parser.add_argument(
        "--python-version",
        type=parse_release,
        default=sys.version_info[:3],
        help="Python version to select members for, e.g. 3.15.0 (default: the interpreter running this)",
    )
    parser.add_argument("--packages", type=Path, help="Where to write the kept distribution names")
    parser.add_argument("--editables", type=Path, help="Where to write the kept member directories")
    parser.add_argument(
        "--uv-pip-config", type=Path, help="Where to write the filtered pip install's uv.toml"
    )
    parser.add_argument(
        "--probe",
        action="store_true",
        help=f"Exit {EXIT_HAS_EXCLUDED_MEMBERS} when some member is excluded, "
        f"{EXIT_NO_EXCLUDED_MEMBERS} when none is, and non-zero otherwise on failure",
    )
    args = parser.parse_args(argv)
    root = args.root.resolve()

    kept, excluded = split_members(root, args.python_version)
    print(
        f"Providers excluded for Python {'.'.join(map(str, args.python_version))}: "
        f"{', '.join(sorted(excluded)) or 'none'}; kept members: {len(kept)}",
        file=sys.stderr,
    )
    if args.probe:
        return EXIT_HAS_EXCLUDED_MEMBERS if excluded else EXIT_NO_EXCLUDED_MEMBERS
    if args.packages:
        args.packages.write_text("".join(f"{name}\n" for name in sorted(kept)), encoding="utf-8")
    if args.editables:
        args.editables.write_text(
            "".join(f"{path}\n" for path in sorted(str(path) for path in kept.values())),
            encoding="utf-8",
        )
    if args.uv_pip_config:
        write_uv_pip_config(root, args.uv_pip_config)
    return 0

if __name__ == "__main__":
    sys.exit(main())
EOF

# The content below is automatically copied from scripts/docker/create_prod_venv.sh
COPY <<"EOF" /create_prod_venv.sh
#!/usr/bin/env bash
. "$( dirname "${BASH_SOURCE[0]}" )/common.sh"

function create_prod_venv() {
    echo
    echo "${COLOR_BLUE}Removing ${HOME}/.local and re-creating it as virtual environment.${COLOR_RESET}"
    rm -rf ~/.local
    python -m venv ~/.local
    echo "${COLOR_BLUE}The ${HOME}/.local virtualenv created.${COLOR_RESET}"
}

common::get_colors
common::get_packaging_tool
common::show_packaging_tool_version_and_location
create_prod_venv
common::install_packaging_tools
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

# The content below is automatically copied from scripts/docker/keys/mariadb.asc
COPY <<"EOF" /keys/mariadb.asc
-----BEGIN PGP PUBLIC KEY BLOCK-----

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
ukhXRwJXH8RVVEUS
=ihRo
-----END PGP PUBLIC KEY BLOCK-----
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

# The content below is automatically copied from scripts/docker/keys/postgres.asc
COPY <<"EOF" /keys/postgres.asc
-----BEGIN PGP PUBLIC KEY BLOCK-----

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
=XSRU
-----END PGP PUBLIC KEY BLOCK-----
EOF

##############################################################################################
# The files you want to use in the build - .whl/.tar.gz packages, requirements.txt, pip.conf.
# Empty by default, so the build reads no file from the build context. Pass your own folder with
# "--build-context docker-context-files=<folder>" - it replaces this stage.
##############################################################################################
FROM scratch as docker-context-files

COPY <<"EOF" /.airflow-docker-context-files-placeholder
Placeholder - pass "--build-context docker-context-files=<folder>" to use your own files. The build
fails when INSTALL_DISTRIBUTIONS_FROM_CONTEXT is "true" and it finds this file instead of them.
EOF

##############################################################################################
# This is the build image where we build all dependencies
##############################################################################################
FROM ${BASE_IMAGE} as dev-os-deps

# Since Airflow 3.5.0 the docker-context-files folder is passed with --build-context. A build that
# still passes the folder as a build arg fails here, rather than silently installing nothing from it.
ARG DOCKER_CONTEXT_FILES=""
RUN if [ -n "${DOCKER_CONTEXT_FILES}" ]; then \
        echo "ERROR! --build-arg DOCKER_CONTEXT_FILES is not supported by this Dockerfile since Airflow 3.5.0." >&2; \
        echo "Pass the folder with --build-context docker-context-files=${DOCKER_CONTEXT_FILES} instead -" >&2; \
        echo "see the 3.5.0 entry of https://airflow.apache.org/docs/docker-stack/changelog.html" >&2; \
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

ARG DEV_APT_DEPS=""
ARG ADDITIONAL_DEV_APT_DEPS=""
ARG DEV_APT_COMMAND=""
ARG ADDITIONAL_DEV_APT_COMMAND=""
ARG ADDITIONAL_DEV_APT_ENV=""
ARG AIRFLOW_PYTHON_VERSION
ARG AIRFLOW_IMAGE_FLAVOR

ENV DEV_APT_DEPS=${DEV_APT_DEPS} \
    ADDITIONAL_DEV_APT_DEPS=${ADDITIONAL_DEV_APT_DEPS} \
    DEV_APT_COMMAND=${DEV_APT_COMMAND} \
    ADDITIONAL_DEV_APT_COMMAND=${ADDITIONAL_DEV_APT_COMMAND} \
    ADDITIONAL_DEV_APT_ENV=${ADDITIONAL_DEV_APT_ENV} \
    AIRFLOW_PYTHON_VERSION=${AIRFLOW_PYTHON_VERSION} \
    AIRFLOW_IMAGE_FLAVOR=${AIRFLOW_IMAGE_FLAVOR}

ENV RUSTUP_HOME="/usr/local/rustup"
ENV CARGO_HOME="/home/airflow/.cargo"
ENV PATH="${CARGO_HOME}/bin:${PATH}"

ARG INSTALL_MYSQL_CLIENT="true"
ARG INSTALL_MYSQL_CLIENT_TYPE="mariadb"
ARG INSTALL_MSSQL_CLIENT="true"
ARG INSTALL_POSTGRES_CLIENT="true"
ARG INSTALL_POSTGRES_CLIENT_SOURCE="hardened"

ENV INSTALL_MYSQL_CLIENT=${INSTALL_MYSQL_CLIENT} \
    INSTALL_MYSQL_CLIENT_TYPE=${INSTALL_MYSQL_CLIENT_TYPE} \
    INSTALL_MSSQL_CLIENT=${INSTALL_MSSQL_CLIENT} \
    INSTALL_POSTGRES_CLIENT=${INSTALL_POSTGRES_CLIENT} \
    INSTALL_POSTGRES_CLIENT_SOURCE=${INSTALL_POSTGRES_CLIENT_SOURCE}

# The database clients are part of the OS dependencies - install_os_dependencies.sh runs their
# scripts, and its marker covers them, so the pinned OS-dependencies images carry them too.
COPY --from=scripts install_os_dependencies.sh common.sh install_mysql.sh install_mssql.sh \
    install_postgres.sh /scripts/docker/
COPY --from=scripts /keys/ /scripts/docker/keys/
RUN bash /scripts/docker/install_os_dependencies.sh dev

FROM dev-os-deps as airflow-build-image

SHELL ["/bin/bash", "-o", "pipefail", "-o", "errexit", "-o", "nounset", "-o", "nolog", "-c"]

# In case system python is installed, setting LD_LIBRARY_PATH prevents any case the system python
# libraries will be accidentally used before the libraries of the base image's Python.
ENV LD_LIBRARY_PATH="/usr/python/lib"

COPY --from=scripts common.sh /scripts/docker/

ENV PATH=${PATH}:/opt/mssql-tools/bin

ARG AIRFLOW_IMAGE_TYPE
ARG AIRFLOW_HOME
ARG AIRFLOW_USER_HOME_DIR
ARG AIRFLOW_UID

RUN adduser --gecos "First Last,RoomNumber,WorkPhone,HomePhone" --disabled-password \
       --quiet "airflow" --uid "${AIRFLOW_UID}" --gid "0" --home "${AIRFLOW_USER_HOME_DIR}" && \
    mkdir -p ${AIRFLOW_HOME} && chown -R "airflow:0" "${AIRFLOW_USER_HOME_DIR}" ${AIRFLOW_HOME}

COPY --from=docker-context-files --chown=${AIRFLOW_UID}:0 / /docker-context-files

USER airflow

ARG AIRFLOW_EXTRAS
ARG ADDITIONAL_AIRFLOW_EXTRAS=""
# Allows to override constraints source
ARG CONSTRAINTS_GITHUB_REPOSITORY="apache/airflow"
ARG AIRFLOW_CONSTRAINTS_MODE="constraints"
ARG AIRFLOW_CONSTRAINTS_REFERENCE=""
ARG AIRFLOW_CONSTRAINTS_LOCATION=""
ARG DEFAULT_CONSTRAINTS_BRANCH="constraints-main"
# By default do not fallback to installation without constraints because it can hide problems with constraints
ARG AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION="false"

# By default PIP has progress bar but you can disable it.
ARG PIP_PROGRESS_BAR
# This is airflow version that is put in the label of the image build
ARG AIRFLOW_VERSION
# By default latest released version of airflow is installed (when empty) but this value can be overridden
# and we can install version according to specification (For example ==2.0.2 or <3.0.0).
ARG AIRFLOW_VERSION_SPECIFICATION
# Determines the way airflow is installed. By default we install airflow from PyPI `apache-airflow` package
ARG AIRFLOW_INSTALLATION_METHOD="apache-airflow"

ENV AIRFLOW_USER_HOME_DIR=${AIRFLOW_USER_HOME_DIR}

RUN if [[ -f /docker-context-files/pip.conf ]]; then \
        mkdir -p ${AIRFLOW_USER_HOME_DIR}/.config/pip; \
        cp /docker-context-files/pip.conf "${AIRFLOW_USER_HOME_DIR}/.config/pip/pip.conf"; \
    fi; \
    if [[ -f /docker-context-files/.piprc ]]; then \
        cp /docker-context-files/.piprc "${AIRFLOW_USER_HOME_DIR}/.piprc"; \
    fi

# Additional PIP flags passed to all pip install commands except reinstalling pip itself
ARG ADDITIONAL_PIP_INSTALL_FLAGS=""

ARG AIRFLOW_PIP_VERSION
ARG AIRFLOW_UV_VERSION
ARG AIRFLOW_USE_UV

ENV AIRFLOW_PIP_VERSION=${AIRFLOW_PIP_VERSION} \
    AIRFLOW_UV_VERSION=${AIRFLOW_UV_VERSION} \
    AIRFLOW_USE_UV=${AIRFLOW_USE_UV} \
    AIRFLOW_VERSION=${AIRFLOW_VERSION} \
    AIRFLOW_INSTALLATION_METHOD=${AIRFLOW_INSTALLATION_METHOD} \
    AIRFLOW_VERSION_SPECIFICATION=${AIRFLOW_VERSION_SPECIFICATION} \
    AIRFLOW_EXTRAS=${AIRFLOW_EXTRAS}${ADDITIONAL_AIRFLOW_EXTRAS:+,}${ADDITIONAL_AIRFLOW_EXTRAS} \
    CONSTRAINTS_GITHUB_REPOSITORY=${CONSTRAINTS_GITHUB_REPOSITORY} \
    AIRFLOW_CONSTRAINTS_MODE=${AIRFLOW_CONSTRAINTS_MODE} \
    AIRFLOW_CONSTRAINTS_REFERENCE=${AIRFLOW_CONSTRAINTS_REFERENCE} \
    AIRFLOW_CONSTRAINTS_LOCATION=${AIRFLOW_CONSTRAINTS_LOCATION} \
    AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION=${AIRFLOW_FALLBACK_NO_CONSTRAINTS_INSTALLATION} \
    DEFAULT_CONSTRAINTS_BRANCH=${DEFAULT_CONSTRAINTS_BRANCH} \
    PATH=${AIRFLOW_USER_HOME_DIR}/.local/bin:${PATH} \
    PIP_PROGRESS_BAR=${PIP_PROGRESS_BAR} \
    ADDITIONAL_PIP_INSTALL_FLAGS=${ADDITIONAL_PIP_INSTALL_FLAGS} \
    AIRFLOW_HOME=${AIRFLOW_HOME} \
    AIRFLOW_IMAGE_TYPE=${AIRFLOW_IMAGE_TYPE} \
    AIRFLOW_UID=${AIRFLOW_UID}

# Copy all scripts required for installation - changing any of those should lead to
# rebuilding from here
COPY --from=scripts common.sh install_packaging_tools.sh create_prod_venv.sh /scripts/docker/

# We can set this value to true in case we want to install .whl/.tar.gz packages placed in the
# docker-context-files folder. This can be done for both additional packages you want to install
# as well as Airflow and provider distributions (it will be automatically detected if airflow
# is installed from docker-context files rather than from PyPI)
ARG INSTALL_DISTRIBUTIONS_FROM_CONTEXT="false"

# By default PIP installs everything to ~/.local and it's also treated as VIRTUALENV
ENV VIRTUAL_ENV="${AIRFLOW_USER_HOME_DIR}/.local"
# The virtualenv must come before /usr/python/bin - same as in the main image. In hardened images
# /usr/python is /usr, so /usr/python/bin holds Debian's pip, whose Python also sees
# /usr/lib/python3/dist-packages. Installing with it treats packages there (for example wheel) as
# already satisfied, so they never land in the virtualenv and are missing from the final image.
ENV PATH="${AIRFLOW_USER_HOME_DIR}/.local/bin:/usr/python/bin:$PATH"
RUN bash /scripts/docker/install_packaging_tools.sh; bash /scripts/docker/create_prod_venv.sh

# Add extra python dependencies
ARG ADDITIONAL_PYTHON_DEPS=""

ENV ADDITIONAL_PYTHON_DEPS=${ADDITIONAL_PYTHON_DEPS} \
    INSTALL_DISTRIBUTIONS_FROM_CONTEXT=${INSTALL_DISTRIBUTIONS_FROM_CONTEXT}

WORKDIR ${AIRFLOW_HOME}

COPY --from=scripts install_airflow.py filter_ci_install_set.py create_prod_venv.sh get_distribution_specs.py \
     /scripts/docker/

# Useful for creating a cache id based on the underlying architecture, preventing the use of cached python packages from
# an incorrect architecture.
ARG TARGETARCH
# Value to be able to easily change cache id and therefore use a bare new cache
ARG DEPENDENCY_CACHE_EPOCH="11"

# hadolint ignore=SC2086, SC2010, DL3042
RUN --mount=type=cache,id=prod-$TARGETARCH-$DEPENDENCY_CACHE_EPOCH,target=/tmp/.cache/,uid=${AIRFLOW_UID} \
    if [[ ${INSTALL_DISTRIBUTIONS_FROM_CONTEXT} == "true" ]]; then \
        /usr/python/bin/python -I /scripts/docker/install_airflow.py docker-context-files; \
    fi; \
    if ! airflow version 2>/dev/null >/dev/null; then \
        /usr/python/bin/python -I /scripts/docker/install_airflow.py airflow; \
    fi; \
    if [[ -n "${ADDITIONAL_PYTHON_DEPS}" ]]; then \
        /usr/python/bin/python -I /scripts/docker/install_airflow.py additional-dependencies; \
    fi; \
    find "${AIRFLOW_USER_HOME_DIR}/.local/" -name '*.pyc' -print0 | xargs -0 rm -f || true ; \
    find "${AIRFLOW_USER_HOME_DIR}/.local/" -type d -name '__pycache__' -print0 | xargs -0 rm -rf || true ; \
    # make sure that all directories and files in .local are also group accessible
    find "${AIRFLOW_USER_HOME_DIR}/.local" -executable ! -type l -print0 | xargs --null chmod g+x; \
    find "${AIRFLOW_USER_HOME_DIR}/.local" ! -type l -print0 | xargs --null chmod g+rw

# In case there is a requirements.txt file in "docker-context-files" it will be installed
# during the build additionally to whatever has been installed so far. It is recommended that
# the requirements.txt contains only dependencies with == version specification
# hadolint ignore=DL3042
RUN --mount=type=cache,id=prod-$TARGETARCH-$DEPENDENCY_CACHE_EPOCH,target=/tmp/.cache/,uid=${AIRFLOW_UID} \
    if [[ -f /docker-context-files/requirements.txt ]]; then \
        pip install -r /docker-context-files/requirements.txt; \
        find "${AIRFLOW_USER_HOME_DIR}/.local/" -name '*.pyc' -print0 | xargs -0 rm -f || true ; \
        find "${AIRFLOW_USER_HOME_DIR}/.local/" -type d -name '__pycache__' -print0 | xargs -0 rm -rf || true ; \
        # make sure that all directories and files in .local are also group accessible
        find "${AIRFLOW_USER_HOME_DIR}/.local" -executable ! -type l -print0 | xargs --null chmod g+x; \
        find "${AIRFLOW_USER_HOME_DIR}/.local" ! -type l -print0 | xargs --null chmod g+rw; \
    fi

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

ARG RUNTIME_APT_DEPS=""
ARG ADDITIONAL_RUNTIME_APT_DEPS=""
ARG RUNTIME_APT_COMMAND="echo"
ARG ADDITIONAL_RUNTIME_APT_COMMAND=""
ARG ADDITIONAL_RUNTIME_APT_ENV=""
ARG INSTALL_MYSQL_CLIENT="true"
ARG INSTALL_MYSQL_CLIENT_TYPE="mariadb"
ARG INSTALL_MSSQL_CLIENT="true"
ARG INSTALL_POSTGRES_CLIENT="true"
ARG INSTALL_POSTGRES_CLIENT_SOURCE="hardened"
ARG AIRFLOW_INSTALLATION_METHOD="apache-airflow"
ARG AIRFLOW_IMAGE_FLAVOR

ENV RUNTIME_APT_DEPS=${RUNTIME_APT_DEPS} \
    ADDITIONAL_RUNTIME_APT_DEPS=${ADDITIONAL_RUNTIME_APT_DEPS} \
    RUNTIME_APT_COMMAND=${RUNTIME_APT_COMMAND} \
    ADDITIONAL_RUNTIME_APT_COMMAND=${ADDITIONAL_RUNTIME_APT_COMMAND} \
    INSTALL_MYSQL_CLIENT=${INSTALL_MYSQL_CLIENT} \
    INSTALL_MYSQL_CLIENT_TYPE=${INSTALL_MYSQL_CLIENT_TYPE} \
    INSTALL_MSSQL_CLIENT=${INSTALL_MSSQL_CLIENT} \
    INSTALL_POSTGRES_CLIENT=${INSTALL_POSTGRES_CLIENT} \
    INSTALL_POSTGRES_CLIENT_SOURCE=${INSTALL_POSTGRES_CLIENT_SOURCE} \
    GUNICORN_CMD_ARGS="--worker-tmp-dir /dev/shm" \
    AIRFLOW_INSTALLATION_METHOD=${AIRFLOW_INSTALLATION_METHOD} \
    AIRFLOW_IMAGE_FLAVOR=${AIRFLOW_IMAGE_FLAVOR}

# The database clients are part of the OS dependencies - install_os_dependencies.sh runs their
# scripts, and its marker covers them, so the pinned OS-dependencies images carry them too.
COPY --from=scripts install_os_dependencies.sh common.sh install_mysql.sh install_mssql.sh \
    install_postgres.sh /scripts/docker/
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

# Having the variable in final image allows to disable providers manager warnings when
# production image is prepared from sources rather than from package
ARG AIRFLOW_IMAGE_REPOSITORY
ARG AIRFLOW_IMAGE_README_URL
ARG AIRFLOW_USER_HOME_DIR
ARG AIRFLOW_HOME
ARG AIRFLOW_IMAGE_TYPE

# By default PIP installs everything to ~/.local
ENV PATH="${AIRFLOW_USER_HOME_DIR}/.local/bin:/usr/python/bin:${PATH}" \
    VIRTUAL_ENV="${AIRFLOW_USER_HOME_DIR}/.local" \
    AIRFLOW_UID=${AIRFLOW_UID} \
    AIRFLOW_USER_HOME_DIR=${AIRFLOW_USER_HOME_DIR} \
    AIRFLOW_HOME=${AIRFLOW_HOME} \
    AIRFLOW_IMAGE_TYPE=${AIRFLOW_IMAGE_TYPE}

COPY --from=scripts common.sh /scripts/docker/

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
ARG AIRFLOW_USE_UV
ARG AIRFLOW_PYTHON_VERSION

# See https://airflow.apache.org/docs/docker-stack/entrypoint.html#signal-propagation
# to learn more about the way how signals are handled by the image
# Also set airflow as nice PROMPT message.
ENV DUMB_INIT_SETSID="1" \
    PS1="(airflow)" \
    AIRFLOW_VERSION=${AIRFLOW_VERSION} \
    AIRFLOW_PYTHON_VERSION=${AIRFLOW_PYTHON_VERSION} \
    AIRFLOW__CORE__LOAD_EXAMPLES="false" \
    PATH="/root/bin:${PATH}" \
    AIRFLOW_PIP_VERSION=${AIRFLOW_PIP_VERSION} \
    AIRFLOW_UV_VERSION=${AIRFLOW_UV_VERSION} \
    AIRFLOW_USE_UV=${AIRFLOW_USE_UV}

# Add protection against running pip as root user
RUN mkdir -pv /root/bin
COPY --from=scripts pip /root/bin/pip
RUN chmod u+x /root/bin/pip

WORKDIR ${AIRFLOW_HOME}

EXPOSE 8080

USER ${AIRFLOW_UID}

# Those should be set and used as late as possible as any change in commit/build otherwise invalidates the
# layers right after
ARG BUILD_ID
ARG COMMIT_SHA
ARG AIRFLOW_IMAGE_REPOSITORY
ARG AIRFLOW_IMAGE_DATE_CREATED

ENV BUILD_ID=${BUILD_ID} COMMIT_SHA=${COMMIT_SHA}

LABEL org.apache.airflow.distro="debian" \
  org.apache.airflow.module="airflow" \
  org.apache.airflow.component="airflow" \
  org.apache.airflow.image="airflow" \
  org.apache.airflow.version="${AIRFLOW_VERSION}" \
  org.apache.airflow.python.version="${AIRFLOW_PYTHON_VERSION}" \
  org.apache.airflow.image.flavor="${AIRFLOW_IMAGE_FLAVOR}" \
  org.apache.airflow.uid="${AIRFLOW_UID}" \
  org.apache.airflow.main-image.build-id="${BUILD_ID}" \
  org.apache.airflow.main-image.commit-sha="${COMMIT_SHA}" \
  org.opencontainers.image.source="${AIRFLOW_IMAGE_REPOSITORY}" \
  org.opencontainers.image.created=${AIRFLOW_IMAGE_DATE_CREATED} \
  org.opencontainers.image.authors="dev@airflow.apache.org" \
  org.opencontainers.image.url="https://airflow.apache.org" \
  org.opencontainers.image.documentation="https://airflow.apache.org/docs/docker-stack/index.html" \
  org.opencontainers.image.version="${AIRFLOW_VERSION}" \
  org.opencontainers.image.revision="${COMMIT_SHA}" \
  org.opencontainers.image.vendor="Apache Software Foundation" \
  org.opencontainers.image.licenses="Apache-2.0" \
  org.opencontainers.image.ref.name="airflow" \
  org.opencontainers.image.title="Production Airflow Image" \
  org.opencontainers.image.description="Reference, production-ready Apache Airflow image"

ENTRYPOINT ["/usr/bin/dumb-init", "--", "/entrypoint"]
CMD []
