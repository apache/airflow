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

# Check that the instance of a run publishes its web port and mounts airflow-core of this checkout.
# Usage: check-checkout.sh <run>
# Prints the container name and the web port; exit 1 when the port is not published or the mounted
# sources do not match.
set -euo pipefail

# shellcheck source=.agents/skills/airflow-runtime-verification/scripts/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
load_instance "${1:-}"

container="$(airflow_container)"
[[ -n "${container}" ]] || die "no running airflow container in compose project ${PROJECT}"
port="$(web_port)" || die "${container} does not publish port 8080"

mount_source() {
    docker inspect "${container}" \
        --format "{{range .Mounts}}{{if eq .Destination \"$1\"}}{{.Source}}{{end}}{{end}}"
}

source_dir="$(mount_source /opt/airflow/airflow-core)"
expected="${CHECKOUT}/airflow-core"
if [[ -z "${source_dir}" ]]; then
    source_dir="$(mount_source /opt/airflow)"
    expected="${CHECKOUT}"
fi
[[ -n "${source_dir}" ]] || die "${container} mounts no airflow-core: it runs the sources of its image"
# Docker Desktop on macOS reports host paths with a /host_mnt prefix.
source_dir="${source_dir#/host_mnt}"
expected="$(cd "${expected}" && pwd -P)"
actual="$(cd "${source_dir}" 2>/dev/null && pwd -P || echo "${source_dir}")"
[[ "${actual}" == "${expected}" ]] || die "${container} mounts ${source_dir}, not ${expected}"

echo "container=${container}"
echo "web_port=${port}"
echo "sources=${expected}"
