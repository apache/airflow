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

# Shared by the runtime-verification scripts; sourced, not run.

# The Breeze shim must not reload settings after ownership validation.
export UV_NO_ENV_FILE=true
unset UV_ENV_FILE

die() {
    echo "ERROR: $*" >&2
    exit 1
}

require_run() {
    local run="${1:-}"
    [[ "${run}" =~ ^[a-z0-9][a-z0-9-]*$ ]] || die "pass a run name of lowercase letters, digits and dashes"
}

set_checkout() {
    CHECKOUT="$(git rev-parse --show-toplevel)" || die "run this from inside the checkout under test"
    CHECKOUT="$(cd "${CHECKOUT}" && pwd -P)"
}

get_project_prefix() {
    printf 'verify-%.12s-' "$(printf '%s' "${CHECKOUT}/$1" | git -C "${CHECKOUT}" hash-object --stdin)"
}

get_status_file() {
    printf '%s/%s-%s\n' "${2:-${RUN_DIR}}" "$1" "${PROJECT}"
}

get_pycache_prefix() {
    printf '/tmp/airflow-verify-%s\n' "${PROJECT}"
}

require_clean_breeze_configuration() {
    local file
    for file in environment_variables.env init.sh; do
        [[ ! -f "${CHECKOUT}/files/airflow-breeze-config/${file}" ]] \
            || die "runtime verification cannot use custom Breeze configuration: ${file}"
    done
    [[ -z "${BREEZE_INIT_COMMAND:-}" ]] || die "unset BREEZE_INIT_COMMAND for runtime verification"
    [[ -z "${INIT_SCRIPT_FILE:-}" ]] || die "unset INIT_SCRIPT_FILE for runtime verification"
}

require_live_mode() {
    case "${DRY_RUN:-false}" in
        false | 0 | no | off | "") ;;
        *) die "unset DRY_RUN: runtime verification must execute its commands" ;;
    esac
}

get_docker_daemon() {
    local daemon
    daemon="$(docker info --format '{{.ID}}')" || die "cannot identify the Docker daemon"
    [[ -n "${daemon}" ]] || die "Docker returned no daemon ID"
    printf '%s\n' "${daemon}"
}

pin_docker_endpoint() {
    if [[ -n "${DOCKER_HOST:-}" && -z "${DOCKER_CONTEXT:-}" ]]; then
        DOCKER_ENDPOINT="${DOCKER_HOST}"
    else
        DOCKER_CONTEXT="$(docker context show)" || die "cannot identify the Docker context"
        [[ -n "${DOCKER_CONTEXT}" ]] || die "Docker returned no context"
        export DOCKER_CONTEXT
        DOCKER_ENDPOINT="$(docker context inspect "${DOCKER_CONTEXT}" --format '{{.Endpoints.docker.Host}}')" \
            || die "cannot inspect Docker context ${DOCKER_CONTEXT}"
    fi
    [[ -n "${DOCKER_ENDPOINT}" ]] || die "Docker returned no endpoint"
    [[ "${DOCKER_ENDPOINT}" == unix:///* ]] || die "runtime verification requires a local Docker Unix socket"
    export DOCKER_HOST="${DOCKER_ENDPOINT}"
    unset DOCKER_CONTEXT
}

load_instance() {
    require_run "$1"
    set_checkout
    RUN_DIR="${CHECKOUT}/files/verify/$1"
    read_instance "$1" "${2:-}" "${RUN_DIR}"
}

read_instance() {
    local key value owner="" run="" daemon="" state_dir="$3"
    [[ ! -f "${state_dir}/stopped.env" ]] || die "${RUN_DIR} is already stopped: use a new run name"
    [[ -f "${state_dir}/instance.env" ]] || die "no instance.env in ${RUN_DIR}: start the run with start.sh first"
    PROJECT=""
    while IFS='=' read -r key value || [[ -n "${key}${value}" ]]; do
        case "${key}" in
            RUN) run="${value}" ;;
            OWNER_CHECKOUT) owner="${value}" ;;
            DOCKER_DAEMON) daemon="${value}" ;;
            PROJECT) PROJECT="${value}" ;;
            BACKEND | PYTHON) ;;
            *) die "invalid instance.env in ${RUN_DIR}" ;;
        esac
    done < "${state_dir}/instance.env"
    [[ -n "${owner}" ]] || die "instance.env has no checkout ownership: inspect its project before manual cleanup"
    [[ "${owner}" == "${CHECKOUT}" && "${run}" == "$1" ]] || die "instance belongs to another checkout or run"
    local prefix
    prefix="$(get_project_prefix "$1")"
    [[ "${PROJECT}" == "${prefix}"* && "${PROJECT#"${prefix}"}" =~ ^[a-f0-9]{32}$ ]] \
        || die "invalid project in ${RUN_DIR}/instance.env"
    pin_docker_endpoint
    [[ -n "${daemon}" && "${daemon}" == "$(get_docker_daemon)" ]] || die "instance belongs to another Docker daemon"
    [[ "$2" == cleanup || ! -f "$(get_status_file failed "${state_dir}")" ]] || die "start failed: use stop.sh to clean up this run"
}

check_container_checkout() {
    local container="$1" source_dir expected actual
    source_dir="$(docker inspect "${container}" \
        --format '{{range .Mounts}}{{if eq .Destination "/opt/airflow/airflow-core"}}{{.Source}}{{end}}{{end}}')" \
        || die "cannot inspect ${container}"
    expected="${CHECKOUT}/airflow-core"
    if [[ -z "${source_dir}" ]]; then
        source_dir="$(docker inspect "${container}" \
            --format '{{range .Mounts}}{{if eq .Destination "/opt/airflow"}}{{.Source}}{{end}}{{end}}')" \
            || die "cannot inspect ${container}"
        expected="${CHECKOUT}"
    fi
    [[ -n "${source_dir}" ]] || die "${container} mounts no airflow-core: it runs the sources of its image"
    # Docker Desktop on macOS reports host paths with a /host_mnt prefix.
    source_dir="${source_dir#/host_mnt}"
    expected="$(cd "${expected}" && pwd -P)"
    actual="$(cd "${source_dir}" 2>/dev/null && pwd -P || echo "${source_dir}")"
    [[ "${actual}" == "${expected}" ]] || die "${container} mounts ${source_dir}, not ${expected}"
}

check_project_checkout() {
    local containers container
    containers="$(docker ps -a --filter "label=com.docker.compose.project=${PROJECT}" \
        --filter label=com.docker.compose.service=airflow --format '{{.ID}}')" || die "cannot inspect ${PROJECT}"
    while IFS= read -r container; do
        [[ -z "${container}" ]] || check_container_checkout "${container}"
    done <<< "${containers}"
}

get_running_airflow_containers() {
    docker ps --no-trunc --filter "label=com.docker.compose.project=${PROJECT}" \
        --filter label=com.docker.compose.service=airflow --format '{{.ID}}'
}

airflow_container() {
    local container
    container="$(get_running_airflow_containers | head -n 1)" || return 1
    [[ -n "${container}" ]] || return 1
    check_container_checkout "${container}"
    echo "${container}"
}

# Docker picks the host ports of an instance, so the port of the API server is read from the container.
web_port() {
    local container="${1:-}" address
    [[ -n "${container}" ]] || container="$(airflow_container)"
    [[ -n "${container}" ]] || return 1
    address="$(docker port "${container}" 8080/tcp)" || return 1
    [[ "${address}" =~ ^127\.0\.0\.1:([0-9]+)$ ]] \
        || die "${container} must publish a single IPv4 loopback binding for port 8080"
    printf '%s\n' "${BASH_REMATCH[1]}"
}

api_curl() {
    curl -q --noproxy '*' -s --connect-timeout 5 --max-time 10 "$@"
}

require_python3() {
    command -v python3 > /dev/null || die "python3 is needed by runtime verification"
}

# Print the value at a dotted path of the JSON document on stdin, or nothing when it is not there.
json_field() {
    python3 -I -c '
import json, sys

value = json.load(sys.stdin)
for key in sys.argv[1].split("."):
    value = value.get(key) if isinstance(value, dict) else None
print("" if value is None else value)
' "$1" 2> /dev/null || true
}
