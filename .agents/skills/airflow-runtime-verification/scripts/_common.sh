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

die() {
    echo "ERROR: $*" >&2
    exit 1
}

require_run() {
    local run="${1:-}"
    [[ "${run}" =~ ^[a-z0-9][a-z0-9-]*$ ]] || die "pass a run name of lowercase letters, digits and dashes"
}

load_instance() {
    require_run "$1"
    CHECKOUT="$(git rev-parse --show-toplevel)" || die "run this from inside the checkout under test"
    RUN_DIR="${CHECKOUT}/files/verify/$1"
    [[ -f "${RUN_DIR}/instance.env" ]] || die "no instance.env in ${RUN_DIR}: start the run with start.sh first"
    # shellcheck source=/dev/null
    source "${RUN_DIR}/instance.env"
}

airflow_container() {
    docker ps --filter "label=com.docker.compose.project=${PROJECT}" \
        --filter label=com.docker.compose.service=airflow --format '{{.Names}}' | head -n 1
}

# Docker picks the host ports of an instance, so the port of the API server is read from the container.
web_port() {
    local container
    container="$(airflow_container)"
    [[ -n "${container}" ]] || return 1
    docker port "${container}" 8080/tcp | head -n 1 | sed 's/.*://'
}

api_curl() {
    curl -s --connect-timeout 5 --max-time 10 "$@"
}

require_python3() {
    command -v python3 > /dev/null || die "python3 is needed to read the responses of the API server"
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
