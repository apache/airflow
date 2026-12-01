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

# Wait until the metadatabase, scheduler, triggerer and Dag processor all report healthy.
# Usage: wait-healthy.sh <run> [timeout_seconds, default 300]
# Prints the address of the API server and exits 0 when healthy; 1 on timeout, after printing the
# end of standalone.log.
set -euo pipefail

# shellcheck source=.agents/skills/airflow-runtime-verification/scripts/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
load_instance "${1:-}"
require_python3
TIMEOUT="${2:-300}"

all_healthy() {
    local health="$1" component
    for component in metadatabase scheduler triggerer dag_processor; do
        [[ "$(json_field "${component}.status" <<< "${health}")" == "healthy" ]] || return 1
    done
}

deadline=$((SECONDS + TIMEOUT))
while [[ ${SECONDS} -lt ${deadline} ]]; do
    port="$(web_port || true)"
    if [[ -n "${port}" ]] \
        && all_healthy "$(api_curl -f "http://localhost:${port}/api/v2/monitor/health" || true)"; then
        echo "healthy: http://localhost:${port}"
        exit 0
    fi
    sleep 5
done
echo "not healthy after ${TIMEOUT}s; end of ${RUN_DIR}/standalone.log:" >&2
tail -n 40 "${RUN_DIR}/standalone.log" >&2
exit 1
