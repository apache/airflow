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

# Wait for a Dag to be parsed, unpause it, trigger a run through the REST API and wait for the result.
# Usage: trigger-dag.sh <run> <dag_id> [conf_json, default {}]
# Prints dag_run_id=... and state=...; exit 0 on success, 2 when the run failed, 1 on any other error.
set -euo pipefail

# shellcheck source=.agents/skills/airflow-runtime-verification/scripts/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
load_instance "${1:-}"
check_project_checkout
RUN_NAME="$1"
INITIAL_PROJECT="${PROJECT}"
INITIAL_CONTAINER="$(airflow_container)" || die "no running airflow container in compose project ${PROJECT}"
require_python3
DAG_ID="${2:-}"
[[ -n "${DAG_ID}" ]] || die "pass the dag_id"
CONF="${3:-}"
[[ -n "${CONF}" ]] || CONF="{}"
WEB_PORT="$(web_port "${INITIAL_CONTAINER}")" || die "no web port in compose project ${PROJECT}"
API="http://127.0.0.1:${WEB_PORT}/api/v2"

check_trigger_instance() {
    local container port
    load_instance "${RUN_NAME}"
    [[ "${PROJECT}" == "${INITIAL_PROJECT}" ]] || die "verification project changed during trigger"
    check_project_checkout
    container="$(airflow_container)" || die "verification container stopped during trigger"
    port="$(web_port "${container}")" || die "verification web port disappeared during trigger"
    [[ "${container}" == "${INITIAL_CONTAINER}" && "${port}" == "${WEB_PORT}" ]] \
        || die "verification container or port changed during trigger"
}

deadline=$((SECONDS + 60))
while true; do
    check_trigger_instance
    code=$(api_curl -o /dev/null -w '%{http_code}' "${API}/dags/${DAG_ID}" || true)
    [[ "${code}" != "200" ]] || break
    [[ "${code}" != "401" ]] || die "the API asks for a token: this script works only on an instance started without --require-login"
    if [[ ${SECONDS} -ge ${deadline} ]]; then
        echo "${DAG_ID} not parsed after 60s; import errors:" >&2
        api_curl "${API}/importErrors" >&2 || true
        exit 1
    fi
    sleep 5
done

check_trigger_instance
api_curl -f -o /dev/null -X PATCH -H 'Content-Type: application/json' \
    "${API}/dags/${DAG_ID}" -d '{"is_paused": false}' || die "could not unpause ${DAG_ID}"
check_trigger_instance
response=$(api_curl -X POST -H 'Content-Type: application/json' \
    "${API}/dags/${DAG_ID}/dagRuns" -d "{\"logical_date\": null, \"conf\": ${CONF}}" || true)
run_id=$(json_field dag_run_id <<< "${response}")
[[ -n "${run_id}" ]] || die "trigger failed: ${response}"
echo "dag_run_id=${run_id}"

deadline=$((SECONDS + 600))
while [[ ${SECONDS} -lt ${deadline} ]]; do
    check_trigger_instance
    state=$(api_curl "${API}/dags/${DAG_ID}/dagRuns/${run_id}" | json_field state || true)
    case "${state}" in
        success) echo "state=success"; exit 0 ;;
        failed) echo "state=failed"; exit 2 ;;
    esac
    sleep 5
done
die "run ${run_id} still ${state:-unknown} after 600s"
