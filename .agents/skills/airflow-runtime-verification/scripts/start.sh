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

# Start an isolated "airflow standalone" for one verification run and keep it in the foreground.
# Usage: start.sh <run> [--backend postgres|mysql|sqlite] [--python <version>] [--require-login]
# Run it as a background command; it ends when stop.sh removes the instance.
# With --require-login not every user is an administrator, so a request needs a token.
set -euo pipefail

# shellcheck source=.agents/skills/airflow-runtime-verification/scripts/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

RUN="${1:-}"
require_run "${RUN}"
require_live_mode
[[ -z "${MAX_TIME:-}" ]] || die "unset MAX_TIME: it replaces the container command"
[[ -z "${USE_AIRFLOW_VERSION:-}" ]] || die "unset USE_AIRFLOW_VERSION: verification requires checkout sources"
case "${SKIP_ENVIRONMENT_INITIALIZATION:-false}" in
    false | 0 | no | off | "") ;;
    *) die "unset SKIP_ENVIRONMENT_INITIALIZATION: verification requires the Breeze environment" ;;
esac
case "${START_API_SERVER_WITH_EXAMPLES:-false}" in
    false | 0 | no | off | "") ;;
    *) die "unset START_API_SERVER_WITH_EXAMPLES: verification starts its own API server" ;;
esac
shift
BACKEND="postgres"
PYTHON="3.11"
AUTH_ENV="AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=True"
while [[ $# -gt 0 ]]; do
    case "$1" in
        --backend) [[ $# -ge 2 ]] || die "$1 needs a value"; BACKEND="$2"; shift 2 ;;
        --python) [[ $# -ge 2 ]] || die "$1 needs a value"; PYTHON="$2"; shift 2 ;;
        --require-login) AUTH_ENV=""; shift ;;
        *) die "unknown option $1" ;;
    esac
done
[[ "${PYTHON}" =~ ^3\.[0-9]+$ ]] || die "python must be a version such as 3.11"
case "${BACKEND}" in
    postgres | mysql | sqlite) ;;
    *) die "backend must be postgres, mysql or sqlite" ;;
esac

set_checkout
require_clean_breeze_configuration
require_python3
# Breeze runs its default Python instead of a version it does not support, and saves that choice.
uv run -q --locked --project "${CHECKOUT}/dev/breeze" python -I -c '
import sys
from airflow_breeze.global_constants import ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS as allowed
if sys.argv[1] not in allowed:
    sys.exit("ERROR: Breeze supports Python " + ", ".join(allowed) + ", not " + sys.argv[1])
' "${PYTHON}" || exit 1
pin_docker_endpoint
DOCKER_DAEMON="$(get_docker_daemon)"
RUN_DIR="${CHECKOUT}/files/verify/${RUN}"
mkdir -p "${CHECKOUT}/files/verify"
mkdir "${RUN_DIR}" || die "${RUN_DIR} exists: use a new run name for every start"
mkdir "${RUN_DIR}/dags"

# A configured bundle with its own path would ignore the run's Dag folder.
cat > "${RUN_DIR}/airflow.env" <<ENV
export AIRFLOW__CORE__DAGS_FOLDER=/files/verify/${RUN}/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[{"name":"dags-folder","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{}}]'
ENV

has_project_state() {
    [[ -f "${RUN_DIR}/instance.env" ]] && grep -Fxq "PROJECT=${PROJECT:-}" "${RUN_DIR}/instance.env"
}

record_start_exit() {
    local status=$?
    # A started instance exiting while stop holds the lock is undergoing teardown.
    if [[ ${status} -ne 0 ]] && has_project_state \
        && [[ ! -f "${STARTED_FILE}" || ! -d "${RUN_DIR}/.stopping" ]]; then
        printf '%s\n' "${status}" > "${FAILED_FILE}"
    fi
}

cancel_start() {
    local status="$1" running
    trap '' HUP INT TERM
    running="$(jobs -pr)"
    if [[ -n "${running}" ]]; then
        # A surviving provisioning child could create resources after stop retires the state.
        kill -KILL -- "-${running}" 2>/dev/null || true
        wait "${running}" || true
    fi
    exit "${status}"
}

trap record_start_exit EXIT
trap 'cancel_start 129' HUP
trap 'cancel_start 130' INT
trap 'cancel_start 143' TERM

PROJECT="$(get_project_prefix "${RUN}")$(python3 -I -c 'import uuid; print(uuid.uuid4().hex)')"
STARTED_FILE="$(get_status_file started)"
FAILED_FILE="$(get_status_file failed)"

cat > "${RUN_DIR}/instance.env.tmp" <<ENV
RUN=${RUN}
OWNER_CHECKOUT=${CHECKOUT}
DOCKER_DAEMON=${DOCKER_DAEMON}
PROJECT=${PROJECT}
BACKEND=${BACKEND}
PYTHON=${PYTHON}
ENV
mv "${RUN_DIR}/instance.env.tmp" "${RUN_DIR}/instance.env"
cat "${RUN_DIR}/instance.env"

cd "${CHECKOUT}"
# Host port 0 makes Docker pick a free port, so two runs never get the same one. The other
# scripts read the port from the container.
export ANSWER=no SKIP_SAVING_CHOICES=true WEB_HOST_PORT=127.0.0.1:0 SSH_PORT=127.0.0.1:0 \
    FLOWER_HOST_PORT=127.0.0.1:0 POSTGRES_HOST_PORT=127.0.0.1:0 MYSQL_HOST_PORT=127.0.0.1:0
# Keep provisioning and its children in a process group owned by this start.
set -m
breeze shell --project-name "${PROJECT}" --backend "${BACKEND}" --python "${PYTHON}" \
    --docker-host "${DOCKER_ENDPOINT}" \
    --mount-sources selected --auth-manager SimpleAuthManager \
    --quiet "source /files/verify/${RUN}/airflow.env && touch /files/verify/${RUN}/started-${PROJECT} && exec env PYTHONPYCACHEPREFIX=$(get_pycache_prefix) ${AUTH_ENV} airflow standalone" \
    > "${RUN_DIR}/standalone.log" 2>&1 < /dev/null &
launcher_pid=$!
set +m
status=0
wait "${launcher_pid}" || status=$?
trap - HUP INT TERM
if [[ ${status} -eq 0 ]] && has_project_state; then
    if [[ ! -f "${STARTED_FILE}" ]]; then
        status=1
    elif [[ ! -d "${RUN_DIR}/.stopping" ]] && ! airflow_container > /dev/null; then
        status=1
    fi
    if [[ ${status} -ne 0 ]]; then
        echo "ERROR: no running Airflow instance; see ${RUN_DIR}/standalone.log" >&2
    fi
fi
exit "${status}"
