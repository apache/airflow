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
# Run it as a background command; it ends when stop.sh removes the instance (exit code 143).
# With --require-login not every user is an administrator, so a request needs a token.
set -euo pipefail

# shellcheck source=.agents/skills/airflow-runtime-verification/scripts/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"

RUN="${1:-}"
require_run "${RUN}"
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
# instance.env is sourced by the other scripts, so only plain values go into it.
[[ "${PYTHON}" =~ ^3\.[0-9]+$ ]] || die "python must be a version such as 3.11"
case "${BACKEND}" in
    postgres | mysql | sqlite) ;;
    *) die "backend must be postgres, mysql or sqlite" ;;
esac

CHECKOUT="$(git rev-parse --show-toplevel)" || die "run this from inside the checkout under test"
# Breeze runs its default Python instead of a version it does not support, and saves that choice.
uv run -q --locked --project "${CHECKOUT}/dev/breeze" python -I -c '
import sys
from airflow_breeze.global_constants import ALLOWED_PYTHON_MAJOR_MINOR_VERSIONS as allowed
if sys.argv[1] not in allowed:
    sys.exit("ERROR: Breeze supports Python " + ", ".join(allowed) + ", not " + sys.argv[1])
' "${PYTHON}" || exit 1
RUN_DIR="${CHECKOUT}/files/verify/${RUN}"
[[ -e "${RUN_DIR}" ]] && die "${RUN_DIR} exists: use a new run name for every start"
mkdir -p "${RUN_DIR}/dags"

# A configured bundle with its own path would ignore the run's Dag folder.
cat > "${RUN_DIR}/airflow.env" <<ENV
export AIRFLOW__CORE__DAGS_FOLDER=/files/verify/${RUN}/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST='[{"name":"dags-folder","classpath":"airflow.dag_processing.bundles.local.LocalDagBundle","kwargs":{}}]'
ENV

cat > "${RUN_DIR}/instance.env" <<ENV
RUN=${RUN}
PROJECT=verify-${RUN}
BACKEND=${BACKEND}
PYTHON=${PYTHON}
ENV
cat "${RUN_DIR}/instance.env"

cd "${CHECKOUT}"
# Host port 0 makes Docker pick a free port, so two runs never get the same one. The other
# scripts read the port from the container.
export ANSWER=no SKIP_SAVING_CHOICES=true WEB_HOST_PORT=127.0.0.1:0 SSH_PORT=127.0.0.1:0 \
    FLOWER_HOST_PORT=127.0.0.1:0 POSTGRES_HOST_PORT=127.0.0.1:0 MYSQL_HOST_PORT=127.0.0.1:0
exec breeze shell --project-name "verify-${RUN}" --backend "${BACKEND}" --python "${PYTHON}" \
    --auth-manager SimpleAuthManager --quiet \
    "source /files/verify/${RUN}/airflow.env && ${AUTH_ENV} airflow standalone" \
    > "${RUN_DIR}/standalone.log" 2>&1 < /dev/null
