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

# Remove the instance of one run. Never touches the default Breeze environment of the checkout.
# Usage: stop.sh <run>
set -euo pipefail

# shellcheck source=.agents/skills/airflow-runtime-verification/scripts/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
require_live_mode
load_instance "${1:-}" cleanup
INITIAL_PROJECT="${PROJECT}"
# Relative state operations stay in this directory if its path is replaced.
cd "${RUN_DIR}"
mkdir ./.stopping || die "${RUN_DIR}/.stopping exists: inspect whether another stop is running before retrying"
trap 'rmdir ./.stopping' EXIT
# A trapped signal waits for Breeze, keeping the lock until cleanup ends.
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM
read_instance "$1" cleanup .
[[ "${PROJECT}" == "${INITIAL_PROJECT}" ]] || die "verification project changed during stop"
[[ -f "$(get_status_file started .)" || -f "$(get_status_file failed .)" ]] \
    || die "startup is still provisioning: wait for the container command or start.sh to exit, then retry stop"
check_project_checkout

(
    cd "${CHECKOUT}"
    breeze down --project-name "${PROJECT}" --cleanup-build-cache
)
mv ./instance.env ./stopped.env
echo "removed ${PROJECT}; evidence stays in $(pwd -P)"
