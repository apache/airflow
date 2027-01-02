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

# SPDX-License-Identifier: Apache-2.0

# Usage: exec.sh <run> -- <bash arguments, e.g. -c 'airflow dags list'>
set -euo pipefail

# shellcheck source=.agents/skills/airflow-runtime-verification/scripts/_common.sh
source "$(dirname "${BASH_SOURCE[0]}")/_common.sh"
require_live_mode
load_instance "${1:-}"
require_clean_breeze_configuration
shift
[[ "${1:-}" == -- ]] || die "expected -- before the bash arguments"
shift
check_project_checkout
container="$(get_running_airflow_containers)" || die "cannot inspect compose project ${PROJECT}"
[[ -n "${container}" ]] || die "no running airflow container in compose project ${PROJECT}"
[[ "${container}" != *$'\n'* ]] || die "multiple running airflow containers in compose project ${PROJECT}"
check_container_checkout "${container}"
cd "${CHECKOUT}"
flags=(-i)
if [[ -t 0 && -t 1 ]]; then
    flags=(-it)
fi
# A second Compose lookup could select a different container.
exec docker exec "${flags[@]}" --env "PYTHONPYCACHEPREFIX=$(get_pycache_prefix)" \
    "${container}" /opt/airflow/scripts/docker/entrypoint_exec.sh "$@"
