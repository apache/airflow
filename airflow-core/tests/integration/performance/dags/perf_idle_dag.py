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
"""
Dag runs that stay running with nothing to do, like the runs of a busy deployment that wait on a sensor or a pool.

Its one task is in ``IDLE_POOL``, which the test creates with no slots, so the task never runs and the run
never finishes. The scheduler still examines these runs in turn with the others, a fixed number per loop.
"""

from __future__ import annotations

from airflow.sdk import DAG, task

IDLE_POOL = "perf_idle"


@task(pool=IDLE_POOL)
def wait() -> None:
    """Never runs: its pool has no slots."""


with DAG(
    dag_id="perf_idle_dag",
    default_args={"retries": 0},
    tags=["perf"],
):
    wait()
