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
Chains of no-op Python tasks: each task waits for the one before it, so a run is as fast as the scheduler hands
the next task to a worker after the previous one finished.

The shape is fixed at parse time, since the workers parse this file too to run its tasks: edit the two
numbers below to change it.
"""

from __future__ import annotations

from airflow.sdk import DAG, chain, task

CHAIN_COUNT = 2
CHAIN_LENGTH = 10


@task
def step() -> None:
    """Do nothing."""
    # Empty on purpose: any work here would measure the workers, not the scheduler.


with DAG(
    dag_id="perf_chains_dag",
    default_args={"retries": 0},
    tags=["perf"],
) as dag:
    for chain_index in range(1, CHAIN_COUNT + 1):
        chain(
            *(
                step.override(task_id=f"chain_{chain_index}_step_{step_index}")()
                for step_index in range(1, CHAIN_LENGTH + 1)
            )
        )
