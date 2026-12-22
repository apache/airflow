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
from __future__ import annotations

import os
from datetime import datetime

from airflow.sdk import DAG, task

# Read when the Dag is parsed, so the size of a run cannot come from its conf: the scenario seeds the task
# instances that the run creates.
TASK_COUNT = int(os.environ.get("PERF_TEST__IN_FLIGHT_TASK_COUNT", "50"))


@task
def wait() -> None:
    """Do nothing."""
    # Never runs: the scenario sets every task instance of this Dag to deferred, with no trigger behind it.


with DAG(
    dag_id="perf_in_flight_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 0},
    tags=["perf"],
):
    # Independent tasks: while all are in flight, no task instance of the run waits for another.
    for index in range(TASK_COUNT):
        wait.override(task_id=f"wait_{index}")()
