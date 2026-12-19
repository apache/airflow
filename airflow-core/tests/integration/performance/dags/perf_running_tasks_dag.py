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
The Dag the running task load's task instances belong to. Its tasks never run.

``running_tasks.seed_task_instances`` copies the one task instance of a run of this Dag into as many RUNNING
(and finished) ones as the test asks for. The Dag stays paused, so the scheduler never examines the run, but
the scheduler's heartbeat-timeout check still scans those rows, as it would for real long-running tasks.
"""

from __future__ import annotations

from datetime import datetime

from airflow.sdk import DAG, task


@task
def hold() -> None:
    """Never runs: the test seeds its task instances in the RUNNING state."""


with DAG(
    dag_id="perf_running_tasks_dag",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 0},
    tags=["perf"],
):
    hold()
