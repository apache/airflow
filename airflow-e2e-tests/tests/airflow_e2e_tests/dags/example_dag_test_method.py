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
"""Paused Dag that records which host ``dag.test`` ran its task on."""

from __future__ import annotations

import socket
import sys
from typing import cast

import pendulum

from airflow.sdk import DAG, task

with DAG(
    dag_id="example_dag_test_method",
    schedule=None,
    catchup=False,
    is_paused_upon_creation=True,
) as dag:

    @task
    def record_hostname():
        return socket.gethostname()

    record_hostname()


if __name__ == "__main__":
    # parse() is typed as a date/time/duration union. The test always passes a datetime.
    dag.test(
        logical_date=cast("pendulum.DateTime", pendulum.parse(sys.argv[1])),
        use_executor="--use-executor" in sys.argv,
    )
