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
from datetime import datetime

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
    positional = [arg for arg in sys.argv[1:] if not arg.startswith("-")]
    logical_date = pendulum.parse(positional[0]) if positional else None
    if logical_date is not None and not isinstance(logical_date, datetime):
        raise SystemExit(f"Expected a datetime logical date, got {logical_date!r}")
    dag.test(logical_date=logical_date, use_executor="--use-executor" in sys.argv)
