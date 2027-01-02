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

import json
from pathlib import Path

from airflow.sdk import DAG, result, task
from airflow.serialization.serialized_objects import DagSerialization


def serialize_result_dag(dag_id: str = "results", **task_args) -> dict:
    """Serialize a Dag whose only task, ``total``, is a Dag result; ``task_args`` go to its ``@task``."""

    @result
    @task(**task_args)
    def total():
        return 1

    with DAG(dag_id, schedule=None) as dag:
        total()
    return DagSerialization.to_dict(dag)


def set_task_field(data: dict, task_id: str, key: str, value) -> None:
    """Set ``key`` on the task ``task_id`` of the serialized Dag ``data``."""
    task = next(task for task in data["dag"]["tasks"] if task["__var"]["task_id"] == task_id)
    task["__var"][key] = value


def read_go_dag(dag_id: str, *, result_task_id: str | None = None) -> dict:
    """Read a conformance Dag the Go SDK serialized, with ``result_task_id`` marked as a Dag result."""
    recorded = Path(__file__).parent / "lang_sdk_fixtures" / "go_native.json"
    data = json.loads(recorded.read_text())[dag_id]
    if result_task_id is not None:
        set_task_field(data, result_task_id, "returns_dag_result", True)
    return data
