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

import copy
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest
from ci.lang_sdk_serialization.compare import TEST_DAGS, compare, get_task_defaults
from ci.lang_sdk_serialization.serialize_python import build_dag, load_cases, receive

from airflow.serialization.serialized_objects import DagSerialization


def serialize_python_and_receive(
    tmp_path: Path, dag_id: str, change: Callable[[dict[str, Any]], None]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return what Python serializes for a Dag, and what Airflow receives of it once *change* writes it as an SDK."""
    case = next(case for case in load_cases(TEST_DAGS) if case["dag_id"] == dag_id)
    python = json.loads(json.dumps({dag_id: DagSerialization.to_dict(build_dag(case))}))
    sdk = copy.deepcopy(python)
    change(sdk[dag_id]["dag"])
    sdk_output, received_output = tmp_path / "sdk.json", tmp_path / "received.json"
    sdk_output.write_text(json.dumps(sdk))
    receive(sdk_output, received_output)
    return python, json.loads(received_output.read_text())


def test_receive_expands_the_preset_an_sdk_sends_as_a_string(tmp_path):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"] = "@daily"

    python, received = serialize_python_and_receive(tmp_path, "conformance_diamond", write_like_an_sdk)

    assert python["conformance_diamond"]["dag"]["timetable"]["__var"]["expression"] == "0 0 * * *"
    assert compare(python, received, get_task_defaults()) == []


def test_receive_names_the_dag_that_airflow_cannot_load(tmp_path, capsys):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"] = {"__type": "airflow.timetables.trigger.CronTriggerTimetable", "__kwargs": {}}

    with pytest.raises(ValueError, match="/timetable/__kwargs/expression: Field required"):
        serialize_python_and_receive(tmp_path, "conformance_diamond", write_like_an_sdk)

    assert "Airflow cannot load Dag 'conformance_diamond' as the SDK wrote it" in capsys.readouterr().err
