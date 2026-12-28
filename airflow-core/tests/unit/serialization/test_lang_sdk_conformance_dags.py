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
import functools
import importlib.util
import json
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

from airflow.serialization.serialized_objects import DagSerialization

from tests_common.pytest_plugin import AIRFLOW_ROOT_PATH

CONFORMANCE_PATH = AIRFLOW_ROOT_PATH / "scripts" / "ci" / "lang_sdk_serialization"
SERIALIZE_PYTHON_PATH = CONFORMANCE_PATH / "serialize_python.py"
COMPARE_PATH = CONFORMANCE_PATH / "compare.py"
TEST_DAGS_PATH = CONFORMANCE_PATH / "test_dags.yaml"

pytestmark = pytest.mark.skipif(
    not SERIALIZE_PYTHON_PATH.is_file(),
    reason="The CI scripts are absent (source distribution build)",
)


@functools.cache
def load_module(name: str, path: Path):
    spec = importlib.util.spec_from_file_location(name, path)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_serialize_python():
    return load_module("lang_sdk_serialize_python", SERIALIZE_PYTHON_PATH)


def load_compare():
    return load_module("lang_sdk_compare", COMPARE_PATH)


def serialize(dag_id: str) -> dict[str, Any]:
    serialize_python = load_serialize_python()
    cases = serialize_python.load_cases(TEST_DAGS_PATH)
    case = next(case for case in cases if case["dag_id"] == dag_id)
    return DagSerialization.to_dict(serialize_python.build_dag(case))["dag"]


def get_tasks(dag: dict[str, Any]) -> dict[str, dict[str, Any]]:
    return {task["__var"]["task_id"]: task["__var"] for task in dag["tasks"]}


def get_retry_policy_flags(dag: dict[str, Any]) -> dict[str, bool]:
    return {task_id: task["has_retry_policy"] for task_id, task in get_tasks(dag).items()}


def test_a_task_with_a_retry_policy_serializes_the_flag_and_the_others_write_false():
    tasks = get_tasks(serialize("conformance_retry_policy"))

    assert tasks["with_policy"]["has_retry_policy"] is True
    assert tasks["with_policy"]["retries"] == 2
    assert tasks["without_policy"]["has_retry_policy"] is False
    assert "retry_policy" not in tasks["with_policy"]


def test_a_dag_level_policy_reaches_a_task_that_sets_none_and_a_task_can_opt_out():
    dag = serialize("conformance_retry_policy_dag_level")

    assert get_retry_policy_flags(dag) == {"inherits": True, "opts_out": False}
    assert dag["default_args"]["__var"] == {"has_retry_policy": True}


def test_a_dag_level_policy_reaches_the_gate_of_a_loop():
    dag = serialize("conformance_retry_policy_loop_gate")

    assert get_retry_policy_flags(dag) == {"refine.improve": False, "refine.accurate_enough": True}


def serialize_python_and_receive(
    tmp_path: Path, dag_id: str, change: Callable[[dict[str, Any]], None]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Return what Python serializes for a Dag, and what Airflow receives of it once *change* writes it as an SDK."""
    serialize_python = load_serialize_python()
    case = next(case for case in serialize_python.load_cases(TEST_DAGS_PATH) if case["dag_id"] == dag_id)
    python = json.loads(json.dumps({dag_id: DagSerialization.to_dict(serialize_python.build_dag(case))}))
    sdk = copy.deepcopy(python)
    change(sdk[dag_id]["dag"])
    sdk_output, received_output = tmp_path / "sdk.json", tmp_path / "received.json"
    sdk_output.write_text(json.dumps(sdk))
    serialize_python.receive(sdk_output, received_output)
    return python, json.loads(received_output.read_text())


def compare(python: dict[str, Any], received: dict[str, Any]) -> list[str]:
    compare_module = load_compare()
    return compare_module.compare(python, received, compare_module.get_task_defaults())


def test_receive_expands_the_preset_an_sdk_sends_as_a_string(tmp_path):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"] = "@daily"

    python, received = serialize_python_and_receive(tmp_path, "conformance_diamond", write_like_an_sdk)

    assert python["conformance_diamond"]["dag"]["timetable"]["__var"]["expression"] == "0 0 * * *"
    assert compare(python, received) == []


def test_receive_names_the_dag_that_airflow_cannot_load(tmp_path, capsys):
    def write_like_an_sdk(dag: dict[str, Any]) -> None:
        dag["timetable"] = {"__type": "airflow.timetables.trigger.CronTriggerTimetable", "__kwargs": {}}

    with pytest.raises(ValueError, match="/timetable/__kwargs/expression: Field required"):
        serialize_python_and_receive(tmp_path, "conformance_diamond", write_like_an_sdk)

    assert "Airflow cannot load Dag 'conformance_diamond' as the SDK wrote it" in capsys.readouterr().err
