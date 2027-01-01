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

import functools
import importlib.util
from typing import Any

import pytest

from airflow.serialization.serialized_objects import DagSerialization

from tests_common.pytest_plugin import AIRFLOW_ROOT_PATH

CONFORMANCE_PATH = AIRFLOW_ROOT_PATH / "scripts" / "ci" / "lang_sdk_serialization"
SERIALIZE_PYTHON_PATH = CONFORMANCE_PATH / "serialize_python.py"
TEST_DAGS_PATH = CONFORMANCE_PATH / "test_dags.yaml"

pytestmark = pytest.mark.skipif(
    not SERIALIZE_PYTHON_PATH.is_file(),
    reason="The CI scripts are absent (source distribution build)",
)


@functools.cache
def load_serialize_python():
    spec = importlib.util.spec_from_file_location("lang_sdk_serialize_python", SERIALIZE_PYTHON_PATH)
    assert spec is not None
    assert spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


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


@pytest.mark.parametrize(
    ("dag_id", "expected"),
    [
        pytest.param(
            "conformance_retry_policy_setup_teardown",
            {"create_cluster": True, "job.run_query": True, "delete_cluster": False},
            id="setup-and-grouped-task",
        ),
        pytest.param(
            "conformance_retry_policy_trigger_dag_run",
            {"inherits": True, "opts_out": False},
            id="trigger-dag-run",
        ),
    ],
)
def test_a_dag_level_policy_reaches_every_kind_of_task_that_sets_none(dag_id, expected):
    assert get_retry_policy_flags(serialize(dag_id)) == expected


def test_a_dag_level_policy_reaches_the_gate_of_a_loop():
    dag = serialize("conformance_retry_policy_loop_gate")

    assert get_retry_policy_flags(dag) == {"refine.improve": False, "refine.accurate_enough": True}


def get_dag_result_flags(dag: dict[str, Any]) -> dict[str, bool]:
    return {task_id: task.get("returns_dag_result", False) for task_id, task in get_tasks(dag).items()}


@pytest.mark.parametrize(
    ("dag_id", "expected"),
    [
        pytest.param(
            "conformance_dag_result",
            {"extract": False, "total": True, "report.summary": True},
            id="task-and-group",
        ),
        pytest.param(
            "conformance_dag_result_setup_teardown",
            {"create_cluster": True, "run_query": False, "delete_cluster": True},
            id="setup-and-teardown",
        ),
    ],
)
def test_a_task_that_marks_the_dag_result_serializes_the_flag(dag_id, expected):
    assert get_dag_result_flags(serialize(dag_id)) == expected


@pytest.mark.parametrize(
    ("task", "message"),
    [
        pytest.param(
            {"task_id": "pick", "branch": {"cases": ["short"]}},
            "task 'pick': a condition or a switch cannot be a Dag result",
            id="switch",
        ),
        pytest.param(
            {"task_id": "pick", "branch": {"then": "short"}},
            "task 'pick': a condition or a switch cannot be a Dag result",
            id="condition",
        ),
    ],
)
def test_the_builder_refuses_a_dag_result_that_the_language_sdks_refuse(task, message):
    case = {"dag_id": "refused", "tasks": [{**task, "dag_result": True}, {"task_id": "short"}]}

    with pytest.raises(ValueError, match=message):
        load_serialize_python().build_dag(case)
