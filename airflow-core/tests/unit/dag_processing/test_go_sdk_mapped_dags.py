#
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

import pytest

from airflow.dag_processing.loop_checks import normalize_loops
from airflow.dag_processing.mapped_task_checks import check_mapped_tasks
from airflow.serialization.serialized_objects import DagSerialization

from tests_common.pytest_plugin import AIRFLOW_ROOT_PATH

GO_MAPPED_DAG_PATH = AIRFLOW_ROOT_PATH / "go-sdk" / "airflow" / "testdata" / "mapped-dag.json"
GO_MAPPED_LOOP_DAG_PATH = AIRFLOW_ROOT_PATH / "go-sdk" / "airflow" / "testdata" / "mapped-loop-dag.json"


@pytest.mark.skipif(
    not GO_MAPPED_DAG_PATH.is_file(),
    reason="Go SDK sources are absent (source distribution build)",
)
def test_a_mapped_dag_the_go_sdk_serialized_is_accepted():
    """The Go SDK's tests write this payload, so it changes only with the SDK's serializer."""
    data = json.loads(GO_MAPPED_DAG_PATH.read_text(encoding="utf-8"))
    # What the Dag processor does with a Dag a language SDK sends, before it validates it.
    DagSerialization.fill_config_defaults(data)

    DagSerialization.validate_serialized_dag(data)
    dag = DagSerialization.from_dict(data)
    check_mapped_tasks(data, dag)

    mapped = {task_id for task_id, op in dag.task_dict.items() if op.is_mapped}
    assert mapped == {"measure", "pair", "chain", "label", "literal", "grid"}
    assert dag.task_dict["measure"].partial_kwargs["queue"] == "golang"
    assert dag.task_dict["measure"].partial_kwargs["retries"] == 2
    # The display name is the effective attribute core reads from partial_kwargs, not only a stored key.
    assert dag.task_dict["measure"].task_display_name == "Measure files"
    assert dag.task_dict["measure"].downstream_task_ids == {"summarize"}
    # A Go handler binds by position, so every parameter has a binding in parameter order.
    assert [b["name"] for b in dag.task_dict["grid"].arg_bindings] == ["arg0", "arg1"]
    assert dag.task_dict["summarize"].arg_bindings == [
        {"name": "arg0", "kind": "sequence", "task_id": "measure"}
    ]


@pytest.mark.skipif(
    not GO_MAPPED_LOOP_DAG_PATH.is_file(),
    reason="Go SDK sources are absent (source distribution build)",
)
def test_mapped_tasks_in_a_loop_body_the_go_sdk_serialized_are_accepted():
    """The Go SDK's tests write this payload, so it changes only with the SDK's serializer."""
    data = json.loads(GO_MAPPED_LOOP_DAG_PATH.read_text(encoding="utf-8"))
    # What the Dag processor does with a Dag a language SDK sends, before it validates it.
    DagSerialization.fill_config_defaults(data)

    dag = DagSerialization.validate_serialized_dag(data)
    normalize_loops(data, dag)
    check_mapped_tasks(data, dag)

    assert {task_id for task_id, op in dag.task_dict.items() if op.is_mapped} == {"rounds.double"}
    assert dag.task_group.get_task_group_dict()["rounds"].terminal_task_id == "rounds.double"
    assert dag.task_dict["rounds.gate"].arg_bindings == [
        {"name": "arg0", "kind": "sequence", "task_id": "rounds.double"}
    ]
    # A task outside a loop reads every instance of every iteration, which is a sequence.
    assert dag.task_dict["collect"].arg_bindings == [
        {"name": "arg0", "kind": "sequence", "task_id": "rounds.double"}
    ]
