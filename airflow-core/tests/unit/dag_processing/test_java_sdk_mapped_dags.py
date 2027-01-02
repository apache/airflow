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
from unittest import mock

import pytest
from uuid6 import uuid7

from airflow.dag_processing.loop_checks import normalize_loops
from airflow.dag_processing.mapped_task_checks import check_mapped_tasks
from airflow.sdk import DagRunState
from airflow.sdk.api.datamodels._generated import DagRun, TaskArgBinding, TaskInstance, TIRunContext
from airflow.sdk.coordinators._dag_definition_mapping import resolve_dag_definition_bindings
from airflow.sdk.execution_time import comms, task_runner
from airflow.serialization.serialized_objects import DagSerialization

from tests_common.pytest_plugin import AIRFLOW_ROOT_PATH

_JAVA_FIXTURES = AIRFLOW_ROOT_PATH / "java-sdk" / "sdk" / "src" / "test" / "resources"


def _load_java_fixture(name: str) -> dict:
    path = _JAVA_FIXTURES / name
    if not path.exists():
        pytest.skip(f"{path} is not in this checkout")
    return json.loads(path.read_text())


def _fake_supervisor(producers: dict[str, list]):
    """Answer the reads of a mapped task's sources, as the supervisor does."""

    def respond(msg):
        task_id = getattr(msg, "task_id", None)
        match msg:
            case comms.GetXCom() if task_id in producers:
                return comms.XComResult(key=msg.key, value=producers[task_id])
            case comms.GetXComCount() if task_id in producers:
                return comms.XComCountResponse(len=len(producers[task_id]))
            case comms.GetXComSequenceItem() if task_id in producers:
                return comms.XComSequenceIndexResult(root=producers[task_id][msg.offset])
            case comms.GetXComSequenceSlice() if task_id in producers:
                return comms.XComSequenceSliceResult(root=producers[task_id][msg.start : msg.stop])
        raise AssertionError(f"unexpected supervisor request {msg!r}")

    supervisor = mock.MagicMock(spec=comms.CommsDecoder)
    supervisor.send.side_effect = respond
    return supervisor


def _literal(name, value, *, apply_map=False):
    binding = {"name": name, "kind": "literal", "value": value}
    return {**binding, "apply_map": True} if apply_map else binding


# What the sidecar resolves at each map index when every producer returns [<id>0, <id>1, <id>2].
_JAVA_RESOLVED = {
    "mapped-dag.json": {
        "measure": [
            [_literal("bucket", "raw"), _literal("path", f"files{i}", apply_map=True)] for i in range(3)
        ],
        "tag": [
            [_literal("kind", {"a": [1], "b": 1}), _literal("tags", tags)] for tags in (["y", 2], ["z", 1])
        ],
        "pair": [[_literal("both", [f"files{i}", f"names{i}"])] for i in range(3)],
        "cat": [
            [_literal("each", f"{producer}{i}", apply_map=True)]
            for producer in ("files", "names")
            for i in range(3)
        ],
        "total": [[_literal("x", x), _literal("names", ["names0", "names1", "names2"])] for x in ("a", "b")],
        "owner": [[_literal("entry", f"owners{i}")] for i in range(3)],
    },
    "mapped-loop-dag.json": {
        "refine.score": [[_literal("path", f"refine.files{i}")] for i in range(3)],
    },
}


@pytest.mark.parametrize(
    "fixture",
    [
        pytest.param("mapped-dag.json", id="every-shape"),
        pytest.param("mapped-loop-dag.json", id="loop-with-a-mapped-terminal-task"),
    ],
)
def test_a_java_sdk_mapped_dag_passes_core_and_resolves_in_the_sidecar(fixture, monkeypatch):
    document = _load_java_fixture(fixture)
    data = json.loads(json.dumps(document))
    # What the Dag processor does with a Dag a language SDK sends, before it stores it.
    DagSerialization.fill_config_defaults(data)
    dag = DagSerialization.validate_serialized_dag(data)
    normalize_loops(data, dag)
    check_mapped_tasks(data, dag)

    expected = _JAVA_RESOLVED[fixture]
    assert {t.task_id for t in dag.task_dict.values() if t.is_mapped} == set(expected)
    producers = {
        t["__var"]["task_id"]: [f"{t['__var']['task_id']}{i}" for i in range(3)]
        for t in document["dag"]["tasks"]
    }
    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", _fake_supervisor(producers), raising=False)
    tasks = {t["__var"]["task_id"]: t["__var"] for t in document["dag"]["tasks"]}
    for task_id, instances in expected.items():
        stored = tasks[task_id]["_arg_bindings"]
        for index, bindings in enumerate(instances):
            ti = TaskInstance(
                id=uuid7(),
                task_id=task_id,
                dag_id=document["dag"]["dag_id"],
                run_id="r",
                try_number=1,
                dag_version_id=uuid7(),
                map_index=index,
            )
            context = TIRunContext(
                dag_run=DagRun(
                    dag_id=ti.dag_id,
                    run_id="r",
                    logical_date="2024-12-01T01:00:00Z",
                    data_interval_start="2024-12-01T00:00:00Z",
                    data_interval_end="2024-12-01T01:00:00Z",
                    clear_number=0,
                    start_date="2024-12-01T01:00:00Z",
                    run_after="2024-12-01T01:00:00Z",
                    run_type="manual",
                    state=DagRunState.RUNNING,
                    conf=None,
                    consumed_asset_events=[],
                    end_date=None,
                    partition_key=None,
                ),
                task_reschedule_count=0,
                first_task_reschedule_start_date=None,
                max_tries=0,
                should_retry=False,
                arg_bindings=[TaskArgBinding.model_validate(b) for b in stored],
                expanded_ti_count=len(instances),
            )

            resolved = resolve_dag_definition_bindings(ti, context, document)

            keys = ("name", "kind", "value", "apply_map")
            assert [{k: b[k] for k in keys if k in b and b[k] is not False} for b in resolved] == bindings, (
                task_id,
                index,
            )
