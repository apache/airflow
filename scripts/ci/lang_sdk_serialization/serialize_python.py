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
r"""
Serialize the Dags of test_dags.yaml with Airflow's own serializer.

Each Dag is built with the Python authoring API and written as ``DagSerialization.to_dict`` returns it,
keyed by Dag id. ``--receive`` also takes a language SDK's output as Airflow receives it: it runs the steps
the Dag processor applies before it validates a Dag, such as filling in the fields the SDK leaves to Airflow's
config and building the timetable from a schedule, with the Python sidecar answering in this process. It
writes the result after the steps that follow validation, and checks every Dag with
``DagSerialization.validate_serialized_dag``. compare.py runs it as::

    uv run --project airflow-core --no-dev python scripts/ci/lang_sdk_serialization/serialize_python.py \
        scripts/ci/lang_sdk_serialization/test_dags.yaml serialized_python.json \
        --receive serialized_typescript.json received_typescript.json
"""

from __future__ import annotations

import argparse
import datetime
import importlib
import json
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

import attrs
import yaml

from airflow.dag_processing.post_parse import (
    POST_VALIDATE_STEPS,
    PRE_VALIDATE_STEPS,
    PostParseContext,
    collect_requests,
)
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.sdk import (
    DAG,
    Asset,
    AssetAlias,
    AssetAll,
    AssetAny,
    AssetWatcher,
    BaseOperator,
    Label,
    Param,
    TaskGroup,
)
from airflow.sdk.bases.branch import BaseBranchOperator
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.parse import ResolvePythonValues, resolve
from airflow.sdk.definitions._internal.loop import LoopTaskGroup, add_loop_gate
from airflow.sdk.definitions.retry_policy import ExceptionRetryPolicy
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

if TYPE_CHECKING:
    from airflow.sdk.definitions.asset import BaseAsset


class NoopOperator(BaseOperator):
    """Stands in for a language SDK's task: a task with no Python behaviour."""

    def execute(self, context):
        return None


class NoopBranchOperator(BaseBranchOperator):
    """Stands in for a language SDK's condition or switch, which skips the tasks it does not choose."""

    def choose_branch(self, context):
        return None


def construct_datetime(loader: yaml.SafeLoader, node: yaml.ScalarNode) -> datetime.datetime:
    return datetime.datetime.fromisoformat(loader.construct_scalar(node))


def construct_timedelta(loader: yaml.SafeLoader, node: yaml.ScalarNode) -> datetime.timedelta:
    return datetime.timedelta(seconds=float(loader.construct_scalar(node)))


class DagsLoader(yaml.SafeLoader):
    """Reads ``test_dags.yaml``, whose ``!datetime`` and ``!timedelta`` tags stay off the global SafeLoader."""


DagsLoader.add_constructor("!datetime", construct_datetime)
DagsLoader.add_constructor("!timedelta", construct_timedelta)


def load_cases(path: Path) -> list[dict[str, Any]]:
    return yaml.load(path.read_text(), Loader=DagsLoader)["dags"]


def build_params(spec: dict[str, Any]) -> dict[str, Any]:
    """Return *spec* with its ``params`` list as the dict of Params that DAG and operators take."""
    if "params" not in spec:
        return spec
    params = {
        entry["name"]: Param(
            **({} if entry.get("required") else {"default": entry.get("default")}),
            description=entry.get("description"),
            schema=entry.get("schema", {}),
        )
        for entry in spec["params"]
    }
    return {**spec, "params": params}


def import_class(path: str) -> Any:
    module, _, name = path.rpartition(".")
    return getattr(importlib.import_module(module), name)


def build_asset(entry: dict[str, Any]) -> BaseAsset:
    """
    Build an asset or an alias of a case's ``assets`` table.

    An entry with ``alias`` is an ``AssetAlias``. Any other holds the keywords of ``Asset`` and, as ``watchers``,
    a list of ``{name, trigger: {classpath, kwargs}}``, where ``classpath`` names the class of the trigger.
    """
    if "alias" in entry:
        return AssetAlias(name=entry["alias"], **{key: entry[key] for key in ("group",) if key in entry})
    watchers = [
        AssetWatcher(
            name=watcher["name"],
            trigger=import_class(watcher["trigger"]["classpath"])(**watcher["trigger"].get("kwargs", {})),
        )
        for watcher in entry.get("watchers", [])
    ]
    return Asset(**{key: value for key, value in entry.items() if key != "watchers"}, watchers=watchers)


def build_condition(node: Any, assets: dict[str, BaseAsset]) -> BaseAsset:
    """Build an asset condition: the key of an entry of ``assets``, or ``{all: [...]}`` or ``{any: [...]}``."""
    if isinstance(node, str):
        return assets[node]
    ((kind, nodes),) = node.items()
    return {"all": AssetAll, "any": AssetAny}[kind](*(build_condition(item, assets) for item in nodes))


def resolve_assets(spec: dict[str, Any], assets: dict[str, BaseAsset]) -> dict[str, Any]:
    """
    Swap the asset keys in a ``spec`` for the assets of its case.

    The keys sit in ``schedule: {assets: ...}``, ``inlets`` and ``outlets``.
    """
    resolved = dict(spec)
    if isinstance(schedule := spec.get("schedule"), dict):
        resolved["schedule"] = build_condition(schedule["assets"], assets)
    for key in ("inlets", "outlets"):
        if key in spec:
            resolved[key] = [assets[name] for name in spec[key]]
    return resolved


def build_task(dag: DAG, task: dict[str, Any], group: TaskGroup | None) -> BaseOperator:
    """Build one task of a case with the operator that stands for it."""
    task_id = task["task_id"]
    spec = build_params(task.get("spec", {}))
    is_setup = task.get("is_setup", False)
    is_teardown = task.get("is_teardown", False)
    if is_setup and is_teardown:
        raise ValueError(f"task {task_id!r}: is_setup and is_teardown cannot both be set")
    if (is_setup or is_teardown) and "branch" in task:
        raise ValueError(f"task {task_id!r}: a setup or a teardown cannot be combined with branch")
    spec = dict(spec)
    if "retry_policy" in task:
        spec["retry_policy"] = ExceptionRetryPolicy(rules=[]) if task["retry_policy"] else None
    # Python lets only a teardown set on_failure_fail_dagrun, and as_teardown is what makes the task one.
    on_failure_fail_dagrun = spec.pop("on_failure_fail_dagrun", None) if is_teardown else None
    built: BaseOperator
    if "trigger_dag_run" in task:
        built = TriggerDagRunOperator(
            task_id=task_id, dag=dag, task_group=group, **task["trigger_dag_run"], **spec
        )
    else:
        operator = NoopBranchOperator if "branch" in task else NoopOperator
        built = operator(task_id=task_id, dag=dag, task_group=group, **spec)
    if is_teardown:
        return built.as_teardown(on_failure_fail_dagrun=on_failure_fail_dagrun)
    return built.as_setup() if is_setup else built


def build_dag(case: dict[str, Any]) -> DAG:
    assets = {key: build_asset(entry) for key, entry in case.get("assets", {}).items()}
    spec = dict(resolve_assets(build_params(case.get("spec", {})), assets))
    if case.get("retry_policy"):
        spec["default_args"] = {
            **spec.get("default_args", {}),
            "retry_policy": ExceptionRetryPolicy(rules=[]),
        }
    dag = DAG(case["dag_id"], **spec)
    loops = {loop["group"]: loop for loop in case.get("loops", [])}
    groups: dict[str, TaskGroup] = {}
    loop_groups: dict[str, LoopTaskGroup] = {}
    for entry in case.get("groups", []):
        # A group id is fully qualified, so its parent is whatever comes before the last dot.
        group_id, spec = (entry, {}) if isinstance(entry, str) else (entry["id"], entry.get("spec", {}))
        parent_id, _, local_id = group_id.rpartition(".")
        parent = groups[parent_id] if parent_id else None
        if (loop := loops.get(group_id)) is not None:
            groups[group_id] = loop_groups[group_id] = LoopTaskGroup(
                group_id=local_id,
                dag=dag,
                parent_group=parent,
                max_iterations=loop["max_iterations"],
                has_until="until" in loop,
                **spec,
            )
        else:
            groups[group_id] = TaskGroup(local_id, dag=dag, parent_group=parent, **spec)
    # A task is named by its group and its own id even when its group leaves the group id off the
    # id the task gets, as prefix_group_id=False does.
    tasks: dict[str, BaseOperator] = {}
    for task in case["tasks"]:
        group_id = task.get("group")
        qualified_id = f"{group_id}.{task['task_id']}" if group_id else task["task_id"]
        resolved = {**task, "spec": resolve_assets(task.get("spec", {}), assets)}
        tasks[qualified_id] = build_task(dag, resolved, groups.get(group_id))
    for qualified_id, task in zip(tasks, case["tasks"]):
        for upstream in task.get("upstream", []):
            tasks[upstream] >> tasks[qualified_id]
        branch = task.get("branch", {})
        for chosen in [branch.get("then"), branch.get("else"), *branch.get("cases", [])]:
            if chosen is not None:
                tasks[qualified_id] >> tasks[chosen]
    for group_id, loop in loops.items():
        add_loop_gate(loop_groups[group_id], build_until(loop["until"]) if "until" in loop else None)
    for upstream, downstream, *label in case.get("order_edges", []):
        edge = get_node(tasks, groups, upstream)
        if label:
            edge = edge >> Label(label[0])
        edge >> get_node(tasks, groups, downstream)
    return dag


def build_until(name: str):
    """Stand in for an ``until`` handler named ``name``: the gate takes its id from the name."""

    def decide() -> bool:
        return True

    decide.__name__ = name
    return decide


def get_node(tasks: dict[str, BaseOperator], groups: dict[str, TaskGroup], node_id: str):
    """Resolve an edge endpoint: the task group with that id if there is one, else the task."""
    return groups[node_id] if node_id in groups else tasks[node_id]


def receive(sdk_output: Path, received_output: Path) -> None:
    received = json.loads(sdk_output.read_text())
    ctx = PostParseContext(bundle_name="conformance", dag_file_rel_path="bundle")
    batch = collect_requests(
        [LazyDeserializedDAG(data=data) for data in received.values()], PRE_VALIDATE_STEPS
    )
    results = resolve(ResolvePythonValues(requests=batch.requests), SidecarContext()).results
    try:
        for position, (dag_id, data) in enumerate(received.items()):
            try:
                dag_ctx = attrs.evolve(ctx, sidecar_results=batch.get_dag_results(position, results))
                for raw_step in PRE_VALIDATE_STEPS:
                    raw_step.apply(data, dag_ctx)
                deserialized = DagSerialization.validate_serialized_dag(data)
                for step in POST_VALIDATE_STEPS:
                    step.apply(data, deserialized, dag_ctx)
            except Exception:
                print(f"Airflow cannot load Dag {dag_id!r} as the SDK wrote it", file=sys.stderr)
                raise
    finally:
        received_output.write_text(json.dumps(received, indent=2) + "\n")


def main() -> None:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("test_dags", type=Path, help="the test cases, test_dags.yaml")
    parser.add_argument("output", type=Path, help="the JSON file to write")
    parser.add_argument(
        "--receive",
        nargs=2,
        type=Path,
        metavar=("SDK_OUTPUT", "RECEIVED_OUTPUT"),
        help="a JSON file a language SDK wrote, and where to write it as Airflow receives it",
    )
    args = parser.parse_args()

    cases = load_cases(args.test_dags)
    serialized = {case["dag_id"]: DagSerialization.to_dict(build_dag(case)) for case in cases}
    args.output.write_text(json.dumps(serialized, indent=2) + "\n")
    if args.receive:
        receive(*args.receive)


if __name__ == "__main__":
    main()
