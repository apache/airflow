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

import selectors
import socket
import uuid
from pathlib import Path
from types import SimpleNamespace
from typing import Any, BinaryIO
from unittest.mock import MagicMock, patch

from structlog.typing import FilteringBoundLogger

from airflow.dag_processing import lang_sdk_processor
from airflow.dag_processing.lang_sdk_processor import LangSDKDagFileProcessorProcess
from airflow.dag_processing.post_parse import (
    POST_VALIDATE_STEPS,
    PRE_VALIDATE_STEPS,
    PostParseContext,
    RawDagStep,
)
from airflow.dag_processing.post_parse.steps import FillConfigDefaults
from airflow.dag_processing.processor import DagFileParseRequest, DagFileParsingResult
from airflow.sdk import DAG, BaseOperator
from airflow.sdk.execution_time.supervisor import PsutilTracker
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG

from tests_common.test_utils.config import conf_vars

BUNDLE_NAME = "testing"


def _make_process() -> LangSDKDagFileProcessorProcess:
    return LangSDKDagFileProcessorProcess(
        id=uuid.uuid4(),
        pid=1,
        process=MagicMock(spec=PsutilTracker),
        logger_filehandle=MagicMock(spec=BinaryIO),
        stdin=MagicMock(spec=socket.socket),
        process_log=MagicMock(spec=FilteringBoundLogger),
        selector=MagicMock(spec=selectors.BaseSelector),
        bundle_name=BUNDLE_NAME,
        dag_file_rel_path="dag.native",
        listeners={},
        parse_request=DagFileParseRequest(
            file="/b/dag.native", bundle_path=Path("/b"), bundle_name=BUNDLE_NAME
        ),
    )


def _serialize_dag(dag_id: str) -> LazyDeserializedDAG:
    with DAG(dag_id, schedule=None) as dag:
        BaseOperator(task_id="extract")
    return LazyDeserializedDAG(data=DagSerialization.to_dict(dag))


def _parse(*dags: LazyDeserializedDAG) -> LangSDKDagFileProcessorProcess:
    proc = _make_process()
    proc._handle_request(
        DagFileParsingResult(fileloc="/b/dag.native", serialized_dags=list(dags)),
        MagicMock(spec=FilteringBoundLogger),
        1,
    )
    return proc


class RecordingRawStep(RawDagStep):
    def __init__(self, name: str, events: list[Any], *, fail_for: str | None = None):
        self.name = name
        self.events = events
        self.fail_for = fail_for

    def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
        dag_id = data["dag"]["dag_id"]
        self.events.append((self.name, dag_id, ctx.bundle_name, ctx.dag_file_rel_path))
        if dag_id == self.fail_for:
            raise ValueError(f"{self.name} refuses {dag_id}")


class RecordingStep:
    def __init__(self, name: str, events: list[Any], *, fail_for: str | None = None):
        self.name = name
        self.events = events
        self.fail_for = fail_for

    def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
        assert isinstance(dag, SerializedDAG)
        assert data["dag"]["dag_id"] == dag.dag_id
        self.events.append((self.name, dag.dag_id, ctx.bundle_name, ctx.dag_file_rel_path))
        if dag.dag_id == self.fail_for:
            raise ValueError(f"{self.name} refuses {dag.dag_id}")


def test_the_built_in_steps_run_in_a_fixed_order():
    assert [type(step).__name__ for step in PRE_VALIDATE_STEPS] == [
        "FillConfigDefaults",
        "NormalizeAssets",
        "BuildPartitionMappers",
        "BuildWatcherTriggers",
        "BuildTimetables",
    ]
    assert [type(step).__name__ for step in POST_VALIDATE_STEPS] == [
        "ApplyTeamRules",
        "NormalizeLoops",
        "CheckMappedTasks",
        "CheckDagResultTasks",
        "DeriveDagDependencies",
    ]


def test_the_config_defaults_step_fills_the_settings_the_runtime_left_unset():
    dag = _serialize_dag("native_dag")
    del dag.data["dag"]["max_active_tasks"]

    with conf_vars({("core", "max_active_tasks_per_dag"): "7"}):
        FillConfigDefaults().apply(
            dag.data, PostParseContext(bundle_name=BUNDLE_NAME, dag_file_rel_path="dag.native")
        )

    assert dag.data["dag"]["max_active_tasks"] == 7


def test_each_dag_runs_its_pre_steps_then_validation_then_its_post_steps(monkeypatch):
    events: list[Any] = []
    monkeypatch.setattr(
        lang_sdk_processor,
        "PRE_VALIDATE_STEPS",
        [RecordingRawStep("pre-1", events), RecordingRawStep("pre-2", events)],
    )
    monkeypatch.setattr(
        lang_sdk_processor,
        "POST_VALIDATE_STEPS",
        [RecordingStep("post-1", events), RecordingStep("post-2", events)],
    )

    proc = _parse(_serialize_dag("north"), _serialize_dag("south"))

    assert proc.parsing_result.import_errors is None
    assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["north", "south"]
    assert events == [
        (name, dag_id, BUNDLE_NAME, "dag.native")
        for dag_id in ("north", "south")
        for name in ("pre-1", "pre-2", "post-1", "post-2")
    ]


def test_a_pre_step_change_is_validated_and_stops_the_post_steps(monkeypatch):
    class BreakSchema(RawDagStep):
        def apply(self, data: dict[str, Any], ctx: PostParseContext) -> None:
            data["dag"]["max_active_runs"] = "many"

    events: list[Any] = []
    monkeypatch.setattr(lang_sdk_processor, "PRE_VALIDATE_STEPS", [BreakSchema()])
    monkeypatch.setattr(lang_sdk_processor, "POST_VALIDATE_STEPS", [RecordingStep("post", events)])

    proc = _parse(_serialize_dag("broken"))

    assert proc.parsing_result.serialized_dags == []
    assert proc.parsing_result.import_errors["dag.native"].startswith(
        "Cannot load the serialized Dag: Dag 'broken' does not match the schema"
    )
    assert events == []


def test_a_failing_pre_step_is_an_import_error_for_that_dag_only(monkeypatch):
    events: list[Any] = []
    monkeypatch.setattr(
        lang_sdk_processor, "PRE_VALIDATE_STEPS", [RecordingRawStep("pre", events, fail_for="broken")]
    )
    monkeypatch.setattr(lang_sdk_processor, "POST_VALIDATE_STEPS", [RecordingStep("post", events)])

    proc = _parse(_serialize_dag("broken"), _serialize_dag("ok"))

    assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["ok"]
    assert proc.parsing_result.import_errors == {"dag.native": "ValueError: pre refuses broken"}
    assert [(name, dag_id) for name, dag_id, *_ in events] == [
        ("pre", "broken"),
        ("pre", "ok"),
        ("post", "ok"),
    ]


def test_a_failing_post_step_is_an_import_error_for_that_dag_only(monkeypatch):
    events: list[Any] = []
    monkeypatch.setattr(
        lang_sdk_processor,
        "POST_VALIDATE_STEPS",
        [RecordingStep("first", events, fail_for="broken"), RecordingStep("second", events)],
    )

    proc = _parse(_serialize_dag("broken"), _serialize_dag("ok"))

    assert [dag.dag_id for dag in proc.parsing_result.serialized_dags] == ["ok"]
    assert proc.parsing_result.import_errors == {"dag.native": "ValueError: first refuses broken"}
    assert [(name, dag_id) for name, dag_id, *_ in events] == [
        ("first", "broken"),
        ("first", "ok"),
        ("second", "ok"),
    ]


def test_the_errors_of_several_dags_are_joined_under_the_file(monkeypatch):
    events: list[Any] = []
    monkeypatch.setattr(
        lang_sdk_processor,
        "PRE_VALIDATE_STEPS",
        [RecordingRawStep("pre", events, fail_for="one"), RecordingRawStep("again", events, fail_for="two")],
    )

    proc = _parse(_serialize_dag("one"), _serialize_dag("two"))

    assert proc.parsing_result.serialized_dags == []
    assert proc.parsing_result.import_errors == {
        "dag.native": "ValueError: pre refuses one\nValueError: again refuses two"
    }


@conf_vars({("core", "multi_team"): "True"})
@patch("airflow.dag_processing.bundles.manager.DagBundlesManager", autospec=True)
def test_a_step_appended_to_the_built_in_list_runs_after_the_built_in_steps(
    mock_bundles_manager, monkeypatch
):
    mock_bundles_manager.return_value._bundle_config = {BUNDLE_NAME: SimpleNamespace(team_name="team_a")}
    seen_pools: list[str] = []

    class ReadPool:
        def apply(self, data: dict[str, Any], dag: SerializedDAG, ctx: PostParseContext) -> None:
            seen_pools.extend(task["__var"]["pool"] for task in data["dag"]["tasks"])

    monkeypatch.setattr(lang_sdk_processor, "POST_VALIDATE_STEPS", [*POST_VALIDATE_STEPS, ReadPool()])

    proc = _parse(_serialize_dag("native_dag"))

    assert proc.parsing_result.import_errors is None
    assert seen_pools == ["default_pool_team_a"]
