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
"""How the sidecar resolves a Python Dag's mapped stub task: when, from what, and how it fails."""

from __future__ import annotations

import copy
import json
from pathlib import Path
from typing import Any, cast
from unittest import mock

import pytest
from pydantic import BaseModel
from uuid6 import uuid7

from airflow.executors.workloads import BundleInfo as WorkloadBundleInfo
from airflow.executors.workloads.task import TaskInstanceDTO
from airflow.sdk import DAG, BaseOperator, task, task_group
from airflow.sdk.api.datamodels._generated import BundleInfo, TaskArgBinding, TaskInstance
from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.coordinators._sidecar.app import SidecarApp
from airflow.sdk.coordinators._sidecar.comms import SidecarCallDone, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.mapping import (
    ArgResolutionError,
    BindingsMismatchError,
    ResolveTaskArgs,
    resolve,
    resolve_python_dag_bindings,
    resolve_task_args,
    router,
    should_resolve_mapped_bindings,
)
from airflow.sdk.coordinators._sidecar.process import answer_call, read_reply
from airflow.sdk.definitions.context import _AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME
from airflow.sdk.exceptions import AirflowSkipException
from airflow.sdk.execution_time.comms import (
    ArgBindingsFailed,
    ArgBindingsResult,
    GetTICount,
    GetXCom,
    GetXComCount,
    GetXComSequenceItem,
    TICount,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
)
from airflow.sdk.serde import (
    _extra_allowed,
    _get_patterns,
    _get_regexp_patterns,
    _match_glob,
    _match_regexp,
    serialize,
)

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_LITERAL = {"name": "a", "kind": "literal", "value": 1}
_PARAM = {"name": "path", "kind": "param"}
_CTX = SidecarContext(xcom=BaseXCom)


def _ti(task_id: str, map_index: int) -> TaskInstance:
    return TaskInstance(
        id=uuid7(),
        task_id=task_id,
        dag_id="d",
        run_id="r",
        try_number=1,
        dag_version_id=uuid7(),
        map_index=map_index,
    )


def _bindings(*entries: dict) -> list[TaskArgBinding]:
    return [TaskArgBinding.model_validate(entry) for entry in entries]


@pytest.mark.parametrize(
    ("entries", "map_index", "expected"),
    [
        pytest.param([_PARAM], 0, True, id="param"),
        pytest.param([_LITERAL], 0, True, id="only-literals"),
        pytest.param([_LITERAL], -1, False, id="not-mapped"),
        pytest.param(None, 0, False, id="no-bindings"),
        pytest.param([], 0, False, id="empty-bindings"),
    ],
)
def test_should_resolve_mapped_bindings(entries, map_index, expected):
    arg_bindings = None if entries is None else _bindings(*entries)

    assert should_resolve_mapped_bindings(_ti("t", map_index), arg_bindings) is expected


def _responder(mock_supervisor_comms, mapped=None, **xcoms):
    """
    Answer the XCom requests of resolving: ``xcoms`` by task id, and ``mapped`` as a mapped task's rows.

    A request for one map index of a mapped task gets its row, as the server answers it.
    """
    mapped = mapped or {}

    def respond(msg):
        match msg:
            case GetXCom(task_id=task_id, map_index=int(index)) if task_id in mapped and index >= 0:
                return XComResult(key=msg.key, value=mapped[task_id][index])
            case GetXCom(task_id=task_id) if task_id in xcoms:
                return XComResult(key=msg.key, value=xcoms[task_id])
            case GetXComCount(task_id=task_id) if task_id in mapped:
                return XComCountResponse(len=len(mapped[task_id]))
            case GetXComSequenceItem(task_id=task_id, offset=offset) if task_id in mapped:
                return XComSequenceIndexResult(root=mapped[task_id][offset])
            case GetTICount():
                return TICount(count=2)
        return mock.DEFAULT

    mock_supervisor_comms.send.side_effect = respond


def _skip(path):
    if path == "skip":
        raise AirflowSkipException("nothing to load")
    return path.upper()


def _resolve(make_ti_context, operator, map_index: int, entries: list[dict]):
    ti_context = make_ti_context(dag_id="d", run_id="r").model_copy(
        update={"arg_bindings": _bindings(*entries), "expanded_ti_count": 2}
    )
    return resolve_python_dag_bindings(_ti(operator.task_id, map_index), ti_context, operator)


@pytest.fixture
def rows(mock_supervisor_comms):
    _responder(mock_supervisor_comms, rows=["a.csv", "skip"])


def _expand_over_mapped_rows():
    with DAG("d"):

        @task
        def rows():
            return []

        @task
        def load(path): ...

        return load.expand(path=rows().map(_skip)).operator


def test_the_python_map_callables_run_while_resolving(rows, make_ti_context):
    assert _resolve(make_ti_context, _expand_over_mapped_rows(), 0, [_PARAM]) == [
        {"name": "path", "kind": "literal", "value": "A.CSV"}
    ]


def test_a_skip_from_a_map_callable_reaches_the_caller(rows, make_ti_context):
    with pytest.raises(AirflowSkipException, match="nothing to load"):
        _resolve(make_ti_context, _expand_over_mapped_rows(), 1, [_PARAM])


def test_bindings_for_other_parameters_are_a_mismatch(rows, make_ti_context):
    with pytest.raises(BindingsMismatchError, match=r"\['other'\] do not match the \['path'\]"):
        _resolve(make_ti_context, _expand_over_mapped_rows(), 0, [{"name": "other", "kind": "param"}])


def test_a_spread_binding_is_a_mismatch_for_a_python_dag(rows, make_ti_context):
    with pytest.raises(BindingsMismatchError, match=r"\['path', '\*\*'\] do not match"):
        _resolve(make_ti_context, _expand_over_mapped_rows(), 0, [_PARAM, {"kind": "kwargs"}])


def test_a_partial_template_stays_literal(make_ti_context):
    with DAG("d"):

        @task
        def load(path, pattern): ...

        operator = load.partial(pattern="{{ ds }}/*.csv").expand(path=["a.csv", "b.csv"]).operator

    resolved = _resolve(make_ti_context, operator, 1, [_PARAM, {"name": "pattern", "kind": "param"}])

    assert resolved == [
        {"name": "path", "kind": "literal", "value": "b.csv"},
        {"name": "pattern", "kind": "literal", "value": "{{ ds }}/*.csv"},
    ]


def test_a_mapped_producer_given_to_partial_is_a_sequence(make_ti_context):
    with DAG("d"):

        @task
        def producer(x):
            return x

        @task
        def load(path, totals): ...

        operator = load.partial(totals=producer.expand(x=[1, 2])).expand(path=["a.csv", "b.csv"]).operator

    resolved = _resolve(
        make_ti_context,
        operator,
        0,
        [_PARAM, {"name": "totals", "kind": "param", "value_schema": {"type": "array"}}],
    )

    assert resolved == [
        {"name": "path", "kind": "literal", "value": "a.csv"},
        {"name": "totals", "kind": "sequence", "task_id": "producer", "value_schema": {"type": "array"}},
    ]


def _expand_over(source: str):
    """Build ``load``, expanded over ``rows``, a task that returns a list, or over ``producer``, a mapped task."""
    with DAG("d"):

        @task
        def rows():
            return []

        @task
        def producer(x):
            return x

        @task
        def load(path): ...

        upstream = rows() if source == "rows" else producer.expand(x=[1, 2, 3])
        return load.expand(path=upstream).operator


@pytest.mark.parametrize(
    ("source", "xcoms"),
    [
        pytest.param("rows", {"rows": ["a.csv", None]}, id="a-list"),
        pytest.param("producer", {"mapped": {"producer": ["a.csv", None]}}, id="a-mapped-task"),
    ],
)
def test_a_stored_null_is_a_literal_of_its_own(source, xcoms, mock_supervisor_comms, make_ti_context):
    _responder(mock_supervisor_comms, **xcoms)

    resolved = _resolve(make_ti_context, _expand_over(source), 1, [_PARAM])

    assert resolved == [{"name": "path", "kind": "literal", "value": None}]


def _expand_kwargs(**options):
    with DAG("d"):

        @task
        def rows():
            return []

        @task
        def load(path, bucket, minimum=0): ...

        return load.partial(bucket="raw").expand_kwargs(rows(), **options).operator


_PATH, _BUCKET = {"name": "path", "kind": "param"}, {"name": "bucket", "kind": "param"}
_MINIMUM = {"name": "minimum", "kind": "param", "default": 0}


def test_expand_kwargs_takes_each_parameter_from_the_dict_or_its_fallback(
    mock_supervisor_comms, make_ti_context
):
    _responder(mock_supervisor_comms, rows=[{"path": "a.csv"}, {"path": "b.csv", "minimum": 10}])
    operator = _expand_kwargs()

    first = _resolve(make_ti_context, operator, 0, [_PATH, _BUCKET, _MINIMUM])
    second = _resolve(make_ti_context, operator, 1, [_PATH, _BUCKET, _MINIMUM])

    assert first == [
        {"name": "path", "kind": "literal", "value": "a.csv"},
        {"name": "bucket", "kind": "literal", "value": "raw"},
        {"name": "minimum", "kind": "literal", "value": 0, "from_default": True},
    ]
    assert second[2] == {"name": "minimum", "kind": "literal", "value": 10}


@pytest.mark.parametrize(
    ("item", "options", "error"),
    [
        pytest.param(
            {"path": "a.csv", "other": 1}, {}, "unexpected keyword argument 'other'", id="unknown-key"
        ),
        pytest.param(
            {"path": "a.csv", "bucket": "x"}, {}, "mapping already partial argument: bucket", id="partial"
        ),
    ],
)
def test_expand_kwargs_fails_a_dict_that_python_rejects(
    mock_supervisor_comms, make_ti_context, item, options, error
):
    _responder(mock_supervisor_comms, rows=[item])

    with pytest.raises(TypeError, match=error):
        _resolve(make_ti_context, _expand_kwargs(**options), 0, [_PATH, _BUCKET, _MINIMUM])


def test_expand_kwargs_without_strict_replaces_a_partial_value(mock_supervisor_comms, make_ti_context):
    _responder(mock_supervisor_comms, rows=[{"path": "a.csv", "bucket": "other"}])

    resolved = _resolve(make_ti_context, _expand_kwargs(strict=False), 0, [_PATH, _BUCKET, _MINIMUM])

    assert resolved[1] == {"name": "bucket", "kind": "literal", "value": "other"}


def test_a_parameter_with_no_value_fails(mock_supervisor_comms, make_ti_context):
    _responder(mock_supervisor_comms, rows=[{}])
    with DAG("d"):

        @task
        def rows():
            return []

        @task
        def load(path): ...

        operator = load.expand_kwargs(rows()).operator

    with pytest.raises(ArgResolutionError, match="'path' has no value at this map index"):
        _resolve(make_ti_context, operator, 0, [_PATH])


def test_a_value_that_is_not_json_fails(make_ti_context):
    with DAG("d"):

        @task
        def load(path): ...

        operator = load.expand(path=[{1, 2}]).operator

    with pytest.raises(ArgResolutionError, match="'path' is not JSON-serializable"):
        _resolve(make_ti_context, operator, 0, [_PATH])


def _request(make_ti_context, entries: list[dict], map_index: int = 0) -> ResolveTaskArgs:
    ti_context = make_ti_context(dag_id="d", run_id="r").model_copy(
        update={"arg_bindings": _bindings(*entries), "expanded_ti_count": 2}
    )
    return ResolveTaskArgs(
        ti=_ti("load", map_index),
        ti_context=ti_context,
        bundle_info=BundleInfo(name="dags"),
        dag_rel_path="mapped.py",
    )


class TestResolveTaskArgs:
    def test_takes_the_models_of_the_executors_workload(self, make_ti_context):
        valid = _request(make_ti_context, [_PARAM])

        request = ResolveTaskArgs(
            ti=TaskInstanceDTO(**valid.ti.model_dump(), pool_slots=1, priority_weight=1),
            ti_context=valid.ti_context,
            bundle_info=WorkloadBundleInfo(name="dags", version="v1"),
            dag_rel_path="mapped.py",
        )

        assert request.ti == valid.ti
        assert request.bundle_info == BundleInfo(name="dags", version="v1")

    def test_keeps_the_stored_bindings_on_the_wire(self, make_ti_context):
        request = _request(make_ti_context, [{"name": "path", "kind": "param", "default": None}])

        received = ResolveTaskArgs.model_validate(request.model_dump(mode="json"))

        assert received == request
        (binding,) = received.ti_context.arg_bindings
        assert binding.model_dump(exclude_unset=True) == {"name": "path", "kind": "param", "default": None}

    def test_leaves_the_payload_out_of_its_repr(self, make_ti_context):
        request = _request(make_ti_context, [{"name": "secret-name", "kind": "param"}])

        assert "secret-name" not in repr(request)

    @pytest.mark.parametrize(
        ("import_timeout", "expected"),
        [("45", 45.0), ("0", None), ("-1", None)],
        ids=["set", "zero", "negative"],
    )
    def test_takes_its_timeout_from_dagbag_import_timeout(self, make_ti_context, import_timeout, expected):
        request = _request(make_ti_context, [_PARAM])

        with conf_vars({("core", "dagbag_import_timeout"): import_timeout}):
            assert request.get_timeout() == expected

    def test_a_lost_sidecar_or_a_timeout_fails_the_task_with_its_retries(self, make_ti_context):
        request = _request(make_ti_context, [_PARAM])

        assert request.get_fallback("The Python sidecar exited before it answered") == ArgBindingsFailed(
            outcome="fail", error="The Python sidecar exited before it answered"
        )


_DAG: dict[str, Any] = {
    "tasks": [
        {"__type": "operator", "__var": {"task_id": "rows"}},
        {
            "__type": "operator",
            "__var": {
                "task_id": "load",
                "_is_mapped": True,
                "_expand_input_attr": "op_kwargs_expand_input",
                "op_kwargs_expand_input": {
                    "type": "dict-of-lists",
                    "value": {
                        "__type": "dict",
                        "__var": {"path": {"__type": "xcomref", "__var": {"task_id": "rows"}}},
                    },
                },
                "_arg_bindings": [_PARAM],
            },
        },
    ],
    "task_group": {
        "_group_id": None,
        "children": {"rows": ["operator", "rows"], "load": ["operator", "load"]},
    },
}


def _dag_definition_request(make_ti_context, entries: list[dict], map_index: int = 0) -> ResolveTaskArgs:
    request = _request(make_ti_context, entries, map_index)
    return ResolveTaskArgs(ti=request.ti, ti_context=request.ti_context, dag=copy.deepcopy(_DAG))


class TestResolveTaskArgsOfADagDefinition:
    def test_comes_from_the_dag_or_from_the_dag_file(self, make_ti_context):
        request = _request(make_ti_context, [_PARAM])

        assert _dag_definition_request(make_ti_context, [_PARAM]).dag == _DAG
        with pytest.raises(ValueError, match="either the Dag file"):
            ResolveTaskArgs(ti=request.ti, ti_context=request.ti_context)
        with pytest.raises(ValueError, match="either the Dag file"):
            ResolveTaskArgs(
                ti=request.ti,
                ti_context=request.ti_context,
                bundle_info=request.bundle_info,
                dag_rel_path=request.dag_rel_path,
                dag=_DAG,
            )

    @pytest.mark.parametrize("given", ["bundle_info", "dag_rel_path"])
    def test_names_the_bundle_and_the_dag_file_together(self, make_ti_context, given):
        request = _request(make_ti_context, [_PARAM])

        with pytest.raises(ValueError, match="come together"):
            ResolveTaskArgs(ti=request.ti, ti_context=request.ti_context, **{given: getattr(request, given)})

    def test_keeps_the_dag_on_the_wire_and_out_of_its_repr(self, make_ti_context):
        request = _dag_definition_request(make_ti_context, [_PARAM])

        received = ResolveTaskArgs.model_validate(request.model_dump(mode="json"))

        assert received == request
        assert "rows" not in repr(request)

    @mock.patch("airflow.sdk.execution_time.task_runner.load_dag_task", autospec=True)
    def test_resolves_from_the_dag_without_importing_a_dag_file(self, mock_load, rows, make_ti_context):
        reply = resolve_task_args(_dag_definition_request(make_ti_context, [_PARAM], 1))

        assert reply == ArgBindingsResult.model_validate(
            {"bindings": [{"name": "path", "kind": "literal", "value": "skip"}]}
        )
        mock_load.assert_not_called()

    def test_fails_without_a_retry_when_the_dag_declares_other_bindings(self, rows, make_ti_context):
        reply = resolve_task_args(
            _dag_definition_request(make_ti_context, [{"name": "other", "kind": "param"}])
        )

        assert isinstance(reply, ArgBindingsFailed)
        assert reply.outcome == "fail_without_retry"
        assert "do not match" in reply.error

    def test_fails_with_its_retries_when_an_argument_has_no_value(self, make_ti_context):
        request = _dag_definition_request(make_ti_context, [_PARAM])
        request.dag["tasks"][1]["__var"]["op_kwargs_expand_input"]["value"]["__var"]["path"]["__var"] = {
            "task_id": "gone"
        }

        reply = resolve_task_args(request)

        assert reply == ArgBindingsFailed(
            outcome="fail", error="ArgResolutionError: Task 'gone' is not in the Dag"
        )


@pytest.mark.parametrize(
    ("map_index", "entries", "reply"),
    [
        pytest.param(
            0,
            [_PARAM],
            ArgBindingsResult.model_validate(
                {
                    "bindings": [{"name": "path", "kind": "literal", "value": "A.CSV"}],
                }
            ),
            id="resolved",
        ),
        pytest.param(
            1,
            [_PARAM],
            ArgBindingsFailed(outcome="skip", error="nothing to load"),
            id="skip",
        ),
        pytest.param(
            0,
            [{"name": "other", "kind": "param"}],
            ArgBindingsFailed(
                outcome="fail_without_retry",
                error="The task's stored arguments ['other'] do not match the ['path'] its Dag declares",
            ),
            id="mismatch",
        ),
    ],
)
@mock.patch("airflow.sdk.execution_time.task_runner.load_dag_task", autospec=True)
def test_the_reply_tells_how_the_task_ends(mock_load, rows, make_ti_context, map_index, entries, reply):
    mock_load.return_value = _expand_over_mapped_rows()

    assert resolve_task_args(_request(make_ti_context, entries, map_index)) == reply

    mock_load.assert_called_once_with(BundleInfo(name="dags"), "mapped.py", "d", "load")


@mock.patch("airflow.sdk.execution_time.task_runner.load_dag_task", autospec=True)
def test_a_task_that_is_not_a_taskflow_task_fails_without_retries(mock_load, make_ti_context):
    with DAG("d"):
        mock_load.return_value = BaseOperator(task_id="load")

    reply = resolve_task_args(_request(make_ti_context, [_PARAM]))

    assert reply == ArgBindingsFailed(
        outcome="fail_without_retry", error="Task 'load' is not a TaskFlow task in its Dag"
    )


@mock.patch("airflow.sdk.execution_time.task_runner.load_dag_task", autospec=True)
def test_any_other_error_fails_the_task_with_retries(mock_load, make_ti_context):
    mock_load.side_effect = LookupError("Dag 'd' is not in 'mapped.py'")

    reply = resolve_task_args(_request(make_ti_context, [_PARAM]))

    assert reply == ArgBindingsFailed(outcome="fail", error="LookupError: Dag 'd' is not in 'mapped.py'")


@mock.patch("airflow.sdk.execution_time.task_runner.load_dag_task", autospec=True)
def test_the_sidecar_routes_the_call_to_the_resolver(mock_load, rows, make_ti_context):
    mock_load.return_value = _expand_over_mapped_rows()
    app = SidecarApp.build(router)

    reply = app.handlers[ResolveTaskArgs](_request(make_ti_context, [_PARAM]), _CTX)

    assert app.handlers == {ResolveTaskArgs: resolve}
    assert reply == ArgBindingsResult.model_validate(
        {"bindings": [{"name": "path", "kind": "literal", "value": "A.CSV"}]}
    )


class _PathRow(BaseModel):
    path: str


class _RowsOperator(BaseOperator):
    deserialization_allowed_class_fields = ("output_type",)

    def __init__(self, *, output_type=str, **kwargs):
        super().__init__(**kwargs)
        self.output_type = output_type


def _row_path(row: _PathRow) -> str:
    return row.path


@pytest.fixture
def only_sdk_classes_are_allowed():
    """Stop the test conftest allowing the test classes, so only a registered class can be deserialized."""
    snapshot = set(_extra_allowed)
    with conf_vars({("core", "allowed_deserialization_classes"): "airflow.sdk.*"}):
        _clear_allow_list_caches()
        try:
            yield
        finally:
            _extra_allowed.clear()
            _extra_allowed.update(snapshot)
    _clear_allow_list_caches()


def _clear_allow_list_caches():
    for cached in (_get_patterns, _get_regexp_patterns, _match_glob, _match_regexp):
        cached.cache_clear()


@pytest.mark.usefixtures("only_sdk_classes_are_allowed")
@mock.patch("airflow.sdk.execution_time.task_runner.initialize_ti_bundle", autospec=True)
@mock.patch("airflow.dag_processing.dagbag.BundleDagBag", autospec=True)
def test_a_structured_upstream_output_is_read_as_a_python_task_reads_it(
    mock_bag, mock_bundle, mock_supervisor_comms, make_ti_context
):
    with DAG("d") as dag:
        rows = _RowsOperator(task_id="rows", output_type=_PathRow)

        @task
        def load(path): ...

        load.expand(path=rows.output.map(_row_path))
    mock_bundle.return_value.path = Path("/bundles/dags")
    mock_bag.return_value.dags = {"d": dag}
    _responder(mock_supervisor_comms, rows=serialize([_PathRow(path="a.csv"), _PathRow(path="b.csv")]))

    reply = resolve_task_args(_request(make_ti_context, [_PARAM], 1))

    assert reply == ArgBindingsResult.model_validate(
        {"bindings": [{"name": "path", "kind": "literal", "value": "b.csv"}]}
    )


_STUB_DAG_FILE = """
from airflow.sdk import DAG, task

with DAG("mapped_stub", schedule=None):

    @task.stub
    def rows(): ...

    @task.stub
    def load(path, bucket="raw"): ...

    load.expand(path=rows())
"""


def test_resolves_the_stub_task_of_a_dag_file_in_a_bundle(
    tmp_path, monkeypatch, mock_supervisor_comms, make_ti_context
):
    (tmp_path / "mapped.py").write_text(_STUB_DAG_FILE)
    bundles = [
        {
            "name": "dags",
            "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
            "kwargs": {"path": str(tmp_path), "refresh_interval": 1},
        }
    ]
    monkeypatch.setenv("AIRFLOW__DAG_PROCESSOR__DAG_BUNDLE_CONFIG_LIST", json.dumps(bundles))
    # Parsing a bundle's Dag file leaves its name in the environment.
    monkeypatch.setenv(_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME, "")
    _responder(mock_supervisor_comms, rows=["a.csv", "b.csv"])
    entries = [_PARAM, {"name": "bucket", "kind": "param", "default": "raw"}]
    request = _request(make_ti_context, entries, 1).model_copy(
        update={"ti": _ti("load", 1).model_copy(update={"dag_id": "mapped_stub"})}
    )

    reply = resolve_task_args(request)

    assert reply == ArgBindingsResult.model_validate(
        {
            "bindings": [
                {"name": "path", "kind": "literal", "value": "b.csv"},
                {"name": "bucket", "kind": "literal", "value": "raw", "from_default": True},
            ]
        }
    )


@pytest.mark.parametrize(
    "build",
    [
        pytest.param(lambda ti_context: ArgBindingsResult(bindings=[]), id="result"),
        pytest.param(lambda ti_context: ArgBindingsFailed(outcome="fail", error="boom"), id="failed"),
        pytest.param(
            lambda ti_context: ResolveTaskArgs(
                ti=_ti("load", 0),
                ti_context=ti_context,
                bundle_info=BundleInfo(name="dags"),
                dag_rel_path="mapped.py",
            ),
            id="request",
        ),
    ],
)
def test_a_message_keeps_its_type_when_the_unset_are_left_out(build, make_ti_context):
    message = build(make_ti_context(dag_id="d", run_id="r"))

    assert message.model_dump(exclude_unset=True)["type"] == type(message).__name__


def test_the_result_keeps_a_fallback_of_null_apart_from_no_fallback():
    result = ArgBindingsResult.model_validate(
        {
            "bindings": [
                {"name": "a", "kind": "literal", "value": 1, "kwarg": "a", "fallback": None},
                {"name": "b", "kind": "literal", "value": 2, "kwarg": "b"},
            ],
        }
    )

    with_null, without = result.model_dump()["bindings"]
    assert with_null == {"name": "a", "kind": "literal", "value": 1, "kwarg": "a", "fallback": None}
    assert without == {"name": "b", "kind": "literal", "value": 2, "kwarg": "b"}


def test_the_reply_keeps_a_fallback_of_null_across_the_sidecar_process_boundary():
    call = ResolveTaskArgs.model_construct()
    reply = ArgBindingsResult.model_validate(
        {
            "bindings": [
                {"name": "a", "kind": "literal", "value": 1, "kwarg": "a", "fallback": None},
                {"name": "b", "kind": "literal", "value": 2, "kwarg": "b"},
            ],
        }
    )

    outcome = answer_call(lambda call, ctx: reply, call, _CTX)

    assert isinstance(outcome, SidecarCallDone)
    read = read_reply(call, outcome)
    assert not isinstance(read, SidecarCallFailed)
    with_null, without = cast("ArgBindingsResult", read).model_dump()["bindings"]
    assert with_null["fallback"] is None
    assert "fallback" not in without


def test_the_reply_keeps_a_null_value_across_the_sidecar_process_boundary():
    call = ResolveTaskArgs.model_construct()
    reply = ArgBindingsResult.model_validate({"bindings": [{"name": "x", "kind": "literal", "value": None}]})

    outcome = answer_call(lambda call, ctx: reply, call, _CTX)

    assert isinstance(outcome, SidecarCallDone)
    read = read_reply(call, outcome)
    assert not isinstance(read, SidecarCallFailed)
    assert cast("ArgBindingsResult", read).model_dump()["bindings"] == [
        {"name": "x", "kind": "literal", "value": None}
    ]


def _cross_product():
    with DAG("d"):

        @task
        def load(a, b, scale=2): ...

        return load.expand(a=["x", "y"], b=[1, 2]).operator


def _over_a_mapped_producer():
    with DAG("d"):

        @task
        def produce(n):
            return n

        @task
        def load(a): ...

        return load.expand(a=produce.expand(n=[1, 2])).operator


def _over_zip_and_concat():
    with DAG("d"):

        @task
        def rows():
            return []

        @task
        def other():
            return []

        @task
        def load(pair, joined): ...

        first, second = rows(), other()
        return load.expand(pair=first.zip(second), joined=first.concat(second)).operator


def _over_a_dict():
    with DAG("d"):

        @task
        def rows():
            return {}

        @task
        def load(entry): ...

        return load.expand(entry=rows()).operator


def _entries(*names: str, **defaults) -> list[dict]:
    return [
        {"name": name, "kind": "param", **({"default": defaults[name]} if name in defaults else {})}
        for name in names
    ]


@pytest.mark.parametrize(
    ("make_task", "entries", "map_index", "expected"),
    [
        pytest.param(
            _cross_product,
            _entries("a", "b", "scale", scale=2),
            3,
            [
                {"name": "a", "kind": "literal", "value": "y"},
                {"name": "b", "kind": "literal", "value": 2},
                {"name": "scale", "kind": "literal", "value": 2, "from_default": True},
            ],
            id="cross-product-with-a-default",
        ),
        pytest.param(
            _over_a_mapped_producer,
            _entries("a"),
            1,
            [{"name": "a", "kind": "literal", "value": 20}],
            id="mapped-upstream",
        ),
        pytest.param(
            _over_zip_and_concat,
            _entries("pair", "joined"),
            1,
            [
                {"name": "pair", "kind": "literal", "value": ["a", "p"]},
                {"name": "joined", "kind": "literal", "value": "b"},
            ],
            id="zip-and-concat",
        ),
        pytest.param(
            _over_a_dict,
            _entries("entry"),
            1,
            [{"name": "entry", "kind": "literal", "value": ["k2", "v2"]}],
            id="dict-pairs",
        ),
    ],
)
def test_each_authoring_form_resolves_to_its_value_at_the_map_index(
    mock_supervisor_comms, make_ti_context, make_task, entries, map_index, expected
):
    _responder(
        mock_supervisor_comms,
        mapped={"produce": [10, 20]},
        rows={"k1": "v1", "k2": "v2"} if make_task is _over_a_dict else ["a", "b"],
        other=["p", "q"],
    )

    assert _resolve(make_ti_context, make_task(), map_index, entries) == expected


def _group_member(same_group: bool):
    """The ``load`` task of a mapped task group, whose argument is the group's or its sibling's."""
    with DAG("d") as dag:

        @task
        def rows():
            return []

        @task
        def make(x):
            return x

        @task
        def load(x, scale=3): ...

        @task_group
        def group(x):
            made = make(x)
            load(made if same_group else x)

        group.expand(x=rows())
    return dag.task_dict["group.load"]


@pytest.mark.parametrize(
    ("same_group", "entry", "expected"),
    [
        pytest.param(
            True,
            {"name": "x", "kind": "sequence", "task_id": "group.make"},
            {"name": "x", "kind": "literal", "value": ["b"]},
            id="same-group-upstream",
        ),
        pytest.param(
            False,
            {"name": "x", "kind": "param", "group_arg": {"group_id": "group", "key": "x"}},
            {"name": "x", "kind": "literal", "value": ["b"]},
            id="group-argument",
        ),
    ],
)
def test_a_task_group_member_resolves_as_a_python_task_does(
    mock_supervisor_comms, make_ti_context, same_group, entry, expected
):
    _responder(mock_supervisor_comms, mapped={"group.make": [["a"], ["b"]]}, rows=[["a"], ["b"]])
    operator = _group_member(same_group)
    scale = {"name": "scale", "kind": "literal", "value": 3, "from_default": True}

    assert _resolve(make_ti_context, operator, 1, [entry, scale]) == [expected, scale]


def test_a_reduce_stays_a_sequence_that_fetches_nothing(mock_supervisor_comms, make_ti_context):
    with DAG("d") as dag:

        @task
        def produce(n):
            return n

        @task
        def report(totals): ...

        report(produce.expand(n=[1, 2]))
    entry = {"name": "totals", "kind": "sequence", "task_id": "produce"}

    resolved = _resolve(make_ti_context, dag.task_dict["report"], 0, [entry])

    assert resolved == [entry]
    mock_supervisor_comms.send.assert_not_called()
