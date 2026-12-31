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

import os
from types import SimpleNamespace
from unittest import mock

import pytest

from airflow.sdk import Asset
from airflow.sdk.definitions.context import (
    _AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME,
    _AIRFLOW_PARSING_CONTEXT_DAG_ID,
    _AIRFLOW_PARSING_CONTEXT_TASK_ID,
    Context,
    clone_context,
    context_merge,
    get_current_context,
    get_parsing_context,
)
from airflow.sdk.execution_time.context import InletEventsAccessors, set_indexed_context


def test_context_required_and_optional_keys():
    assert Context.__total__ is True
    optional_keys = {
        k
        for k, v in Context.__annotations__.items()
        if getattr(v, "__forward_arg__", str(v)).startswith("NotRequired[")
    }
    required_keys = set(Context.__annotations__.keys()) - optional_keys
    assert {"ti", "task", "dag", "dag_run", "run_id", "task_instance"} <= required_keys
    assert {
        "asset_state_store",
        "callback",
        "data_interval_end",
        "data_interval_start",
        "deadline",
        "exception",
        "expanded_ti_count",
        "loop",
        "map_index_template",
        "partition_date",
        "partition_key",
        "prev_data_interval_end_success",
        "prev_data_interval_start_success",
        "prev_end_date_success",
        "prev_start_date_success",
        "reason",
        "templates_dict",
        "test_mode",
        "try_number",
    } == optional_keys


def test_context_merge_updates_empty_dict_in_place():
    context: dict = {}
    context_merge(context, {"a": 1}, templates_dict={"b": 2})
    assert context == {"a": 1, "templates_dict": {"b": 2}}


class TestCurrentContext:
    def test_current_context_no_context_raise(self):
        with pytest.raises(RuntimeError):
            get_current_context()

    def test_get_current_context_with_context(self, monkeypatch):
        mock_context = {"ti": "task_instance", "key": "value"}
        monkeypatch.setattr(
            "airflow.sdk.definitions._internal.contextmanager._CURRENT_CONTEXT", [mock_context]
        )
        result = get_current_context()
        assert result == mock_context

    def test_get_current_context_without_context(self, monkeypatch):
        monkeypatch.setattr("airflow.sdk.definitions._internal.contextmanager._CURRENT_CONTEXT", [])
        with pytest.raises(RuntimeError, match="Current context was requested but no context was found!"):
            get_current_context()

    def test_get_current_context_prefers_an_indexed_context_until_it_is_reset(self, monkeypatch):
        """Inside ``set_indexed_context`` the iteration's context wins; once reset, the task's own is back."""
        task_context = {"ti": "task_instance"}
        indexed_context = {"ti": "indexed_task_instance"}
        monkeypatch.setattr(
            "airflow.sdk.definitions._internal.contextmanager._CURRENT_CONTEXT", [task_context]
        )

        with set_indexed_context(indexed_context):  # type: ignore[arg-type]
            assert get_current_context() is indexed_context

        assert get_current_context() is task_context
        monkeypatch.setattr("airflow.sdk.definitions._internal.contextmanager._CURRENT_CONTEXT", [])
        with pytest.raises(RuntimeError, match="Current context was requested but no context was found!"):
            get_current_context()

    def test_clone_context_deep_and_shallow_copy_semantics(self):
        outlet_events = [Asset(name="dummy")]
        inlet_events = InletEventsAccessors(inlets=[])

        dag_run = SimpleNamespace(
            dag_id="dag",
            run_id="r1",
            logical_date=None,
            data_interval_start=None,
            data_interval_end=None,
            run_after=None,
            start_date=None,
            end_date=None,
            clear_number=None,
            run_type=None,
            state=None,
            conf=None,
            triggering_user_name=None,
            consumed_asset_events=[],
            partition_key=None,
            note=None,
        )

        actual = Context()
        actual.update(
            {
                "params": {"p": {"n": 1}},
                "templates_dict": {"tpl": ["a", {"x": 1}]},
                "inlets": [object()],
                "outlets": [object()],
                "outlet_events": outlet_events,
                "inlet_events": inlet_events,
                "dag_run": dag_run,
            }
        )
        cloned = clone_context(actual)

        assert cloned is not actual

        actual["params"]["p"]["n"] = 999
        assert cloned["params"]["p"]["n"] == 1

        actual["templates_dict"]["tpl"][1]["x"] = 42
        assert cloned["templates_dict"]["tpl"][1]["x"] == 1

        actual["outlet_events"].append(Asset(name="another"))
        assert cloned["outlet_events"] is actual["outlet_events"]
        assert len(cloned["outlet_events"]) == 2
        assert Asset(name="another") in cloned["outlet_events"]
        assert cloned["inlet_events"] is actual["inlet_events"]

        actual["dag_run"].dag_id = "changed"
        assert cloned["dag_run"].dag_id == "changed"

    def test_clone_context_without_inlet_events_or_dag_run(self):
        """A partial context built outside the runner may lack both keys and still clones."""
        actual = Context()
        actual.update({"params": {"p": 1}, "outlet_events": [Asset(name="a")]})

        cloned = clone_context(actual)

        assert cloned["params"] == {"p": 1}
        assert cloned["outlet_events"] is actual["outlet_events"]
        assert "inlet_events" not in cloned
        assert "dag_run" not in cloned


class TestParsingContext:
    @pytest.mark.parametrize("bundle_name", ["my-bundle", None])
    def test_bundle_name_is_read_without_changing_tuple_shape(self, bundle_name):
        env = {_AIRFLOW_PARSING_CONTEXT_DAG_ID: "my_dag", _AIRFLOW_PARSING_CONTEXT_TASK_ID: "my_task"}
        with mock.patch.dict(os.environ, env):
            os.environ.pop(_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME, None)
            if bundle_name is not None:
                os.environ[_AIRFLOW_PARSING_CONTEXT_BUNDLE_NAME] = bundle_name
            context = get_parsing_context()

            dag_id, task_id = context
            assert (dag_id, task_id) == ("my_dag", "my_task")
            assert context.bundle_name == bundle_name
