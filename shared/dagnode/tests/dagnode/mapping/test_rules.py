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

import datetime

import pytest

from airflow_shared.dagnode.mapping.nodes import Concat, ForeignTask, Map, NestedRefs, Value, XComRef, Zip
from airflow_shared.dagnode.mapping.rules import (
    build_group_arg_outside_error,
    check_expand_kwargs_dict,
    check_expand_trigger_rule,
    check_foreign_expand,
    check_foreign_task,
    check_group_arg_key,
    check_mapped_parameters,
    check_return_value_keys,
    check_trigger_rule,
    prevent_duplicates,
)

A = XComRef("a")
B = XComRef("b")
MAPPED = XComRef("m", needs_expansion=True, is_mapped=True)
CUSTOM_KEY = XComRef("a", key="rows", producer="<Task(Op): a>")


class TestGeneralRules:
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param({"x": Map(Zip((A, CUSTOM_KEY)))}, id="nested-in-expand"),
            pytest.param([{"x": NestedRefs((CUSTOM_KEY,))}], id="in-expand-kwargs-dict"),
            pytest.param(CUSTOM_KEY, id="expand-kwargs-input"),
        ],
    )
    def test_custom_key_is_rejected(self, value):
        with pytest.raises(
            ValueError, match="cannot map over XCom with custom key 'rows' from <Task\\(Op\\): a>"
        ):
            check_return_value_keys(value)

    def test_return_value_key_passes(self):
        check_return_value_keys({"x": Concat((A, B)), "y": Value([1])})

    @pytest.mark.parametrize(
        ("kwargs2", "error"),
        [({"x": 1}, "partial argument: x$"), ({"x": 1, "y": 2}, "partial arguments: x, y$")],
    )
    def test_duplicates_are_rejected(self, kwargs2, error):
        with pytest.raises(TypeError, match=error):
            prevent_duplicates({"x": 0, "y": 0}, kwargs2, fail_reason="partial")

    def test_trigger_rule_always_is_rejected(self):
        with pytest.raises(
            ValueError, match="within a mapped task group is not allowed with trigger rule 'always'"
        ):
            check_trigger_rule("always", where="a mapped task group")

    def test_trigger_rule_message_names_what_the_task_takes(self):
        with pytest.raises(ValueError, match="Task-generated iterating within a task using 'iterate'"):
            check_trigger_rule("always", where="a task using 'iterate'", noun="iterating")

    def test_other_trigger_rule_passes(self):
        check_trigger_rule("all_success", where="a mapped task group")

    @pytest.mark.parametrize(
        ("value", "rejected"),
        [
            pytest.param({"x": A}, True, id="expand-upstream"),
            pytest.param({"x": Map(A)}, True, id="expand-map"),
            pytest.param({"x": Value([1])}, False, id="expand-literal"),
            pytest.param({"x": NestedRefs((A,))}, False, id="expand-literal-holding-upstream"),
            pytest.param([{"x": A}], True, id="expand-kwargs-dict-holding-upstream"),
            pytest.param(A, False, id="expand-kwargs-upstream"),
            pytest.param([A, {"x": Value(1)}], False, id="expand-kwargs-upstream-item"),
        ],
    )
    def test_expand_trigger_rule_follows_what_python_checks(self, value, rejected):
        if not rejected:
            check_expand_trigger_rule("always", value, where="a task using 'expand'")
            return
        with pytest.raises(ValueError, match="is not allowed with trigger rule 'always'"):
            check_expand_trigger_rule("always", value, where="a task using 'expand'")

    def test_mapped_parameters_without_a_value_are_rejected_in_order(self):
        with pytest.raises(ValueError, match=r"Task 't' mapping gives no value for parameters \['b', 'a'\]"):
            check_mapped_parameters("Task 't'", ["b", "c", "a"], {"c"})

    def test_mapped_parameters_with_values_pass(self):
        check_mapped_parameters("Task 't'", ["a"], {"a", "b"})


class TestExpandKwargsDict:
    @pytest.mark.parametrize(
        ("keys", "kwargs", "error"),
        [
            pytest.param({"a", "z"}, {}, r"unknown parameters \['z'\]", id="unknown"),
            pytest.param(
                {"a", "b"}, {"partial": {"b"}}, r"passes \['b'\], which partial", id="strict-overlap"
            ),
            pytest.param({"b"}, {}, r"gives no value for parameters \['a'\]", id="missing"),
        ],
    )
    def test_a_dict_that_cannot_create_an_instance_is_rejected(self, keys, kwargs, error):
        args = {"parameters": ["a", "b"], "required": ["a"], "partial": set(), "strict": True, **kwargs}
        with pytest.raises(ValueError, match=error):
            check_expand_kwargs_dict("Task 't'", keys, **args)

    def test_a_task_that_takes_any_keyword_accepts_any_key(self):
        check_expand_kwargs_dict(
            "Task 't'", {"a", "z"}, parameters=None, required=["a"], partial=(), strict=True
        )

    def test_a_dict_may_override_partial_when_not_strict(self):
        check_expand_kwargs_dict(
            "Task 't'", {"a"}, parameters=["a"], required=["a"], partial={"a"}, strict=False
        )


class TestForeignExpand:
    @pytest.mark.parametrize(
        "value",
        [
            pytest.param({"x": Map(Zip((A, B)))}, id="outermost-map"),
            pytest.param({"x": Concat((A, Zip((A, B))))}, id="zip-in-concat"),
            pytest.param({"x": Zip((A, B), fillvalue=Value(None))}, id="json-fillvalue"),
            pytest.param({"x": MAPPED, "y": Value([1, 2])}, id="mapped-upstream-and-literal"),
            pytest.param({"x": Value((1, 2))}, id="literal-tuple"),
            pytest.param(Map(A), id="expand-kwargs-input"),
            pytest.param([A, {"x": Value(1)}], id="expand-kwargs-items"),
        ],
    )
    def test_deliverable_shape_passes(self, value):
        check_foreign_expand(value, "Task 't'")

    @pytest.mark.parametrize(
        ("value", "error"),
        [
            pytest.param({"x": Zip((Map(A), B))}, r"'x' has a map\(\) inside a zip\(\)", id="map-in-zip"),
            pytest.param(
                {"x": Concat((Map(A), B))}, r"map\(\) inside a zip\(\) or concat", id="map-in-concat"
            ),
            pytest.param({"x": Zip((A, Zip((A, B))))}, r"zip\(\) inside a zip\(\)", id="zip-in-zip"),
            pytest.param({"x": CUSTOM_KEY}, "indexing an output by a custom key", id="custom-key"),
            pytest.param(
                {"x": Zip((A, B), fillvalue=Value({1}))},
                "zip\\(\\) fillvalue received a literal of type set",
                id="fillvalue",
            ),
            pytest.param(
                {"x": Zip((A, B), fillvalue=B)},
                "zip\\(\\) fillvalue received an upstream task output",
                id="upstream-fillvalue",
            ),
            pytest.param({"x": Value([datetime.date(2026, 1, 1)])}, "not JSON-serializable", id="literal"),
            pytest.param({"x": Value(5)}, "'x' is a literal of type int", id="literal-not-a-list-or-dict"),
            pytest.param({"x": NestedRefs((A,))}, "nested inside", id="nested-ref"),
            pytest.param([Zip((A, B))], "item receives a whole map", id="whole-kwargs-item"),
            pytest.param(
                [MAPPED], "whole output of the mapped task 'm', a list rather than a dict", id="mapped-item"
            ),
            pytest.param([{"x": A}], "literal dict cannot hold one", id="ref-in-literal-dict"),
            pytest.param(
                [{"x": NestedRefs((A,))}], "literal dict cannot hold one", id="nested-ref-in-literal-dict"
            ),
            pytest.param([{"x": Value(float("nan"))}], "not JSON-serializable", id="nan-in-literal-dict"),
        ],
    )
    def test_undeliverable_shape_is_rejected(self, value, error):
        with pytest.raises(ValueError, match=error):
            check_foreign_expand(value, "Task 't'")


class TestForeignTask:
    @pytest.mark.parametrize(
        ("arg", "error"),
        [
            pytest.param(Map(A), "'y' receives a whole map", id="whole-map"),
            pytest.param(Zip((CUSTOM_KEY, B)), "references the XCom key 'rows'", id="key-before-shape"),
            pytest.param(Value(object()), "not JSON-serializable", id="literal"),
        ],
    )
    def test_bad_whole_argument_is_rejected(self, arg, error):
        with pytest.raises(ValueError, match=error):
            check_foreign_task(ForeignTask("Task 't'", {"y": arg}))

    def test_mapped_upstream_bound_whole_passes(self):
        check_foreign_task(ForeignTask("Task 't'", {"y": MAPPED}, {"x": A}))

    @pytest.mark.parametrize(
        ("producer", "group_ids", "rejected"),
        [
            pytest.param(XComRef("p", is_mapped=True, group_ids=("g",)), ("g",), True, id="mapped-in-shared"),
            pytest.param(XComRef("p", group_ids=("inner", "g")), ("g",), True, id="in-nested-group"),
            pytest.param(XComRef("p", group_ids=("g",)), ("g",), False, id="unmapped-in-shared"),
            pytest.param(
                XComRef("p", is_mapped=True, group_ids=("other",)), ("g",), False, id="no-shared-group"
            ),
        ],
    )
    def test_read_inside_a_shared_mapped_group(self, producer, group_ids, rejected):
        task = ForeignTask("Task 't'", {"y": producer}, group_ids=group_ids)
        if not rejected:
            check_foreign_task(task)
            return
        with pytest.raises(
            ValueError, match="'p', which is mapped again inside the mapped task group they share"
        ):
            check_foreign_task(task)

    @pytest.mark.parametrize("expand", [pytest.param(A, id="input"), pytest.param([A], id="item")])
    def test_mapped_fallback_of_upstream_mapping_is_rejected_unless_strict(self, expand):
        check_foreign_task(ForeignTask("Task 't'", {"y": MAPPED}, expand, strict=True))
        with pytest.raises(ValueError, match="'y' falls back to the whole output of the mapped task 'm'"):
            check_foreign_task(ForeignTask("Task 't'", {"y": MAPPED}, expand, strict=False))

    def test_mapped_fallback_of_literal_mapping_passes(self):
        check_foreign_task(ForeignTask("Task 't'", {"y": MAPPED}, [{"x": Value(1)}], strict=False))


class TestGroupArg:
    def test_outside_error_names_the_reader(self):
        error = build_group_arg_outside_error("Task 't' parameter 'x'")

        assert str(error).startswith("Task 't' parameter 'x' reads an argument of a mapped task group")

    @pytest.mark.parametrize(
        "expand",
        [
            pytest.param({"k": Value([1])}, id="expand"),
            pytest.param([{"k": Value(1)}, A], id="expand-kwargs-dict-and-upstream"),
            pytest.param(A, id="upstream-expand-kwargs"),
        ],
    )
    def test_a_key_the_group_gives_passes(self, expand):
        check_group_arg_key("Task 't' parameter 'x'", "g", "k", expand)

    @pytest.mark.parametrize(
        ("expand", "error"),
        [
            pytest.param({"j": Value([1])}, r"'g' expand\(\) gives no value for 'k'", id="expand"),
            pytest.param(
                [{"k": Value(1)}, {"j": Value(2)}],
                r"'g' expand_kwargs\(\) dict gives no value for 'k', which Task 't' parameter 'x' reads",
                id="expand-kwargs-dict",
            ),
        ],
    )
    def test_a_key_the_group_may_lack_is_rejected(self, expand, error):
        with pytest.raises(ValueError, match=error):
            check_group_arg_key("Task 't' parameter 'x'", "g", "k", expand)
