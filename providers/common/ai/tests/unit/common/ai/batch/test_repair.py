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

from typing import Any

import pytest

from airflow.providers.common.ai.batch.repair import merge_repair, plan_repair


def _row(index: int, status: str, **fields: Any) -> dict[str, Any]:
    return {
        "custom_id": f"abc-{index}",
        "index": index,
        "status": status,
        "output": fields.get("output"),
        "raw_output": fields.get("raw_output"),
        "error": fields.get("error"),
        "model": "m",
        "usage": None,
        "finish_reason": None,
    }


def _invalid(index: int, raw_output: str | None, message: str | None) -> dict[str, Any]:
    return _row(
        index,
        "invalid_output",
        raw_output=raw_output,
        error={"type": "output_validation_error", "message": message, "stage": "output_validation"},
    )


class TestPlanRepair:
    def test_selects_every_failed_row_in_index_order(self):
        requests = ["a", "b", "c", "d", "e", "f"]
        rows = [
            _row(5, "missing"),
            _row(0, "success", output="ok"),
            _row(3, "expired"),
            _row(1, "error", error={"message": "rejected"}),
            _row(4, "cancelled"),
            _invalid(2, "{}", "field required"),
        ]

        plan = plan_repair(requests, rows)

        assert plan["indexes"] == [1, 2, 3, 4, 5]
        prompts = [r["prompt"] for r in plan["requests"]]
        assert prompts[0] == "b"
        assert prompts[1].startswith("c\n\n")
        assert prompts[2:] == ["d", "e", "f"]

    def test_invalid_output_prompt_carries_previous_answer_and_error(self):
        plan = plan_repair(["Extract the total"], [_invalid(0, '{"total": "12,5"}', "total: not a number")])

        prompt = plan["requests"][0]["prompt"]
        assert prompt.startswith("Extract the total\n\n")
        assert '{"total": "12,5"}' in prompt
        assert "total: not a number" in prompt

    def test_invalid_output_without_text_or_message(self):
        plan = plan_repair(["p"], [_invalid(0, None, None)])

        prompt = plan["requests"][0]["prompt"]
        assert "Previous answer:\n(empty)" in prompt
        assert "Validation error:\n(no details)" in prompt

    def test_other_statuses_keep_the_request_unchanged(self):
        request = {"prompt": "p", "model": "openai:gpt-5-mini", "max_tokens": 50, "params": {"seed": 1}}

        plan = plan_repair([request], [_row(0, "error")])

        assert plan["requests"] == [request]
        assert plan["requests"][0] is not request

    def test_does_not_change_the_callers_request(self):
        request = {"prompt": "p"}

        plan_repair([request], [_invalid(0, "x", "bad")])

        assert request == {"prompt": "p"}

    def test_statuses_narrows_the_selection(self):
        rows = [_invalid(0, "x", "bad"), _row(1, "error")]

        plan = plan_repair(["a", "b"], rows, statuses=["invalid_output"])

        assert plan["indexes"] == [0]

    def test_nothing_to_repair(self):
        assert plan_repair(["a"], [_row(0, "success", output="ok")]) == {"requests": [], "indexes": []}

    def test_rejects_success_in_statuses(self):
        with pytest.raises(ValueError, match="must not include 'success'"):
            plan_repair(["a"], [], statuses=["success"])

    def test_rejects_row_outside_requests(self):
        with pytest.raises(ValueError, match="outside the 1 requests"):
            plan_repair(["a"], [_row(1, "error")])


class TestMergeRepair:
    def test_puts_repaired_successes_back_at_original_indexes(self):
        rows = [_row(0, "success", output=1), _invalid(1, "x", "bad"), _row(2, "error")]
        repaired = [
            {**_row(0, "success", output=2), "custom_id": "def-0"},
            {**_row(1, "success", output=3), "custom_id": "def-1"},
        ]

        merged = merge_repair(rows, repaired, [1, 2])

        assert [(r["index"], r["status"], r["output"]) for r in merged] == [
            (0, "success", 1),
            (1, "success", 2),
            (2, "success", 3),
        ]
        assert [r["custom_id"] for r in merged] == ["abc-0", "abc-1", "abc-2"]

    def test_failed_repair_keeps_original_row(self):
        original = _invalid(0, "x", "bad")

        merged = merge_repair([original], [_invalid(0, "y", "still bad")], [0])

        assert merged == [original]

    def test_round_trip_with_plan(self):
        requests = ["a", "b", "c"]
        rows = [_row(0, "success", output="A"), _invalid(1, "?", "bad"), _row(2, "missing")]
        plan = plan_repair(requests, rows)
        repaired = [_row(i, "success", output=f"fixed-{i}") for i in range(len(plan["requests"]))]

        merged = merge_repair(rows, repaired, plan["indexes"])

        assert [r["output"] for r in merged] == ["A", "fixed-0", "fixed-1"]
        assert all(r["status"] == "success" for r in merged)

    def test_rejects_repaired_index_outside_plan(self):
        with pytest.raises(ValueError, match="outside the 1 repaired requests"):
            merge_repair([_row(0, "error")], [_row(1, "success")], [0])
