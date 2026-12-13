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

from airflow.providers.common.ai.batch.repair import REPAIRABLE_STATUSES, merge_repair, plan_repair
from airflow.providers.common.ai.exceptions import LLMBatchInputError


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
        "finish_reason": fields.get("finish_reason"),
    }


def _invalid(
    index: int, raw_output: str | None, message: str | None, finish_reason: str | None = None
) -> dict[str, Any]:
    return _row(
        index,
        "invalid_output",
        raw_output=raw_output,
        error={"type": "output_validation_error", "message": message, "stage": "output_validation"},
        finish_reason=finish_reason,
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

    def test_invalid_output_without_message(self):
        plan = plan_repair(["p"], [_invalid(0, "{}", None)])

        assert "Validation error:\n(no details)" in plan["requests"][0]["prompt"]

    @pytest.mark.parametrize("raw_output", [None, "", "  \n"])
    def test_invalid_output_without_an_answer_is_asked_again_unchanged(self, raw_output):
        request = {"prompt": "p", "max_tokens": 100}

        plan = plan_repair([request], [_invalid(0, raw_output, "no text content")])

        assert plan["requests"] == [request]

    @pytest.mark.parametrize("finish_reason", ["length", "max_tokens", "MAX_TOKENS", "max_output_tokens"])
    @pytest.mark.parametrize("raw_output", [None, '{"label": "posi'])
    def test_answer_cut_at_the_token_limit_gets_the_bigger_budget(self, finish_reason, raw_output):
        plan = plan_repair(
            ["a"],
            [_invalid(0, raw_output, "invalid json", finish_reason)],
            truncated_max_tokens=4096,
            batch_max_tokens=1024,
        )

        assert plan["requests"] == [{"prompt": "a", "max_tokens": 4096}]

    def test_answer_cut_at_the_token_limit_without_a_budget_is_asked_again_unchanged(self):
        plan = plan_repair(["a"], [_invalid(0, '{"label": "posi', "invalid json", "length")])

        assert plan["requests"] == [{"prompt": "a"}]

    def test_only_rows_cut_at_the_token_limit_get_the_bigger_budget(self):
        rows = [
            _invalid(0, None, "no text content", "content_filter"),
            _invalid(1, "{}", "field required", "stop"),
            _invalid(2, "{", "invalid json", "length"),
            _row(3, "error"),
        ]

        plan = plan_repair(["a", "b", "c", "d"], rows, truncated_max_tokens=4096, batch_max_tokens=1024)

        assert plan["requests"][0] == {"prompt": "a"}
        assert plan["requests"][1]["prompt"].startswith("b\n\n")
        assert "max_tokens" not in plan["requests"][1]
        assert plan["requests"][2] == {"prompt": "c", "max_tokens": 4096}
        assert plan["requests"][3] == {"prompt": "d"}

    def test_answer_cut_at_the_token_limit_keeps_a_larger_own_budget(self):
        request = {"prompt": "p", "max_tokens": 8000}

        plan = plan_repair(
            [request],
            [_invalid(0, None, "no text", "length")],
            truncated_max_tokens=4096,
            batch_max_tokens=1024,
        )

        assert plan["requests"][0]["max_tokens"] == 8000

    def test_truncated_max_tokens_needs_batch_max_tokens(self):
        with pytest.raises(ValueError, match="truncated_max_tokens needs batch_max_tokens"):
            plan_repair(["a"], [], truncated_max_tokens=4096)

    @pytest.mark.parametrize("truncated", [1024, 512])
    def test_truncated_max_tokens_must_be_above_the_batch_budget(self, truncated):
        with pytest.raises(ValueError, match="must be larger than batch_max_tokens"):
            plan_repair(["a"], [], truncated_max_tokens=truncated, batch_max_tokens=1024)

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

    @pytest.mark.parametrize("status", ["success", "errored", "succeeded", "invalid"])
    def test_rejects_statuses_outside_repairable(self, status):
        with pytest.raises(ValueError, match="must be row statuses from"):
            plan_repair(["a"], [], statuses=[status])

    def test_rejects_one_status_string(self):
        with pytest.raises(ValueError, match="not the string 'error'"):
            plan_repair(["a"], [], statuses="error")

    def test_accepts_every_repairable_status(self):
        assert plan_repair(["a"], [_row(0, "error")], statuses=REPAIRABLE_STATUSES)["indexes"] == [0]

    @pytest.mark.parametrize("requests", ["abc", {"prompt": "a"}, None])
    def test_rejects_requests_that_are_not_a_list(self, requests):
        with pytest.raises(ValueError, match="requests must be the list"):
            plan_repair(requests, [_row(0, "error")])

    def test_rejects_a_request_without_a_string_prompt(self):
        with pytest.raises(LLMBatchInputError, match="Request 1 must be a string or a dict"):
            plan_repair(["a", {"prompt": 1}], [_row(1, "error")])

    def test_reads_rows_from_an_iterator(self):
        rows = iter([_row(1, "error"), _row(0, "missing")])

        assert plan_repair(["a", "b"], rows)["indexes"] == [0, 1]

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

        merged = list(merge_repair(rows, repaired, [1, 2]))

        assert [(r["index"], r["status"], r["output"]) for r in merged] == [
            (0, "success", 1),
            (1, "success", 2),
            (2, "success", 3),
        ]
        assert [r["custom_id"] for r in merged] == ["abc-0", "abc-1", "abc-2"]

    def test_failed_repair_keeps_original_row(self):
        original = _invalid(0, "x", "bad")

        merged = list(merge_repair([original], [_invalid(0, "y", "still bad")], [0]))

        assert merged == [original]

    def test_round_trip_with_plan(self):
        requests = ["a", "b", "c"]
        rows = [_row(0, "success", output="A"), _invalid(1, "?", "bad"), _row(2, "missing")]
        plan = plan_repair(requests, rows)
        repaired = [_row(i, "success", output=f"fixed-{i}") for i in range(len(plan["requests"]))]

        merged = list(merge_repair(rows, repaired, plan["indexes"]))

        assert [r["output"] for r in merged] == ["A", "fixed-0", "fixed-1"]
        assert all(r["status"] == "success" for r in merged)

    def test_rejects_repaired_index_outside_plan(self):
        with pytest.raises(ValueError, match="outside the 1 repaired requests"):
            merge_repair([_row(0, "error")], [_row(1, "success")], [0])

    def test_keeps_the_order_of_the_original_rows(self):
        rows = [_row(2, "error"), _row(0, "success", output="A"), _invalid(1, "x", "bad")]

        merged = list(merge_repair(rows, [_row(0, "success", output="B")], [1]))

        assert [(r["index"], r["output"]) for r in merged] == [(2, None), (0, "A"), (1, "B")]

    def test_reads_original_rows_lazily(self):
        read = []

        def rows():
            for row in [_row(0, "success", output="A"), _row(1, "error")]:
                read.append(row["index"])
                yield row

        merged = merge_repair(rows(), [_row(0, "success", output="B")], [1])
        assert read == []

        assert next(merged)["output"] == "A"
        assert read == [0]

    def test_rejects_repaired_row_for_an_index_the_rows_lack(self):
        merged = merge_repair([_row(0, "error")], [_row(0, "success", output="B")], [5])

        with pytest.raises(ValueError, match=r"indexes \[5\] that the original rows do not have"):
            list(merged)
