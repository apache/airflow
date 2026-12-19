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

from unittest.mock import MagicMock, patch

import pytest

from airflow.providers.common.ai.operators.llm_rerank import LLMRerankOperator, _Score, _Scores


def _run(op, scores):
    """Execute ``op`` with the model returning ``scores`` as (number, score) pairs."""
    result = MagicMock(spec=["output"], output=_Scores(scores=[_Score(number=n, score=s) for n, s in scores]))
    with (
        patch.object(op, "_create_agent", autospec=True) as create_agent,
        patch.object(op, "_run_llm", autospec=True, return_value=result) as run_llm,
    ):
        output = op.execute(context={})
    return output, create_agent, run_llm


def test_reorders_by_score_and_keeps_unscored_candidates_last():
    candidates = [
        {"text": "a" * 50, "metadata": {"company": "A", "year": 2024}, "score": 0.9},
        {"text": "b", "metadata": {"company": "B"}},
        {"text": "c"},
        {"text": "d"},
    ]
    op = LLMRerankOperator(
        task_id="rerank",
        llm_conn_id="llm",
        query="Which risks grew?",
        candidates=candidates,
        top_n=3,
        max_chars_per_candidate=10,
        metadata_fields=["company"],
        system_prompt="Prefer the latest filing.",
    )

    # 3 ties with 2 and keeps its later place; a duplicate and an unknown number are ignored; 4 is unscored.
    output, create_agent, run_llm = _run(op, [(3, 9), (1, 5), (2, 9), (3, 1), (7, 10)])

    assert [(c["text"][0], c["rerank_score"], c["original_rank"]) for c in output["chunks"]] == [
        ("b", 9, 1),
        ("c", 9, 2),
        ("a", 5, 0),
    ]
    assert output["chunks"][2]["score"] == 0.9
    assert "Prefer the latest filing." in create_agent.call_args.kwargs["instructions"]
    prompt = run_llm.call_args.args[2]
    assert f"[1] (company: A) {'a' * 10}\n" in prompt
    assert "year" not in prompt


def test_accepts_the_retrieval_operator_output():
    op = LLMRerankOperator(
        task_id="rerank",
        llm_conn_id="llm",
        query="q",
        candidates={"query": "q", "chunks": [{"text": "x"}, {"text": "y"}]},
    )

    output, _, _ = _run(op, [(2, 8), (1, 3)])

    assert [c["text"] for c in output["chunks"]] == ["y", "x"]


@pytest.mark.parametrize("refused", ["output_type", "require_approval"])
def test_refuses_options_that_do_not_apply(refused):
    with pytest.raises(TypeError, match=refused):
        LLMRerankOperator(task_id="rerank", llm_conn_id="llm", query="q", candidates=[], **{refused: True})
