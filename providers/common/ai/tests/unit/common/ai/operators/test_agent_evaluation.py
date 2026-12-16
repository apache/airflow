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

import pytest

from airflow.providers.common.ai.operators.agent_evaluation import (
    AgentCandidateEvaluationOperator,
    EvaluationPolicy,
    evaluate_candidate,
)


@pytest.fixture
def inputs():
    return {
        "expected": {"a": "good", "b": "bad", "c": "bad"},
        "baseline": {"a": "good", "b": "good", "c": "good"},
        "candidate": {"a": "good", "b": "bad", "c": "bad"},
        "baseline_config": {"prompt": "classify"},
        "candidate_config": {"prompt": "classify using labels"},
        "policy": EvaluationPolicy(min_accuracy_gain=0.2),
    }


def test_improvement_report(inputs):
    report = evaluate_candidate(**inputs)
    assert report["passed"] is True
    assert report["case_count"] == 3
    assert report["baseline_accuracy"] == pytest.approx(1 / 3)
    assert report["candidate_accuracy"] == 1
    assert report["accuracy_gain"] == pytest.approx(2 / 3)
    assert report["improved_case_ids"] == ["b", "c"]
    assert report["regression_case_ids"] == []
    assert report["baseline_id"] != report["candidate_id"]


def test_regression_blocks_candidate(inputs):
    inputs["candidate"]["a"] = "bad"
    report = evaluate_candidate(**inputs)
    assert report["passed"] is False
    assert report["rejection_reasons"] == ["too_many_regressions"]
    assert report["regression_case_ids"] == ["a"]


def test_no_improvement_blocks_candidate(inputs):
    inputs["candidate"] = inputs["baseline"]
    assert evaluate_candidate(**inputs)["rejection_reasons"] == ["insufficient_accuracy_gain"]


def test_same_configuration_blocks_candidate(inputs):
    inputs["candidate_config"] = inputs["baseline_config"]
    assert evaluate_candidate(**inputs)["rejection_reasons"] == ["unchanged_configuration"]


def test_cost_limit(inputs):
    inputs["policy"] = EvaluationPolicy(max_candidate_cost=1.0)
    with pytest.raises(ValueError, match="cost measurement"):
        evaluate_candidate(**inputs)
    assert evaluate_candidate(**inputs, candidate_cost=1.0)["passed"] is True
    assert evaluate_candidate(**inputs, candidate_cost=1.1)["rejection_reasons"] == [
        "cost_limit_exceeded"
    ]


@pytest.mark.parametrize("cost", [-1.0, float("nan"), float("inf")])
def test_invalid_cost(inputs, cost):
    with pytest.raises(ValueError, match="candidate_cost"):
        evaluate_candidate(**inputs, candidate_cost=cost)


@pytest.mark.parametrize(
    "kwargs",
    [
        {"min_accuracy_gain": -0.1},
        {"min_accuracy_gain": 1.1},
        {"min_accuracy_gain": float("nan")},
        {"max_regressions": -1},
        {"max_candidate_cost": -1.0},
        {"max_candidate_cost": float("inf")},
    ],
)
def test_invalid_policy(kwargs):
    with pytest.raises(ValueError):
        EvaluationPolicy(**kwargs)


def test_empty_dataset(inputs):
    inputs["expected"] = {}
    with pytest.raises(ValueError, match="must not be empty"):
        evaluate_candidate(**inputs)


@pytest.mark.parametrize("key", ["baseline", "candidate"])
def test_missing_case(inputs, key):
    inputs[key].pop("a")
    with pytest.raises(ValueError, match="exactly the evaluation"):
        evaluate_candidate(**inputs)


def test_operator_returns_report(inputs):
    operator = AgentCandidateEvaluationOperator(task_id="compare", **inputs)
    assert operator.execute({}) == evaluate_candidate(**inputs)
