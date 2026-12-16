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
"""Paired, deterministic evaluation of candidate agent configurations."""

from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from airflow.providers.common.compat.sdk import BaseOperator


def _digest(value: Any) -> str:
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False, allow_nan=False).encode()
    ).hexdigest()


@dataclass(frozen=True)
class EvaluationPolicy:
    """Quality and cost requirements for a candidate configuration."""

    min_accuracy_gain: float = 0.0
    max_regressions: int = 0
    max_candidate_cost: float | None = None

    def __post_init__(self) -> None:
        if not math.isfinite(self.min_accuracy_gain) or not 0 <= self.min_accuracy_gain <= 1:
            raise ValueError("min_accuracy_gain must be finite and between zero and one.")
        if self.max_regressions < 0:
            raise ValueError("max_regressions must not be negative.")
        if self.max_candidate_cost is not None and (
            not math.isfinite(self.max_candidate_cost) or self.max_candidate_cost < 0
        ):
            raise ValueError("max_candidate_cost must be finite and non-negative.")


def evaluate_candidate(
    *,
    expected: Mapping[str, str],
    baseline: Mapping[str, str],
    candidate: Mapping[str, str],
    baseline_config: Mapping[str, Any],
    candidate_config: Mapping[str, Any],
    policy: EvaluationPolicy,
    candidate_cost: float | None = None,
) -> dict[str, Any]:
    """
    Compare predictions from both configurations on the same held-out cases.

    Exact string match is deliberate for labeled classification tasks. A passing
    report is not an approval; the caller must use a separate human review step.
    """
    if not expected:
        raise ValueError("The evaluation dataset must not be empty.")
    if expected.keys() != baseline.keys() or expected.keys() != candidate.keys():
        raise ValueError("Both prediction sets must contain exactly the evaluation case IDs.")
    if candidate_cost is not None and (not math.isfinite(candidate_cost) or candidate_cost < 0):
        raise ValueError("candidate_cost must be finite and non-negative.")
    if policy.max_candidate_cost is not None and candidate_cost is None:
        raise ValueError("A cost measurement is required when a cost ceiling is configured.")

    baseline_id = _digest(baseline_config)
    candidate_id = _digest(candidate_config)
    baseline_correct = {key for key, label in expected.items() if baseline[key] == label}
    candidate_correct = {key for key, label in expected.items() if candidate[key] == label}
    regressions = sorted(baseline_correct - candidate_correct)
    improvements = sorted(candidate_correct - baseline_correct)
    count = len(expected)
    gain = (len(candidate_correct) - len(baseline_correct)) / count
    reasons = []
    if baseline_id == candidate_id:
        reasons.append("unchanged_configuration")
    if gain < policy.min_accuracy_gain or gain <= 0:
        reasons.append("insufficient_accuracy_gain")
    if len(regressions) > policy.max_regressions:
        reasons.append("too_many_regressions")
    if (
        policy.max_candidate_cost is not None
        and candidate_cost is not None
        and candidate_cost > policy.max_candidate_cost
    ):
        reasons.append("cost_limit_exceeded")

    return {
        "baseline_id": baseline_id,
        "candidate_id": candidate_id,
        "dataset_id": _digest(expected),
        "case_count": count,
        "baseline_accuracy": len(baseline_correct) / count,
        "candidate_accuracy": len(candidate_correct) / count,
        "accuracy_gain": gain,
        "regression_case_ids": regressions,
        "improved_case_ids": improvements,
        "candidate_cost": candidate_cost,
        "passed": not reasons,
        "rejection_reasons": reasons,
    }


class AgentCandidateEvaluationOperator(BaseOperator):
    """Evaluate a proposed agent configuration without promoting it."""

    template_fields = (
        "expected",
        "baseline",
        "candidate",
        "baseline_config",
        "candidate_config",
        "candidate_cost",
    )

    def __init__(
        self,
        *,
        expected: Mapping[str, str],
        baseline: Mapping[str, str],
        candidate: Mapping[str, str],
        baseline_config: Mapping[str, Any],
        candidate_config: Mapping[str, Any],
        policy: EvaluationPolicy | None = None,
        candidate_cost: float | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        self.expected = expected
        self.baseline = baseline
        self.candidate = candidate
        self.baseline_config = baseline_config
        self.candidate_config = candidate_config
        self.policy = policy or EvaluationPolicy()
        self.candidate_cost = candidate_cost

    def execute(self, context: Any) -> dict[str, Any]:
        return evaluate_candidate(
            expected=self.expected,
            baseline=self.baseline,
            candidate=self.candidate,
            baseline_config=self.baseline_config,
            candidate_config=self.candidate_config,
            policy=self.policy,
            candidate_cost=self.candidate_cost,
        )
