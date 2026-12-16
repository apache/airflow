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

import json

import pytest

from airflow.providers.common.ai.utils.failure_diagnosis import (
    FailureDiagnosis,
    IncidentEvidence,
    build_diagnosis_prompt,
    validate_diagnosis,
)


@pytest.fixture
def evidence():
    return [
        IncidentEvidence(
            evidence_id="e1", source="extract", kind="task_log", text="Input not found."
        )
    ]


@pytest.fixture
def diagnosis():
    return FailureDiagnosis(
        summary="Input missing",
        suspected_cause="Upstream input unavailable",
        confidence="medium",
        evidence_ids=["e1"],
        recommendation="wait_for_input",
        rationale="The extract task reported that input was not found.",
    )


def test_prompt_preserves_evidence_provenance(evidence):
    result = json.loads(build_diagnosis_prompt(task_id="extract", evidence=evidence))
    assert result["task_id"] == "extract"
    assert result["evidence"][0]["evidence_id"] == "e1"
    assert result["evidence"][0]["source"] == "extract"


def test_duplicate_citations_rejected(evidence):
    with pytest.raises(ValueError, match="unique"):
        build_diagnosis_prompt(task_id="extract", evidence=evidence * 2)


@pytest.mark.parametrize(
    ("task_id", "max_characters", "error"),
    [
        ("", 100, "positive context limit"),
        ("extract", 0, "positive context limit"),
        ("extract", 10, "character limit"),
    ],
)
def test_prompt_limits(evidence, task_id, max_characters, error):
    with pytest.raises(ValueError, match=error):
        build_diagnosis_prompt(
            task_id=task_id, evidence=evidence, max_characters=max_characters
        )


def test_valid_diagnosis(diagnosis, evidence):
    assert validate_diagnosis(diagnosis, evidence) is diagnosis


def test_unknown_citation_rejected(diagnosis, evidence):
    diagnosis.evidence_ids = ["unavailable"]
    with pytest.raises(ValueError, match="unknown evidence"):
        validate_diagnosis(diagnosis, evidence)


@pytest.mark.parametrize(
    ("confidence", "recommendation"),
    [("high", "escalate"), ("low", "retry_review")],
)
def test_uncited_recommendation_rejected(diagnosis, confidence, recommendation):
    diagnosis.evidence_ids = []
    diagnosis.confidence = confidence
    diagnosis.recommendation = recommendation
    with pytest.raises(ValueError, match="without citations"):
        validate_diagnosis(diagnosis, [])


def test_missing_evidence_can_escalate(diagnosis):
    diagnosis.evidence_ids = []
    diagnosis.confidence = "low"
    diagnosis.recommendation = "escalate"
    assert validate_diagnosis(diagnosis, []) is diagnosis
