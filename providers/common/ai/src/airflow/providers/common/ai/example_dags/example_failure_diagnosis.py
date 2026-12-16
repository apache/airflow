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
"""Example of recommendation-only failure diagnosis with structured model output."""

from __future__ import annotations

from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.providers.common.ai.utils.failure_diagnosis import (
    DIAGNOSIS_INSTRUCTIONS,
    FailureDiagnosis,
    IncidentEvidence,
    build_diagnosis_prompt,
    validate_diagnosis,
)
from airflow.providers.common.compat.sdk import dag, task


@dag(schedule=None, catchup=False, tags=["example"])
def example_failure_diagnosis():
    @task
    def collect_evidence() -> list[dict]:
        # Replace these sample observations with sanitized records from monitoring.
        return [
            {
                "evidence_id": "log-1",
                "source": "daily_orders.extract",
                "kind": "task_log",
                "text": "Input file for the scheduled partition was not found.",
            },
            {
                "evidence_id": "asset-1",
                "source": "orders_input",
                "kind": "dependency",
                "text": "The input producer has not completed this partition.",
            },
        ]

    @task
    def prepare_prompt(records: list[dict]) -> str:
        return build_diagnosis_prompt(
            task_id="daily_orders.extract",
            evidence=[IncidentEvidence.model_validate(record) for record in records],
        )

    @task
    def check_recommendation(result: dict, records: list[dict]) -> dict:
        diagnosis = validate_diagnosis(
            FailureDiagnosis.model_validate(result),
            [IncidentEvidence.model_validate(record) for record in records],
        )
        return diagnosis.model_dump(mode="json")

    records = collect_evidence()
    prompt = prepare_prompt(records)
    diagnose = LLMOperator(
        task_id="diagnose",
        prompt=prompt,
        system_prompt=DIAGNOSIS_INSTRUCTIONS,
        llm_conn_id="pydanticai_default",
        output_type=FailureDiagnosis,
        serialize_output=True,
        usage_limits={"request_limit": 3},
    )
    check_recommendation(diagnose.output, records)


example_failure_diagnosis()
