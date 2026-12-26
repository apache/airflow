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
"""
Example Dags for ``LLMBatchOperator`` and ``@task.llm_batch``.

Each Dag submits a handful of product reviews to a provider batch API, waits
for the batch in deferrable mode, lands the results as JSONL on object storage
and reads them back in a downstream task. ``pydanticai_default`` is a
``pydanticai`` connection whose password is the provider API key.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from typing import Literal

from pydantic import BaseModel, Field

from airflow.providers.common.ai.batch.repair import merge_repair, plan_repair
from airflow.providers.common.ai.operators.llm_batch import LLMBatchOperator
from airflow.providers.common.compat.sdk import (
    AirflowSkipException,
    ObjectStoragePath,
    TriggerRule,
    dag,
    task,
)

REVIEWS = [
    "Absolutely loved it, would buy again.",
    "Broke after one use, very disappointed.",
    "Does what it says on the box. Nothing special.",
    "Shipping took three weeks but the product itself is great.",
]

# One directory per Dag run so retries of the same run re-attach to their batch
# while different runs never share results. ``{{ ts }}`` would break re-attachment.
RESULT_ROOT = "s3://my-bucket/llm-batch/{{ dag.dag_id }}/{{ run_id }}"


# [START howto_operator_llm_batch_structured_output_class]
class Sentiment(BaseModel):
    """Structured output requested from every request in the batch."""

    label: Literal["positive", "negative", "neutral"]
    confidence: float = Field(ge=0, le=1)
    reason: str


# [END howto_operator_llm_batch_structured_output_class]


# [START howto_operator_llm_batch_read_results]
@task
def summarize_manifest(manifest: dict) -> dict[str, int]:
    """Read the landed JSONL rows back; the XCom value is only the manifest."""
    rows = [
        json.loads(line)
        for line in ObjectStoragePath(manifest["result_uri"]).read_text().splitlines()
        if line
    ]
    by_label: dict[str, int] = {}
    for row in rows:
        if row["status"] == "success":
            by_label[row["output"]["label"]] = by_label.get(row["output"]["label"], 0) + 1
        else:
            # ``error`` (provider-side failure) or ``invalid_output`` (schema mismatch,
            # original text kept in ``raw_output``); the manifest's ``counts`` has the totals.
            print(f"request {row['index']} -> {row['status']}: {row['error'] or row['raw_output']}")
    return by_label


# [END howto_operator_llm_batch_read_results]


# [START howto_operator_llm_batch_basic]
@dag(tags=["example"])
def example_llm_batch_operator():
    classify = LLMBatchOperator(
        task_id="classify_reviews",
        requests=[f"Review: {review!r}" for review in REVIEWS],
        result_path=f"{RESULT_ROOT}/classify",
        llm_conn_id="pydanticai_default",
        model_id="openai:gpt-6.1-terra",
        system_prompt="Classify the sentiment of this product review.",
        output_type=Sentiment,
        deferrable=True,
    )
    summarize_manifest(classify.output)


# [END howto_operator_llm_batch_basic]

example_llm_batch_operator()


# [START howto_decorator_llm_batch]
@dag(tags=["example"])
def example_llm_batch_decorator():
    @task.llm_batch(
        llm_conn_id="pydanticai_default",
        model_id="anthropic:claude-sonnet-5",
        result_path=f"{RESULT_ROOT}/classify",
        system_prompt="Classify the sentiment of this product review.",
        output_type=Sentiment,
        deferrable=True,
    )
    def build_review_prompts(reviews: list[str]) -> list[str]:
        return [f"Review: {review!r}" for review in reviews]

    summarize_manifest(build_review_prompts(REVIEWS))


# [END howto_decorator_llm_batch]

example_llm_batch_decorator()


# [START howto_operator_llm_batch_provider_params]
@dag(tags=["example"])
def example_llm_batch_provider_params():
    # Sampling settings such as ``temperature`` and ``openai_*`` / ``anthropic_*`` settings are typed
    # settings. Any other key is a raw request field: ``user`` goes into the OpenAI Responses body and
    # ``metadata`` into the Anthropic Messages body. ``max_tokens`` is translated per provider.
    LLMBatchOperator(
        task_id="extract_keywords_openai",
        requests=[f"Review: {review!r}" for review in REVIEWS],
        result_path=f"{RESULT_ROOT}/keywords-openai",
        llm_conn_id="pydanticai_default",
        model_id="openai:gpt-6.1-terra",
        system_prompt="Extract up to three keywords from the review.",
        output_type=list[str],
        max_tokens=2048,
        request_params={"openai_reasoning_effort": "low", "user": "reviews-pipeline"},
        fail_on_partial_error=True,
        deferrable=True,
    )

    LLMBatchOperator(
        task_id="extract_keywords_anthropic",
        requests=[f"Review: {review!r}" for review in REVIEWS],
        result_path=f"{RESULT_ROOT}/keywords-anthropic",
        llm_conn_id="pydanticai_default",
        model_id="anthropic:claude-sonnet-5",
        system_prompt="Extract up to three keywords from the review.",
        output_type=list[str],
        request_params={"temperature": 0.2, "metadata": {"user_id": "reviews-pipeline"}},
        deferrable=True,
    )


# [END howto_operator_llm_batch_provider_params]

example_llm_batch_provider_params()


# [START howto_operator_llm_batch_gemini]
@dag(tags=["example"])
def example_llm_batch_gemini():
    # A ``google:`` model id selects the Gemini Developer API; the connection's API Key is a
    # Gemini API key. Gemini batch accepts typed settings only in ``request_params``.
    LLMBatchOperator(
        task_id="extract_keywords_gemini",
        requests=[f"Review: {review!r}" for review in REVIEWS],
        result_path=f"{RESULT_ROOT}/keywords-gemini",
        llm_conn_id="pydanticai_default",
        model_id="google:gemini-2.5-flash",
        system_prompt="Extract up to three keywords from the review.",
        output_type=list[str],
        request_params={"temperature": 0.2},
        deferrable=True,
    )


# [END howto_operator_llm_batch_gemini]

example_llm_batch_gemini()


# [START howto_operator_llm_batch_per_request]
@dag(tags=["example"])
def example_llm_batch_per_request_overrides():
    @task.llm_batch(
        llm_conn_id="pydanticai_default",
        model_id="openai:gpt-6-luna",
        result_path=f"{RESULT_ROOT}/summaries",
        system_prompt="Summarize the review in one short sentence.",
        max_tokens=60,
        deferrable=True,
    )
    def build_summary_requests() -> list[dict]:
        # A request dict overrides the batch-level system_prompt, max_tokens and
        # body params for that request only. ``model`` can also be overridden per
        # request on Anthropic; OpenAI requires one model per batch.
        return [
            {"prompt": f"Review: {REVIEWS[0]!r}"},
            {
                "prompt": f"Review: {REVIEWS[1]!r}",
                "system_prompt": "Summarize the review in one short sentence, in French.",
            },
            {"prompt": f"Review: {REVIEWS[2]!r}", "max_tokens": 120, "params": {"temperature": 0.9}},
        ]

    build_summary_requests()


# [END howto_operator_llm_batch_per_request]

example_llm_batch_per_request_overrides()


# [START howto_operator_llm_batch_repair]
def _iter_rows(result_uri: str) -> Iterator[dict]:
    # One row at a time: a batch can have 100,000 rows.
    with ObjectStoragePath(result_uri).open() as fh:
        for line in fh:
            if line.strip():
                yield json.loads(line)


@dag(tags=["example"])
def example_llm_batch_repair():
    @task
    def build_requests() -> list[str]:
        # Built in a task, so the XCom holds exactly the prompts the batch submits and ``plan`` gets
        # the same list. A Dag-file list with Jinja in it would reach ``plan`` unrendered.
        return [f"Review: {review!r}" for review in REVIEWS]

    requests = build_requests()
    max_tokens = 1024
    classify = LLMBatchOperator(
        task_id="classify_reviews",
        requests=requests,
        result_path=f"{RESULT_ROOT}/classify",
        llm_conn_id="pydanticai_default",
        model_id="openai:gpt-6.1-terra",
        system_prompt="Classify the sentiment of this product review.",
        output_type=Sentiment,
        max_tokens=max_tokens,
        # Both batches keep the default False: True fails the task on exactly the rows this repairs.
        fail_on_partial_error=False,
        deferrable=True,
    )

    @task(multiple_outputs=True)
    def plan(requests: list[str], manifest: dict) -> dict:
        # An ``invalid_output`` request is asked again with its previous answer and the validation
        # error. One whose answer stopped at the token budget is asked again with a bigger budget.
        result = plan_repair(
            requests,
            _iter_rows(manifest["result_uri"]),
            truncated_max_tokens=4 * max_tokens,
            batch_max_tokens=max_tokens,
        )
        if not result["requests"]:
            raise AirflowSkipException("Every request has a valid result.")
        return dict(result)

    repair_plan = plan(requests, classify.output)
    repair = LLMBatchOperator(
        task_id="repair_reviews",
        requests=repair_plan["requests"],
        result_path=f"{RESULT_ROOT}/repair",
        llm_conn_id="pydanticai_default",
        model_id="openai:gpt-6.1-terra",
        system_prompt="Classify the sentiment of this product review.",
        output_type=Sentiment,
        fail_on_partial_error=False,
        deferrable=True,
    )

    @task(trigger_rule=TriggerRule.NONE_FAILED)
    def merge(manifest: dict, repair_manifest: dict | None, indexes: list[int] | None) -> str:
        """Return the URI of the final results, whether or not a repair ran."""
        if repair_manifest is None or indexes is None:
            # Nothing needed a repair, so the first batch's results are the final ones.
            return manifest["result_uri"]
        merged = merge_repair(
            _iter_rows(manifest["result_uri"]), _iter_rows(repair_manifest["result_uri"]), indexes
        )
        # Next to the first batch's results, so each Dag run keeps its own merged file.
        destination = ObjectStoragePath(manifest["result_uri"]).parent / "merged.jsonl"
        with destination.open("w") as fh:
            for row in merged:
                fh.write(json.dumps(row) + "\n")
        return str(destination)

    merge(classify.output, repair.output, repair_plan["indexes"])


# [END howto_operator_llm_batch_repair]

example_llm_batch_repair()
