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
Fail an agent task, without retrying, once its usage budget is spent.

Prerequisites:
  - Connection ``pydanticai_default`` with ``conn_type='pydanticai'``,
    ``password=<API key>``, ``extra='{"model": "anthropic:claude-haiku-4-5-20251001"}'``
  - The provider installed with the ``anthropic`` extra
  - Airflow 3.3+ for retry policies
"""

from __future__ import annotations

from datetime import timedelta

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, dag, task

try:
    # [START howto_retry_policy_spent_budget]
    from airflow.providers.common.compat.sdk import ExceptionRetryPolicy, RetryAction, RetryRule

    # A spent budget fails the same way on every attempt, so a retry only delays the failure.
    spent_budget_policy = ExceptionRetryPolicy(
        rules=[
            RetryRule(
                exception="pydantic_ai.exceptions.UsageLimitExceeded",
                action=RetryAction.FAIL,
                reason="Usage budget spent; a retry would fail the same way.",
            )
        ]
    )

    @dag(tags=["example", "retry_policy", "agent"])
    def example_agent_usage_budget_retry():
        @task.agent(
            llm_conn_id="pydanticai_default",
            system_prompt="Answer in one sentence.",
            usage_limits={"total_tokens_limit": 20_000, "cost_limit": "0.50"},
            retries=3,
            retry_delay=timedelta(minutes=1),
            retry_policy=spent_budget_policy,
        )
        def summarize():
            return "Summarize why a retry cannot succeed once a budget is spent."

        summarize()

    example_agent_usage_budget_retry()
    # [END howto_retry_policy_spent_budget]

    # [START howto_retry_policy_spent_budget_chain]
    from airflow.providers.common.ai.policies.retry import ClassifierRetryPolicy
    from airflow.providers.common.compat.sdk import ChainRetryPolicy

    # The first policy that decides wins, so the budget rule runs before the model is asked.
    chained_policy = ChainRetryPolicy(
        [
            spent_budget_policy,
            ClassifierRetryPolicy(llm_conn_id="pydanticai_default"),
        ]
    )
    # [END howto_retry_policy_spent_budget_chain]

    @dag(tags=["example", "retry_policy", "agent"])
    def example_agent_usage_budget_retry_chain():
        @task.agent(
            llm_conn_id="pydanticai_default",
            system_prompt="Answer in one sentence.",
            usage_limits={"total_tokens_limit": 20_000, "cost_limit": "0.50"},
            retries=3,
            retry_policy=chained_policy,
        )
        def summarize():
            return "Summarize why a retry cannot succeed once a budget is spent."

        summarize()

    example_agent_usage_budget_retry_chain()
except (ImportError, AirflowOptionalProviderFeatureException):
    # Retry policies require Airflow 3.3+.
    pass
