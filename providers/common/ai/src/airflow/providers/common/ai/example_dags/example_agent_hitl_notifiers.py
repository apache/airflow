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
"""Example Dags: tell a person when an agent pauses for a tool approval or an output review."""

from __future__ import annotations

from datetime import timedelta

from pydantic_ai.toolsets.function import FunctionToolset

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.compat.notifier import BaseNotifier
from airflow.providers.common.compat.sdk import dag


# [START howto_agent_hitl_log_notifier]
class LogNotifier(BaseNotifier):
    """Write the message to the task log. A Slack or email notifier takes its place in a real Dag."""

    template_fields = ("message",)

    def __init__(self, message: str) -> None:
        super().__init__()
        self.message = message

    def notify(self, context) -> None:
        self.log.info(self.message)


# [END howto_agent_hitl_log_notifier]


def lookup_order(order_id: int) -> str:
    """Look up an order."""
    return f"order {order_id}: $42, carrier marked it lost"


def refund_order(order_id: int) -> str:
    """Refund an order. Irreversible."""
    return f"refunded order {order_id}"


shop = FunctionToolset(tools=[lookup_order, refund_order]).approval_required(
    lambda ctx, tool_def, args: tool_def.name == "refund_order"
)


# [START howto_agent_tool_approval_notifiers]
@dag(tags=["example"])
def example_agent_tool_approval_notifiers():
    AgentOperator(
        task_id="handle_ticket",
        llm_conn_id="pydanticai_default",
        prompt="The customer says order 7 never arrived. Resolve it.",
        toolsets=[shop],
        tool_approval_timeout=timedelta(hours=4),
        tool_approval_notifiers=LogNotifier(
            message="{{ task.subject }}\n{{ task.body }}\nDecide at {{ ti.log_url }}"
        ),
    )


# [END howto_agent_tool_approval_notifiers]

example_agent_tool_approval_notifiers()


# [START howto_agent_hitl_review_notifiers]
@dag(tags=["example"])
def example_agent_hitl_review_notifiers():
    AgentOperator(
        task_id="summarize_with_review",
        llm_conn_id="pydanticai_default",
        prompt="Summarize why order 7 was refunded, in two sentences.",
        enable_hitl_review=True,
        hitl_timeout=timedelta(hours=4),
        hitl_notifiers=LogNotifier(message="{{ task.subject }}\nReview at {{ ti.log_url }}"),
    )


# [END howto_agent_hitl_review_notifiers]

example_agent_hitl_review_notifiers()
