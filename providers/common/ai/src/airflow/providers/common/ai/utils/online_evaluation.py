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
"""Online evaluation of agent runs, with pydantic-evals' ``OnlineEvaluation``, inside an Airflow task."""

from __future__ import annotations

import asyncio
import logging
import sys
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

from pydantic_ai.capabilities import AbstractCapability, CapabilityOrdering

if TYPE_CHECKING:
    from pydantic_ai import RunContext
    from pydantic_ai.capabilities import AgentCapability, WrapRunHandler
    from pydantic_ai.run import AgentRunResult

    from airflow.sdk.types import Logger

_ASSIGNED_ID_PREFIX = "online_evaluation_"


def get_online_evaluation_cls() -> type[AbstractCapability[Any]] | None:
    """
    Return pydantic-evals' ``OnlineEvaluation`` once it has been imported, else ``None``.

    pydantic-evals is not a dependency of this provider: an agent can hold an
    ``OnlineEvaluation`` only after its module was imported, so nothing is imported here.
    """
    return getattr(sys.modules.get("pydantic_evals.online_capability"), "OnlineEvaluation", None)


def give_online_evaluation_ids(
    capabilities: list[AgentCapability[Any]], online_evaluation_cls: type[AbstractCapability[Any]]
) -> list[AgentCapability[Any]]:
    """
    Return ``capabilities`` with an id on each top-level ``OnlineEvaluation`` that has none.

    pydantic-ai refuses an ``OnlineEvaluation`` without an id on a durable run. The ids are
    numbered in the order the evaluations are given, so they stay the same on a retry.
    """
    given = 0
    with_ids: list[AgentCapability[Any]] = []
    for capability in capabilities:
        if isinstance(capability, online_evaluation_cls) and capability.id is None:
            with_ids.append(replace(capability, id=f"{_ASSIGNED_ID_PREFIX}{given}"))
            given += 1
        else:
            with_ids.append(capability)
    return with_ids


@dataclass
class WaitForOnlineEvaluations(AbstractCapability[Any]):
    """
    Wait for the agent's online evaluations to finish before its run returns.

    ``OnlineEvaluation`` starts its evaluators in the background after the run, and the
    operator runs the agent with ``run_sync``, which stops running the event loop once the
    run returns: without this wait, the evaluations stay pending until the task exits.
    ``AgentOperator`` adds one with the default timeout to an agent with an
    ``OnlineEvaluation``; pass one in ``capabilities=`` for a longer wait, such as for an
    LLM judge.

    .. note:: Experimental; see :ref:`howto/stability`.

    :param timeout: Seconds to wait. Evaluations still running then are left unfinished and
        a warning is logged; the run's result is returned either way.
    """

    timeout: float = 30.0
    logger: Logger | logging.Logger = field(default_factory=lambda: logging.getLogger(__name__))

    @classmethod
    def get_serialization_name(cls) -> str | None:
        return None

    def get_ordering(self) -> CapabilityOrdering:
        """Wrap every ``OnlineEvaluation``, whose evaluators start only after its own run returns."""
        online_evaluation_cls = get_online_evaluation_cls()
        return CapabilityOrdering(wraps=[online_evaluation_cls] if online_evaluation_cls else [])

    async def wrap_run(self, ctx: RunContext[Any], *, handler: WrapRunHandler) -> AgentRunResult[Any]:
        # pydantic-evals is not a dependency of this provider; an OnlineEvaluation brought it in.
        from pydantic_evals.online import wait_for_evaluations

        result = await handler()
        # Not asyncio.wait_for: cancelling wait_for_evaluations cancels the evaluation it is
        # waiting on, which it then swallows, so the timeout would neither raise nor say so.
        waiting = asyncio.ensure_future(wait_for_evaluations(timeout=self.timeout))
        done, _ = await asyncio.wait({waiting}, timeout=self.timeout)
        if not done:
            self.logger.warning(
                "Online evaluations did not finish within %ss and were left unfinished", self.timeout
            )
        return result
