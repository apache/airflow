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
"""Operator that reorders retrieved passages by their relevance to a query, using an LLM."""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, ClassVar

from pydantic import BaseModel, Field

from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.providers.common.ai.utils.usage import coerce_usage_limits

if TYPE_CHECKING:
    from airflow.sdk import Context

_INSTRUCTIONS = (
    "Score how well each numbered passage answers the query, from 0 (unrelated) to 10 "
    "(answers it directly). Score every passage once, by its number."
)


class _Score(BaseModel):
    number: int = Field(description="The passage's number, as given.")
    score: int = Field(ge=0, le=10, description="0 (unrelated) to 10 (answers the query directly).")


class _Scores(BaseModel):
    scores: list[_Score]


class LLMRerankOperator(LLMOperator):
    """
    Reorder retrieved passages by their relevance to a query, using an LLM.

    .. note::

        Experimental: this can change or be removed in a minor release of this provider.
        See :ref:`howto/stability`.

    Takes the candidates a retrieval step returned and asks the model, in one call, to score
    each from 0 to 10 for the query. The candidates come back sorted by that score, ties in
    their original order, with ``rerank_score`` and ``original_rank`` added to each. A
    candidate the model does not score keeps its original order below the scored ones.
    It works with any retrieval step and any model connection the provider supports.

    :param query: The query to rank the candidates for. Templated.
    :param candidates: The candidates to rerank: a list of dicts with a ``text`` key (other
        keys are kept), or the output of
        :class:`~airflow.providers.common.ai.operators.llamaindex_retrieval.LlamaIndexRetrievalOperator`
        (a dict with ``chunks``). Templated.
    :param top_n: How many candidates to return. ``None`` (default) returns them all, reordered.
    :param max_chars_per_candidate: Characters of each candidate's text the model sees.
    :param metadata_fields: Metadata keys shown to the model beside each candidate's text,
        for example ``["company", "year"]``.
    :param system_prompt: Extra instructions for the model, added to the operator's own,
        for example which source to prefer.

    The connection and model parameters, ``usage_limits`` and ``model_settings`` are inherited
    from :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`. Returns
    ``{"query": str, "chunks": list[dict]}``, the shape the retrieval operator returns.
    """

    supports_decision_policy: ClassVar[bool] = False
    template_fields: Sequence[str] = (*LLMOperator.template_fields, "candidates")

    def __init__(
        self,
        *,
        query: str,
        candidates: Any,
        top_n: int | None = None,
        max_chars_per_candidate: int = 2000,
        metadata_fields: Sequence[str] = (),
        **kwargs: Any,
    ) -> None:
        for refused in ("output_type", "require_approval"):
            if kwargs.get(refused):
                raise TypeError(f"LLMRerankOperator does not accept '{refused}'.")
        super().__init__(prompt=query, **kwargs)
        if top_n is not None and top_n <= 0:
            raise ValueError(f"top_n must be above 0, got {top_n}.")
        if max_chars_per_candidate <= 0:
            raise ValueError(f"max_chars_per_candidate must be above 0, got {max_chars_per_candidate}.")
        self.candidates = candidates
        self.top_n = top_n
        self.max_chars_per_candidate = max_chars_per_candidate
        self.metadata_fields = list(metadata_fields)

    def execute(self, context: Context) -> dict[str, Any]:
        usage_limits = coerce_usage_limits(self.usage_limits)
        candidates = self._candidate_list()
        if not candidates:
            return {"query": self.prompt, "chunks": []}

        instructions = f"{_INSTRUCTIONS}\n\n{self.system_prompt}" if self.system_prompt else _INSTRUCTIONS
        agent = self._create_agent(output_type=_Scores, instructions=instructions)
        result = self._run_llm(context, agent, self._user_prompt(candidates), usage_limits=usage_limits)

        scores: dict[int, int] = {}
        for item in result.output.scores:
            if 1 <= item.number <= len(candidates):
                scores.setdefault(item.number - 1, item.score)
        if len(scores) < len(candidates):
            self.log.warning(
                "The model scored %d of %d candidates; the rest keep their original order below them.",
                len(scores),
                len(candidates),
            )
        order = sorted(range(len(candidates)), key=lambda i: (i not in scores, -scores.get(i, 0), i))
        reranked = [
            {**candidates[i], "rerank_score": scores.get(i), "original_rank": i} for i in order[: self.top_n]
        ]
        return {"query": self.prompt, "chunks": reranked}

    def _candidate_list(self) -> list[dict[str, Any]]:
        candidates = self.candidates
        if isinstance(candidates, Mapping) and "chunks" in candidates:
            candidates = candidates["chunks"]
        if not isinstance(candidates, list) or not all(
            isinstance(c, Mapping) and "text" in c for c in candidates
        ):
            raise TypeError("candidates must be a list of dicts with a 'text' key, or the retrieval output.")
        return [dict(c) for c in candidates]

    def _user_prompt(self, candidates: list[dict[str, Any]]) -> str:
        lines = [f"Query: {self.prompt}", "", "Passages:"]
        for number, candidate in enumerate(candidates, start=1):
            metadata = candidate.get("metadata") or {}
            shown = "; ".join(f"{k}: {metadata[k]}" for k in self.metadata_fields if k in metadata)
            label = f"[{number}] ({shown})" if shown else f"[{number}]"
            lines.append(f"{label} {candidate['text'][: self.max_chars_per_candidate]}")
        return "\n".join(lines)
