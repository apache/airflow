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
Re-ask the requests of a landed batch that did not produce a valid result.

.. note::

    Experimental: this can change or be removed in a minor release of this provider.
    See :ref:`howto/stability`.

A batch has no conversation to retry in, so a row the model answered in the wrong shape stays
``invalid_output``. :func:`plan_repair` picks the rows to ask again and builds their requests, and
:func:`merge_repair` puts the second batch's answers back at the original indexes.

Both take the rows one at a time, so pass an iterator over the results JSONL rather than a list:
:func:`plan_repair` keeps only the requests it asks again, and :func:`merge_repair` keeps only the
repaired ``success`` rows and yields the rest straight through.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from typing_extensions import TypedDict

from airflow.providers.common.ai.batch.base import normalize_request
from airflow.providers.common.ai.batch.results import (
    STATUS_CANCELLED,
    STATUS_ERROR,
    STATUS_EXPIRED,
    STATUS_INVALID_OUTPUT,
    STATUS_MISSING,
    STATUS_SUCCESS,
)

if TYPE_CHECKING:
    from airflow.providers.common.ai.batch.base import BatchRequest

#: Every row status that is not a valid result.
REPAIRABLE_STATUSES: tuple[str, ...] = (
    STATUS_INVALID_OUTPUT,
    STATUS_ERROR,
    STATUS_EXPIRED,
    STATUS_CANCELLED,
    STATUS_MISSING,
)

#: ``finish_reason`` values, lower-cased, that mean the answer stopped at its token budget: pydantic-ai's
#: own ``length`` (also OpenAI Chat), and the raw provider values Anthropic (``max_tokens``), Gemini
#: (``MAX_TOKENS``) and OpenAI Responses (``max_output_tokens``) report.
_TOKEN_LIMIT_FINISH_REASONS = frozenset({"length", "max_tokens", "max_output_tokens"})

_FEEDBACK = (
    "{prompt}\n\n"
    "Your previous answer to this request did not match the required output format.\n"
    "Previous answer:\n{raw_output}\n"
    "Validation error:\n{message}\n"
    "Answer the request again in the required format."
)


class RepairPlan(TypedDict):
    """
    The requests to submit again, and the index in the original batch each one answers.

    ``requests[i]`` re-asks the original request ``indexes[i]``.
    """

    requests: list[BatchRequest]
    indexes: list[int]


def plan_repair(
    requests: Sequence[str | Mapping[str, Any]],
    rows: Iterable[Mapping[str, Any]],
    *,
    statuses: Collection[str] = REPAIRABLE_STATUSES,
    truncated_max_tokens: int | None = None,
    batch_max_tokens: int | None = None,
) -> RepairPlan:
    """
    Build the requests that ask again for every row whose status is in ``statuses``.

    Rows are selected by the ``status`` written in each JSONL row, not by the manifest's ``counts``:
    the manifest spells two buckets differently (``errored``, ``succeeded``), and it counts part of
    ``missing`` as ``expired`` or ``cancelled`` while those rows still say ``missing``.

    An ``invalid_output`` row is handled by why it failed:

    - Its ``finish_reason`` says the answer stopped at the token budget, whether the answer is empty
      or cut off partway: the answer was not wrong, only too short, so the request is sent again
      unchanged, with ``truncated_max_tokens`` as its budget when set.
    - Otherwise, with an answer: the answer and the validation error are appended to the prompt, as
      ``output_retries`` does for ``LLMOperator``.
    - Otherwise, with no answer (a refusal): there is nothing to correct, so the request is sent
      again unchanged.

    Every other row is asked again unchanged. The plan is in index order, however the JSONL was read.

    :param requests: The requests the original batch submitted, in the same order. ``requests`` is a
        template field of ``LLMBatchOperator``, so this must be the rendered list: a Dag-file list
        with ``{{ ds }}`` in a prompt would reach the repair batch unrendered. Build the list in an
        upstream task and pass the same XCom to the batch and to this function.
    :param rows: The rows of the original batch's results JSONL.
    :param statuses: Which row statuses to ask again, from :data:`REPAIRABLE_STATUSES`. Defaults to
        all of them.
    :param truncated_max_tokens: Token budget for an ``invalid_output`` request whose answer stopped at
        its budget. ``None`` keeps the budget it ran with. A request whose own ``max_tokens`` is larger
        keeps it.
    :param batch_max_tokens: The first batch's ``max_tokens``, which every request without its own
        ran with. Required with ``truncated_max_tokens``, which must be larger.
    :raises ValueError: If ``requests`` is not a list, ``statuses`` holds anything outside
        :data:`REPAIRABLE_STATUSES`, ``truncated_max_tokens`` is set without a smaller
        ``batch_max_tokens``, or a row's index is not an index of ``requests``.
    """
    if isinstance(requests, (str, bytes, Mapping)) or not isinstance(requests, Sequence):
        raise ValueError(
            f"requests must be the list the batch was submitted with; got {type(requests).__name__}."
        )
    if isinstance(statuses, str):
        raise ValueError(f"statuses must be a collection of row statuses, not the string {statuses!r}.")
    unknown = sorted(set(statuses) - set(REPAIRABLE_STATUSES))
    if unknown:
        raise ValueError(
            f"statuses must be row statuses from {list(REPAIRABLE_STATUSES)}; got {unknown}. The manifest's "
            "'errored' is 'error' in the rows, and 'success' is never asked again."
        )
    if truncated_max_tokens is not None:
        if batch_max_tokens is None:
            raise ValueError(
                "truncated_max_tokens needs batch_max_tokens, the first batch's max_tokens, since a request "
                "without its own ran with that."
            )
        if truncated_max_tokens <= batch_max_tokens:
            raise ValueError(
                f"truncated_max_tokens ({truncated_max_tokens}) must be larger than batch_max_tokens "
                f"({batch_max_tokens}); the same budget would most likely run out the same way."
            )

    planned: list[tuple[int, BatchRequest]] = []
    for row in rows:
        if row["status"] not in statuses:
            continue
        index = row["index"]
        if not 0 <= index < len(requests):
            raise ValueError(
                f"Row index {index} is outside the {len(requests)} requests given; pass the requests the "
                "batch was submitted with."
            )
        request = normalize_request(requests[index], index)
        if row["status"] == STATUS_INVALID_OUTPUT:
            raw_output = row.get("raw_output")
            if _hit_token_limit(row.get("finish_reason")):
                if truncated_max_tokens is not None:
                    request["max_tokens"] = max(truncated_max_tokens, request.get("max_tokens") or 0)
            elif raw_output and raw_output.strip():
                error = row.get("error") or {}
                request["prompt"] = _FEEDBACK.format(
                    prompt=request["prompt"],
                    raw_output=raw_output,
                    message=error.get("message") or "(no details)",
                )
        planned.append((index, request))

    planned.sort(key=lambda item: item[0])
    return {"requests": [request for _, request in planned], "indexes": [index for index, _ in planned]}


def _hit_token_limit(finish_reason: object) -> bool:
    return isinstance(finish_reason, str) and finish_reason.lower() in _TOKEN_LIMIT_FINISH_REASONS


def merge_repair(
    rows: Iterable[Mapping[str, Any]],
    repaired_rows: Iterable[Mapping[str, Any]],
    indexes: Sequence[int],
) -> Iterator[dict[str, Any]]:
    """
    Yield the original rows, each repaired ``success`` row in place of the row it answers.

    ``repaired_rows`` is read when this is called, keeping only its ``success`` rows. ``rows`` is then
    read one row at a time as the result is iterated, and comes out in the same order (the results
    JSONL is not sorted by index; the manifest says ``ordered: false``), so the merge can be written
    straight to a file. A repaired row that is still not ``success`` leaves the original row in place.
    A merged row keeps the original ``custom_id`` and ``index``.

    :param rows: The rows of the original batch's results JSONL.
    :param repaired_rows: The rows of the repair batch's results JSONL.
    :param indexes: ``RepairPlan["indexes"]`` of the plan the repair batch was submitted from.
    :raises ValueError: If a repaired row's index is not an index of ``indexes``; or, once ``rows`` is
        used up, if a repaired row answers an index that ``rows`` did not have.
    """
    repaired_by_index: dict[int, Mapping[str, Any]] = {}
    for repaired in repaired_rows:
        position = repaired["index"]
        if not 0 <= position < len(indexes):
            raise ValueError(
                f"Repaired row index {position} is outside the {len(indexes)} repaired requests; pass the "
                "indexes of the plan the repair batch was submitted from."
            )
        if repaired["status"] == STATUS_SUCCESS:
            repaired_by_index[indexes[position]] = repaired
    return _merge(rows, repaired_by_index)


def _merge(
    rows: Iterable[Mapping[str, Any]], repaired_by_index: dict[int, Mapping[str, Any]]
) -> Iterator[dict[str, Any]]:
    for row in rows:
        repaired = repaired_by_index.pop(row["index"], None)
        if repaired is None:
            yield dict(row)
        else:
            yield {**repaired, "index": row["index"], "custom_id": row["custom_id"]}
    if repaired_by_index:
        raise ValueError(
            f"Repaired rows answer indexes {sorted(repaired_by_index)} that the original rows do not have; "
            "pass the rows of the batch the plan was built from."
        )
