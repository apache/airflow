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
:func:`merge_repair` puts the second batch's answers back at the original indexes. Both work on rows
already read from the results JSONL and return plain lists and dicts, so they can pass through XCom.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable, Mapping, Sequence
from typing import TYPE_CHECKING, Any

from typing_extensions import TypedDict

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
) -> RepairPlan:
    """
    Build the requests that ask again for every row whose status is in ``statuses``.

    An ``invalid_output`` row's request gets the model's previous answer and the validation error
    appended to its prompt, as ``output_retries`` does for ``LLMOperator``. Every other row is asked
    again unchanged. Rows are taken in index order, so the plan is the same however the JSONL was read.

    :param requests: The requests the original batch was submitted with, in the same order.
    :param rows: The rows of the original batch's results JSONL.
    :param statuses: Which row statuses to ask again. Defaults to every status but ``success``.
    :raises ValueError: If ``statuses`` includes ``success``, or a row's index is not an index of
        ``requests``.
    """
    if STATUS_SUCCESS in statuses:
        raise ValueError("statuses must not include 'success': a valid result is never asked again.")
    selected = sorted((row for row in rows if row["status"] in statuses), key=lambda row: row["index"])
    plan: RepairPlan = {"requests": [], "indexes": []}
    for row in selected:
        index = row["index"]
        if not 0 <= index < len(requests):
            raise ValueError(
                f"Row index {index} is outside the {len(requests)} requests given; pass the requests the "
                "batch was submitted with."
            )
        request = _as_request(requests[index])
        if row["status"] == STATUS_INVALID_OUTPUT:
            error = row.get("error") or {}
            request["prompt"] = _FEEDBACK.format(
                prompt=request["prompt"],
                raw_output=row.get("raw_output") or "(empty)",
                message=error.get("message") or "(no details)",
            )
        plan["requests"].append(request)
        plan["indexes"].append(index)
    return plan


def merge_repair(
    rows: Iterable[Mapping[str, Any]],
    repaired_rows: Iterable[Mapping[str, Any]],
    indexes: Sequence[int],
) -> list[dict[str, Any]]:
    """
    Return the original rows with each repaired ``success`` row put back at its original index.

    A repaired row that is still not ``success`` leaves the original row in place. A merged row keeps
    the original ``custom_id`` and ``index``, so the result lines up with the original requests.

    :param rows: The rows of the original batch's results JSONL.
    :param repaired_rows: The rows of the repair batch's results JSONL.
    :param indexes: ``RepairPlan["indexes"]`` of the plan the repair batch was submitted from.
    :raises ValueError: If a repaired row's index is not an index of ``indexes``.
    """
    merged = {row["index"]: dict(row) for row in rows}
    for repaired in repaired_rows:
        position = repaired["index"]
        if not 0 <= position < len(indexes):
            raise ValueError(
                f"Repaired row index {position} is outside the {len(indexes)} repaired requests; pass the "
                "indexes of the plan the repair batch was submitted from."
            )
        if repaired["status"] != STATUS_SUCCESS:
            continue
        original_index = indexes[position]
        original = merged.get(original_index)
        merged[original_index] = {
            **repaired,
            "index": original_index,
            "custom_id": original["custom_id"] if original else repaired.get("custom_id"),
        }
    return [merged[index] for index in sorted(merged)]


def _as_request(item: str | Mapping[str, Any]) -> BatchRequest:
    if isinstance(item, str):
        return {"prompt": item}
    return dict(item)  # type: ignore[return-value]
