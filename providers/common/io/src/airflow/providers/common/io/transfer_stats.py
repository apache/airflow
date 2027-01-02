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
"""Statistics a transfer reports about itself, and where they are published."""

from __future__ import annotations

import logging
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, fields
from datetime import timedelta
from typing import TYPE_CHECKING, Any, Literal, TypedDict, TypeGuard, cast
from urllib.parse import urlsplit, urlunsplit

from airflow.providers.common.compat.sdk import Stats

if TYPE_CHECKING:
    from airflow.providers.common.compat.openlineage.facet import Dataset
    from airflow.providers.openlineage.extractors import OperatorLineage

log = logging.getLogger(__name__)

XCOM_KEY = "transfer_stats"
SCHEMA_VERSION = 1


class TransferCounts(TypedDict, total=False):
    """
    The counts a hook returns from a transfer, as a plain dict.

    A hook leaves out a count it does not know, and returns ``None`` when it knows none.
    """

    rows_read: int
    rows_written: int
    bytes_read: int
    bytes_written: int
    files_read: int
    files_written: int


COUNT_FIELDS = tuple(TransferCounts.__annotations__)


def is_valid_count(value: object) -> TypeGuard[int]:
    """Whether ``value`` is a count: a non-negative ``int``, and not a ``bool``."""
    return type(value) is int and value >= 0


def strip_credentials(uri: str) -> str:
    """Return ``uri`` without the ``user:password@`` part of its network location."""
    parts = urlsplit(uri)
    return urlunsplit(parts._replace(netloc=parts.netloc.rpartition("@")[2]))


@dataclass(frozen=True, slots=True, kw_only=True)
class TransferStats:
    """
    What one stream of a transfer knows about itself.

    A count of ``None`` means the transfer does not know it, never zero. ``rows_written``
    is the rows sent and accepted, as the engine reports them where it does, not the rows
    that changed in the destination: a row that replaced an existing one counts once.
    Credentials are stripped from ``source_uri`` and ``destination_uri``.
    """

    stream: str | None = None
    source_uri: str | None = None
    destination_uri: str | None = None
    rows_read: int | None = None
    rows_written: int | None = None
    bytes_read: int | None = None
    bytes_written: int | None = None
    files_read: int | None = None
    files_written: int | None = None
    started_at: str | None = None
    ended_at: str | None = None
    duration_s: float | None = None
    cursor_field: str | None = None
    cursor_value: str | None = None
    status: Literal["success", "failed"] | None = None
    requeried_fields: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        for name in COUNT_FIELDS:
            value = getattr(self, name)
            if value is not None and not is_valid_count(value):
                raise ValueError(f"{name} must be a non-negative int or None, got {value!r}")
        if self.duration_s is not None and self.duration_s < 0:
            raise ValueError(f"duration_s must be non-negative or None, got {self.duration_s!r}")
        if self.status not in (None, "success", "failed"):
            raise ValueError(f"status must be 'success', 'failed' or None, got {self.status!r}")
        if unknown := set(self.requeried_fields) - set(COUNT_FIELDS):
            raise ValueError(f"requeried_fields has unknown names: {sorted(unknown)}")
        for name in ("source_uri", "destination_uri"):
            if uri := getattr(self, name):
                object.__setattr__(self, name, strip_credentials(uri))
        object.__setattr__(self, "requeried_fields", tuple(self.requeried_fields))

    def to_dict(self) -> dict[str, Any]:
        """Return the known fields only, as JSON-serializable values."""
        data = {f.name: getattr(self, f.name) for f in fields(self)}
        data["requeried_fields"] = list(self.requeried_fields) or None
        return {name: value for name, value in data.items() if value is not None}

    @classmethod
    def from_dict(cls, data: Mapping[str, Any]) -> TransferStats:
        """Build from :meth:`to_dict` output, ignoring fields this version does not know."""
        known = {f.name for f in fields(cls)}
        return cls(**{name: value for name, value in data.items() if name in known})


def build_transfer_stats(
    counts: TransferCounts | None,
    *,
    status: Literal["success", "failed"],
    source_uri: str | None = None,
    destination_uri: str | None = None,
    started_at: str | None = None,
    ended_at: str | None = None,
    duration_s: float | None = None,
    stream: str | None = None,
    cursor_field: str | None = None,
    cursor_value: str | None = None,
) -> TransferStats:
    """
    Combine the counts a hook returned with what the operator knows about the transfer.

    The counts of a failed transfer are dropped unread, because part of it may have been written.
    A count with a name that is not in :data:`COUNT_FIELDS` or a value that is not a non-negative
    ``int`` is logged and dropped: the data has already moved, so a wrong count never fails the
    transfer. A count of ``None`` is unknown, like a missing one. Counts that are not a mapping,
    such as a driver's bare ``rowcount``, are logged and read as unknown for the same reason.
    """
    known: dict[str, int] = {}
    invalid: dict[str, object] = {}
    if counts is not None and status != "failed" and not isinstance(counts, Mapping):
        log.warning("Dropping transfer counts that are not a mapping: %r", counts)
    elif counts is not None and status != "failed":
        for name, value in counts.items():
            if name in COUNT_FIELDS and is_valid_count(value):
                known[name] = value
            elif value is not None or name not in COUNT_FIELDS:
                invalid[name] = value
    if invalid:
        log.warning("Dropping transfer counts that are not valid: %r", invalid)
    return TransferStats(
        stream=stream,
        source_uri=source_uri,
        destination_uri=destination_uri,
        started_at=started_at,
        ended_at=ended_at,
        duration_s=duration_s,
        cursor_field=cursor_field,
        cursor_value=cursor_value,
        status=status,
        **cast("TransferCounts", known),
    )


def dump_streams(streams: Iterable[TransferStats]) -> dict[str, Any]:
    """Return the versioned payload stored under the ``transfer_stats`` XCom key."""
    return {"schema_version": SCHEMA_VERSION, "streams": [s.to_dict() for s in streams]}


def load_streams(payload: Mapping[str, Any]) -> list[TransferStats]:
    """
    Read a payload written by :func:`dump_streams`.

    :raises ValueError: if the payload has a ``schema_version`` this version cannot read.
    """
    if payload.get("schema_version") != SCHEMA_VERSION:
        raise ValueError(f"Unsupported transfer stats schema_version: {payload.get('schema_version')!r}")
    return [TransferStats.from_dict(s) for s in payload["streams"]]


def publish_xcom(ti: Any, streams: Iterable[TransferStats]) -> None:
    """Push the streams to XCom under :data:`XCOM_KEY`."""
    ti.xcom_push(key=XCOM_KEY, value=dump_streams(streams))


def publish_metrics(streams: Iterable[TransferStats], *, dag_id: str, task_id: str) -> None:
    """Emit one ``transfer.<count>`` counter per known count and a ``transfer.duration`` timer."""
    for stream in streams:
        tags = {"dag_id": dag_id, "task_id": task_id}
        if stream.stream:
            tags["stream"] = stream.stream
        if stream.status:
            tags["status"] = stream.status
        for name in COUNT_FIELDS:
            value = getattr(stream, name)
            if value is not None:
                Stats.incr(f"transfer.{name}", value, tags=tags)
        if stream.duration_s is not None:
            Stats.timing("transfer.duration", timedelta(seconds=stream.duration_s), tags=tags)


def publish_transfer_stats(context: Mapping[str, Any], streams: Sequence[TransferStats]) -> None:
    """
    Publish the streams to XCom and metrics from inside ``execute``.

    A failure to publish is logged and never fails the transfer, nor does a context
    without a task instance, such as one built by hand to call ``execute``.
    """
    ti = context.get("ti")
    if ti is None:
        log.warning("No task instance in the context; transfer stats are not published")
        return
    try:
        publish_xcom(ti, streams)
    except Exception:
        log.warning("Could not push transfer stats to XCom", exc_info=True)
    try:
        publish_metrics(streams, dag_id=ti.dag_id, task_id=ti.task_id)
    except Exception:
        log.warning("Could not emit transfer stats metrics", exc_info=True)


def build_lineage(
    stats: TransferStats | None, inputs: Sequence[Dataset], outputs: Sequence[Dataset]
) -> OperatorLineage:
    """
    Return the lineage of a transfer with OpenLineage statistics facets attached.

    A side gets the ``inputStatistics`` or ``outputStatistics`` facet only when it has exactly
    one dataset, because a single count cannot be split between several datasets.
    """
    from openlineage.client.generated.input_statistics_input_dataset import (
        InputStatisticsInputDatasetFacet,
    )

    from airflow.providers.common.compat.openlineage.facet import (
        InputDataset,
        OutputDataset,
        OutputStatisticsOutputDatasetFacet,
    )
    from airflow.providers.openlineage.extractors import OperatorLineage

    input_facets: dict[str, Any] = {}
    output_facets: dict[str, Any] = {}
    if stats and len(inputs) == 1:
        read = (stats.rows_read, stats.bytes_read, stats.files_read)
        if any(v is not None for v in read):
            input_facets["inputStatistics"] = InputStatisticsInputDatasetFacet(
                rowCount=read[0], size=read[1], fileCount=read[2]
            )
    if stats and len(outputs) == 1:
        written = (stats.rows_written, stats.bytes_written, stats.files_written)
        if any(v is not None for v in written):
            output_facets["outputStatistics"] = OutputStatisticsOutputDatasetFacet(
                rowCount=written[0], size=written[1], fileCount=written[2]
            )

    return OperatorLineage(
        inputs=[
            InputDataset(namespace=d.namespace, name=d.name, facets=d.facets, inputFacets=input_facets)
            for d in inputs
        ],
        outputs=[
            OutputDataset(namespace=d.namespace, name=d.name, facets=d.facets, outputFacets=output_facets)
            for d in outputs
        ],
    )
