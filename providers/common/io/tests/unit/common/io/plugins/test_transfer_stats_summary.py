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

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from airflow.providers.common.io.plugins._transfer_stats_summary import merge, summarize
from airflow.providers.common.io.transfer_stats import TransferStats, dump_streams


@dataclass
class Entry:
    value: Any
    run_id: str = "r1"
    run_after: datetime = datetime(2026, 1, 1, tzinfo=UTC)
    dag_id: str = "d"
    task_id: str = "t"


def make_entry(*streams: TransferStats, **kwargs: Any) -> Entry:
    return Entry(dump_streams(streams), **kwargs)


def test_groups_by_stream_with_the_newest_run_first():
    streams, unreadable = summarize(
        [
            make_entry(TransferStats(stream="b", rows_read=1), TransferStats(stream="a", rows_read=2)),
            make_entry(
                TransferStats(stream="a", rows_read=3),
                run_id="r2",
                run_after=datetime(2026, 1, 2, tzinfo=UTC),
            ),
        ]
    )
    assert unreadable == 0
    assert [(s["stream"], [(r["run_id"], r["rows_read"]) for r in s["runs"]]) for s in streams] == [
        ("a", [("r2", 3), ("r1", 2)]),
        ("b", [("r1", 1)]),
    ]


def test_mapped_parts_are_summed_and_timed_end_to_end():
    merged = merge(
        [
            TransferStats(
                rows_read=1,
                bytes_read=5,
                duration_s=10.0,
                status="success",
                started_at="2026-01-01T00:00:00+00:00",
                ended_at="2026-01-01T00:00:10+00:00",
            ),
            TransferStats(
                rows_read=2,
                duration_s=10.0,
                status="failed",
                started_at="2026-01-01T00:00:05+00:00",
                ended_at="2026-01-01T00:00:15+00:00",
            ),
        ]
    )
    assert (merged["parts"], merged["rows_read"], merged["bytes_read"]) == (2, 3, None)
    assert (merged["duration_s"], merged["status"]) == (15.0, "failed")


def test_entries_it_cannot_read_are_counted_not_fatal():
    streams, unreadable = summarize([Entry("s3://xcom/ref"), Entry({"schema_version": 99}), make_entry()])
    assert (streams, unreadable) == ([], 2)
