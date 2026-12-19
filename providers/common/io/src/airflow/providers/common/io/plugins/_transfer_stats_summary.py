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

from collections import defaultdict
from collections.abc import Iterable
from datetime import datetime
from typing import Any

from airflow.providers.common.io.transfer_stats import COUNT_FIELDS, TransferStats, load_streams


def summarize(entries: Iterable[Any]) -> tuple[list[dict[str, Any]], int]:
    """Group entries by Dag, task and stream, with one row per run. Also count unreadable entries."""
    groups: dict[tuple, dict[tuple, list[TransferStats]]] = defaultdict(lambda: defaultdict(list))
    unreadable = 0
    for entry in entries:
        try:
            streams = load_streams(entry.value)
        except Exception:
            unreadable += 1
            continue
        for stats in streams:
            group = groups[entry.dag_id, entry.task_id, stats.stream]
            group[entry.run_after, entry.run_id].append(stats)

    result = []
    for (dag_id, task_id, stream), runs in groups.items():
        rows = [
            {"run_id": run_id, "run_after": run_after.isoformat(), **merge(parts)}
            for (run_after, run_id), parts in sorted(runs.items(), key=lambda item: item[0], reverse=True)
        ]
        result.append({"dag_id": dag_id, "task_id": task_id, "stream": stream, "runs": rows})
    result.sort(key=lambda s: (s["dag_id"], s["task_id"], s["stream"] or ""))
    return result, unreadable


def merge(parts: list[TransferStats]) -> dict[str, Any]:
    """Merge the parts of one run, such as mapped tasks. One unknown part makes the sum unknown."""
    merged: dict[str, Any] = {"parts": len(parts)}
    for name in COUNT_FIELDS:
        merged[name] = _all_known([getattr(p, name) for p in parts], sum)
    for name in ("source_uri", "destination_uri", "cursor_field"):
        values = {getattr(p, name) for p in parts}
        merged[name] = values.pop() if len(values) == 1 else None
    if len(parts) == 1:
        merged["duration_s"] = parts[0].duration_s
    else:
        started = _all_known([p.started_at for p in parts], lambda v: min(map(datetime.fromisoformat, v)))
        ended = _all_known([p.ended_at for p in parts], lambda v: max(map(datetime.fromisoformat, v)))
        merged["duration_s"] = (ended - started).total_seconds() if started and ended else None
    merged["cursor_value"] = parts[0].cursor_value if len(parts) == 1 else None
    statuses = {p.status for p in parts}
    merged["status"] = "failed" if "failed" in statuses else statuses.pop() if len(statuses) == 1 else None
    merged["requeried_fields"] = sorted({name for p in parts for name in p.requeried_fields})
    return merged


def _all_known(values: list[Any], combine: Any) -> Any:
    return None if any(v is None for v in values) else combine(values)
