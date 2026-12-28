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
Postgres counters of the metadata database, for scenarios that measure what their writes cost.

Any scenario can snapshot a table before and after a window of load and compare: updates, the share of HOT
(heap-only tuple) updates, dead rows, index growth and the WAL written. Plain SQL, so it reads the schema of
either side of the comparison.
"""

from __future__ import annotations

from dataclasses import dataclass

from sqlalchemy import text

from airflow import settings


def run_sql(sql: str, **params) -> list:
    """Run ``sql`` on the metadata database in autocommit mode, so VACUUM works and nothing stays open."""
    if settings.engine is None:
        raise RuntimeError("the metadata database engine is not configured")
    with settings.engine.connect().execution_options(isolation_level="AUTOCOMMIT") as connection:
        result = connection.execute(text(sql), params)
        return list(result) if result.returns_rows else []


@dataclass
class TableStats:
    """Postgres counters for one table and the WAL position, at one point in time."""

    table: str
    updates: int
    hot_updates: int
    dead_rows: int
    index_bytes: int
    wal_lsn: str

    @classmethod
    def capture(cls, table: str) -> TableStats:
        # Postgres publishes the other backends' counters with a delay of up to a second: wait that long
        # after the load stops before capturing.
        [row] = run_sql(
            "SELECT n_tup_upd, n_tup_hot_upd, n_dead_tup, pg_indexes_size(relid), pg_current_wal_lsn()::text "
            "FROM pg_stat_user_tables WHERE relname = :table",
            table=table,
        )
        return cls(table, *row)

    def compare(self, later: TableStats, *, operations: int) -> dict[str, float]:
        """What changed between this snapshot and ``later``, ``operations`` being the writes of the load."""
        [(wal_bytes,)] = run_sql(
            "SELECT pg_wal_lsn_diff(:later, :earlier)", later=later.wal_lsn, earlier=self.wal_lsn
        )
        updates = later.updates - self.updates
        return {
            "updates": updates,
            "hot_percent": 100 * (later.hot_updates - self.hot_updates) / updates if updates else 0.0,
            "wal_mb_per_1000_operations": float(wal_bytes) / 1e6 / operations * 1000 if operations else 0.0,
            "index_growth_mb": (later.index_bytes - self.index_bytes) / 1e6,
            "dead_rows_added": later.dead_rows - self.dead_rows,
        }
