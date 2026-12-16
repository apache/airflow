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
"""Structured, namespace-scoped memory for recurring agent tasks."""

from __future__ import annotations

import re
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from typing import Literal

from airflow.providers.common.ai.utils.masking import mask_secrets

MemoryKind = Literal["semantic", "episodic", "procedural"]


@dataclass(frozen=True)
class MemoryRecord:
    record_id: str
    kind: MemoryKind
    text: str
    source: str
    created_at: int
    expires_at: int | None = None


class SqliteStructuredMemory:
    """Local durable memory; use only on workers sharing a suitable local database."""

    def __init__(self, database: str | Path, namespace: str) -> None:
        if not namespace.strip():
            raise ValueError("A non-empty namespace is required.")
        self.database = str(database)
        if self.database == ":memory:":
            raise ValueError("Use a persistent SQLite file.")
        self.namespace = namespace
        with closing(self._connect()) as conn, conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS structured_memory (
                    namespace TEXT NOT NULL,
                    record_id TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    text TEXT NOT NULL,
                    source TEXT NOT NULL,
                    created_at INTEGER NOT NULL,
                    expires_at INTEGER,
                    PRIMARY KEY(namespace, record_id)
                )
                """
            )

    def _connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(self.database, timeout=10)
        conn.row_factory = sqlite3.Row
        return conn

    def remember(self, record: MemoryRecord) -> None:
        """Insert once; a retry with the same ID and content is a no-op."""
        if record.kind not in ("semantic", "episodic", "procedural"):
            raise ValueError("Invalid memory kind.")
        if not all(value.strip() for value in (record.record_id, record.text, record.source)):
            raise ValueError("Memory ID, content and source must not be empty.")
        if record.expires_at is not None and record.expires_at <= record.created_at:
            raise ValueError("Expiry must be later than creation.")
        values = (
            self.namespace, record.record_id, record.kind,
            mask_secrets(record.text), mask_secrets(record.source),
            record.created_at, record.expires_at,
        )
        with closing(self._connect()) as conn, conn:
            conn.execute(
                "INSERT INTO structured_memory VALUES (?, ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(namespace, record_id) DO NOTHING",
                values,
            )
            existing = conn.execute(
                "SELECT * FROM structured_memory WHERE namespace=? AND record_id=?",
                values[:2],
            ).fetchone()
            if tuple(existing) != values:
                raise ValueError("Memory ID already refers to different content.")

    def recall(
        self, query: str, *, now: int, kind: MemoryKind | None = None, limit: int = 10
    ) -> list[MemoryRecord]:
        """Rank unexpired memories by matching distinct query terms and recency."""
        terms = set(re.findall(r"\w+", query.casefold()))
        if not terms or not 1 <= limit <= 100:
            raise ValueError("Provide a query and a limit from 1 to 100.")
        if kind is not None and kind not in ("semantic", "episodic", "procedural"):
            raise ValueError("Invalid memory kind.")
        with closing(self._connect()) as conn:
            rows = conn.execute(
                "SELECT record_id, kind, text, source, created_at, expires_at "
                "FROM structured_memory WHERE namespace=? AND "
                "(expires_at IS NULL OR expires_at>?) AND (? IS NULL OR kind=?) "
                "ORDER BY created_at DESC, record_id LIMIT 1000",
                (self.namespace, now, kind, kind),
            ).fetchall()
        scored = []
        for row in rows:
            score = len(terms & set(re.findall(r"\w+", row["text"].casefold())))
            if score:
                scored.append((score, MemoryRecord(**dict(row))))
        scored.sort(key=lambda item: (-item[0], -item[1].created_at, item[1].record_id))
        return [record for _, record in scored[:limit]]

    def prune(self, *, now: int) -> int:
        """Remove expired records from this namespace only."""
        with closing(self._connect()) as conn, conn:
            cursor = conn.execute(
                "DELETE FROM structured_memory WHERE namespace=? AND expires_at<=?",
                (self.namespace, now),
            )
            return cursor.rowcount
