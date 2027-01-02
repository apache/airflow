#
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

"""Shared utilities for reading Databricks Delta table history."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import TYPE_CHECKING, Any

from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
from airflow.providers.databricks.exceptions import DatabricksDeltaTableError

if TYPE_CHECKING:
    from airflow.providers.databricks.hooks.databricks_sql import DatabricksSqlHook

DEFAULT_IGNORED_OPERATIONS = ("OPTIMIZE", "VACUUM START", "VACUUM END")


@dataclass(frozen=True)
class HistoryEntry:
    """Metadata for a Delta table commit."""

    version: int
    operation: str | None
    timestamp: str | None


def quote_identifier(part: str) -> str:
    """Quote a Databricks SQL identifier."""
    return "`" + part.replace("`", "``") + "`"


def row_to_dict(row: Any) -> dict[str, Any]:
    """Convert a Databricks SQL row into a mapping."""
    if hasattr(row, "_asdict"):
        return row._asdict()
    if hasattr(row, "asDict"):
        return row.asDict()
    return dict(row)


def read_delta_history(hook: DatabricksSqlHook, table_name: str, *, limit: int) -> list[HistoryEntry]:
    """Read Delta history for a quoted table name, newest first."""
    rows = hook.run(
        f"DESCRIBE HISTORY {table_name} LIMIT {int(limit)}",
        handler=fetch_all_handler,
    )

    try:
        entries = []

        for row in rows or []:
            data = row_to_dict(row)
            timestamp = data.get("timestamp")
            entries.append(
                HistoryEntry(
                    version=int(data["version"]),
                    operation=data.get("operation"),
                    timestamp=timestamp.isoformat()
                    if isinstance(timestamp, date)
                    else (str(timestamp) if timestamp is not None else None),
                )
            )
    except (KeyError, TypeError, ValueError) as exc:
        raise DatabricksDeltaTableError(
            f"Delta table {table_name} returned empty or malformed history."
        ) from exc

    return sorted(entries, key=lambda e: e.version, reverse=True)
