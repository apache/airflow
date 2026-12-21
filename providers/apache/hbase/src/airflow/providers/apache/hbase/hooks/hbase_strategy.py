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
"""HBase operations with an optional connection pool"""

from __future__ import annotations

import concurrent.futures
import math
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any

from airflow.providers.apache.hbase.hbase_thrift2_generated.ttypes import TIllegalArgument, TIOError

if TYPE_CHECKING:
    from logging import Logger

    from airflow.providers.apache.hbase.client import HBaseThrift2Client
    from airflow.providers.apache.hbase.thrift2_pool import Thrift2ConnectionPool

DEFAULT_BATCH_DELAY = 0.1
DEFAULT_CHUNK_SIZE_WARNING_THRESHOLD = 64 * 1024 * 1024


class Thrift2Strategy:
    """Execute HBase operations with a single client or a shared pool"""

    def __init__(
        self,
        logger: Logger,
        *,
        client: HBaseThrift2Client | None = None,
        pool: Thrift2ConnectionPool | None = None,
    ) -> None:
        if (client is None) == (pool is None):
            raise ValueError("Provide exactly one of client or pool")
        self.client = client
        self.pool = pool
        self.log = logger

    @contextmanager
    def _connection(self) -> Iterator[HBaseThrift2Client]:
        if self.pool is not None:
            with self.pool.connection() as client:
                yield client
        elif self.client is not None:
            try:
                yield self.client
            except (TIOError, TIllegalArgument) as e:
                raise RuntimeError(f"HBase Thrift error: {e}") from e
        else:
            raise RuntimeError("No Thrift2 client or pool configured")

    def close(self) -> None:
        """Close the single client; shared pools remain available to other hooks."""
        if self.client is not None:
            self.client.close()

    @staticmethod
    def _create_chunks(rows: list, chunk_size: int) -> list[list]:
        """Split rows into chunks of specified size."""
        if not rows:
            return []
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        return [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]

    @staticmethod
    def _convert_scan_result(result: dict) -> tuple[str, dict[str, Any]]:
        """Convert scan result to tuple format."""
        return (result["row"], {col: data["value"] for col, data in result["columns"].items()})

    @staticmethod
    def _convert_get_result(result: dict | None) -> dict[str, Any]:
        """Convert get result to dict format."""
        if not result or "columns" not in result:
            return {}
        return {col: data["value"] for col, data in result["columns"].items()}

    @classmethod
    def _convert_batch_get_results(
        cls, results: list[tuple[str, dict[str, Any] | None]]
    ) -> list[tuple[str, dict[str, Any] | None]]:
        return [
            (key, cls._convert_get_result(result) if result is not None else None) for key, result in results
        ]

    @staticmethod
    def _parse_row(row: Any) -> tuple[str, dict[str, Any]] | None:
        """Parse a row in either tuple or dict format into (row_key, data)."""
        if isinstance(row, tuple) and len(row) == 2:
            return row[0], row[1]
        if isinstance(row, dict) and "row_key" in row:
            return row["row_key"], {k: v for k, v in row.items() if k != "row_key"}
        return None

    def table_exists(self, table_name: str) -> bool:
        with self._connection() as client:
            return client.table_exists(table_name)

    def create_table(self, table_name: str, families: dict[str, dict[str, int | str]]) -> None:
        with self._connection() as client:
            client.create_table(table_name, families)

    def delete_table(self, table_name: str) -> None:
        with self._connection() as client:
            client.delete_table(table_name)

    def put_row(self, table_name: str, row_key: str, data: dict[str, Any]) -> None:
        with self._connection() as client:
            client.put(table_name, row_key, data)

    def get_row(self, table_name: str, row_key: str, columns: list[str] | None = None) -> dict[str, Any]:
        with self._connection() as client:
            return self._convert_get_result(client.get(table_name, row_key, columns))

    def delete_row(self, table_name: str, row_key: str, columns: list[str] | None = None) -> None:
        with self._connection() as client:
            client.delete(table_name, row_key, columns)

    def batch_get_rows(
        self, table_name: str, row_keys: list[str], columns: list[str] | None = None
    ) -> list[tuple[str, dict[str, Any] | None]]:
        with self._connection() as client:
            return self._convert_batch_get_results(client.get_multiple(table_name, row_keys, columns))

    def _run_chunks(
        self, chunks: list[list[Any]], process_chunk: Callable[[list[Any]], None], max_workers: int
    ) -> None:
        if self.pool is not None and max_workers > 1:
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = [executor.submit(process_chunk, chunk) for chunk in chunks]
                for future in futures:
                    future.result()
        else:
            for chunk in chunks:
                process_chunk(chunk)

    def batch_put_rows(
        self,
        table_name: str,
        rows: list[dict[str, Any]],
        batch_size: int = 200,
        max_workers: int | None = None,
        batch_delay: float = DEFAULT_BATCH_DELAY,
        chunk_size_warning_threshold: int = DEFAULT_CHUNK_SIZE_WARNING_THRESHOLD,
    ) -> None:
        self._validate_batch_delay(batch_delay)
        self._validate_chunk_size_warning_threshold(chunk_size_warning_threshold)
        if self.pool is None:
            if max_workers and max_workers > 1:
                self.log.warning(
                    "Thrift2 doesn't support parallel processing (no connection pool). Ignoring max_workers."
                )
            workers = 1
        else:
            workers = max_workers or 4
            if self.pool.size < workers:
                self.log.warning(
                    "Pool size (%d) < max_workers (%d). Consider increasing pool size.",
                    self.pool.size,
                    workers,
                )

        def process_chunk(chunk):
            """Prepare valid rows and write the chunk using the Thrift2 batch API"""
            chunk_chars = sum(len(str(row)) for row in chunk)
            if chunk_chars > chunk_size_warning_threshold:
                self.log.warning(
                    "Chunk string representations contain %d characters, exceeding warning threshold %d. "
                    "Consider reducing batch_size.",
                    chunk_chars,
                    chunk_size_warning_threshold,
                )
            self.log.info(
                "Processing chunk: %d rows, %d characters in string representations", len(chunk), chunk_chars
            )
            try:
                with self._connection() as client:
                    puts = []
                    skipped = 0
                    for row in chunk:
                        parsed = self._parse_row(row)
                        if parsed is None:
                            self.log.warning("Unknown row format: %s, %s", type(row), row)
                            skipped += 1
                        else:
                            puts.append(parsed)
                    if skipped:
                        self.log.warning("Skipped %d rows with unknown format", skipped)
                    if puts:
                        client.put_multiple(table_name, puts)
                    else:
                        self.log.warning("No puts prepared, check row format")
                if batch_delay:
                    time.sleep(batch_delay)
            except Exception as e:
                self.log.error("Chunk processing failed: %s", e)
                raise

        chunks = self._create_chunks(rows, batch_size)
        self.log.info("Processing %d rows in %d chunks (batch_size=%d)", len(rows), len(chunks), batch_size)
        self._run_chunks(chunks, process_chunk, workers)

    def scan_table(
        self,
        table_name: str,
        row_start: str | None = None,
        row_stop: str | None = None,
        columns: list[str] | None = None,
        limit: int | None = None,
    ) -> list[tuple[str, dict[str, Any]]]:
        """Scan a table and return row keys with their column values"""
        with self._connection() as client:
            results = client.scan(table_name, row_start, row_stop, columns, limit)
            return [self._convert_scan_result(r) for r in results]

    @staticmethod
    def _validate_batch_delay(batch_delay: float) -> None:
        if isinstance(batch_delay, bool) or not isinstance(batch_delay, (int, float)):
            raise ValueError("batch_delay must be a non-negative finite number")
        if not math.isfinite(batch_delay) or batch_delay < 0:
            raise ValueError("batch_delay must be a non-negative finite number")

    @staticmethod
    def _validate_chunk_size_warning_threshold(threshold: int) -> None:
        if isinstance(threshold, bool) or not isinstance(threshold, int) or threshold < 0:
            raise ValueError("chunk_size_warning_threshold must be a non-negative integer")

    def batch_delete_rows(
        self,
        table_name: str,
        row_keys: list[str],
        batch_size: int = 200,
        max_workers: int = 4,
        batch_delay: float = DEFAULT_BATCH_DELAY,
    ) -> None:
        """Delete rows in chunks, using parallel workers when a pool is available"""
        self._validate_batch_delay(batch_delay)
        if self.pool is not None and self.pool.size < max_workers:
            self.log.warning(
                "Pool size (%d) < max_workers (%d). Consider increasing pool size.",
                self.pool.size,
                max_workers,
            )

        def process_chunk(chunk):
            """Delete one chunk of row keys using the Thrift2 batch API."""
            self.log.info("Deleting chunk: %d rows", len(chunk))
            try:
                with self._connection() as client:
                    client.delete_multiple(table_name, [(row_key, None) for row_key in chunk])
                if batch_delay:
                    time.sleep(batch_delay)
            except Exception as e:
                self.log.error("Chunk deletion failed: %s", e)
                raise

        chunks = self._create_chunks(row_keys, batch_size)
        self.log.info("Deleting %d rows in %d chunks (batch_size=%d)", len(row_keys), len(chunks), batch_size)
        self._run_chunks(chunks, process_chunk, max_workers)
