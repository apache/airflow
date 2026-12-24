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
"""HBase hook module."""

from __future__ import annotations

import concurrent.futures
import json
import math
import os
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from typing import Any

from airflow.providers.apache.hbase.client import HBaseThrift2Client
from airflow.providers.apache.hbase.hbase_thrift2_generated.ttypes import TIllegalArgument, TIOError
from airflow.providers.apache.hbase.thrift2_pool import (
    DEFAULT_POOL_CONNECTION_TIMEOUT,
    Thrift2ConnectionPool,
    get_or_create_thrift2_pool,
)
from airflow.providers.apache.hbase.utils.data_conversion import extract_column_values
from airflow.providers.common.compat.sdk import BaseHook

DEFAULT_BATCH_DELAY = 0.1
DEFAULT_CHUNK_SIZE_WARNING_THRESHOLD = 64 * 1024 * 1024


class HBaseThriftHook(BaseHook):
    """
    Wrapper for connection to interact with HBase via Thrift2 protocol.

    This hook provides functionality to connect to HBase and perform operations on tables.
    """

    conn_name_attr = "hbase_conn_id"
    default_conn_name = "hbase_default"
    conn_type = "hbase"
    hook_name = "HBase"

    def __init__(self, hbase_conn_id: str = default_conn_name) -> None:
        """
        Initialize HBase hook.

        :param hbase_conn_id: The connection ID to use for HBase connection.
        """
        super().__init__()
        self.hbase_conn_id = hbase_conn_id
        self._client: HBaseThrift2Client | None = None
        self._pool: Thrift2ConnectionPool | None = None

    def _initialize_connection(self) -> None:
        if self._client is None and self._pool is None:
            conn = self.get_connection(self.hbase_conn_id)
            host = conn.host or "localhost"
            port = conn.port or 9090
            timeout = conn.extra_dejson.get("timeout", 30000) if conn.extra_dejson else 30000

            # Get retry configuration
            retry_config = self._get_retry_config(conn.extra_dejson or {})

            # Get SSL options if configured
            ssl_options = self._get_ssl_options(conn.extra_dejson or {})
            use_http = conn.extra_dejson.get("use_http", False) if conn.extra_dejson else False
            namespace = conn.extra_dejson.get("namespace", "default") if conn.extra_dejson else "default"

            if ssl_options:
                self.log.info(
                    "SSL/TLS enabled for Thrift2 connection with options: %s",
                    {k: v for k, v in ssl_options.items() if k != "key_file"},
                )

            pool_config = self._get_pool_config(conn.extra_dejson or {})

            if pool_config.get("enabled", False):
                # Use connection pool for parallel processing
                pool_size = pool_config.get("size", 10)
                self._pool = get_or_create_thrift2_pool(
                    self.hbase_conn_id,
                    pool_size,
                    host,
                    port,
                    timeout,
                    ssl_options,
                    namespace=namespace,
                    use_http=use_http,
                    borrow_timeout=float(pool_config.get("timeout", DEFAULT_POOL_CONNECTION_TIMEOUT)),
                    **retry_config,
                )
            else:
                # Use single connection
                client = HBaseThrift2Client(
                    host=host,
                    port=port,
                    timeout=timeout,
                    ssl_options=ssl_options,
                    namespace=namespace,
                    use_http=use_http,
                    **retry_config,
                )
                client.open()
                self._client = client

    @contextmanager
    def _connection(self) -> Iterator[HBaseThrift2Client]:
        self._initialize_connection()
        if self._pool is not None:
            with self._pool.connection() as client:
                yield client
        elif self._client is not None:
            try:
                yield self._client
            except (TIOError, TIllegalArgument) as e:
                raise RuntimeError(f"HBase Thrift error: {e}") from e
        else:
            raise RuntimeError("No Thrift2 client or pool configured")

    def _get_ssl_options(self, extra_config: dict[str, Any]) -> dict[str, Any] | None:
        """
        Get SSL options from connection extra.

        Supports two formats:

        #. Nested: ``{"ssl_options": {"ca_certs": "...", ...}}``
        #. Flat: ``{"ca_certs": "...", "cert_file": "...", ...}``
        """
        if "ssl_options" in extra_config:
            return extra_config["ssl_options"]

        if any(key in extra_config for key in ["ca_certs", "cert_file", "key_file"]):
            ssl_options = {}
            for key in ["ca_certs", "cert_file", "key_file", "validate"]:
                if key in extra_config:
                    ssl_options[key] = extra_config[key]
            return ssl_options

        return None

    def _get_pool_config(self, extra_config: dict[str, Any]) -> dict[str, Any]:
        """Get connection pool configuration from connection extra."""
        pool_config = extra_config.get("connection_pool", {})
        return {
            "enabled": pool_config.get("enabled", False),
            "size": pool_config.get("size", 10),
            "timeout": pool_config.get("timeout", 30),
        }

    def _get_retry_config(self, extra_config: dict[str, Any]) -> dict[str, Any]:
        """Get retry configuration from connection extra."""
        return {
            "retry_max_attempts": extra_config.get("retry_max_attempts", 3),
            "retry_delay": extra_config.get("retry_delay", 1.0),
            "retry_backoff_factor": extra_config.get("retry_backoff_factor", 2.0),
        }

    def table_exists(self, table_name: str) -> bool:
        """Check if table exists in HBase."""
        with self._connection() as client:
            return client.table_exists(table_name)

    def test_connection(self) -> tuple[bool, str]:
        """Verify HBase Thrift2 connectivity with a read-only probe."""
        try:
            self.table_exists("airflow_connection_test")
        except Exception as err:
            return False, f"HBase Thrift2 connection test failed: {err}"
        return True, "HBase Thrift2 connection test succeeded."

    def create_table(self, table_name: str, families: dict[str, dict[str, int | str]]) -> None:
        """Create an HBase table with per-family version and TTL settings"""

        with self._connection() as client:
            client.create_table(table_name, families)
        self.log.info("Created table %s", table_name)

    def delete_table(self, table_name: str) -> None:
        """Delete HBase table."""
        with self._connection() as client:
            client.delete_table(table_name)
        self.log.info("Deleted table %s", table_name)

    def put_row(self, table_name: str, row_key: str, data: dict[str, Any]) -> None:
        """Put data into HBase table."""
        with self._connection() as client:
            client.put(table_name, row_key, data)
        self.log.info("Put row %s into table %s", row_key, table_name)

    def get_row(self, table_name: str, row_key: str, columns: list[str] | None = None) -> dict[str, Any]:
        """Get row from HBase table."""
        with self._connection() as client:
            return extract_column_values(client.get(table_name, row_key, columns))

    def scan_table(
        self,
        table_name: str,
        row_start: str | None = None,
        row_stop: str | None = None,
        columns: list[str] | None = None,
        limit: int | None = 100,
    ) -> list[tuple[str, dict[str, Any]]]:
        """Scan an HBase table, returning up to 100 rows by default; pass None for no limit."""
        with self._connection() as client:
            results = client.scan(table_name, row_start, row_stop, columns, limit)
            return [
                (result["row"], {col: data["value"] for col, data in result["columns"].items()})
                for result in results
            ]

    def batch_put_rows(
        self,
        table_name: str,
        rows: list[dict[str, Any] | tuple[str, dict[str, Any]]],
        batch_size: int = 200,
        max_workers: int = 4,
        batch_delay: float = DEFAULT_BATCH_DELAY,
        chunk_size_warning_threshold: int = DEFAULT_CHUNK_SIZE_WARNING_THRESHOLD,
    ) -> None:
        """
        Insert multiple rows in batch.

        :param batch_delay: Pause per chunk in seconds.
        :param chunk_size_warning_threshold: Warning threshold for the total length of row strings.
        """
        self._initialize_connection()
        self._validate_batch_delay(batch_delay)
        self._validate_chunk_size_warning_threshold(chunk_size_warning_threshold)
        parsed_rows = []
        for index, row in enumerate(rows):
            parsed = self._parse_row(row)
            if parsed is None:
                raise ValueError(f"Invalid batch row format at index {index}")
            parsed_rows.append((row, parsed))
        if self._pool is None:
            if max_workers and max_workers > 1:
                self.log.warning(
                    "Thrift2 doesn't support parallel processing (no connection pool). Ignoring max_workers."
                )
            workers = 1
        else:
            workers = max_workers or 4
            if self._pool.size < workers:
                self.log.warning(
                    "Pool size (%d) < max_workers (%d). Consider increasing pool size.",
                    self._pool.size,
                    workers,
                )

        def process_chunk(chunk):
            chunk_chars = sum(len(str(row)) for row, _ in chunk)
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
                    client.put_multiple(table_name, [parsed for _, parsed in chunk])
                if batch_delay:
                    time.sleep(batch_delay)
            except Exception as e:
                self.log.error("Chunk processing failed: %s", e)
                raise

        chunks = self._create_chunks(parsed_rows, batch_size)
        self.log.info("Processing %d rows in %d chunks (batch_size=%d)", len(rows), len(chunks), batch_size)
        self._run_chunks(chunks, process_chunk, workers)
        self.log.info(
            "Batch put %d rows into table %s (batch_size=%d, workers=%d)",
            len(rows),
            table_name,
            batch_size,
            max_workers,
        )

    def batch_delete_rows(
        self,
        table_name: str,
        row_keys: list[str],
        batch_size: int = 200,
        batch_delay: float = DEFAULT_BATCH_DELAY,
    ) -> None:
        """Delete multiple rows in batch; batch_delay is the pause per chunk in seconds."""
        self._initialize_connection()
        self._validate_batch_delay(batch_delay)
        max_workers = 4
        if self._pool is not None and self._pool.size < max_workers:
            self.log.warning(
                "Pool size (%d) < max_workers (%d). Consider increasing pool size.",
                self._pool.size,
                max_workers,
            )

        def process_chunk(chunk):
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
        self.log.info(
            "Batch deleted %d rows from table %s (batch_size=%d)", len(row_keys), table_name, batch_size
        )

    def batch_get_rows(
        self, table_name: str, row_keys: list[str], columns: list[str] | None = None
    ) -> list[tuple[str, dict[str, Any] | None]]:
        """
        Get one (row key, column data) tuple per requested key, in request order.

        Column data is None if the row has no visible columns.
        """
        with self._connection() as client:
            results = client.get_multiple(table_name, row_keys, columns)
            return [
                (key, extract_column_values(result) if result is not None else None) for key, result in results
            ]

    @staticmethod
    def _create_chunks(rows: list, chunk_size: int) -> list[list]:
        if not rows:
            return []
        if chunk_size <= 0:
            raise ValueError("chunk_size must be positive")
        return [rows[i : i + chunk_size] for i in range(0, len(rows), chunk_size)]

    @staticmethod
    def _parse_row(row: Any) -> tuple[str, dict[str, Any]] | None:
        if (
            isinstance(row, tuple)
            and len(row) == 2
            and isinstance(row[0], str)
            and isinstance(row[1], dict)
        ):
            return row[0], row[1]
        if isinstance(row, dict) and isinstance(row.get("row_key"), str):
            return row["row_key"], {k: v for k, v in row.items() if k != "row_key"}
        return None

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

    def _run_chunks(
        self, chunks: list[list[Any]], process_chunk: Callable[[list[Any]], None], max_workers: int
    ) -> None:
        if self._pool is not None and max_workers > 1:
            with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as executor:
                futures = [executor.submit(process_chunk, chunk) for chunk in chunks]
                for future in futures:
                    future.result()
        else:
            for chunk in chunks:
                process_chunk(chunk)

    def delete_row(self, table_name: str, row_key: str, columns: list[str] | None = None) -> None:
        """Delete row or specific columns from HBase table."""
        with self._connection() as client:
            client.delete(table_name, row_key, columns)
        self.log.info("Deleted row %s from table %s", row_key, table_name)

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom UI field behaviour for HBase connection."""
        # Load extra placeholder from JSON file
        json_path = os.path.join(os.path.dirname(os.path.dirname(__file__)), "ui_field_behaviour.json")
        with open(json_path, encoding="utf-8") as f:
            extra_placeholder = json.load(f)

        return {
            "hidden_fields": ["schema"],
            "relabeling": {
                "host": "HBase Thrift2 Server Host",
                "port": "HBase Thrift2 Server Port",
            },
            "placeholders": {
                "host": "localhost",
                "port": "9090",
                "extra": json.dumps(extra_placeholder, indent=2),
            },
        }

    def close(self) -> None:
        """Close the single connection or release this hook's reference to a shared pool."""
        if self._client is not None:
            self._client.close()
            self._client = None
        self._pool = None
