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
"""Common utility functions for HBase provider."""

from __future__ import annotations

import base64
import re
from collections.abc import Callable
from typing import Any

CellValueProcessor = Callable[[str, bytes], Any]


def extract_column_values(result: dict | None) -> dict[str, Any]:
    """Extract cell values from a parsed Thrift result."""
    if not result or "columns" not in result:
        return {}
    return {col: data["value"] for col, data in result["columns"].items()}


def encode_cell_value(column: str, value: bytes) -> str:
    """Encode a cell value as a base64 string"""
    return base64.b64encode(value).decode("ascii")


def convert_scan_results_to_serializable(
    results: list[tuple[str, dict[str, Any]]],
    value_processor: CellValueProcessor | None = None,
) -> list[dict[str, Any]]:
    """
    Convert scan results to JSON-serializable format.

    Args:
        results: List of (row_key, data) tuples from scan
        value_processor: Function converting a column name and value to an XCom-serializable value

    Returns:
        List of dictionaries with row keys and converted values
    """
    if value_processor is None:
        value_processor = encode_cell_value
    serializable_results = []
    for row_key, data in results:
        row_dict = {"row_key": row_key}
        for col, val in data.items():
            row_dict[col] = value_processor(col, val)
        serializable_results.append(row_dict)
    return serializable_results


def convert_batch_results_to_serializable(
    results: list[tuple[str, dict[str, Any] | None]],
    value_processor: CellValueProcessor | None = None,
) -> list[dict[str, Any]]:
    """
    Convert batch get results to JSON-serializable format.

    Args:
        results: List of (row key, column data or None) tuples from batch get
        value_processor: Function converting a column name and value to an XCom-serializable value

    Returns:
        List of dictionaries with row_key and data fields
    """
    if value_processor is None:
        value_processor = encode_cell_value
    serializable_results = []
    for row_key, data in results:
        converted_data = None
        if data is not None:
            converted_data = {}
            for col, val in data.items():
                converted_data[col] = value_processor(col, val)
        serializable_results.append({"row_key": row_key, "data": converted_data})
    return serializable_results


def extract_backup_id(output: str) -> str | None:
    """
    Extract backup ID from HBase backup command output.

    Args:
        output: Command output string

    Returns:
        Backup ID (e.g., 'backup_1234567890123') or None if not found
    """
    match = re.search(r"backup_(\d+)", output)
    if match:
        return f"backup_{match.group(1)}"
    return None
