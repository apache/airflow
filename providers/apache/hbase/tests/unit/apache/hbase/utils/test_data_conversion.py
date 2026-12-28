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
"""Test HBase utility functions."""

from __future__ import annotations

import base64

import pytest

from airflow.providers.apache.hbase.utils.data_conversion import (
    convert_batch_results_to_serializable,
    convert_scan_results_to_serializable,
    extract_backup_id,
)


class TestDataConversion:
    """Test data conversion utilities."""

    def test_convert_scan_results_to_serializable(self):
        """Test scan results conversion."""
        results = [("row1", {"cf1:col1": b"value1"}), ("row2", {"cf1:col2": b"\x00\xff"})]

        converted = convert_scan_results_to_serializable(results)

        assert len(converted) == 2
        assert converted[0]["row_key"] == "row1"
        assert converted[0]["cf1:col1"] == "dmFsdWUx"
        assert converted[1]["row_key"] == "row2"
        assert converted[1]["cf1:col2"] == "AP8="

    def test_convert_batch_results_to_serializable(self):
        """Test batch results conversion."""
        results = [("row1", {"cf1:col1": b"value1"}), ("missing", None), ("row1", {"cf1:col2": b"\xff"})]

        converted = convert_batch_results_to_serializable(results)

        assert converted == [
            {"row_key": "row1", "data": {"cf1:col1": "dmFsdWUx"}},
            {"row_key": "missing", "data": None},
            {"row_key": "row1", "data": {"cf1:col2": "/w=="}},
        ]

    @pytest.mark.parametrize(
        "convert", [convert_scan_results_to_serializable, convert_batch_results_to_serializable]
    )
    @pytest.mark.parametrize("value", [b"", b"hello", b"\x00\xff", bytes(range(256))])
    def test_base64_preserves_cell_bytes(self, convert, value):
        result = convert([("row1", {"cf1:col1": value})])
        cells = result[0].get("data", result[0])
        assert base64.b64decode(cells["cf1:col1"], validate=True) == value

    @pytest.mark.parametrize(
        "convert", [convert_scan_results_to_serializable, convert_batch_results_to_serializable]
    )
    def test_custom_processor_receives_column_and_bytes(self, convert):
        def process(column, value):
            return value.decode("utf-8") if column == "cf1:name" else int.from_bytes(value, "big")

        result = convert([("row1", {"cf1:name": b"Alice", "cf1:age": b"\x00\x1e"})], value_processor=process)
        cells = result[0].get("data", result[0])
        assert cells["cf1:name"] == "Alice"
        assert cells["cf1:age"] == 30

    @pytest.mark.parametrize(
        "convert", [convert_scan_results_to_serializable, convert_batch_results_to_serializable]
    )
    def test_custom_processor_errors_propagate(self, convert):
        def process(column, value):
            raise ValueError(f"Cannot process {column}")

        with pytest.raises(ValueError, match="Cannot process cf1:col1"):
            convert([("row1", {"cf1:col1": b"value"})], value_processor=process)

    def test_extract_backup_id(self):
        """Test backup ID extraction."""
        output = "Backup backup_1234567890123 completed."
        assert extract_backup_id(output) == "backup_1234567890123"

        output = "Some other output"
        assert extract_backup_id(output) is None

        output = "Multiple backup_111 and backup_222"
        assert extract_backup_id(output) == "backup_111"
