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

from __future__ import annotations

import logging
from contextlib import contextmanager
from unittest.mock import MagicMock, patch

import pytest

from airflow.providers.apache.hbase.hooks.hbase_strategy import (
    HBaseStrategy,
    PooledThrift2Strategy,
    Thrift2Strategy,
)


class TestParseRow:
    """Test HBaseStrategy._parse_row handles both row formats"""

    def test_tuple_format(self):
        assert HBaseStrategy._parse_row(("key1", {"cf:col": "val"})) == ("key1", {"cf:col": "val"})

    def test_dict_format(self):
        assert HBaseStrategy._parse_row({"row_key": "key1", "cf:col": "val"}) == ("key1", {"cf:col": "val"})

    def test_dict_format_strips_row_key(self):
        key, data = HBaseStrategy._parse_row({"row_key": "key1", "cf:a": "1", "cf:b": "2"})
        assert key == "key1"
        assert "row_key" not in data
        assert data == {"cf:a": "1", "cf:b": "2"}

    def test_unknown_format_returns_none(self):
        assert HBaseStrategy._parse_row("bad") is None
        assert HBaseStrategy._parse_row({"no_row_key": "x"}) is None
        assert HBaseStrategy._parse_row(("only_one",)) is None


@pytest.mark.parametrize("pooled", [False, True])
def test_batch_get_preserves_keys_order_and_values(pooled):
    client = MagicMock()
    parsed = {"row": "b", "columns": {"cf:col": {"value": b"value", "timestamp": 42}}}
    client.get_multiple.return_value = [("b", parsed), ("missing", None), ("b", parsed)]

    strategy: HBaseStrategy
    if pooled:
        pool = MagicMock()

        @contextmanager
        def connection():
            yield client

        pool.connection = connection
        strategy = PooledThrift2Strategy(pool, logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client, logging.getLogger("test"))

    assert strategy.batch_get_rows("table", ["b", "missing", "b"], ["cf:col"]) == [
        ("b", {"cf:col": b"value"}),
        ("missing", None),
        ("b", {"cf:col": b"value"}),
    ]
    client.get_multiple.assert_called_once_with("table", ["b", "missing", "b"], ["cf:col"])


class TestThrift2StrategyBatchPutRows:
    """Test Thrift2Strategy.batch_put_rows handles both row formats"""

    def _make_strategy(self):
        mock_client = MagicMock()
        strategy = Thrift2Strategy(client=mock_client, logger=logging.getLogger("test"))
        return strategy, mock_client

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_dict_format(self):
        strategy, mock_client = self._make_strategy()
        strategy.batch_put_rows("t", [{"row_key": "k1", "cf:col": "v1"}])
        mock_client.put_multiple.assert_called_once_with("t", [("k1", {"cf:col": "v1"})])

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_tuple_format(self):
        strategy, mock_client = self._make_strategy()
        strategy.batch_put_rows("t", [("k1", {"cf:col": "v1"})])
        mock_client.put_multiple.assert_called_once_with("t", [("k1", {"cf:col": "v1"})])

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_unknown_format_skipped(self):
        strategy, mock_client = self._make_strategy()
        strategy.batch_put_rows("t", ["bad_row"])
        mock_client.put_multiple.assert_not_called()


class TestPooledThrift2StrategyBatching:
    """Test that batch_size controls chunk size"""

    def _make_strategy(self, pool_size=8):
        mock_pool = MagicMock()
        mock_pool.size = pool_size

        mock_client = MagicMock()

        @contextmanager
        def fake_connection():
            yield mock_client

        mock_pool.connection = fake_connection
        strategy = PooledThrift2Strategy(pool=mock_pool, logger=logging.getLogger("test"))
        return strategy, mock_client

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_batch_put_rows_respects_batch_size(self):
        """batch_put_rows must chunk by batch_size"""

        strategy, mock_client = self._make_strategy()
        rows = [{"row_key": f"row_{i}", "cf:col": f"val_{i}"} for i in range(1000)]

        strategy.batch_put_rows("test_table", rows, batch_size=200, max_workers=4)

        calls = mock_client.put_multiple.call_args_list
        assert len(calls) == 5  # 1000 / 200 = 5 chunks
        for call in calls:
            _, puts = call[0]  # (table_name, puts)
            assert len(puts) <= 200

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_batch_put_rows_tuple_format(self):
        """PooledThrift2Strategy must accept tuple (row_key, data) format"""

        strategy, mock_client = self._make_strategy()
        rows = [("k1", {"cf:col": "v1"}), ("k2", {"cf:col": "v2"})]
        strategy.batch_put_rows("test_table", rows, batch_size=200, max_workers=1)
        mock_client.put_multiple.assert_called_once_with(
            "test_table", [("k1", {"cf:col": "v1"}), ("k2", {"cf:col": "v2"})]
        )

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_batch_put_rows_mixed_formats(self):
        """PooledThrift2Strategy must handle mix of tuple and dict rows"""

        strategy, mock_client = self._make_strategy()
        rows = [("k1", {"cf:col": "v1"}), {"row_key": "k2", "cf:col": "v2"}]
        strategy.batch_put_rows("test_table", rows, batch_size=200, max_workers=1)
        mock_client.put_multiple.assert_called_once_with(
            "test_table", [("k1", {"cf:col": "v1"}), ("k2", {"cf:col": "v2"})]
        )

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_batch_put_rows_unknown_format_skipped(self):
        """PooledThrift2Strategy must skip unknown row formats without crashing"""

        strategy, mock_client = self._make_strategy()
        rows = ["bad_row", ("k1", {"cf:col": "v1"})]
        strategy.batch_put_rows("test_table", rows, batch_size=200, max_workers=1)
        mock_client.put_multiple.assert_called_once_with("test_table", [("k1", {"cf:col": "v1"})])

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.BATCH_DELAY", 0)
    def test_batch_delete_rows_respects_batch_size(self):
        """batch_delete_rows must chunk by batch_size"""

        strategy, mock_client = self._make_strategy()
        row_keys = [f"row_{i}" for i in range(1000)]

        strategy.batch_delete_rows("test_table", row_keys, batch_size=200, max_workers=4)

        calls = mock_client.delete_multiple.call_args_list
        assert len(calls) == 5  # 1000 / 200 = 5 chunks
        for call in calls:
            _, deletes = call[0]  # (table_name, deletes)
            assert len(deletes) <= 200
