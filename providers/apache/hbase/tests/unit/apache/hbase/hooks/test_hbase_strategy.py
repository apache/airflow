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
import threading
from contextlib import contextmanager
from unittest.mock import create_autospec, patch

import pytest

from airflow.providers.apache.hbase.client import HBaseThrift2Client
from airflow.providers.apache.hbase.hbase_thrift2_generated import THBaseService
from airflow.providers.apache.hbase.hbase_thrift2_generated.ttypes import TIllegalArgument, TIOError
from airflow.providers.apache.hbase.hooks.hbase_strategy import Thrift2Strategy
from airflow.providers.apache.hbase.thrift2_pool import Thrift2ConnectionPool


class TestParseRow:
    """Test Thrift2Strategy._parse_row handles both row formats"""

    def test_tuple_format(self):
        assert Thrift2Strategy._parse_row(("key1", {"cf:col": "val"})) == ("key1", {"cf:col": "val"})

    def test_dict_format(self):
        assert Thrift2Strategy._parse_row({"row_key": "key1", "cf:col": "val"}) == ("key1", {"cf:col": "val"})

    def test_dict_format_strips_row_key(self):
        key, data = Thrift2Strategy._parse_row({"row_key": "key1", "cf:a": "1", "cf:b": "2"})
        assert key == "key1"
        assert "row_key" not in data
        assert data == {"cf:a": "1", "cf:b": "2"}

    def test_unknown_format_returns_none(self):
        assert Thrift2Strategy._parse_row("bad") is None
        assert Thrift2Strategy._parse_row({"no_row_key": "x"}) is None
        assert Thrift2Strategy._parse_row(("only_one",)) is None


@pytest.mark.parametrize("pooled", [False, True])
def test_batch_get_preserves_keys_order_and_values(pooled):
    client = create_autospec(HBaseThrift2Client, instance=True)
    parsed = {"row": "b", "columns": {"cf:col": {"value": b"value", "timestamp": 42}}}
    client.get_multiple.return_value = [("b", parsed), ("missing", None), ("b", parsed)]

    strategy: Thrift2Strategy
    if pooled:
        pool = create_autospec(Thrift2ConnectionPool, instance=True)

        @contextmanager
        def connection():
            yield client

        pool.connection.side_effect = connection
        strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))

    assert strategy.batch_get_rows("table", ["b", "missing", "b"], ["cf:col"]) == [
        ("b", {"cf:col": b"value"}),
        ("missing", None),
        ("b", {"cf:col": b"value"}),
    ]
    client.get_multiple.assert_called_once_with("table", ["b", "missing", "b"], ["cf:col"])


@pytest.mark.parametrize("pooled", [False, True])
def test_common_operations_use_configured_client(pooled):
    client = create_autospec(HBaseThrift2Client, instance=True)
    client.table_exists.return_value = True
    client.get.return_value = {"columns": {"cf:c": {"value": b"value"}}}
    client.scan.return_value = [{"row": "r", "columns": {"cf:c": {"value": b"value"}}}]
    if pooled:
        pool = create_autospec(Thrift2ConnectionPool, instance=True)

        @contextmanager
        def connection():
            yield client

        pool.connection.side_effect = connection
        strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))

    assert strategy.table_exists("t") is True
    strategy.create_table("t", {"cf": {}})
    strategy.delete_table("t")
    strategy.put_row("t", "r", {"cf:c": "v"})
    assert strategy.get_row("t", "r") == {"cf:c": b"value"}
    strategy.delete_row("t", "r")
    assert strategy.scan_table("t") == [("r", {"cf:c": b"value"})]
    client.create_table.assert_called_once_with("t", {"cf": {}})
    client.delete_table.assert_called_once_with("t")
    client.put.assert_called_once_with("t", "r", {"cf:c": "v"})
    client.delete.assert_called_once_with("t", "r", None)


class TestThrift2StrategyBatchPutRows:
    """Test Thrift2Strategy.batch_put_rows handles both row formats"""

    def _make_strategy(self):
        mock_client = create_autospec(HBaseThrift2Client, instance=True)
        strategy = Thrift2Strategy(client=mock_client, logger=logging.getLogger("test"))
        return strategy, mock_client

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
    def test_dict_format(self):
        strategy, mock_client = self._make_strategy()
        strategy.batch_put_rows("t", [{"row_key": "k1", "cf:col": "v1"}])
        mock_client.put_multiple.assert_called_once_with("t", [("k1", {"cf:col": "v1"})])

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
    def test_tuple_format(self):
        strategy, mock_client = self._make_strategy()
        strategy.batch_put_rows("t", [("k1", {"cf:col": "v1"})])
        mock_client.put_multiple.assert_called_once_with("t", [("k1", {"cf:col": "v1"})])

class TestPooledThrift2StrategyBatching:
    """Test that batch_size controls chunk size"""

    def _make_strategy(self, pool_size=8):
        mock_pool = create_autospec(Thrift2ConnectionPool, instance=True)
        mock_pool.size = pool_size

        mock_client = create_autospec(HBaseThrift2Client, instance=True)

        @contextmanager
        def fake_connection():
            yield mock_client

        mock_pool.connection.side_effect = fake_connection
        strategy = Thrift2Strategy(pool=mock_pool, logger=logging.getLogger("test"))
        return strategy, mock_client

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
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

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
    def test_batch_put_rows_tuple_format(self):
        """Thrift2Strategy must accept tuple (row_key, data) format"""

        strategy, mock_client = self._make_strategy()
        rows = [("k1", {"cf:col": "v1"}), ("k2", {"cf:col": "v2"})]
        strategy.batch_put_rows("test_table", rows, batch_size=200, max_workers=1)
        mock_client.put_multiple.assert_called_once_with(
            "test_table", [("k1", {"cf:col": "v1"}), ("k2", {"cf:col": "v2"})]
        )

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
    def test_batch_put_rows_mixed_formats(self):
        """Thrift2Strategy must handle mix of tuple and dict rows"""

        strategy, mock_client = self._make_strategy()
        rows = [("k1", {"cf:col": "v1"}), {"row_key": "k2", "cf:col": "v2"}]
        strategy.batch_put_rows("test_table", rows, batch_size=200, max_workers=1)
        mock_client.put_multiple.assert_called_once_with(
            "test_table", [("k1", {"cf:col": "v1"}), ("k2", {"cf:col": "v2"})]
        )

    @patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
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


@pytest.mark.parametrize("pooled", [False, True])
@pytest.mark.parametrize("invalid", ["bad_row", {}, ("one",), ("one", None), (123, {}), {"row_key": None}])
@pytest.mark.parametrize("invalid_first", [False, True])
def test_batch_put_rejects_invalid_rows_before_writing(pooled, invalid, invalid_first):
    client = create_autospec(HBaseThrift2Client, instance=True)
    if pooled:
        pool = create_autospec(Thrift2ConnectionPool, instance=True)
        pool.size = 2
        strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))

    valid = {"row_key": "one", "cf:col": "value"}
    rows = [invalid, valid] if invalid_first else [valid, invalid]
    with pytest.raises(ValueError, match=f"Invalid batch row format at index {0 if invalid_first else 1}"):
        strategy.batch_put_rows("table", rows, batch_size=1, max_workers=2, batch_delay=0)

    client.put_multiple.assert_not_called()
    if pooled:
        pool.connection.assert_not_called()


@pytest.mark.parametrize("pooled", [False, True])
@pytest.mark.parametrize(("offset", "warns"), [(-1, True), (0, False), (1, False)])
def test_batch_put_chunk_size_warning(pooled, offset, warns, caplog):
    client = create_autospec(HBaseThrift2Client, instance=True)
    if pooled:
        pool = create_autospec(Thrift2ConnectionPool, instance=True)
        pool.size = 1

        @contextmanager
        def connection():
            yield client

        pool.connection.side_effect = connection
        strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))

    row = {"row_key": "one", "cf:col": "café"}
    threshold = len(str(row)) + offset
    with caplog.at_level(logging.WARNING, logger="test"):
        strategy.batch_put_rows(
            "table", [row], max_workers=1, batch_delay=0, chunk_size_warning_threshold=threshold
        )

    warnings = [record for record in caplog.records if "exceeding warning threshold" in record.message]
    assert len(warnings) == int(warns)
    if warns:
        assert f"{len(str(row))} characters" in warnings[0].message
        assert f"threshold {threshold}" in warnings[0].message
    client.put_multiple.assert_called_once_with("table", [("one", {"cf:col": "café"})])


@pytest.mark.parametrize("threshold", [-1, True, 1.5, "10", None])
def test_batch_put_rejects_invalid_chunk_size_warning_threshold(threshold):
    client = create_autospec(HBaseThrift2Client, instance=True)
    strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))
    with pytest.raises(ValueError, match="chunk_size_warning_threshold"):
        strategy.batch_put_rows("table", [{"row_key": "one"}], chunk_size_warning_threshold=threshold)
    client.put_multiple.assert_not_called()


@pytest.mark.parametrize("operation", ["put", "delete"])
@pytest.mark.parametrize("pooled", [False, True])
@pytest.mark.parametrize(
    ("delay", "expected_delay"),
    [(None, 0.1), (0.25, 0.25), (0, 0)],
    ids=["default", "custom", "disabled"],
)
def test_batch_delay(operation, pooled, delay, expected_delay):
    client = create_autospec(HBaseThrift2Client, instance=True)
    if pooled:
        pool = create_autospec(Thrift2ConnectionPool, instance=True)
        pool.size = 1

        @contextmanager
        def connection():
            yield client

        pool.connection.side_effect = connection
        strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))

    kwargs = {"batch_delay": delay} if delay is not None else {}
    with patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", autospec=True) as sleep:
        if operation == "put":
            strategy.batch_put_rows("table", [{"row_key": "a"}, {"row_key": "b"}], 1, 1, **kwargs)
            assert client.put_multiple.call_count == 2
        else:
            strategy.batch_delete_rows("table", ["a", "b"], 1, 1, **kwargs)
            assert client.delete_multiple.call_count == 2

    if expected_delay:
        assert sleep.call_count == 2
        sleep.assert_called_with(expected_delay)
    else:
        sleep.assert_not_called()


@pytest.mark.parametrize("operation", ["put", "delete"])
@pytest.mark.parametrize("delay", [-1, float("nan"), float("inf"), True, "0.1"])
def test_batch_delay_rejects_invalid_values(operation, delay):
    client = create_autospec(HBaseThrift2Client, instance=True)
    strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))
    with pytest.raises(ValueError, match="batch_delay"):
        if operation == "put":
            strategy.batch_put_rows("table", [{"row_key": "a"}], batch_delay=delay)
        else:
            strategy.batch_delete_rows("table", ["a"], batch_delay=delay)
    client.put_multiple.assert_not_called()
    client.delete_multiple.assert_not_called()


@pytest.mark.parametrize("operation", ["put", "delete"])
@patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
def test_batch_with_single_client_is_sequential(operation):
    client = create_autospec(HBaseThrift2Client, instance=True)
    strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))
    main_thread = threading.get_ident()
    threads = []
    method = client.put_multiple if operation == "put" else client.delete_multiple
    method.side_effect = lambda *args: threads.append(threading.get_ident())

    if operation == "put":
        strategy.batch_put_rows("table", [{"row_key": "a"}, {"row_key": "b"}], 1, max_workers=2)
    else:
        strategy.batch_delete_rows("table", ["a", "b"], 1, max_workers=2)

    assert threads == [main_thread, main_thread]


@pytest.mark.parametrize("operation", ["put", "delete"])
@patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
def test_pooled_batch_processes_chunks_in_parallel(operation):
    barrier = threading.Barrier(2)
    clients = [create_autospec(HBaseThrift2Client, instance=True) for _ in range(2)]
    pool = create_autospec(Thrift2ConnectionPool, instance=True)
    pool.size = 2
    lock = threading.Lock()
    available = iter(clients)

    @contextmanager
    def connection():
        with lock:
            client = next(available)
        yield client

    for client in clients:
        method = client.put_multiple if operation == "put" else client.delete_multiple
        method.side_effect = lambda *args: barrier.wait(timeout=5)
    pool.connection.side_effect = connection
    strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))

    if operation == "put":
        strategy.batch_put_rows("table", [{"row_key": "a"}, {"row_key": "b"}], 1, max_workers=2)
    else:
        strategy.batch_delete_rows("table", ["a", "b"], 1, max_workers=2)

    for client in clients:
        method = client.put_multiple if operation == "put" else client.delete_multiple
        method.assert_called_once()


@pytest.mark.parametrize("operation", ["put", "delete"])
@pytest.mark.parametrize("pooled", [False, True])
@patch("airflow.providers.apache.hbase.hooks.hbase_strategy.time.sleep", new=lambda _: None)
def test_batch_propagates_client_errors(pooled, operation):
    client = create_autospec(HBaseThrift2Client, instance=True)
    method = client.put_multiple if operation == "put" else client.delete_multiple
    method.side_effect = RuntimeError("batch failed")
    if pooled:
        pool = create_autospec(Thrift2ConnectionPool, instance=True)
        pool.size = 2

        @contextmanager
        def connection():
            yield client

        pool.connection.side_effect = connection
        strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))

    with pytest.raises(RuntimeError, match="batch failed"):
        if operation == "put":
            strategy.batch_put_rows("table", [{"row_key": "a"}], 1, max_workers=2)
        else:
            strategy.batch_delete_rows("table", ["a"], 1, max_workers=2)


@pytest.mark.parametrize("operation", ["put", "delete", "get"])
@pytest.mark.parametrize("pooled", [False, True])
@pytest.mark.parametrize("error_type", [TIOError, TIllegalArgument])
def test_thrift_errors_are_wrapped(pooled, operation, error_type):
    client = create_autospec(HBaseThrift2Client, instance=True)
    error = error_type(message="thrift operation failed")
    if operation == "put":
        client.put_multiple.side_effect = error
    elif operation == "delete":
        client.delete_multiple.side_effect = error
    else:
        client.table_exists.side_effect = error

    pool = None
    if pooled:
        client._client = create_autospec(THBaseService.Client, instance=True)
        pool = Thrift2ConnectionPool(size=1, host="localhost", borrow_timeout=0.1)
        pool._create_connection = create_autospec(pool._create_connection, return_value=client)
        strategy = Thrift2Strategy(pool=pool, logger=logging.getLogger("test"))
    else:
        strategy = Thrift2Strategy(client=client, logger=logging.getLogger("test"))

    with pytest.raises(RuntimeError, match="HBase Thrift error") as exc_info:
        if operation == "put":
            strategy.batch_put_rows("table", [{"row_key": "a"}], 1, max_workers=2)
        elif operation == "delete":
            strategy.batch_delete_rows("table", ["a"], 1, max_workers=2)
        else:
            strategy.table_exists("table")

    assert exc_info.value.__cause__ is error
    assert str(error) in str(exc_info.value)
    if pool is not None:
        client.close.assert_called_once()
        with pool.connection() as borrowed:
            assert borrowed is client
        pool.close_all()
