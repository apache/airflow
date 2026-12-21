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

import json
from unittest.mock import create_autospec, patch
from uuid import uuid4

import pytest

from airflow.models import Connection
from airflow.providers.apache.hbase.get_provider_info import get_provider_info
from airflow.providers.apache.hbase.hbase_thrift2_generated import THBaseService
from airflow.providers.apache.hbase.hooks.hbase import HBaseThriftHook
from airflow.providers.apache.hbase.hooks.hbase_strategy import Thrift2Strategy
from airflow.providers.apache.hbase.thrift2_pool import Thrift2ConnectionPool, _pool_lock, _thrift2_pools


@pytest.fixture
def pooled_conn_id():
    conn_id = f"hbase_pool_test_{uuid4().hex}"
    yield conn_id
    with _pool_lock:
        pool = _thrift2_pools.pop(conn_id, None)
    if pool is not None:
        pool.close_all()


# get_connection is an inherited classmethod; patching it on HBaseThriftHook
# with autospec binds the resulting mock incorrectly when called on an instance
class TestHBaseThriftHook:
    """Test HBase hook - Thrift2 only architecture."""

    def test_get_ui_field_behaviour(self):
        """Test get_ui_field_behaviour method."""
        result = HBaseThriftHook.get_ui_field_behaviour()
        assert "hidden_fields" in result
        assert "relabeling" in result
        assert "placeholders" in result
        assert result["hidden_fields"] == ["schema"]
        assert result["relabeling"]["host"] == "HBase Thrift2 Server Host"
        assert result["placeholders"]["host"] == "localhost"
        extra = json.loads(result["placeholders"]["extra"])
        assert "auth_method" not in extra
        assert "kerberos_service_name" not in extra
        hbase_info = next(
            connection
            for connection in get_provider_info()["connection-types"]
            if connection["connection-type"] == "hbase"
        )
        assert json.loads(hbase_info["ui-field-behaviour"]["placeholders"]["extra"]) == extra

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_strategy_creation_single(self, mock_get_connection, mock_open):
        """Test strategy creation for single connection."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()
        strategy = hook._get_strategy()

        assert strategy is not None
        assert isinstance(strategy, Thrift2Strategy)
        assert strategy.client is not None
        assert strategy.pool is None
        mock_open.assert_called_once()

    @patch("airflow.providers.apache.hbase.hooks.hbase.get_or_create_thrift2_pool", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    @pytest.mark.parametrize(
        ("extra", "expected_timeout"),
        [
            ('{"connection_pool": {"enabled": true, "size": 5}}', 30.0),
            ('{"connection_pool": {"enabled": true, "size": 5, "timeout": 12}}', 12.0),
        ],
    )
    def test_strategy_creation_pooled(self, mock_get_connection, mock_pool, extra, expected_timeout):
        """Test strategy creation for pooled connection."""
        mock_conn = Connection(
            conn_id="hbase_pooled",
            conn_type="hbase",
            host="localhost",
            port=9090,
            extra=extra,
        )
        mock_get_connection.return_value = mock_conn
        mock_pool.return_value = create_autospec(Thrift2ConnectionPool, instance=True)

        hook = HBaseThriftHook()
        strategy = hook._get_strategy()

        assert strategy is not None
        assert isinstance(strategy, Thrift2Strategy)
        assert strategy.client is None
        assert strategy.pool is mock_pool.return_value
        mock_pool.assert_called_once()
        assert mock_pool.call_args.kwargs["borrow_timeout"] == expected_timeout

    @patch("airflow.providers.apache.hbase.thrift2_pool.HBaseThrift2Client", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_pooled_hook_can_be_recreated_after_close(self, mock_get_connection, mock_client_class, pooled_conn_id):
        conn_id = pooled_conn_id
        mock_get_connection.return_value = Connection(
            conn_id=conn_id,
            conn_type="hbase",
            host="localhost",
            port=9090,
            extra='{"connection_pool": {"enabled": true, "size": 1, "timeout": 0.1}}',
        )
        mock_client_class.return_value._client = create_autospec(THBaseService.Client, instance=True)
        mock_client_class.return_value.table_exists.return_value = True
        first = HBaseThriftHook(hbase_conn_id=conn_id)
        second = None

        try:
            assert first.table_exists("test_table") is True
            first_strategy = first._get_strategy()
            assert isinstance(first_strategy, Thrift2Strategy)
            first_pool = first_strategy.pool
            first.close()
            assert first._strategy is None
            mock_client_class.return_value.close.assert_not_called()

            second = HBaseThriftHook(hbase_conn_id=conn_id)
            assert second.table_exists("test_table") is True
            second_strategy = second._get_strategy()
            assert isinstance(second_strategy, Thrift2Strategy)
            assert second_strategy.pool is first_pool
            assert first.table_exists("test_table") is True
            reopened_strategy = first._get_strategy()
            assert isinstance(reopened_strategy, Thrift2Strategy)
            assert reopened_strategy.pool is first_pool
            mock_client_class.assert_called_once()
            mock_client_class.return_value.close.assert_not_called()
        finally:
            first.close()
            if second is not None:
                second.close()

    @patch("airflow.providers.apache.hbase.thrift2_pool.HBaseThrift2Client", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_closing_shared_hooks_preserves_pool(self, mock_get_connection, mock_client_class, pooled_conn_id):
        conn_id = pooled_conn_id
        mock_get_connection.return_value = Connection(
            conn_id=conn_id,
            conn_type="hbase",
            host="localhost",
            port=9090,
            extra='{"connection_pool": {"enabled": true, "size": 1, "timeout": 0.1}}',
        )
        mock_client_class.return_value._client = create_autospec(THBaseService.Client, instance=True)
        mock_client_class.return_value.table_exists.return_value = True
        first = HBaseThriftHook(hbase_conn_id=conn_id)
        second = HBaseThriftHook(hbase_conn_id=conn_id)
        third = HBaseThriftHook(hbase_conn_id=conn_id)
        fourth = HBaseThriftHook(hbase_conn_id=conn_id)

        try:
            assert first.table_exists("test_table") is True
            assert second.table_exists("test_table") is True
            first_strategy = first._get_strategy()
            second_strategy = second._get_strategy()
            assert isinstance(first_strategy, Thrift2Strategy)
            assert isinstance(second_strategy, Thrift2Strategy)
            assert second_strategy.pool is first_strategy.pool

            first.close()
            assert second.table_exists("test_table") is True
            assert third.table_exists("test_table") is True
            third_strategy = third._get_strategy()
            assert isinstance(third_strategy, Thrift2Strategy)
            assert third_strategy.pool is second_strategy.pool

            second.close()
            assert third.table_exists("test_table") is True
            assert fourth.table_exists("test_table") is True
            fourth_strategy = fourth._get_strategy()
            assert isinstance(fourth_strategy, Thrift2Strategy)
            assert fourth_strategy.pool is third_strategy.pool
            mock_client_class.assert_called_once()
            mock_client_class.return_value.close.assert_not_called()
        finally:
            first.close()
            second.close()
            third.close()
            fourth.close()

    @patch("airflow.providers.apache.hbase.thrift2_pool.HBaseThrift2Client", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_closing_hook_while_connection_is_borrowed(self, mock_get_connection, mock_client_class, pooled_conn_id):
        mock_get_connection.return_value = Connection(
            conn_id=pooled_conn_id,
            conn_type="hbase",
            host="localhost",
            port=9090,
            extra='{"connection_pool": {"enabled": true, "size": 1, "timeout": 0.1}}',
        )
        mock_client_class.return_value._client = create_autospec(THBaseService.Client, instance=True)
        mock_client_class.return_value.table_exists.return_value = True
        first = HBaseThriftHook(hbase_conn_id=pooled_conn_id)
        second = HBaseThriftHook(hbase_conn_id=pooled_conn_id)

        try:
            strategy = first._get_strategy()
            assert isinstance(strategy, Thrift2Strategy)
            assert strategy.pool is not None
            with strategy.pool.connection():
                first.close()
                mock_client_class.return_value.close.assert_not_called()
                second_strategy = second._get_strategy()
                assert isinstance(second_strategy, Thrift2Strategy)
                assert second_strategy.pool is strategy.pool

            assert second.table_exists("test_table") is True
            mock_client_class.assert_called_once()
            mock_client_class.return_value.close.assert_not_called()
        finally:
            first.close()
            second.close()

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_table_exists(self, mock_get_connection, mock_open):
        """Test table_exists method."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()

        # Mock the strategy's table_exists method
        with patch.object(
            hook._get_strategy(), "table_exists", autospec=True, return_value=True
        ) as mock_table_exists:
            result = hook.table_exists("test_table")
            assert result is True
            mock_table_exists.assert_called_once_with("test_table")


class TestTestConnection:
    """Test the `airflow connections test` hook contract."""

    @patch.object(HBaseThriftHook, "_get_strategy", autospec=True)
    def test_connection_success(self, mock_get_strategy):
        mock_get_strategy.return_value = create_autospec(Thrift2Strategy, instance=True)
        mock_get_strategy.return_value.table_exists.return_value = False

        hook = HBaseThriftHook()
        success, message = hook.test_connection()

        assert success is True
        assert message == "HBase Thrift2 connection test succeeded."
        mock_get_strategy.return_value.table_exists.assert_called_once_with("airflow_connection_test")

    @pytest.mark.parametrize(
        "error",
        [
            ConnectionError("Connection refused"),
            TimeoutError("Connection timed out"),
            RuntimeError("Client not connected"),
        ],
    )
    @patch.object(HBaseThriftHook, "_get_strategy", autospec=True)
    def test_connection_failure(self, mock_get_strategy, error):
        mock_get_strategy.return_value = create_autospec(Thrift2Strategy, instance=True)
        mock_get_strategy.return_value.table_exists.side_effect = error

        hook = HBaseThriftHook()
        success, message = hook.test_connection()

        assert success is False
        assert message == f"HBase Thrift2 connection test failed: {error}"


class TestRetryLogic:
    """Test retry logic functionality."""

    def test_get_retry_config_defaults(self):
        """Test _get_retry_config with default values."""
        hook = HBaseThriftHook()
        config = hook._get_retry_config({})

        assert config["retry_max_attempts"] == 3
        assert config["retry_delay"] == 1.0
        assert config["retry_backoff_factor"] == 2.0

    def test_get_retry_config_custom_values(self):
        """Test _get_retry_config with custom values."""
        hook = HBaseThriftHook()
        extra_config = {"retry_max_attempts": 5, "retry_delay": 2.5, "retry_backoff_factor": 1.5}
        config = hook._get_retry_config(extra_config)

        assert config["retry_max_attempts"] == 5
        assert config["retry_delay"] == 2.5
        assert config["retry_backoff_factor"] == 1.5

    def test_retry_in_client(self):
        """Test retry logic is applied in Thrift2 client."""
        from airflow.providers.apache.hbase.client.thrift2_client import HBaseThrift2Client

        # Create client with retry config
        client = HBaseThrift2Client(
            host="localhost", port=9090, retry_max_attempts=3, retry_delay=0.01, retry_backoff_factor=1.0
        )

        # Verify retry parameters are set
        assert client.config.retry_max_attempts == 3
        assert client.config.retry_delay == 0.01
        assert client.config.retry_backoff_factor == 1.0


class TestHBaseThriftHookMethods:
    """Test HBase hook methods."""

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_create_table(self, mock_get_connection, mock_open):
        """Test create_table method."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()

        with patch.object(hook._get_strategy(), "create_table", autospec=True) as mock_create:
            hook.create_table("test_table", {"cf1": {}})
            mock_create.assert_called_once_with("test_table", {"cf1": {}})

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_delete_table(self, mock_get_connection, mock_open):
        """Test delete_table method."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()

        with patch.object(hook._get_strategy(), "delete_table", autospec=True) as mock_delete:
            hook.delete_table("test_table")
            mock_delete.assert_called_once_with("test_table")

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_put_row(self, mock_get_connection, mock_open):
        """Test put_row method."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()

        with patch.object(hook._get_strategy(), "put_row", autospec=True) as mock_put:
            hook.put_row("test_table", "row1", {"cf1:col1": "value1"})
            mock_put.assert_called_once_with("test_table", "row1", {"cf1:col1": "value1"})

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_get_row(self, mock_get_connection, mock_open):
        """Test get_row method."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()

        with patch.object(
            hook._get_strategy(), "get_row", autospec=True, return_value={"cf1:col1": "value1"}
        ) as mock_get:
            result = hook.get_row("test_table", "row1")
            assert result == {"cf1:col1": "value1"}
            mock_get.assert_called_once_with("test_table", "row1", None)

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_scan_table(self, mock_get_connection, mock_open):
        """Test scan_table method."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()

        expected = [("row1", {"cf1:col1": "value1"})]
        with patch.object(
            hook._get_strategy(), "scan_table", autospec=True, return_value=expected
        ) as mock_scan:
            result = hook.scan_table("test_table", row_start="row1", limit=10)
            assert result == expected
            mock_scan.assert_called_once_with("test_table", "row1", None, None, 10)

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_batch_operations(self, mock_get_connection, mock_open):
        """Test batch operations."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()

        # Test batch_put_rows
        with patch.object(hook._get_strategy(), "batch_put_rows", autospec=True) as mock_batch_put:
            rows = [{"row_key": "row1", "cf1:col1": "value1"}]
            hook.batch_put_rows(
                "test_table",
                rows,
                batch_size=100,
                max_workers=2,
                batch_delay=0.25,
                chunk_size_warning_threshold=50,
            )
            mock_batch_put.assert_called_once_with("test_table", rows, 100, 2, 0.25, 50)

        # Test batch_get_rows
        with patch.object(
            hook._get_strategy(),
            "batch_get_rows",
            autospec=True,
            return_value=[("row1", {"cf1:col1": b"value1"}), ("row2", None)],
        ) as mock_batch_get:
            result = hook.batch_get_rows("test_table", ["row1", "row2"])
            assert result == [("row1", {"cf1:col1": b"value1"}), ("row2", None)]
            mock_batch_get.assert_called_once_with("test_table", ["row1", "row2"], None)

        # Test batch_delete_rows
        with patch.object(hook._get_strategy(), "batch_delete_rows", autospec=True) as mock_batch_delete:
            hook.batch_delete_rows("test_table", ["row1", "row2"], batch_size=100, batch_delay=0)
            mock_batch_delete.assert_called_once_with("test_table", ["row1", "row2"], 100, batch_delay=0)

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_close(self, mock_get_connection, mock_open):
        """Test close method."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()
        strategy = hook._get_strategy()

        # Mock client close
        assert strategy.client is not None
        with patch.object(strategy.client, "close", autospec=True) as mock_close:
            hook.close()
            mock_close.assert_called_once()


class TestSSLConfiguration:
    """Test SSL/TLS configuration."""

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_ssl_enabled(self, mock_get_connection, mock_open):
        """Test SSL is enabled when configured."""
        mock_conn = Connection(
            conn_id="hbase_ssl",
            conn_type="hbase",
            host="localhost",
            port=9090,
            extra='{"ssl_options": {"ca_certs": "/path/to/ca.crt", "validate": true}}',
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()
        strategy = hook._get_strategy()

        # Verify client was created with SSL options
        assert strategy.client is not None
        assert strategy.client.config.ssl_options is not None
        assert strategy.client.config.ssl_options["ca_certs"] == "/path/to/ca.crt"

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_ssl_flat_format(self, mock_get_connection, mock_open):
        """Test SSL options specified in flat format are parsed correctly."""
        mock_conn = Connection(
            conn_id="hbase_ssl_flat",
            conn_type="hbase",
            host="localhost",
            port=9090,
            extra='{"ca_certs": "/path/to/ca.crt", "cert_file": "/path/to/client.crt", "key_file": "/path/to/client.key", "validate": true}',
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()
        strategy = hook._get_strategy()

        assert strategy.client is not None
        assert strategy.client.config.ssl_options is not None
        assert strategy.client.config.ssl_options["ca_certs"] == "/path/to/ca.crt"
        assert strategy.client.config.ssl_options["cert_file"] == "/path/to/client.crt"
        assert strategy.client.config.ssl_options["key_file"] == "/path/to/client.key"
        assert strategy.client.config.ssl_options["validate"] is True

    @patch("airflow.providers.apache.hbase.client.thrift2_client.HBaseThrift2Client.open", autospec=True)
    @patch.object(HBaseThriftHook, "get_connection")
    def test_ssl_disabled_by_default(self, mock_get_connection, mock_open):
        """Test SSL is disabled by default."""
        mock_conn = Connection(
            conn_id="hbase_default",
            conn_type="hbase",
            host="localhost",
            port=9090,
        )
        mock_get_connection.return_value = mock_conn

        hook = HBaseThriftHook()
        strategy = hook._get_strategy()

        # Verify client was created without SSL
        assert strategy.client is not None
        assert strategy.client.config.ssl_options is None


class TestPoolConfiguration:
    """Test connection pool configuration."""

    def test_get_pool_config_defaults(self):
        """Test _get_pool_config with default values."""
        hook = HBaseThriftHook()
        config = hook._get_pool_config({})

        assert config["enabled"] is False
        assert config["size"] == 10
        assert config["timeout"] == 30

    def test_get_pool_config_custom_values(self):
        """Test _get_pool_config with custom values."""
        hook = HBaseThriftHook()
        extra_config = {"connection_pool": {"enabled": True, "size": 20, "timeout": 60}}
        config = hook._get_pool_config(extra_config)

        assert config["enabled"] is True
        assert config["size"] == 20
        assert config["timeout"] == 60
