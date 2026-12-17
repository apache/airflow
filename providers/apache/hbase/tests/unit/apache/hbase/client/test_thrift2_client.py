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

from unittest.mock import call, create_autospec, patch

import pytest

from airflow.providers.apache.hbase.client.thrift2_client import HBaseThrift2Client
from airflow.providers.apache.hbase.hbase_thrift2_generated import THBaseService, ttypes


class TestHBaseThrift2Client:
    """Test HBase Thrift2 client."""

    def test_client_initialization(self):
        """Test client initialization with default parameters."""
        client = HBaseThrift2Client(host="localhost", port=9090)

        assert client.config.host == "localhost"
        assert client.config.port == 9090
        assert client.config.timeout == 30000
        assert client.config.ssl_options is None
        assert client.config.retry_max_attempts == 3
        assert client.config.retry_delay == 1.0
        assert client.config.retry_backoff_factor == 2.0

    def test_client_initialization_with_custom_params(self):
        """Test client initialization with custom parameters."""
        ssl_options = {"ca_certs": "/path/to/ca.crt", "validate": True}
        client = HBaseThrift2Client(
            host="hbase.example.com",
            port=9091,
            timeout=60000,
            ssl_options=ssl_options,
            retry_max_attempts=5,
            retry_delay=2.0,
            retry_backoff_factor=3.0,
        )

        assert client.config.host == "hbase.example.com"
        assert client.config.port == 9091
        assert client.config.timeout == 60000
        assert client.config.ssl_options == ssl_options
        assert client.config.retry_max_attempts == 5
        assert client.config.retry_delay == 2.0
        assert client.config.retry_backoff_factor == 3.0

    @pytest.mark.parametrize("table_exists", [True, False])
    @patch("airflow.providers.apache.hbase.client.thrift2_client.THBaseService.Client", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TBinaryProtocol.TBinaryProtocol", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TTransport.TBufferedTransport", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TSocket.TSocket", autospec=True)
    def test_open_connection(self, mock_socket, mock_transport, mock_protocol, mock_service, table_exists):
        """Test opening connection."""
        mock_service.return_value.tableExists.return_value = table_exists
        client = HBaseThrift2Client(host="localhost", port=9090)
        client.open()

        assert client._client is mock_service.return_value
        mock_socket.assert_called_once_with("localhost", 9090)
        mock_transport.assert_called_once_with(mock_socket.return_value)
        mock_protocol.assert_called_once_with(mock_transport.return_value)
        mock_service.assert_called_once_with(mock_protocol.return_value)
        mock_transport.return_value.open.assert_called_once()
        mock_service.return_value.tableExists.assert_called_once_with(
            ttypes.TTableName(ns=b"default", qualifier=b"airflow_health_check")
        )
        mock_service.return_value.getTableNamesByPattern.assert_not_called()

    @patch("airflow.providers.apache.hbase.client.thrift2_client.THBaseService.Client", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TBinaryProtocol.TBinaryProtocol", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.THttpClient.THttpClient", autospec=True)
    def test_open_http_connection(self, mock_transport, mock_protocol, mock_service):
        mock_service.return_value.tableExists.return_value = False
        client = HBaseThrift2Client(host="localhost", use_http=True)
        assert client.config.use_http is True

        client.open()

        mock_transport.assert_called_once_with("http://localhost:9090", ssl_context=None)
        mock_transport.return_value.open.assert_called_once()
        mock_service.return_value.tableExists.assert_called_once_with(
            ttypes.TTableName(ns=b"default", qualifier=b"airflow_health_check")
        )
        mock_service.return_value.getTableNamesByPattern.assert_not_called()

    @patch("airflow.providers.apache.hbase.client.thrift2_client.THBaseService.Client", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TBinaryProtocol.TBinaryProtocol", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TTransport.TBufferedTransport", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TSocket.TSocket", autospec=True)
    def test_close_connection(self, mock_socket, mock_transport, mock_protocol, mock_service):
        """Test closing connection."""
        client = HBaseThrift2Client(host="localhost", port=9090)
        client.open()
        client.close()

        mock_transport.return_value.close.assert_called_once()

    def test_close_without_connection(self):
        """Test closing when no connection exists."""
        client = HBaseThrift2Client(host="localhost", port=9090)

        # Should not raise exception
        client.close()

    @patch("airflow.providers.apache.hbase.client.thrift2_client.THBaseService.Client", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TBinaryProtocol.TBinaryProtocol", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TTransport.TBufferedTransport", autospec=True)
    @patch("airflow.providers.apache.hbase.client.thrift2_client.TSocket.TSocket", autospec=True)
    def test_table_exists(self, mock_socket, mock_transport, mock_protocol, mock_service):
        """Test table_exists method."""
        mock_client = mock_service.return_value
        mock_client.tableExists.return_value = True

        client = HBaseThrift2Client(host="localhost", port=9090)
        client.open()

        result = client.table_exists("test_table")

        assert result is True
        assert mock_client.tableExists.call_count == 2
        mock_client.tableExists.assert_called_with(ttypes.TTableName(ns=b"default", qualifier=b"test_table"))


class TestListTables:
    def test_returns_qualified_names_for_all_namespaces(self):
        client = HBaseThrift2Client(host="localhost", namespace="sales")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.getTableNamesByPattern.return_value = [
            ttypes.TTableName(ns=b"sales", qualifier=b"orders"),
            ttypes.TTableName(ns=b"archive", qualifier=b"orders"),
            ttypes.TTableName(ns=b"default", qualifier=b"orders"),
        ]

        assert client.list_tables() == ["sales:orders", "archive:orders", "default:orders"]
        client._client.getTableNamesByPattern.assert_called_once_with(regex=None, includeSysTables=False)

    @pytest.mark.parametrize(
        "table_name",
        [
            ttypes.TTableName(ns=None, qualifier=b"orders"),
            ttypes.TTableName(ns=b"", qualifier=b"orders"),
            ttypes.TTableName(ns=b"default", qualifier=None),
            ttypes.TTableName(ns=b"default", qualifier=b""),
        ],
    )
    def test_rejects_incomplete_names(self, table_name):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.getTableNamesByPattern.return_value = [table_name]

        with pytest.raises(RuntimeError, match="without a namespace or qualifier"):
            client.list_tables()

    def test_requires_connection(self):
        client = HBaseThrift2Client(host="localhost")
        with pytest.raises(RuntimeError, match="Client not connected"):
            client.list_tables()


class TestResolveTableName:
    """Test namespace resolution for table operations."""

    def _make_client(self, namespace="default"):
        client = HBaseThrift2Client(host="localhost", port=9090, namespace=namespace)
        client._client = create_autospec(THBaseService.Client, instance=True)
        return client

    def test_default_namespace_no_prefix(self):
        """Default namespace should not add prefix."""
        client = self._make_client(namespace="default")
        assert client._resolve_table_name("users") == b"users"

    def test_custom_namespace_adds_prefix(self):
        """Non-default namespace should be prepended."""
        client = self._make_client(namespace="production")
        assert client._resolve_table_name("users") == b"production:users"

    def test_fully_qualified_name_unchanged(self):
        """Table name with ':' should not be modified."""
        client = self._make_client(namespace="production")
        assert client._resolve_table_name("staging:users") == b"staging:users"

    def test_put_uses_namespace(self):
        """put() should resolve table name with namespace."""
        client = self._make_client(namespace="production")
        client.put("users", "row1", {"cf:name": "Alice"})
        table_arg = client._client.put.call_args[0][0]
        assert table_arg == b"production:users"

    def test_get_uses_namespace(self):
        """get() should resolve table name with namespace."""
        client = self._make_client(namespace="production")
        client._client.get.return_value = ttypes.TResult(columnValues=[])
        client.get("users", "row1")
        table_arg = client._client.get.call_args[0][0]
        assert table_arg == b"production:users"

    def test_delete_uses_namespace(self):
        """delete() should resolve table name with namespace."""
        client = self._make_client(namespace="production")
        client.delete("users", "row1")
        table_arg = client._client.deleteSingle.call_args[0][0]
        assert table_arg == b"production:users"

    def test_scan_uses_namespace(self):
        """scan() should resolve table name with namespace."""
        client = self._make_client(namespace="production")
        client._client.openScanner.return_value = 1
        client._client.getScannerRows.return_value = []
        client.scan("users")
        table_arg = client._client.openScanner.call_args[0][0]
        assert table_arg == b"production:users"

    @pytest.mark.parametrize(
        ("namespace", "table_name", "expected_namespace", "expected_qualifier"),
        [
            ("default", "users", b"default", b"users"),
            ("production", "users", b"production", b"users"),
            ("production", "staging:users", b"staging", b"users"),
            ("production", "default:users", b"default", b"users"),
            ("default", "staging:users", b"staging", b"users"),
        ],
    )
    @pytest.mark.parametrize("operation", ["exists", "create", "delete"])
    def test_admin_operations_resolve_namespace(
        self, namespace, table_name, expected_namespace, expected_qualifier, operation
    ):
        client = self._make_client(namespace)
        thrift_client = client._client
        expected = ttypes.TTableName(ns=expected_namespace, qualifier=expected_qualifier)

        if operation == "exists":
            client.table_exists(table_name)
            thrift_client.tableExists.assert_called_once_with(expected)
        elif operation == "create":
            client.create_table(table_name, {"cf": {}})
            descriptor, splits = thrift_client.createTable.call_args.args
            assert descriptor.tableName == expected
            assert splits is None
        else:
            thrift_client.isTableEnabled.return_value = True
            client.delete_table(table_name)
            thrift_client.isTableEnabled.assert_called_once_with(expected)
            thrift_client.disableTable.assert_called_once_with(expected)
            thrift_client.deleteTable.assert_called_once_with(expected)

    def test_delete_qualified_table_already_disabled(self):
        client = self._make_client("production")
        client._client.isTableEnabled.return_value = False

        client.delete_table("staging:users")

        expected = ttypes.TTableName(ns=b"staging", qualifier=b"users")
        client._client.isTableEnabled.assert_called_once_with(expected)
        client._client.disableTable.assert_not_called()
        client._client.deleteTable.assert_called_once_with(expected)


class TestScan:
    @staticmethod
    def _row(key):
        return ttypes.TResult(
            row=key.encode(),
            columnValues=[ttypes.TColumnValue(family=b"cf", qualifier=b"v", value=b"value")],
        )

    def test_limit_with_short_and_oversized_batches(self):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.openScanner.return_value = 42
        client._client.getScannerRows.side_effect = [
            [self._row("one")],
            [self._row("two"), self._row("three"), self._row("extra")],
        ]

        results = client.scan("table", limit=3)
        assert [row["row"] for row in results] == ["one", "two", "three"]

        assert client._client.getScannerRows.call_args_list == [call(42, 3), call(42, 2)]
        client._client.closeScanner.assert_called_once_with(42)

    def test_scan_without_limit_reads_until_empty(self):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.openScanner.return_value = 42
        client._client.getScannerRows.side_effect = [[self._row("one")], [self._row("two")], []]

        results = client.scan("table")
        assert [row["row"] for row in results] == ["one", "two"]

        assert client._client.getScannerRows.call_args_list == [call(42, 100)] * 3
        client._client.closeScanner.assert_called_once_with(42)

    def test_scanner_closed_on_read_error(self):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.openScanner.return_value = 42
        client._client.getScannerRows.side_effect = RuntimeError("read failed")

        with pytest.raises(RuntimeError, match="read failed"):
            client.scan("table", limit=3)
        client._client.closeScanner.assert_called_once_with(42)


class TestCreateTable:
    def test_sends_family_settings_and_preserves_defaults(self):
        client = HBaseThrift2Client(host="localhost", namespace="production")
        client._client = create_autospec(THBaseService.Client, instance=True)

        client.create_table(
            "table",
            {
                "configured": {"max_versions": 3, "min_versions": 1, "time_to_live": 3600},
                "defaults": {},
                "zero_min": {"min_versions": 0},
            },
        )

        descriptor, splits = client._client.createTable.call_args.args
        assert splits is None
        assert descriptor.tableName.ns == b"production"
        assert descriptor.tableName.qualifier == b"table"
        configured, defaults, zero_min = descriptor.columns
        assert (configured.name, configured.maxVersions, configured.minVersions, configured.timeToLive) == (
            b"configured",
            3,
            1,
            3600,
        )
        assert defaults.name == b"defaults"
        assert defaults.maxVersions is None
        assert defaults.minVersions is None
        assert defaults.timeToLive is None
        assert defaults.compressionType is None
        assert zero_min.minVersions == 0

    @pytest.mark.parametrize(
        ("name", "algorithm"),
        [
            ("LZO", ttypes.TCompressionAlgorithm.LZO),
            ("GZ", ttypes.TCompressionAlgorithm.GZ),
            ("NONE", ttypes.TCompressionAlgorithm.NONE),
            ("SNAPPY", ttypes.TCompressionAlgorithm.SNAPPY),
            ("LZ4", ttypes.TCompressionAlgorithm.LZ4),
            ("BZIP2", ttypes.TCompressionAlgorithm.BZIP2),
            ("ZSTD", ttypes.TCompressionAlgorithm.ZSTD),
        ],
    )
    def test_sends_compression_type(self, name, algorithm):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)

        client.create_table("table", {"cf": {"compression_type": name}})

        descriptor, _ = client._client.createTable.call_args.args
        assert descriptor.columns[0].compressionType == algorithm

    @pytest.mark.parametrize("value", ["UNKNOWN", "gz", "", None, 1, True])
    def test_rejects_invalid_compression_before_creating_table(self, value):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)

        with pytest.raises(ValueError, match="family.*compression_type"):
            client.create_table("table", {"family": {"compression_type": value}})
        client._client.createTable.assert_not_called()

    def test_rejects_unknown_settings_before_creating_table(self):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        with pytest.raises(ValueError, match="bad_family.*max_version"):
            client.create_table("table", {"good_family": {}, "bad_family": {"max_version": 3}})
        client._client.createTable.assert_not_called()

    @pytest.mark.parametrize(
        ("name", "value"),
        [
            ("max_versions", 0),
            ("min_versions", -1),
            ("time_to_live", 0),
            ("max_versions", True),
            ("max_versions", "3"),
            ("time_to_live", 2**31),
            ("min_versions", None),
        ],
    )
    def test_rejects_invalid_values_before_creating_table(self, name, value):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        with pytest.raises(ValueError, match=f"family.*{name}"):
            client.create_table("table", {"family": {name: value}})
        client._client.createTable.assert_not_called()


class TestGetMultiple:
    def test_preserves_positions_keys_and_raw_values(self):
        client = HBaseThrift2Client(host="localhost", namespace="production")
        client._client = create_autospec(THBaseService.Client, instance=True)
        row = ttypes.TResult(
            row=b"b",
            columnValues=[ttypes.TColumnValue(family=b"cf", qualifier=b"col", value=b"value", timestamp=42)],
        )
        client._client.getMultiple.return_value = [row, ttypes.TResult(columnValues=[]), row]

        result = client.get_multiple("table", ["b", "missing", "b"], ["cf:col"])

        parsed = {"row": "b", "columns": {"cf:col": {"value": b"value", "timestamp": 42}}}
        assert result == [("b", parsed), ("missing", None), ("b", parsed)]
        table, gets = client._client.getMultiple.call_args.args
        assert table == b"production:table"
        assert [get.row for get in gets] == [b"b", b"missing", b"b"]
        assert all(get.columns[0].family == b"cf" and get.columns[0].qualifier == b"col" for get in gets)

    def test_null_result_and_empty_request(self):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.getMultiple.side_effect = [[None], []]
        assert client.get_multiple("table", ["missing"]) == [("missing", None)]
        assert client.get_multiple("table", []) == []

    def test_rejects_mismatched_response_length(self):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.getMultiple.return_value = []
        with pytest.raises(RuntimeError, match="different number"):
            client.get_multiple("table", ["row"])

    def test_rejects_mismatched_response_key(self):
        client = HBaseThrift2Client(host="localhost")
        client._client = create_autospec(THBaseService.Client, instance=True)
        client._client.getMultiple.return_value = [
            ttypes.TResult(
                row=b"other",
                columnValues=[ttypes.TColumnValue(family=b"cf", qualifier=b"col", value=b"value")],
            )
        ]
        with pytest.raises(RuntimeError, match="does not match"):
            client.get_multiple("table", ["row"])
