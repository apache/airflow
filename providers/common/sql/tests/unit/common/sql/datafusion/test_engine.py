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

import os
import tempfile
from types import SimpleNamespace
from unittest.mock import MagicMock, patch, sentinel

import pytest
from datafusion import DataFrame, SessionContext

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.sql.config import ConnectionConfig, DataSourceConfig
from airflow.providers.common.sql.datafusion.base import ObjectStorageProvider
from airflow.providers.common.sql.datafusion.engine import DataFusionEngine
from airflow.providers.common.sql.datafusion.exceptions import (
    ObjectStoreCreationException,
    QueryExecutionException,
)

TEST_CONNECTION_CONFIG = ConnectionConfig(conn_id="test_conn")


class TestDataFusionEngine:
    def test_init(self):
        engine = DataFusionEngine()
        assert engine.df_ctx is not None
        assert engine.registered_tables == {}

    def test_session_context_property(self):
        engine = DataFusionEngine()
        assert isinstance(engine.session_context, SessionContext)
        assert engine.session_context is engine.df_ctx

    def test_register_datasource_invalid_config(self):
        engine = DataFusionEngine()
        with pytest.raises(ValueError, match="datasource_config must be of type DataSourceConfig"):
            engine.register_datasource("invalid")

    def test_register_datasource_rejects_plain_database_table(self):
        engine = DataFusionEngine()
        datasource_config = DataSourceConfig(conn_id="postgres_default", table_name="test_table")

        with pytest.raises(ValueError, match="has no uri or format"):
            engine.register_datasource(datasource_config)

    @pytest.mark.parametrize(
        ("storage_type", "format", "scheme"),
        [
            ("s3", "parquet", "s3"),
            ("s3", "csv", "s3"),
            ("s3", "avro", "s3"),
            ("gcs", "parquet", "gs"),
            ("azure", "parquet", "az"),
        ],
    )
    @patch("airflow.providers.common.sql.datafusion.engine.get_object_storage_provider", autospec=True)
    @patch.object(DataFusionEngine, "_get_connection_config", autospec=True)
    def test_register_datasource_success(self, mock_get_conn, mock_factory, storage_type, format, scheme):
        mock_get_conn.return_value = TEST_CONNECTION_CONFIG
        mock_provider = MagicMock(spec=ObjectStorageProvider)
        mock_store = sentinel.object_store
        mock_provider.create_object_store.return_value = mock_store
        mock_provider.get_scheme.return_value = scheme
        mock_provider.normalize_uri.side_effect = lambda uri: uri
        mock_factory.return_value = mock_provider

        engine = DataFusionEngine()

        datasource_config = DataSourceConfig(
            conn_id="test_conn", table_name="test_table", uri=f"{scheme}://bucket/path", format=format
        )

        engine.df_ctx = MagicMock(spec=SessionContext)

        engine.register_datasource(datasource_config)

        mock_factory.assert_called_once()
        mock_provider.create_object_store.assert_called_once_with(
            f"{scheme}://bucket/path", connection_config=mock_get_conn.return_value
        )
        engine.df_ctx.register_object_store.assert_called_once_with(
            schema=scheme, store=mock_store, host="bucket"
        )

        if format == "parquet":
            engine.df_ctx.register_parquet.assert_called_once_with("test_table", f"{scheme}://bucket/path")
        elif format == "csv":
            engine.df_ctx.register_csv.assert_called_once_with("test_table", f"{scheme}://bucket/path")
        elif format == "avro":
            engine.df_ctx.register_avro.assert_called_once_with("test_table", f"{scheme}://bucket/path")

        assert engine.registered_tables == {"test_table": f"{scheme}://bucket/path"}

    @patch("airflow.providers.common.sql.datafusion.engine.get_object_storage_provider", autospec=True)
    @patch.object(DataFusionEngine, "_get_connection_config", autospec=True)
    def test_register_datasource_object_store_exception(self, mock_get_conn, mock_factory):
        mock_get_conn.return_value = TEST_CONNECTION_CONFIG
        mock_factory.side_effect = Exception("Provider error")

        engine = DataFusionEngine()
        datasource_config = DataSourceConfig(
            conn_id="test_conn", table_name="test_table", uri="s3://bucket/path", format="parquet"
        )

        with pytest.raises(ObjectStoreCreationException, match="Error while creating object store"):
            engine.register_datasource(datasource_config)

    @patch.object(DataFusionEngine, "_get_connection_config", autospec=True)
    def test_register_datasource_duplicate_table(self, mock_get_conn):
        mock_get_conn.return_value = TEST_CONNECTION_CONFIG
        engine = DataFusionEngine()
        engine.registered_tables["test_table"] = "s3://old/path"

        datasource_config = DataSourceConfig(
            conn_id="test_conn", table_name="test_table", uri="s3://new/path", format="parquet"
        )

        with patch.object(engine, "_register_object_store", autospec=True):
            with pytest.raises(ValueError, match="Table test_table already registered"):
                engine.register_datasource(datasource_config)

    def test_execute_query_success(self):
        engine = DataFusionEngine()
        engine.df_ctx = MagicMock(spec=SessionContext)
        mock_df = MagicMock(spec=["limit", "to_pydict"])
        mock_df.to_pydict.return_value = {"col1": [1, 2]}
        engine.df_ctx.sql.return_value = mock_df

        result = engine.execute_query("SELECT * FROM test_table")

        engine.df_ctx.sql.assert_called_once_with("SELECT * FROM test_table")
        mock_df.limit.assert_not_called()
        assert result == {"col1": [1, 2]}

    def test_execute_query_with_max_rows(self):
        engine = DataFusionEngine()
        engine.df_ctx = MagicMock(spec=SessionContext)
        mock_df = MagicMock(spec=["limit", "to_pydict"])
        limited_df = MagicMock(spec=["to_pydict"])
        limited_df.to_pydict.return_value = {"col1": [1, 2, 3]}
        mock_df.limit.return_value = limited_df
        engine.df_ctx.sql.return_value = mock_df

        result = engine.execute_query("SELECT * FROM test_table", max_rows=3)

        engine.df_ctx.sql.assert_called_once_with("SELECT * FROM test_table")
        mock_df.limit.assert_called_once_with(4)
        assert result == {"col1": [1, 2, 3]}

    def test_execute_query_with_max_rows_logs_warning_when_exceeded(self):
        engine = DataFusionEngine()
        engine.df_ctx = MagicMock(spec=SessionContext)
        mock_df = MagicMock(spec=["limit", "to_pydict"])
        limited_df = MagicMock(spec=["to_pydict"])
        limited_df.to_pydict.return_value = {"col1": [1, 2, 3, 4]}
        mock_df.limit.return_value = limited_df
        engine.df_ctx.sql.return_value = mock_df

        with patch.object(engine.log, "warning", autospec=True) as mock_warning:
            result = engine.execute_query("SELECT * FROM test_table", max_rows=3)

        engine.df_ctx.sql.assert_called_once_with("SELECT * FROM test_table")
        mock_df.limit.assert_called_once_with(4)
        mock_warning.assert_called_once_with(
            "Query returned more than %s rows. Returning first %s rows.",
            3,
            3,
        )
        assert result == {"col1": [1, 2, 3]}

    def test_execute_query_failure(self):
        engine = DataFusionEngine()
        engine.df_ctx = MagicMock(spec=SessionContext)
        engine.df_ctx.sql.side_effect = Exception("SQL Error")

        with pytest.raises(QueryExecutionException, match="Error while executing query"):
            engine.execute_query("SELECT * FROM test_table")

    @pytest.mark.parametrize("uri_prefix", ["file://", ""], ids=["file-uri", "bare-path"])
    @patch.object(DataFusionEngine, "_get_connection_config", autospec=True)
    def test_execute_query_with_local_csv(self, mock_get_conn, uri_prefix):
        """A bare path (no file:// prefix) is accepted with an explicit storage_type=StorageType.LOCAL."""
        mock_get_conn.return_value = None

        with tempfile.NamedTemporaryFile(mode="w", suffix=".csv", delete=False) as f:
            f.write("name,age\nAlice,30\nBob,25\n")
            csv_path = f.name

        try:
            engine = DataFusionEngine()
            datasource_config = DataSourceConfig(
                table_name="test_csv",
                uri=f"{uri_prefix}{csv_path}",
                format="csv",
                storage_type="local",
                conn_id="",
            )

            engine.register_datasource(datasource_config)

            result = engine.execute_query("SELECT * FROM test_csv ORDER BY name")

            assert result == {"name": ["Alice", "Bob"], "age": [30, 25]}
        finally:
            os.unlink(csv_path)

    @patch("airflow.providers.common.sql.datafusion.engine.get_object_storage_provider", autospec=True)
    @patch.object(DataFusionEngine, "_get_connection_config", autospec=True)
    def test_register_datasource_with_options(self, mock_get_conn, mock_factory):
        mock_get_conn.return_value = TEST_CONNECTION_CONFIG
        mock_provider = MagicMock(spec=ObjectStorageProvider)
        mock_store = sentinel.object_store
        mock_provider.create_object_store.return_value = mock_store
        mock_provider.get_scheme.return_value = "s3"
        mock_provider.normalize_uri.side_effect = lambda uri: uri
        mock_factory.return_value = mock_provider

        engine = DataFusionEngine()

        datasource_config = DataSourceConfig(
            conn_id="test_conn",
            table_name="test_table",
            uri="s3://bucket/path/",
            format="parquet",
            options={"table_partition_cols": [("year", "integer"), ("month", "integer")]},
        )

        engine.df_ctx = MagicMock(spec=SessionContext)

        engine.register_datasource(datasource_config)

        mock_factory.assert_called_once()
        mock_provider.create_object_store.assert_called_once_with(
            "s3://bucket/path/", connection_config=mock_get_conn.return_value
        )
        engine.df_ctx.register_object_store.assert_called_once_with(
            schema="s3", store=mock_store, host="bucket"
        )

        engine.df_ctx.register_parquet.assert_called_once_with(
            "test_table",
            "s3://bucket/path/",
            table_partition_cols=[("year", "integer"), ("month", "integer")],
        )

        assert engine.registered_tables == {"test_table": "s3://bucket/path/"}

    @pytest.mark.parametrize(
        "conn_id",
        ["aws_default", "google_cloud_default", "wasb_default"],
    )
    def test_get_connection_config_delegates_credentials_to_provider(self, conn_id):
        """The engine hands provider-owned storage a bare ConnectionConfig; the provider class resolves credentials."""
        result = DataFusionEngine()._get_connection_config(conn_id)

        assert result == ConnectionConfig(conn_id=conn_id)

    def test_get_table_schema_success(self):
        engine = DataFusionEngine()
        engine.df_ctx = MagicMock(spec=SessionContext)
        mock_table = MagicMock(spec=DataFrame)
        mock_schema = [SimpleNamespace(name="id", type="int64"), SimpleNamespace(name="name", type="string")]
        mock_table.schema.return_value = mock_schema
        engine.df_ctx.table.return_value = mock_table

        result = engine.get_table_schema("test_table")

        engine.df_ctx.table.assert_called_once_with("test_table")
        mock_table.schema.assert_called_once()
        assert result == [{"name": "id", "type": "int64"}, {"name": "name", "type": "string"}]

    @pytest.fixture
    def local_csv_engine(self, tmp_path):
        csv_path = tmp_path / "people.csv"
        csv_path.write_text("name,age\nAlice,30\nBob,25\n")
        engine = DataFusionEngine()
        engine.register_datasource(
            DataSourceConfig(
                table_name="test_csv",
                uri=f"file://{csv_path}",
                format="csv",
                storage_type="local",
                conn_id="",
            )
        )
        return engine

    def test_get_table_schema_with_local_csv(self, local_csv_engine):
        result = local_csv_engine.get_table_schema("test_csv")

        assert result == [{"name": "name", "type": "string"}, {"name": "age", "type": "int64"}]

    def test_get_schema_is_deprecated_and_still_returns_the_arrow_schema_string(self, local_csv_engine):
        with pytest.warns(AirflowProviderDeprecationWarning, match="Use DataFusionEngine.get_table_schema"):
            result = local_csv_engine.get_schema("test_csv")

        assert result == "name: string\nage: int64"
