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

import warnings
from dataclasses import replace
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from datafusion import SessionContext

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.sql.config import ConnectionConfig, DataSourceConfig, StorageType
from airflow.providers.common.sql.datafusion.exceptions import (
    ObjectStoreCreationException,
    QueryExecutionException,
)
from airflow.providers.common.sql.datafusion.format_handlers import get_format_handler
from airflow.providers.common.sql.datafusion.object_storage_provider import get_object_storage_provider
from airflow.utils.log.logging_mixin import LoggingMixin


class DataFusionEngine(LoggingMixin):
    """Apache DataFusion engine."""

    def __init__(self):
        super().__init__()
        self.df_ctx = SessionContext()
        self.registered_tables: dict[str, str] = {}

    @property
    def session_context(self) -> SessionContext:
        """Return the session context."""
        return self.df_ctx

    def register_datasource(self, datasource_config: DataSourceConfig):
        """Register a datasource with the datafusion engine."""
        if not isinstance(datasource_config, DataSourceConfig):
            raise ValueError("datasource_config must be of type DataSourceConfig")

        if not datasource_config.is_table_provider and datasource_config.storage_type is None:
            raise ValueError(
                f"DataSourceConfig for table {datasource_config.table_name!r} has no uri or format; "
                "DataFusionEngine only registers object-store or catalog-managed sources."
            )

        if not datasource_config.is_table_provider:
            if datasource_config.storage_type == StorageType.LOCAL:
                connection_config = None
            else:
                connection_config = self._get_connection_config(datasource_config.conn_id)

            canonical_uri = self._register_object_store(datasource_config, connection_config)
            datasource_config = replace(datasource_config, uri=canonical_uri)

        self._register_data_source_format(datasource_config)

    def _register_object_store(
        self, datasource_config: DataSourceConfig, connection_config: ConnectionConfig | None
    ) -> str:
        """Register the object store and return the canonical URI to register the table under."""
        if TYPE_CHECKING:
            assert datasource_config.storage_type is not None

        try:
            storage_provider = get_object_storage_provider(datasource_config.storage_type)
            object_store = storage_provider.create_object_store(
                datasource_config.uri, connection_config=connection_config
            )
            canonical_uri = storage_provider.normalize_uri(datasource_config.uri)
            schema = storage_provider.get_scheme()
            # abfs(s) folds account+container into one host token, so the container-name host
            # DataFusion defaults to when host is omitted would miss the registered store.
            host = urlsplit(canonical_uri).netloc
            self.session_context.register_object_store(schema=schema, store=object_store, host=host)
            self.log.info("Registered object store for schema: %s host: %s", schema, host)
            return canonical_uri
        except Exception as e:
            raise ObjectStoreCreationException(
                f"Error while creating object store for {datasource_config.storage_type}: {e}"
            )

    def _register_data_source_format(self, datasource_config: DataSourceConfig):
        """Register data source format."""
        if TYPE_CHECKING:
            assert datasource_config.table_name is not None
            assert datasource_config.format is not None

        if datasource_config.table_name in self.registered_tables:
            raise ValueError(
                f"Table {datasource_config.table_name} already registered for {self.registered_tables[datasource_config.table_name]}, please choose different name"
            )

        format_cls = get_format_handler(datasource_config)

        format_cls.register_data_source_format(self.session_context)
        self.registered_tables[datasource_config.table_name] = datasource_config.uri
        self.log.info(
            "Registered data source format %s for table: %s",
            datasource_config.format,
            datasource_config.table_name,
        )

    def execute_query(self, query: str, max_rows: int | None = None) -> dict[str, list[Any]]:
        """Execute a query and return the result as a dictionary."""
        try:
            self.log.info("Executing query: %s", query)
            df = self.session_context.sql(query)

            if max_rows is not None:
                result = df.limit(max_rows + 1).to_pydict()
                if result and len(next(iter(result.values()))) > max_rows:
                    self.log.warning(
                        "Query returned more than %s rows. Returning first %s rows.",
                        max_rows,
                        max_rows,
                    )
                    return {column: values[:max_rows] for column, values in result.items()}
                return result
            return df.to_pydict()
        except Exception as e:
            raise QueryExecutionException(f"Error while executing query: {e}")

    def _get_connection_config(self, conn_id: str) -> ConnectionConfig:
        """Build a bare ConnectionConfig; the provider-owned storage class resolves its own credentials."""
        return ConnectionConfig(conn_id=conn_id)

    def get_table_schema(self, table_name: str) -> list[dict[str, str]]:
        """
        Return column names and types for a table from its Arrow schema.

        :param table_name: Name of the table registered in the session context.
        :return: List of dicts with ``name`` and ``type`` keys, the same shape as
            ``DbApiHook.get_table_schema()``.
        """
        table = self.session_context.table(table_name)
        return [{"name": f.name, "type": str(f.type)} for f in table.schema()]

    def get_schema(self, table_name: str) -> str:
        """
        Return the Arrow schema of a table as a string.

        Deprecated: use :meth:`get_table_schema`, which returns structured column metadata.

        :param table_name: Name of the table registered in the session context.
        """
        warnings.warn(
            "DataFusionEngine.get_schema() is deprecated. Use DataFusionEngine.get_table_schema() instead.",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return str(self.session_context.table(table_name).schema())
