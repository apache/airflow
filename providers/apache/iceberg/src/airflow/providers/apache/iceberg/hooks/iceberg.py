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

import decimal
from functools import cached_property
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pyarrow.compute as pc
import requests
from pyiceberg.catalog import load_catalog

from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from pyiceberg.catalog import Catalog
    from pyiceberg.table import Table

TOKENS_ENDPOINT = "oauth/tokens"


class IcebergHook(BaseHook):
    """
    Hook for Apache Iceberg REST catalogs.

    Provides catalog-level operations (list namespaces, list tables, load schemas)
    using pyiceberg, :meth:`append` for writing small in-memory batches of rows to a table,
    plus OAuth2 token generation for external query engines.

    :param iceberg_conn_id: The :ref:`Iceberg connection id<howto/connection:iceberg>`
        which refers to the information to connect to the Iceberg catalog.
    """

    conn_name_attr = "iceberg_conn_id"
    default_conn_name = "iceberg_default"
    conn_type = "iceberg"
    hook_name = "Iceberg"

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return custom UI field behaviour for Iceberg connection."""
        return {
            "hidden_fields": ["schema", "port"],
            "relabeling": {
                "host": "Catalog URI",
                "login": "Client ID",
                "password": "Client Secret",
            },
            "placeholders": {
                "host": "https://your-catalog.example.com/ws/v1",
                "login": "client_id (OAuth2 credentials)",
                "password": "client_secret (OAuth2 credentials)",
                "extra": '{"warehouse": "s3://my-warehouse/", "s3.region": "us-east-1"}',
            },
        }

    def __init__(self, iceberg_conn_id: str = default_conn_name) -> None:
        super().__init__()
        self.conn_id = iceberg_conn_id

    @cached_property
    def catalog(self) -> Catalog:
        """Return a pyiceberg Catalog instance for the configured connection."""
        conn = self.get_connection(self.conn_id)

        # Start with extra so connection fields take precedence
        extra = conn.extra_dejson or {}
        catalog_properties: dict[str, str] = {**extra}
        host = conn.host.rstrip("/") if conn.host else None
        if host:
            catalog_properties["uri"] = host

        if "type" not in catalog_properties:
            catalog_properties["type"] = "rest"

        # credential is REST-catalog-specific; other catalogs (Glue, BigQuery)
        # use their own auth fields passed through extra.
        if catalog_properties["type"] == "rest":
            if conn.login and conn.password:
                catalog_properties["credential"] = f"{conn.login}:{conn.password}"
            elif conn.login or conn.password:
                self.log.warning(
                    "Only one of Client ID / Client Secret is set. "
                    "Both are required for OAuth2 credential authentication."
                )

        return load_catalog(self.conn_id, **catalog_properties)

    def get_conn(self) -> Catalog:
        """Return the pyiceberg Catalog."""
        return self.catalog

    def test_connection(self) -> tuple[bool, str]:
        """Test the Iceberg connection by listing namespaces."""
        try:
            namespaces = self.catalog.list_namespaces()
            return True, f"Connected. Found {len(namespaces)} namespace(s)."
        except Exception as e:
            return False, str(e)

    # ---- Token methods (backward compatibility) ----

    def get_token(self) -> str:
        """
        Obtain a short-lived OAuth2 access token.

        This preserves the legacy behavior of the pre-2.0 ``get_conn()`` method.
        Use this when you need a raw token for external engines (Spark, Trino, Flink).
        """
        conn = self.get_connection(self.conn_id)
        base_url = conn.host.rstrip("/") if conn.host else ""
        data = {
            "client_id": conn.login,
            "client_secret": conn.password,
            "grant_type": "client_credentials",
        }
        response = requests.post(f"{base_url}/{TOKENS_ENDPOINT}", data=data, timeout=30)
        response.raise_for_status()
        return response.json()["access_token"]

    def get_token_macro(self) -> str:
        """Return a Jinja2 macro that resolves to a fresh token at render time."""
        return f"{{{{ conn.{self.conn_id}.get_hook().get_token() }}}}"

    # ---- Namespace operations ----

    def list_namespaces(self) -> list[str]:
        """Return all namespace names in the catalog."""
        return [".".join(ns) for ns in self.catalog.list_namespaces()]

    # ---- Table operations ----

    def list_tables(self, namespace: str) -> list[str]:
        """
        Return all table names in the given namespace.

        :param namespace: Namespace (database/schema) to list tables from.
        :return: List of fully-qualified table names ("namespace.table").
        """
        return [".".join(ident) for ident in self.catalog.list_tables(namespace)]

    def load_table(self, table_name: str) -> Table:
        """
        Load an Iceberg table object.

        :param table_name: Fully-qualified table name ("namespace.table").
        :return: pyiceberg Table instance.
        """
        if "." not in table_name:
            raise ValueError(f"Expected fully-qualified table name (namespace.table), got: {table_name!r}")
        return self.catalog.load_table(table_name)

    def table_exists(self, table_name: str) -> bool:
        """Check whether a table exists in the catalog."""
        return self.catalog.table_exists(table_name)

    def append(
        self,
        table_name: str,
        records: list[dict[str, Any]] | pa.Table,
        *,
        drop_unknown_columns: bool = False,
    ) -> None:
        """
        Append rows to an Iceberg table.

        Meant for small, in-memory batches: the rows are held in memory and written
        as new data files in a single commit. For large volumes use an engine such
        as Spark or Trino.

        ``records`` must be a list of dicts or a ``pyarrow.Table``; anything else, such as a
        generator or a ``RecordBatchReader``, raises ``TypeError``. Both are aligned to the
        table schema by column name: column order does not matter and optional columns
        that are left out are written as null. A required column that is missing or
        contains nulls raises ``ValueError``, on every supported pyiceberg and
        pyarrow version. Keys (or columns) that are not in the table schema also raise
        ``ValueError`` unless ``drop_unknown_columns`` is set, in which case they are
        dropped and logged. This name check also applies inside
        ``struct``, ``list`` and ``map`` columns.
        A float or ``Decimal`` with a fractional part for an integer column raises instead of being
        truncated, for both input types.

        If ``records`` is empty, nothing is written and no snapshot is committed.

        The hook does not retry. Commit conflicts are retried by pyiceberg according to the
        table properties ``commit.retry.*`` (pyiceberg 0.12 and later); when they are still
        not resolved, ``CommitFailedException`` is raised so the task's own ``retries``
        apply. The data files of a failed commit are not removed and have to be cleaned up
        with orphan-file removal.

        :param table_name: Fully-qualified table name (``namespace.table``).
        :param records: Rows to append.
        :param drop_unknown_columns: Drop keys or columns that are not in the table schema
            instead of raising.
        :raises TypeError: If ``records`` is neither a list nor a ``pyarrow.Table``.
        :raises ValueError: On unknown columns (unless dropped), missing required values or
            fractional values for integer columns.
        :raises pyiceberg.exceptions.CommitFailedException: If the commit conflicts with
            another writer after pyiceberg's own retries.
        """
        if not isinstance(records, (list, pa.Table)):
            raise TypeError(
                f"records must be a list of dicts or a pyarrow.Table, got {type(records).__name__}"
            )
        table = self.load_table(table_name)
        if len(records) == 0:
            self.log.info("No rows to append to %s, skipping commit", table_name)
            return
        arrow_schema = table.schema().as_arrow()
        table.append(self._align_to_schema(table_name, records, arrow_schema, drop_unknown_columns))

    def _align_to_schema(
        self,
        table_name: str,
        records: list[dict[str, Any]] | pa.Table,
        arrow_schema: pa.Schema,
        drop_unknown_columns: bool,
    ) -> pa.Table:
        unknown: set[str] = set()
        fractional: set[str] = set()
        if isinstance(records, pa.Table):
            source = records
            for field in source.schema:
                if field.name in arrow_schema.names:
                    target = arrow_schema.field(field.name).type
                    _collect_unknown_names(field.type, target, field.name, unknown)
                else:
                    unknown.add(field.name)
        else:
            fields = {field.name: field.type for field in arrow_schema}
            for row in records:
                for key, value in row.items():
                    if key in fields:
                        _check_values(value, fields[key], key, unknown, fractional)
                    else:
                        unknown.add(key)
            nullable = pa.schema([field.with_nullable(True) for field in arrow_schema])
            source = pa.Table.from_pylist(records, schema=nullable)

        if unknown:
            names = sorted(unknown)
            if not drop_unknown_columns:
                raise ValueError(
                    f"Columns not in the schema of {table_name}: {names}. "
                    "Fix the names or pass drop_unknown_columns=True."
                )
            self.log.warning("Dropping columns not in the schema of %s: %s", table_name, names)
        if fractional:
            raise ValueError(f"Fractional values for integer columns of {table_name}: {sorted(fractional)}")

        invalid = [
            field.name
            for field in arrow_schema
            if not field.nullable
            and (field.name not in source.column_names or source.column(field.name).null_count)
        ]
        if invalid:
            raise ValueError(f"Required columns of {table_name} are missing or contain nulls: {invalid}")

        columns = [
            _align_array(source.column(field.name), field.type)
            if field.name in source.column_names
            else pa.array([None] * source.num_rows, type=field.type)
            for field in arrow_schema
        ]
        return pa.Table.from_arrays(columns, schema=arrow_schema)

    # ---- Schema introspection ----

    def get_table_schema(self, table_name: str, **kwargs: Any) -> list[dict[str, str]]:
        """
        Return column names and types for an Iceberg table.

        Compatible with the ``DbApiHook.get_table_schema()`` contract so that
        LLM operators can use this hook interchangeably for schema context.

        :param table_name: Fully-qualified table name ("namespace.table").
        :return: List of dicts with ``name`` and ``type`` keys.

        Example return value::

            [
                {"name": "id", "type": "long"},
                {"name": "name", "type": "string"},
                {"name": "created_at", "type": "timestamptz"},
            ]
        """
        table = self.load_table(table_name)
        return [
            {
                "name": field.name,
                "type": str(field.field_type),
            }
            for field in table.schema().fields
        ]

    def get_partition_spec(self, table_name: str) -> list[dict[str, str]]:
        """
        Return the partition spec for an Iceberg table.

        :param table_name: Fully-qualified table name.
        :return: List of dicts with ``field`` and ``transform`` keys.

        Example::

            [
                {"field": "event_date", "transform": "day"},
                {"field": "region", "transform": "identity"},
            ]
        """
        table = self.load_table(table_name)
        spec = table.spec()
        schema = table.schema()
        result = []
        for partition_field in spec.fields:
            source_field = schema.find_field(partition_field.source_id)
            result.append(
                {
                    "field": source_field.name,
                    "transform": str(partition_field.transform),
                }
            )
        return result

    def get_table_properties(self, table_name: str) -> dict[str, str]:
        """
        Return table properties (format version, write config, etc.).

        :param table_name: Fully-qualified table name.
        """
        table = self.load_table(table_name)
        return dict(table.properties)

    def get_snapshots(self, table_name: str, limit: int = 10) -> list[dict[str, Any]]:
        """
        Return recent snapshots for an Iceberg table.

        :param table_name: Fully-qualified table name.
        :param limit: Maximum number of snapshots to return (most recent first).
        :return: List of dicts with snapshot metadata.
        """
        table = self.load_table(table_name)
        arrow_table = table.inspect.snapshots()
        num_rows = len(arrow_table)
        if num_rows <= limit:
            rows = arrow_table.to_pylist()
        else:
            rows = arrow_table.slice(offset=num_rows - limit, length=limit).to_pylist()
        rows.reverse()
        return rows


def _is_list_type(dtype: pa.DataType) -> bool:
    return pa.types.is_list(dtype) or pa.types.is_large_list(dtype) or pa.types.is_fixed_size_list(dtype)


def _is_fractional(value: Any) -> bool:
    if isinstance(value, float):
        return not value.is_integer()
    if isinstance(value, decimal.Decimal):
        return not value.is_finite() or value != value.to_integral_value()
    return False


def _check_values(value: Any, dtype: pa.DataType, path: str, unknown: set[str], fractional: set[str]) -> None:
    if value is None:
        return
    if pa.types.is_struct(dtype) and isinstance(value, dict):
        fields = {dtype.field(i).name: dtype.field(i).type for i in range(dtype.num_fields)}
        for key, child in value.items():
            if key in fields:
                _check_values(child, fields[key], f"{path}.{key}", unknown, fractional)
            else:
                unknown.add(f"{path}.{key}")
    elif _is_list_type(dtype) and isinstance(value, (list, tuple)):
        for child in value:
            _check_values(child, dtype.value_type, path, unknown, fractional)
    elif pa.types.is_map(dtype):
        pairs = value.items() if isinstance(value, dict) else value
        for key, child in pairs:
            _check_values(key, dtype.key_type, path, unknown, fractional)
            _check_values(child, dtype.item_type, path, unknown, fractional)
    elif pa.types.is_integer(dtype) and _is_fractional(value):
        fractional.add(path)


def _collect_unknown_names(source: pa.DataType, target: pa.DataType, path: str, unknown: set[str]) -> None:
    if pa.types.is_struct(source) and pa.types.is_struct(target):
        names = {target.field(i).name for i in range(target.num_fields)}
        for i in range(source.num_fields):
            child = source.field(i)
            if child.name in names:
                target_child = target.field(target.get_field_index(child.name)).type
                _collect_unknown_names(child.type, target_child, f"{path}.{child.name}", unknown)
            else:
                unknown.add(f"{path}.{child.name}")
    elif _is_list_type(source) and _is_list_type(target):
        _collect_unknown_names(source.value_type, target.value_type, path, unknown)
    elif pa.types.is_map(source) and pa.types.is_map(target):
        _collect_unknown_names(source.key_type, target.key_type, path, unknown)
        _collect_unknown_names(source.item_type, target.item_type, path, unknown)


def _align_array(column: pa.ChunkedArray, dtype: pa.DataType) -> pa.Array:
    array = column.combine_chunks()
    source = array.type
    if pa.types.is_struct(source) and pa.types.is_struct(dtype):
        children = []
        for i in range(dtype.num_fields):
            field = dtype.field(i)
            index = source.get_field_index(field.name)
            if index >= 0:
                children.append(_align_array(pa.chunked_array([array.field(index)]), field.type))
            else:
                children.append(pa.array([None] * len(array), type=field.type))
        return pa.StructArray.from_arrays(children, fields=list(dtype), mask=array.is_null()).cast(dtype)
    if _is_list_type(source) and (pa.types.is_list(dtype) or pa.types.is_large_list(dtype)):
        if pa.types.is_fixed_size_list(source):
            array = array.cast(pa.list_(source.value_field))
            # Null rows keep their slots after the cast, which pyarrow 16 cannot write to Parquet.
            array = pc.if_else(array.is_valid(), array, None)
        values = _align_array(pa.chunked_array([array.values]), dtype.value_type)
        offsets = array.offsets
        if pa.types.is_large_list(dtype):
            return pa.LargeListArray.from_arrays(offsets.cast(pa.int64()), values, mask=array.is_null())
        return pa.ListArray.from_arrays(offsets.cast(pa.int32()), values, mask=array.is_null())
    if pa.types.is_map(source) and pa.types.is_map(dtype):
        keys = _align_array(pa.chunked_array([array.keys]), dtype.key_type)
        items = _align_array(pa.chunked_array([array.items]), dtype.item_type)
        entries = pa.struct([pa.field("key", keys.type, nullable=False), pa.field("value", items.type)])
        values = pa.StructArray.from_arrays([keys, items], fields=list(entries))
        lists = pa.ListArray.from_arrays(array.offsets, values, type=pa.list_(entries), mask=array.is_null())
        return pa.Array.from_buffers(
            dtype, len(lists), [lists.buffers()[0], lists.buffers()[1]], children=[values]
        )
    return array.cast(dtype)
