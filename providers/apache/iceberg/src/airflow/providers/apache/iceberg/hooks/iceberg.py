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
import uuid
from collections.abc import Collection
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal

import requests
from pyiceberg.catalog import load_catalog
from pyiceberg.expressions import AlwaysTrue, BooleanExpression
from pyiceberg.expressions.parser import parse as parse_expression

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, BaseHook

if TYPE_CHECKING:
    import pyarrow as pa
    from pyiceberg.catalog import Catalog
    from pyiceberg.table import Table

TOKENS_ENDPOINT = "oauth/tokens"

WriteMode = Literal["append", "overwrite", "dynamic_partition_overwrite", "upsert"]
WRITE_MODES: tuple[str, ...] = ("append", "overwrite", "dynamic_partition_overwrite", "upsert")

# pyiceberg resolves each credential key on its own and prefers the service-specific prefix
# (``s3.*``, ``glue.*``, ``dynamodb.*``) over ``client.*``, so credentials from an AWS
# connection only take effect when these keys are removed from the connection extra as a set.
_AWS_CREDENTIAL_KEYS = frozenset(
    f"{prefix}.{key}"
    for prefix in ("client", "s3", "glue", "dynamodb")
    for key in ("access-key-id", "secret-access-key", "session-token", "profile-name")
)

# Snapshot summary key holding a value unique to each write, so the snapshot a write created can be
# found even when other writers commit to the same table at the same time.
WRITE_ID_PROPERTY = "airflow.write_id"

# Writing needs pyarrow and a pyiceberg recent enough to retry conflicting commits itself. They come
# with the ``write`` extra, so that catalog-only users can stay on older pyiceberg versions.
WRITE_EXTRA_INSTALL = "pip install 'apache-airflow-providers-apache-iceberg[write]'"
_MIN_WRITE_PYICEBERG_VERSION = "0.12.0"

# A timestamp string that ends in a zone offset, such as ``2026-11-30 10:00:00+02:00`` or ``...Z``.
_TIMESTAMP_WITH_OFFSET = r"\d:\d{2}(?::\d{2}(?:\.\d+)?)?(?:[Zz]|[+-]\d{2}(?::?\d{2})?)$"

log = logging.getLogger(__name__)


class IcebergHook(BaseHook):
    """
    Hook for Apache Iceberg catalogs.

    Provides catalog-level operations (list namespaces, list tables, load schemas),
    table writes using pyiceberg, plus OAuth2 token generation for external query engines.

    The catalog type defaults to ``rest``. Set ``"type"`` in the connection extra to use
    any other catalog pyiceberg supports, such as ``glue``, ``sql`` or ``hive``.

    :param iceberg_conn_id: The :ref:`Iceberg connection id<howto/connection:iceberg>`
        which refers to the information to connect to the Iceberg catalog.
    :param aws_conn_id: Optional AWS connection id. When set, temporary credentials and the
        region from this connection are passed to the catalog and its FileIO as
        ``client.*`` properties. Credential keys in the connection extra (``client.*``,
        ``s3.*``, ``glue.*`` and ``dynamodb.*`` access keys, secrets, session tokens and
        profile names) are then ignored as a set, so the two sources are never mixed.
        Requires the ``amazon`` extra.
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

    def __init__(self, iceberg_conn_id: str = default_conn_name, aws_conn_id: str | None = None) -> None:
        super().__init__()
        self.conn_id = iceberg_conn_id
        self.aws_conn_id = aws_conn_id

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

        if self.aws_conn_id:
            ignored = sorted(key for key in catalog_properties if key in _AWS_CREDENTIAL_KEYS)
            if ignored:
                self.log.warning(
                    "aws_conn_id is set, so these credential keys from the connection extra are ignored: %s",
                    ", ".join(ignored),
                )
            for key in ignored:
                del catalog_properties[key]
            catalog_properties.update(self._get_aws_client_properties())

        return load_catalog(self.conn_id, **catalog_properties)

    def _get_aws_client_properties(self) -> dict[str, str]:
        """Return pyiceberg ``client.*`` properties built from the AWS connection."""
        try:
            from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(
                "aws_conn_id requires the amazon provider. Install it with "
                "`pip install apache-airflow-providers-apache-iceberg[amazon]`."
            ) from e

        aws_hook = AwsBaseHook(aws_conn_id=self.aws_conn_id, client_type="sts")
        region = aws_hook.region_name
        credentials = aws_hook.get_credentials(region_name=region)
        properties = {
            "client.access-key-id": credentials.access_key,
            "client.secret-access-key": credentials.secret_key,
        }
        if credentials.token:
            properties["client.session-token"] = credentials.token
        if region:
            properties["client.region"] = region
        return properties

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

    # ---- Write operations ----

    def write_table(
        self,
        table_name: str,
        data: pa.Table,
        mode: WriteMode = "append",
        *,
        overwrite_filter: str | BooleanExpression | None = None,
        upsert_keys: list[str] | None = None,
        snapshot_properties: dict[str, str] | None = None,
        cast_to_table_schema: bool = True,
    ) -> dict[str, Any]:
        """
        Write an Arrow table into an Iceberg table in a single commit.

        ``overwrite`` must be given a filter that selects the slice to replace. An unfiltered
        overwrite is refused so a missing or mistyped filter can never truncate the table;
        use ``delete_rows`` followed by ``append`` when replacing everything is intended.
        Every row of ``data`` must also match the filter: pyiceberg deletes the matching rows
        and then appends all of ``data``, so a row outside the filter would be appended again
        on every rerun.

        ``upsert`` updates whole rows, so ``data`` must have every column of the table, including
        every field of a struct; one missing from the source would otherwise be set to null on
        every matched row.

        Writing needs the ``write`` extra.

        ``dynamic_partition_overwrite`` needs a table partitioned only by identity transforms.

        A commit that conflicts with a concurrent writer is retried by pyiceberg according to
        the table's ``commit.retry.*`` properties.

        :param table_name: Fully-qualified table name ("namespace.table").
        :param data: Rows to write.
        :param mode: ``append``, ``overwrite``, ``dynamic_partition_overwrite`` or ``upsert``.
        :param overwrite_filter: Rows to replace in ``overwrite`` mode, as a pyiceberg
            expression or a string such as ``"booking_date = '2026-11-30'"``.
        :param upsert_keys: Columns that identify a row in ``upsert`` mode. Defaults to the
            table's identifier fields.
        :param snapshot_properties: Properties stored in the summary of the new snapshot.
            ``airflow.write_id`` is added with a value unique to this call, which is how the
            returned ``snapshot_id`` is found.
        :param cast_to_table_schema: Select the table's columns from ``data`` and cast them to
            the table schema before writing, as :meth:`cast_to_schema` does.
        :return: Dict with ``rows_written``, ``snapshot_id`` and ``table``. For ``upsert``,
            ``rows_written`` is the number of rows updated plus inserted. ``snapshot_id`` is
            ``None`` when the write committed no snapshot, such as an upsert that changed
            nothing.
        """
        if mode not in WRITE_MODES:
            raise ValueError(f"Unsupported write mode {mode!r}. Expected one of {', '.join(WRITE_MODES)}.")
        expression: BooleanExpression = AlwaysTrue()
        if mode == "overwrite":
            expression = self.parse_filter(overwrite_filter, purpose="overwrite")
        elif overwrite_filter is not None:
            raise ValueError("overwrite_filter is only supported with mode='overwrite'.")
        if upsert_keys is not None and mode != "upsert":
            raise ValueError("upsert_keys is only supported with mode='upsert'.")
        require_write_dependencies()

        table = self.load_table(table_name)
        if mode == "upsert":
            missing = missing_column_paths(table.schema().as_arrow(), column_paths(data.schema))
            if missing:
                raise ValueError(
                    f"upsert replaces whole rows, but the data is missing column(s) of {table_name}: "
                    f"{', '.join(missing)}. Matched rows would have them set to null."
                )
        if cast_to_table_schema:
            data = self.cast_to_schema(data, table)
        if mode == "overwrite":
            self._check_rows_match_filter(data, expression, table)
        write_id = uuid.uuid4().hex
        properties = {**(snapshot_properties or {}), WRITE_ID_PROPERTY: write_id}

        rows_written = data.num_rows
        if mode == "append":
            table.append(data, snapshot_properties=properties)
        elif mode == "overwrite":
            table.overwrite(data, overwrite_filter=expression, snapshot_properties=properties)
        elif mode == "dynamic_partition_overwrite":
            table.dynamic_partition_overwrite(data, snapshot_properties=properties)
        else:
            result = table.upsert(data, join_cols=upsert_keys, snapshot_properties=properties)
            rows_written = result.rows_updated + result.rows_inserted

        return {
            "rows_written": rows_written,
            "snapshot_id": self._find_snapshot_id(table, write_id),
            "table": table_name,
        }

    def delete_rows(
        self,
        table_name: str,
        delete_filter: str | BooleanExpression,
        *,
        snapshot_properties: dict[str, str] | None = None,
    ) -> int | None:
        """
        Delete the rows matching a filter from an Iceberg table.

        An empty or always-true filter is refused for the same reason as an unfiltered
        overwrite in :meth:`write_table`.

        :param table_name: Fully-qualified table name ("namespace.table").
        :param delete_filter: Rows to delete, as a pyiceberg expression or a string.
        :param snapshot_properties: Properties stored in the summary of the new snapshot, plus
            ``airflow.write_id`` as in :meth:`write_table`.
        :return: The id of the snapshot this delete created, or ``None`` if it created none
            because no rows matched.
        """
        expression = self.parse_filter(delete_filter, purpose="delete")
        require_write_dependencies()
        table = self.load_table(table_name)
        write_id = uuid.uuid4().hex
        properties = {**(snapshot_properties or {}), WRITE_ID_PROPERTY: write_id}
        table.delete(delete_filter=expression, snapshot_properties=properties)
        return self._find_snapshot_id(table, write_id)

    @staticmethod
    def cast_to_schema(data: pa.Table, table: Table) -> pa.Table:
        """
        Return ``data`` with exactly the table's columns, in order, cast to the table schema.

        Optional columns missing from ``data`` are filled with nulls, including fields of a
        struct. Columns that are not in the table are dropped and logged as a warning, since
        they are usually a typo. String columns are parsed into ``date``,
        ``time``, ``timestamptz`` (a value without an offset is taken as UTC), ``uuid`` and
        ``fixed`` columns. Nanosecond timestamps are truncated to microseconds only when
        pyiceberg's ``downcast-ns-timestamp-to-us-on-write`` setting is on, as pyiceberg does.

        :raises ValueError: If a required column or struct field is missing or has nulls.
        """
        import pyarrow as pa
        from pyiceberg.table import DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE
        from pyiceberg.utils.config import Config

        require_write_dependencies()
        target = table.schema().as_arrow()
        table_name = ".".join(table.name())
        present = set(data.column_names)
        missing = [field.name for field in target if field.name not in present and not field.nullable]
        if missing:
            raise ValueError(f"Data is missing required column(s) of {table_name}: {', '.join(missing)}")
        dropped = [name for name in data.column_names if name not in target.names]
        if dropped:
            log.warning("Dropping column(s) that are not in %s: %s", table_name, ", ".join(dropped))
        downcast_ns = bool(Config().get_bool(DOWNCAST_NS_TIMESTAMP_TO_US_ON_WRITE))
        columns: list[pa.Array | pa.ChunkedArray] = []
        for field in target:
            if field.name not in present:
                columns.append(pa.nulls(data.num_rows, type=field.type))
                continue
            column = _cast_column(
                data.column(field.name), field.type, downcast_ns=downcast_ns, path=field.name
            )
            # Casting to a non-nullable field does not check the values, so check them here.
            if not field.nullable and column.null_count:
                raise ValueError(
                    f"Required column {field.name} of {table_name} has {column.null_count} null value(s)."
                )
            columns.append(column)
        return pa.Table.from_arrays(columns, schema=target)

    @staticmethod
    def parse_filter(expression: str | BooleanExpression | None, *, purpose: str) -> BooleanExpression:
        """Parse a filter, refusing an empty or always-true one that would select the whole table."""
        if isinstance(expression, str):
            expression = parse_expression(expression) if expression.strip() else None
        if expression is None or isinstance(expression, AlwaysTrue):
            raise ValueError(
                f"A filter is required to {purpose} rows; refusing to {purpose} the whole table. "
                "Pass a filter that selects the rows to replace, such as \"booking_date = '2026-11-30'\"."
            )
        return expression

    @staticmethod
    def _check_rows_match_filter(data: pa.Table, expression: BooleanExpression, table: Table) -> None:
        """Raise if a row of ``data`` falls outside the overwrite filter."""
        import pyarrow.dataset as ds
        from pyiceberg.expressions.visitors import bind
        from pyiceberg.io.pyarrow import expression_to_pyarrow

        schema = table.schema()
        pyarrow_filter = expression_to_pyarrow(bind(schema, expression, case_sensitive=True), schema)
        outside = data.num_rows - ds.dataset(data).count_rows(filter=pyarrow_filter)
        if outside:
            raise ValueError(
                f"{outside} of {data.num_rows} row(s) do not match overwrite_filter {expression}. "
                "An overwrite only replaces the rows matching the filter, so these rows would be "
                "appended again on every rerun. Narrow the source or widen the filter."
            )

    @staticmethod
    def _find_snapshot_id(table: Table, write_id: str) -> int | None:
        """Return the latest snapshot whose summary carries ``write_id``, or ``None`` if there is none."""
        created = [
            snapshot
            for snapshot in table.snapshots()
            if snapshot.summary is not None and snapshot.summary.get(WRITE_ID_PROPERTY) == write_id
        ]
        if not created:
            return None
        return max(
            created, key=lambda snapshot: (snapshot.sequence_number or 0, snapshot.timestamp_ms)
        ).snapshot_id


def require_write_dependencies() -> None:
    """Raise if the ``write`` extra is not installed, with the command that installs it."""
    import pyiceberg
    from packaging.version import Version

    if Version(pyiceberg.__version__) < Version(_MIN_WRITE_PYICEBERG_VERSION):
        raise AirflowOptionalProviderFeatureException(
            f"Writing to Iceberg tables needs pyiceberg {_MIN_WRITE_PYICEBERG_VERSION} or later, "
            f"but {pyiceberg.__version__} is installed. Install the write extra: {WRITE_EXTRA_INSTALL}"
        )
    try:
        import pyarrow  # noqa: F401
    except ImportError as e:
        raise AirflowOptionalProviderFeatureException(
            f"Writing to Iceberg tables needs pyarrow. Install the write extra: {WRITE_EXTRA_INSTALL}"
        ) from e


def column_paths(schema: pa.Schema) -> list[str]:
    """
    Return the dotted path of every column and struct field in ``schema``, parents first.

    Fields of a struct inside a list are named through the list, so ``addresses.city`` is the
    ``city`` field of each struct in the ``addresses`` list.
    """
    import pyarrow as pa

    def walk(fields, prefix: str) -> list[str]:
        paths = []
        for field in fields:
            path = f"{prefix}{field.name}"
            paths.append(path)
            field_type = field.type
            while pa.types.is_list(field_type) or pa.types.is_large_list(field_type):
                field_type = field_type.value_type
            if pa.types.is_struct(field_type):
                paths.extend(walk(field_type, f"{path}."))
        return paths

    return walk(schema, "")


def missing_column_paths(
    target: pa.Schema, supplied: Collection[str], provided_columns: Collection[str] = ()
) -> list[str]:
    """
    Return the columns and struct fields of ``target`` that are not in ``supplied``.

    Only the outermost missing path is listed, and columns in ``provided_columns`` count as
    supplied with all their fields.
    """
    missing: list[str] = []
    for path in column_paths(target):
        if path in supplied or path.split(".")[0] in provided_columns:
            continue
        if any(path.startswith(f"{parent}.") for parent in missing):
            continue
        missing.append(path)
    return missing


def _cast_column(
    column: pa.ChunkedArray, target: pa.DataType, *, downcast_ns: bool, path: str
) -> pa.ChunkedArray:
    """Cast one column to ``target``, including the conversions pyarrow's cast lacks."""
    import pyarrow as pa

    if column.type == target:
        return column
    return pa.chunked_array(
        [_cast_array(chunk, target, downcast_ns=downcast_ns, path=path) for chunk in column.chunks],
        type=target,
    )


def _cast_array(array: pa.Array, target: pa.DataType, *, downcast_ns: bool, path: str) -> pa.Array:
    import pyarrow as pa
    import pyarrow.compute as pc

    source = array.type
    if source == target:
        return array
    if pa.types.is_struct(source) and pa.types.is_struct(target):
        # pyarrow before 19 cannot cast a struct that lacks a field, so build it field by field.
        # flatten() also nulls the fields of null structs, which may hold placeholder values.
        source_children = array.flatten()
        children = []
        for field in target:
            field_path = f"{path}.{field.name}"
            if source.get_field_index(field.name) == -1:
                if not field.nullable:
                    raise ValueError(f"Data is missing required field {field_path}.")
                children.append(pa.nulls(len(array), type=field.type))
                continue
            child = _cast_array(
                source_children[source.get_field_index(field.name)],
                field.type,
                downcast_ns=downcast_ns,
                path=field_path,
            )
            if not field.nullable:
                nulls = pc.sum(pc.and_(child.is_null(), array.is_valid())).as_py() or 0
                if nulls:
                    raise ValueError(f"Required field {field_path} has {nulls} null value(s).")
            children.append(child)
        return pa.StructArray.from_arrays(children, fields=list(target), mask=array.is_null())
    if _is_list(source) and _is_list(target):
        values = _cast_array(array.values, target.value_type, downcast_ns=downcast_ns, path=path)
        if pa.types.is_large_list(target):
            return pa.LargeListArray.from_arrays(
                array.offsets.cast(pa.int64()), values, type=target, mask=array.is_null()
            )
        return pa.ListArray.from_arrays(
            array.offsets.cast(pa.int32()), values, type=target, mask=array.is_null()
        )
    if pa.types.is_string(source) or pa.types.is_large_string(source):
        if pa.types.is_time(target):
            # pyarrow cannot cast a string to a time, but can cast a timestamp to one.
            day = pc.binary_join_element_wise("1970-01-01 ", array, "")
            return day.cast(pa.timestamp(target.unit)).cast(target)
        if isinstance(target, pa.BaseExtensionType) and target.extension_name == "arrow.uuid":
            storage = pa.array(
                [None if value is None else uuid.UUID(value).bytes for value in array.to_pylist()],
                type=target.storage_type,
            )
            return pa.ExtensionArray.from_storage(target, storage)
        if pa.types.is_timestamp(target) and target.tz is not None:
            # pyarrow needs an offset in every value for a zoned timestamp; take naive values as UTC.
            has_offset = pc.match_substring_regex(array, _TIMESTAMP_WITH_OFFSET)
            no_value = pa.scalar(None, type=source)
            with_offset = pc.if_else(has_offset, array, no_value).cast(target)
            naive = pc.if_else(has_offset, no_value, array).cast(pa.timestamp(target.unit)).cast(target)
            return pc.coalesce(with_offset, naive)
    if (
        downcast_ns
        and pa.types.is_timestamp(source)
        and pa.types.is_timestamp(target)
        and source.unit == "ns"
        and target.unit == "us"
    ):
        return array.cast(target, safe=False)
    return array.cast(target)


def _is_list(arrow_type: pa.DataType) -> bool:
    import pyarrow as pa

    return pa.types.is_list(arrow_type) or pa.types.is_large_list(arrow_type)
