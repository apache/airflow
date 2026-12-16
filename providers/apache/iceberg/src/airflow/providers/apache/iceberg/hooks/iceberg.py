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

        ``upsert`` updates whole rows, so ``data`` must have every column of the table; a
        column missing from the source would otherwise be set to null on every matched row.

        A commit that conflicts with a concurrent writer is retried by pyiceberg according to
        the table's ``commit.retry.*`` properties.

        :param table_name: Fully-qualified table name ("namespace.table").
        :param data: Rows to write.
        :param mode: ``append``, ``overwrite``, ``dynamic_partition_overwrite`` or ``upsert``.
        :param overwrite_filter: Rows to replace in ``overwrite`` mode, as a pyiceberg
            expression or a string such as ``"booking_date = '2026-11-30'"``.
        :param upsert_keys: Columns that identify a row in ``upsert`` mode. Defaults to the
            table's identifier fields.
        :param snapshot_properties: Properties stored in the summary of the new snapshot. The
            returned ``snapshot_id`` is that of a snapshot created by this call whose summary
            has all of them.
        :param cast_to_table_schema: Select the table's columns from ``data`` and cast them to
            the table schema before writing. Columns not in the table are dropped with a
            warning. A missing required column raises ``ValueError`` before any commit.
        :return: Dict with ``rows_written``, ``snapshot_id`` and ``table``. For ``upsert``,
            ``rows_written`` is the number of rows updated plus inserted. ``snapshot_id`` is
            ``None`` when the write committed no snapshot, such as an upsert that changed
            nothing.
        """
        if mode not in WRITE_MODES:
            raise ValueError(f"Unsupported write mode {mode!r}. Expected one of {', '.join(WRITE_MODES)}.")
        expression: BooleanExpression = AlwaysTrue()
        if mode == "overwrite":
            expression = self._parse_filter(overwrite_filter, purpose="overwrite")
        elif overwrite_filter is not None:
            raise ValueError("overwrite_filter is only supported with mode='overwrite'.")
        if upsert_keys is not None and mode != "upsert":
            raise ValueError("upsert_keys is only supported with mode='upsert'.")

        table = self.load_table(table_name)
        if mode == "upsert":
            missing = [name for name in table.schema().column_names if name not in data.column_names]
            if missing:
                raise ValueError(
                    f"upsert replaces whole rows, but the data is missing column(s) of {table_name}: "
                    f"{', '.join(missing)}. Matched rows would have them set to null."
                )
        if cast_to_table_schema:
            data = self.cast_to_schema(data, table)
        if mode == "overwrite":
            self._check_rows_match_filter(data, expression, table)
        properties = snapshot_properties or {}
        previous_snapshot_ids = {snapshot.snapshot_id for snapshot in table.snapshots()}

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
            "snapshot_id": self._find_new_snapshot_id(table, previous_snapshot_ids, properties),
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
        :param snapshot_properties: Properties stored in the summary of the new snapshot.
        :return: The id of the snapshot this delete created, or ``None`` if it created none
            because no rows matched.
        """
        expression = self._parse_filter(delete_filter, purpose="delete")
        table = self.load_table(table_name)
        properties = snapshot_properties or {}
        previous_snapshot_ids = {snapshot.snapshot_id for snapshot in table.snapshots()}
        table.delete(delete_filter=expression, snapshot_properties=properties)
        return self._find_new_snapshot_id(table, previous_snapshot_ids, properties)

    @staticmethod
    def cast_to_schema(data: pa.Table, table: Table) -> pa.Table:
        """
        Return ``data`` with exactly the table's columns, in order, cast to the table schema.

        Optional columns missing from ``data`` are filled with nulls. Columns that are not in
        the table are dropped and logged as a warning, since they are usually a typo.

        :raises ValueError: If a required column is missing.
        """
        import pyarrow as pa

        target = table.schema().as_arrow()
        present = set(data.column_names)
        missing = [field.name for field in target if field.name not in present and not field.nullable]
        if missing:
            raise ValueError(f"Data is missing required column(s) of {table.name()}: {', '.join(missing)}")
        dropped = [name for name in data.column_names if name not in target.names]
        if dropped:
            log.warning(
                "Dropping column(s) that are not in %s: %s", ".".join(table.name()), ", ".join(dropped)
            )
        columns = [
            data.column(field.name).cast(field.type)
            if field.name in present
            else pa.nulls(data.num_rows, type=field.type)
            for field in target
        ]
        return pa.Table.from_arrays(columns, schema=target)

    @staticmethod
    def _parse_filter(expression: str | BooleanExpression | None, *, purpose: str) -> BooleanExpression:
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
        from pyiceberg.expressions.visitors import bind
        from pyiceberg.io.pyarrow import expression_to_pyarrow

        schema = table.schema()
        matching = data.filter(expression_to_pyarrow(bind(schema, expression, case_sensitive=True), schema))
        outside = data.num_rows - matching.num_rows
        if outside:
            raise ValueError(
                f"{outside} of {data.num_rows} row(s) do not match overwrite_filter {expression}. "
                "An overwrite only replaces the rows matching the filter, so these rows would be "
                "appended again on every rerun. Narrow the source or widen the filter."
            )

    @staticmethod
    def _find_new_snapshot_id(
        table: Table, previous_snapshot_ids: Collection[int], properties: dict[str, str]
    ) -> int | None:
        """Return the latest snapshot created since ``previous_snapshot_ids`` that carries ``properties``."""
        created = [
            snapshot
            for snapshot in table.snapshots()
            if snapshot.snapshot_id not in previous_snapshot_ids
            and snapshot.summary is not None
            and all(snapshot.summary.get(key) == value for key, value in properties.items())
        ]
        if not created:
            return None
        return max(
            created, key=lambda snapshot: (snapshot.sequence_number or 0, snapshot.timestamp_ms)
        ).snapshot_id
