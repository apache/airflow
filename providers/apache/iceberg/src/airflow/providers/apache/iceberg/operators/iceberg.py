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
"""Operators that write data into Apache Iceberg tables."""

from __future__ import annotations

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urlsplit

import pyarrow as pa
import pyarrow.csv as pa_csv
import pyarrow.json as pa_json
import pyarrow.parquet as pq

from airflow.providers.apache.iceberg.hooks.iceberg import WRITE_MODES, IcebergHook, WriteMode
from airflow.providers.common.compat.sdk import BaseOperator, ObjectStoragePath

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context
    from airflow.providers.openlineage.extractors import OperatorLineage

SourceFormat = Literal["parquet", "csv", "json"]
OnEmptySource = Literal["delete_filtered", "skip", "fail"]

SOURCE_FORMATS: tuple[str, ...] = ("parquet", "csv", "json")
ON_EMPTY_SOURCE: tuple[str, ...] = ("delete_filtered", "skip", "fail")
_GLOB_CHARS = frozenset("*?[")


class IcebergWriteOperator(BaseOperator):
    """
    Write files from object storage into an Apache Iceberg table in a single commit.

    The source files are read with pyarrow in the worker, so no query engine is needed.
    Only a small summary is pushed to XCom: ``{"rows_written": int, "snapshot_id": int | None,
    "table": str}``.

    Reruns are safe with ``mode="overwrite"``: ``overwrite_filter`` selects the slice that is
    replaced, for example one ``booking_date``. An overwrite without a filter is refused so
    that a missing filter can never truncate the table, and so is a source with rows outside
    the filter, which would otherwise be appended again on every rerun.

    Every commit records ``airflow.dag_id``, ``airflow.run_id``, ``airflow.task_id`` and
    ``airflow.try_number`` in the snapshot summary.

    The whole source is loaded into memory as one Arrow table, so keep each run's input within
    what a worker can hold.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:IcebergWriteOperator`

    :param table_name: Fully-qualified Iceberg table name, ``namespace.table``. (templated)
    :param source: URI, glob, or list of URIs and globs of the files to write, such as
        ``s3://bucket/staging/2026-11-30/*.parquet``. Any filesystem supported by
        ``ObjectStoragePath`` works. A URI without glob characters must exist, and a glob that
        matches no files fails the task unless ``allow_unmatched_globs`` is set. (templated)
    :param source_conn_id: Connection used by ``ObjectStoragePath`` to read the source. When
        unset, a connection given in the URI itself (``s3://my_conn@bucket/key``) is used.
    :param source_format: ``parquet`` (default), ``csv`` or ``json`` (newline-delimited).
    :param mode: ``append`` (default), ``overwrite``, ``dynamic_partition_overwrite`` or
        ``upsert``.
    :param overwrite_filter: Rows to replace in ``overwrite`` mode, in pyiceberg's filter
        syntax, such as ``"booking_date = '2026-11-30'"``. Required for ``overwrite``.
        Also used to delete rows when the source is empty. (templated)
    :param upsert_keys: Columns that identify a row in ``upsert`` mode. Defaults to the table's
        identifier fields. An upsert replaces whole rows, so the source (with ``extra_columns``)
        must have every column of the table. (templated)
    :param extra_columns: Constant columns added to every row before writing, such as
        ``{"_batch_id": "{{ run_id }}"}``. (templated)
    :param cast_to_table_schema: Select the table's columns and cast them to the table schema
        before writing. A missing required column fails the task before any commit.
    :param on_empty_source: What to do when the source has no rows. ``delete_filtered``
        (default) deletes the rows matching ``overwrite_filter``, so an empty day replaces the
        previous data for that day with nothing; without a filter it leaves the table untouched.
        ``skip`` leaves the table untouched. ``fail`` raises an error.
    :param allow_unmatched_globs: Treat a glob that matches no files as contributing no rows
        instead of failing the task. Off by default, so a late upstream or a typo in a path is
        not mistaken for an empty source and does not trigger ``on_empty_source``.
    :param iceberg_conn_id: The :ref:`Iceberg connection id<howto/connection:iceberg>`.
    :param aws_conn_id: Optional AWS connection whose credentials are passed to the catalog,
        for example for the Glue catalog. Requires the ``amazon`` extra.

    A commit that conflicts with a concurrent writer is retried by pyiceberg according to the
    table's ``commit.retry.*`` properties.
    """

    template_fields: Sequence[str] = (
        "table_name",
        "source",
        "overwrite_filter",
        "upsert_keys",
        "extra_columns",
        "source_conn_id",
        "iceberg_conn_id",
        "aws_conn_id",
    )
    ui_color = "#bde0fe"

    def __init__(
        self,
        *,
        table_name: str,
        source: str | list[str],
        source_conn_id: str | None = None,
        source_format: SourceFormat = "parquet",
        mode: WriteMode = "append",
        overwrite_filter: str | None = None,
        upsert_keys: list[str] | None = None,
        extra_columns: dict[str, Any] | None = None,
        cast_to_table_schema: bool = True,
        on_empty_source: OnEmptySource = "delete_filtered",
        allow_unmatched_globs: bool = False,
        iceberg_conn_id: str = IcebergHook.default_conn_name,
        aws_conn_id: str | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(**kwargs)
        if mode not in WRITE_MODES:
            raise ValueError(f"Unsupported mode {mode!r}. Expected one of {', '.join(WRITE_MODES)}.")
        if source_format not in SOURCE_FORMATS:
            raise ValueError(
                f"Unsupported source_format {source_format!r}. Expected one of {', '.join(SOURCE_FORMATS)}."
            )
        if on_empty_source not in ON_EMPTY_SOURCE:
            raise ValueError(
                f"Unsupported on_empty_source {on_empty_source!r}. "
                f"Expected one of {', '.join(ON_EMPTY_SOURCE)}."
            )
        if mode == "overwrite" and overwrite_filter is None:
            raise ValueError(
                "mode='overwrite' requires overwrite_filter, so that an overwrite can never "
                "replace the whole table by accident."
            )
        if overwrite_filter is not None and mode != "overwrite":
            raise ValueError("overwrite_filter is only supported with mode='overwrite'.")
        if upsert_keys is not None and mode != "upsert":
            raise ValueError("upsert_keys is only supported with mode='upsert'.")

        self.table_name = table_name
        self.source = source
        self.source_conn_id = source_conn_id
        self.source_format = source_format
        self.mode = mode
        self.overwrite_filter = overwrite_filter
        self.upsert_keys = upsert_keys
        self.extra_columns = extra_columns
        self.cast_to_table_schema = cast_to_table_schema
        self.on_empty_source = on_empty_source
        self.allow_unmatched_globs = allow_unmatched_globs
        self.iceberg_conn_id = iceberg_conn_id
        self.aws_conn_id = aws_conn_id
        self._source_uris: list[str] = []

    @cached_property
    def hook(self) -> IcebergHook:
        return IcebergHook(iceberg_conn_id=self.iceberg_conn_id, aws_conn_id=self.aws_conn_id)

    def execute(self, context: Context) -> dict[str, Any]:
        paths = self._resolve_source_paths()
        self._source_uris = [_lineage_uri(path) for path in paths]
        column_types = None
        if self.cast_to_table_schema and self.source_format != "parquet":
            column_types = self.hook.load_table(self.table_name).schema().as_arrow()
        data = self._read_source(paths, column_types)
        snapshot_properties = self._build_snapshot_properties(context)

        if data.num_rows == 0:
            return self._handle_empty_source(snapshot_properties)

        if self.extra_columns:
            data = self._add_extra_columns(data, self.extra_columns)

        result = self.hook.write_table(
            self.table_name,
            data,
            self.mode,
            overwrite_filter=self.overwrite_filter,
            upsert_keys=self.upsert_keys,
            snapshot_properties=snapshot_properties,
            cast_to_table_schema=self.cast_to_table_schema,
        )
        self.log.info(
            "Wrote %d row(s) from %d file(s) to %s (mode=%s, snapshot_id=%s).",
            result["rows_written"],
            len(paths),
            self.table_name,
            self.mode,
            result["snapshot_id"],
        )
        return result

    def _resolve_source_paths(self) -> list[ObjectStoragePath]:
        uris = [self.source] if isinstance(self.source, str) else list(self.source)
        paths: list[ObjectStoragePath] = []
        for uri in uris:
            path = _storage_path(uri, self.source_conn_id)
            if _GLOB_CHARS.isdisjoint(uri):
                paths.append(path)
                continue
            matches = sorted(path.fs.glob(path.path))
            if not matches:
                if not self.allow_unmatched_globs:
                    raise FileNotFoundError(
                        f"No files match {uri!r}. Set allow_unmatched_globs=True if a glob with no "
                        "matches should count as no rows."
                    )
                self.log.warning("No files match %s; it contributes no rows.", uri)
            # Keep the connection of the glob, including one given in the URI's userinfo.
            conn_id = self.source_conn_id or _path_conn_id(path)
            paths.extend(
                _storage_path(f"{path.protocol}://{match}" if path.protocol else match, conn_id)
                for match in matches
            )
        return paths

    def _read_source(self, paths: list[ObjectStoragePath], column_types: pa.Schema | None) -> pa.Table:
        tables = [self._read_file(path, column_types) for path in paths]
        tables = [table for table in tables if table.num_rows]
        if not tables:
            return pa.table({})
        return pa.concat_tables(tables, promote_options="default")

    def _read_file(self, path: ObjectStoragePath, column_types: pa.Schema | None) -> pa.Table:
        """
        Read one file into an Arrow table.

        CSV and JSON carry no types, and pyarrow's inference turns values such as
        ``2026-11-30`` into timestamps, so when ``column_types`` is given the table's own
        types are used to parse the columns it knows.
        """
        with path.open("rb") as file:
            if self.source_format == "parquet":
                return pq.read_table(file)
            if self.source_format == "csv":
                convert_options = pa_csv.ConvertOptions(
                    column_types={field.name: field.type for field in column_types or []}
                )
                return pa_csv.read_csv(file, convert_options=convert_options)
            parse_options = pa_json.ParseOptions(
                explicit_schema=pa.schema([field.with_nullable(True) for field in column_types])
                if column_types
                else None,
                unexpected_field_behavior="infer",
            )
            return pa_json.read_json(file, parse_options=parse_options)

    @staticmethod
    def _add_extra_columns(data: pa.Table, extra_columns: dict[str, Any]) -> pa.Table:
        for name, value in extra_columns.items():
            column = pa.array([value] * data.num_rows)
            if name in data.column_names:
                data = data.set_column(data.column_names.index(name), name, column)
            else:
                data = data.append_column(name, column)
        return data

    @staticmethod
    def _build_snapshot_properties(context: Context) -> dict[str, str]:
        ti = context["ti"]
        return {
            "airflow.dag_id": str(ti.dag_id),
            "airflow.run_id": str(ti.run_id),
            "airflow.task_id": str(ti.task_id),
            "airflow.try_number": str(ti.try_number),
        }

    def _handle_empty_source(self, snapshot_properties: dict[str, str]) -> dict[str, Any]:
        if self.on_empty_source == "fail":
            raise ValueError(f"Source {self.source!r} has no rows to write to {self.table_name}.")
        if self.on_empty_source == "delete_filtered" and self.overwrite_filter:
            self.log.info(
                "Source is empty; deleting rows matching %r from %s.", self.overwrite_filter, self.table_name
            )
            snapshot_id = self.hook.delete_rows(
                self.table_name, self.overwrite_filter, snapshot_properties=snapshot_properties
            )
            return {"rows_written": 0, "snapshot_id": snapshot_id, "table": self.table_name}
        self.log.info("Source is empty; leaving %s untouched.", self.table_name)
        return {"rows_written": 0, "snapshot_id": None, "table": self.table_name}

    def get_openlineage_facets_on_complete(self, task_instance) -> OperatorLineage:
        """Report the source files as inputs and the Iceberg table location as the output."""
        from airflow.providers.common.compat.openlineage.facet import Dataset
        from airflow.providers.openlineage.extractors import OperatorLineage

        inputs = [Dataset(*_split_uri(uri)) for uri in self._source_uris]
        location = self.hook.load_table(self.table_name).location()
        return OperatorLineage(inputs=inputs, outputs=[Dataset(*_split_uri(location))])


def _storage_path(uri: str, conn_id: str | None) -> ObjectStoragePath:
    """
    Build an ``ObjectStoragePath``, passing ``conn_id`` only when it is set.

    On Airflow 2 an explicit ``conn_id=None`` replaces a connection given in the URI's userinfo.
    """
    return ObjectStoragePath(uri, conn_id=conn_id) if conn_id else ObjectStoragePath(uri)


def _path_conn_id(path: ObjectStoragePath) -> str | None:
    """Return the connection id of ``path``: a property on Airflow 3, a storage option on Airflow 2."""
    return getattr(path, "conn_id", None) or path.storage_options.get("conn_id")


def _lineage_uri(path: ObjectStoragePath) -> str:
    """Return the URI of ``path`` without the connection id, so lineage joins across operators."""
    return f"{path.protocol or 'file'}://{path.path}"


def _split_uri(uri: str) -> tuple[str, str]:
    """Split a URI into an OpenLineage ``(namespace, name)`` pair."""
    parts = urlsplit(uri)
    if parts.netloc:
        return f"{parts.scheme}://{parts.netloc}", parts.path.lstrip("/") or "/"
    return parts.scheme or "file", parts.path
