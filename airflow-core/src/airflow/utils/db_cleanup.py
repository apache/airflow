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
"""
This module took inspiration from the community maintenance dag.

See:
(https://github.com/teamclairvoyant/airflow-maintenance-dags/blob/4e5c7682a808082561d60cbc9cafaa477b0d8c65/db-cleanup/airflow-db-cleanup.py).
"""

from __future__ import annotations

import csv
import dataclasses
import logging
import os
from collections.abc import Generator
from contextlib import contextmanager, suppress
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast
from uuid import uuid4

from sqlalchemy import and_, case, column, func, inspect, literal, literal_column, or_, select, table, text
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlalchemy.ext.compiler import compiles
from sqlalchemy.orm import aliased
from sqlalchemy.sql.expression import ClauseElement, Executable, tuple_

from airflow._shared.timezones import timezone
from airflow.cli.simple_table import AirflowConsole
from airflow.configuration import conf
from airflow.exceptions import AirflowException
from airflow.models.callback import TERMINAL_STATES
from airflow.utils.db import reflect_tables
from airflow.utils.helpers import ask_yesno
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import CallbackState, State
from airflow.utils.types import DagRunType

if TYPE_CHECKING:
    from pendulum import DateTime
    from sqlalchemy import ColumnElement, Select, Table
    from sqlalchemy.engine import CursorResult
    from sqlalchemy.orm import Session

    from airflow.models import Base

logger = logging.getLogger(__name__)

ARCHIVE_TABLE_PREFIX = "_airflow_deleted__"
# Alias _build_query gives the table being cleaned; a correlated extra_filter refers to it by name.
_BASE_TABLE_ALIAS = "base"
# Archived tables created by DB migrations
ARCHIVED_TABLES_FROM_DB_MIGRATIONS = [
    "_xcom_archive"  # Table created by the AF 2 -> 3.0.0 migration when the XComs had pickled values
]


def _split_schema_table(table_name: str) -> tuple[str | None, str]:
    """Split a possibly schema-qualified table name (``schema.table``) into ``(schema, table)``."""
    schema, sep, name = table_name.partition(".")
    if sep:
        return schema, name
    return None, table_name


def _format_table_name(schema: str | None, table: str) -> str:
    """Format a fully qualified table name from schema and table names."""
    if schema:
        return f"{schema}.{table}"
    return table


@dataclasses.dataclass(frozen=True)
class _IndirectDagScope:
    """
    Describe how to scope a table to a Dag when it carries no ``dag_id`` of its own.

    ``--dag-ids`` / ``--exclude-dag-ids`` normally filter on a column of the table being
    cleaned. A table that reaches its Dag only through a foreign key needs the filter
    expressed as a subquery against the referenced table instead.

    :param fk_column: the foreign key on the table being cleaned; must be listed in
        ``extra_columns`` so it is present on the constructed table
    :param referenced_table: the table ``fk_column`` points at
    :param referenced_pk_column: the primary key of ``referenced_table`` that ``fk_column`` matches
    :param referenced_dag_id_column: the Dag id column on ``referenced_table``
    """

    fk_column: str
    referenced_table: str
    referenced_pk_column: str = "id"
    referenced_dag_id_column: str = "dag_id"


@dataclasses.dataclass
class _TableConfig:
    """
    Config class for performing cleanup on a table.

    :param table_name: the table name; may be schema-qualified with dot notation
    :param extra_columns: any columns besides recency_column_name that we'll need in queries
    :param recency_column_name: date column to filter by
    :param keep_last: whether the last record should be kept even if it's older than clean_before_timestamp
    :param keep_last_column_name: column whose highest value identifies the last record; defaults to
        ``recency_column_name``. Must be listed in ``extra_columns`` if it is a different column.
    :param keep_last_filters: the "keep last" functionality will preserve the most recent record
        in the table.  to ignore certain records even if they are the latest in the table, you can
        supply additional filters here (e.g. externally triggered dag runs)
    :param keep_last_group_by: if keeping the last record, can keep the last record for each group
    :param dependent_tables: list of tables which have FK relationship with this table
    :param extra_filters: SQLAlchemy expressions ANDed with the recency filter; referenced columns must be in ``extra_columns``.
    :param dag_id_scope: how to apply ``--dag-ids`` / ``--exclude-dag-ids`` to a table that has no
        Dag id column of its own and reaches its Dag through a foreign key. Mutually exclusive with
        ``dag_id_column_name``.
    :param skip_if_referenced: list of ``(referencing_table, fk_column)`` pairs whose FK points at this
        table's ``referenced_pk_column``. A row that is still referenced by any of these is excluded from
        deletion. This avoids issuing deletes that would violate an ``ON DELETE RESTRICT`` foreign key
        (e.g. ``task_instance.dag_version_id``) — such deletes fail and, on MySQL, can leave the cleanup
        command blocked on metadata locks. ``referenced_pk_column`` must be listed in ``extra_columns``.
    :param referenced_pk_column: the primary-key column of this table that ``skip_if_referenced`` FKs point at.
    """

    table_name: str
    recency_column_name: str
    extra_columns: list[str] | None = None
    dag_id_column_name: str | None = None
    dag_id_scope: _IndirectDagScope | None = None
    keep_last: bool = False
    keep_last_column_name: str | None = None
    keep_last_filters: Any | None = None
    keep_last_group_by: Any | None = None
    # We explicitly list these tables instead of detecting foreign keys automatically,
    # because the relationships are unlikely to change and the number of tables is small.
    # Relying on automation here would increase complexity and reduce maintainability.
    dependent_tables: list[str] | None = None
    extra_filters: list[Any] | None = None
    skip_if_referenced: list[tuple[str, str]] | None = None
    referenced_pk_column: str = "id"

    # Calculated from table_name and populated in __post_init__.
    schema_name: str = dataclasses.field(init=False)
    bare_table_name: str = dataclasses.field(init=False)

    def __post_init__(self):
        self.schema_name, self.bare_table_name = _split_schema_table(self.table_name)
        self.recency_column = column(self.recency_column_name)
        if self.dag_id_column_name is None:
            self.dag_id_column = None
            self.orm_model: Base = table(
                self.bare_table_name,
                *[column(x) for x in self.extra_columns or []],
                self.recency_column,
                schema=self.schema_name,
            )
        else:
            self.dag_id_column = column(self.dag_id_column_name)
            self.orm_model: Base = table(
                self.bare_table_name,
                *[column(x) for x in self.extra_columns or []],
                self.dag_id_column,
                self.recency_column,
                schema=self.schema_name,
            )
        self.keep_last_column = self.orm_model.c[self.keep_last_column_name or self.recency_column_name]

        if self.dag_id_scope is not None:
            if self.dag_id_column_name is not None:
                raise ValueError(
                    f"_TableConfig for table {self.table_name!r} sets both dag_id_column_name and "
                    f"dag_id_scope; a table is scoped to a Dag either by its own column or through a "
                    f"foreign key, not both."
                )
            if self.dag_id_scope.fk_column not in self.orm_model.c.keys():
                raise ValueError(
                    f"_TableConfig for table {self.table_name!r} sets dag_id_scope but its "
                    f"fk_column {self.dag_id_scope.fk_column!r} is not one of its columns; "
                    f"add {self.dag_id_scope.fk_column!r} to extra_columns."
                )

        # skip_if_referenced filters on referenced_pk_column, which must be a column of orm_model
        # (added via extra_columns). Fail fast with a clear message instead of a cryptic KeyError
        # raised later when _build_query evaluates base_table.c[referenced_pk_column].
        if self.skip_if_referenced and self.referenced_pk_column not in self.orm_model.c.keys():
            raise ValueError(
                f"_TableConfig for table {self.table_name!r} sets skip_if_referenced but its "
                f"referenced_pk_column {self.referenced_pk_column!r} is not one of its columns; "
                f"add {self.referenced_pk_column!r} to extra_columns."
            )

    def __lt__(self, other):
        return self.table_name < other.table_name

    @property
    def readable_config(self):
        return {
            "table": self.table_name,
            "recency_column": str(self.recency_column),
            "dag_id_column": (
                f"{self.dag_id_scope.fk_column} -> "
                f"{self.dag_id_scope.referenced_table}.{self.dag_id_scope.referenced_dag_id_column}"
                if self.dag_id_scope is not None
                else str(self.dag_id_column)
            ),
            "keep_last": self.keep_last,
            "keep_last_filters": [str(x) for x in self.keep_last_filters] if self.keep_last_filters else None,
            "keep_last_group_by": str(self.keep_last_group_by),
        }


def _build_unstarted_dag_run_recency(from_clause) -> ColumnElement[Any]:
    # Gate on finished states so queued and re-queued runs (start_date and end_date reset to NULL)
    # stay NULL, while runs finished while queued (end_date set) or failed by cancel_backfill
    # (end_date NULL; created_at NULL before 3.2) still age out.
    return case(
        (
            from_clause.c.state.in_(sorted(s.value for s in State.finished_dr_states)),
            func.coalesce(from_clause.c.end_date, from_clause.c.created_at, from_clause.c.run_after),
        )
    )


config_list: list[_TableConfig] = [
    _TableConfig(table_name="job", recency_column_name="latest_heartbeat", dag_id_column_name="dag_id"),
    _TableConfig(
        table_name="dag",
        recency_column_name="last_parsed_time",
        dependent_tables=["dag_version", "deadline"],
        dag_id_column_name="dag_id",
    ),
    _TableConfig(
        table_name="dag_run",
        recency_column_name="start_date",
        dag_id_column_name="dag_id",
        extra_columns=["dag_id", "run_type", "state", "end_date", "created_at", "run_after"],
        keep_last=True,
        keep_last_filters=[column("run_type") != DagRunType.MANUAL],
        keep_last_group_by=["dag_id"],
        dependent_tables=["task_instance", "task_state_store", "deadline"],
    ),
    # asset_event has never had a dag_id; the producing Dag is source_dag_id, and it is NULL for
    # events that no task produced (an API-created event, or a watcher).
    _TableConfig(
        table_name="asset_event", recency_column_name="timestamp", dag_id_column_name="source_dag_id"
    ),
    # Carries no foreign key, so rows are left behind when the partition Dag run they describe
    # is cascade-deleted with its dag_run. Only such orphans may be purged: rows whose partition
    # Dag run still exists are the evidence the scheduler evaluates to decide when that pending
    # run fires, so age alone must not delete them.
    _TableConfig(
        table_name="partitioned_asset_key_log",
        recency_column_name="created_at",
        extra_columns=["asset_partition_dag_run_id"],
        extra_filters=[
            column("asset_partition_dag_run_id").not_in(
                select(column("id")).select_from(table("asset_partition_dag_run"))
            )
        ],
    ),
    # Keep a manifest while any Dag, Dag run, Dag version or release reference still names its version,
    # whatever the bundle name (versions are content hashes).
    _TableConfig(
        table_name="dag_bundle_manifest",
        recency_column_name="created_at",
        extra_columns=["bundle_version"],
        skip_if_referenced=[
            ("dag", "bundle_version"),
            ("dag_run", "bundle_version"),
            ("dag_version", "bundle_version"),
            ("dag_bundle_manifest_ref", "bundle_version"),
        ],
        referenced_pk_column="bundle_version",
    ),
    _TableConfig(table_name="import_error", recency_column_name="timestamp"),
    _TableConfig(table_name="log", recency_column_name="dttm", dag_id_column_name="dag_id"),
    _TableConfig(
        table_name="task_instance",
        recency_column_name="start_date",
        dependent_tables=["xcom_v1", "xcom_v2", "task_reschedule"],
        dag_id_column_name="dag_id",
    ),
    _TableConfig(
        table_name="task_state_store",
        recency_column_name="expires_at",
        dag_id_column_name="dag_id",
    ),
    # task_reschedule.dag_id was dropped in 3.0.0; a reschedule now reaches its Dag through its
    # task instance. ti_id is NOT NULL, so no row is unattributed.
    _TableConfig(
        table_name="task_reschedule",
        recency_column_name="start_date",
        extra_columns=["ti_id"],
        dag_id_scope=_IndirectDagScope(fk_column="ti_id", referenced_table="task_instance"),
    ),
    _TableConfig(table_name="xcom_v1", recency_column_name="timestamp", dag_id_column_name="dag_id"),
    _TableConfig(
        table_name="xcom_v2",
        recency_column_name="timestamp",
        extra_columns=["task_instance_id"],
        dag_id_scope=_IndirectDagScope(fk_column="task_instance_id", referenced_table="task_instance"),
    ),
    _TableConfig(table_name="_xcom_archive", recency_column_name="timestamp", dag_id_column_name="dag_id"),
    _TableConfig(
        table_name="callback",
        recency_column_name="created_at",
        extra_columns=["id", "state"],
        # Callback deletion cascades to deadlines, so preserve active or unknown states and
        # SCHEDULED callbacks still referenced by a deadline. Stateless Dag-processor
        # callbacks are eligible even while pending, once older than the cleanup cutoff.
        extra_filters=[
            or_(
                column("state").in_(sorted(TERMINAL_STATES)),
                column("state").is_(None),
                and_(
                    column("state") == CallbackState.SCHEDULED,
                    ~select(literal(1))
                    .select_from(table("deadline", column("callback_id")))
                    .where(column("callback_id") == literal_column(f"{_BASE_TABLE_ALIAS}.id"))
                    .exists(),
                ),
            )
        ],
        dependent_tables=["deadline"],
    ),
    _TableConfig(table_name="celery_taskmeta", recency_column_name="date_done"),
    _TableConfig(table_name="celery_tasksetmeta", recency_column_name="date_done"),
    _TableConfig(
        table_name="trigger",
        recency_column_name="created_date",
        dependent_tables=["task_instance"],
    ),
    _TableConfig(
        table_name="dag_version",
        recency_column_name="created_at",
        extra_columns=["id", "version_number"],
        dependent_tables=["task_instance", "dag_run"],
        dag_id_column_name="dag_id",
        keep_last=True,
        # Matches DagVersion.get_latest_version; created_at can order versions differently.
        keep_last_column_name="version_number",
        keep_last_group_by=["dag_id"],
        # task_instance.dag_version_id is ON DELETE RESTRICT, so a version still referenced by any
        # task instance cannot be deleted. Skip those rows instead of issuing a delete that would
        # fail the FK (and hang on MySQL). They become eligible once their task instances age out
        # and are cleaned. dag_run.created_dag_version_id is ON DELETE SET NULL, so it does not block.
        skip_if_referenced=[("task_instance", "dag_version_id")],
    ),
    # deadline.dag_id was dropped in 3.1.0; a deadline now reaches its Dag through its dag run.
    # The scope has to follow, because this table is cleaned as a dependent of dag_run precisely so
    # its rows are archived before the ON DELETE CASCADE removes them -- leaving it unscoped would
    # purge deadlines for Dags whose runs --dag-ids / --exclude-dag-ids is preserving.
    _TableConfig(
        table_name="deadline",
        recency_column_name="deadline_time",
        extra_columns=["dagrun_id"],
        dag_id_scope=_IndirectDagScope(fk_column="dagrun_id", referenced_table="dag_run"),
    ),
    _TableConfig(table_name="revoked_token", recency_column_name="exp"),
    _TableConfig(
        table_name="connection_test_request",
        recency_column_name="updated_at",
        extra_columns=["state"],
        extra_filters=[
            column("state").in_(["success", "failed"]),
        ],
    ),
]

# We need to have `fallback="database"` because this is executed at top level code and provider configuration
# might not be loaded
if (
    "FabAuthManager" in conf.get("core", "auth_manager")
    and conf.get("fab", "session_backend", fallback="database") == "database"
):
    config_list.append(_TableConfig(table_name="session", recency_column_name="expiry"))

config_dict: dict[str, _TableConfig] = {x.table_name: x for x in sorted(config_list)}
_LEGACY_TABLE_ALIASES = {"xcom": ("xcom_v1", "xcom_v2")}
_HISTORY_CONFIG = dataclasses.replace(
    config_dict["task_instance"],
    dependent_tables=None,
    extra_filters=[literal_column(f"{_BASE_TABLE_ALIAS}.working_set").is_(None)],
)


def _check_for_rows(*, session: Session, query: Select, table_name: str, print_rows: bool = False) -> int:
    num_entities = session.scalars(select(func.count()).select_from(query.subquery())).one()
    row_label = "row" if num_entities == 1 else "rows"
    print(f"Found {num_entities} {row_label} in table {table_name} meeting deletion criteria.")
    if not print_rows or num_entities == 0:
        return num_entities

    max_rows_to_print = 100
    print(f"Printing first {max_rows_to_print} rows.")
    logger.debug("print entities query: %s", query)
    for entry in session.execute(query.limit(max_rows_to_print)):
        print(entry.__dict__)
    return num_entities


def _dump_table_to_file(*, target_table: str, file_path: str, export_format: str, session: Session) -> None:
    if export_format == "csv":
        with open(file_path, "w") as f:
            csv_writer = csv.writer(f)
            cursor = session.execute(text(f"SELECT * FROM {target_table}"))
            csv_writer.writerow(cursor.keys())
            BATCH_SIZE = 500
            rows = cursor.fetchmany(BATCH_SIZE)
            while rows:
                csv_writer.writerows(rows)
                rows = cursor.fetchmany(BATCH_SIZE)
    else:
        raise AirflowException(f"Export format {export_format} is not supported.")


_ATTEMPT_UUID_CHILDREN = {
    "legacy_task_data_owner": "task_instance_id",
    "xcom_v2": "task_instance_id",
    "rtif_v2": "task_instance_id",
    "task_instance_note": "ti_id",
    "task_reschedule": "ti_id",
    "hitl_detail": "ti_id",
}
_ATTEMPT_ARCHIVE_TABLES = {*_ATTEMPT_UUID_CHILDREN, "xcom_v1", "rtif_v1", "task_instance", "dynamic_region"}


def _archive_cascading_attempt_data(
    *, source, parent_archive, archives: dict[str, Table], archive_suffix: str, session: Session
) -> None:
    """Archive owned rows under parent locks before their FK cascades run."""
    names = [_format_table_name(source.schema, name) for name in _ATTEMPT_ARCHIVE_TABLES]
    metadata = reflect_tables(names, session)
    tables = {
        name: metadata.tables[_format_table_name(source.schema, name)] for name in _ATTEMPT_ARCHIVE_TABLES
    }
    ti = tables["task_instance"]
    if source.name == "task_instance":
        producer_ids = select(ti.c.id).where(ti.c.id.in_(select(parent_archive.c.id)))
    else:
        producer_ids = select(ti.c.id).where(
            tuple_(ti.c.dag_id, ti.c.run_id).in_(select(parent_archive.c.dag_id, parent_archive.c.run_id))
        )
    selections = {
        name: select(tables[name]).where(tables[name].c[fk].in_(producer_ids))
        for name, fk in _ATTEMPT_UUID_CHILDREN.items()
    }
    owner = tables["legacy_task_data_owner"]
    coordinates = ("dag_id", "task_id", "run_id", "map_index")
    for name in ("xcom_v1", "rtif_v1"):
        child = tables[name]
        selections[name] = select(child).where(
            tuple_(*(child.c[c] for c in coordinates)).in_(
                select(*(owner.c[c] for c in coordinates)).where(owner.c.task_instance_id.in_(producer_ids))
            )
        )
    if source.name == "dag_run":
        selections["task_instance"] = select(ti).where(ti.c.id.in_(producer_ids))
        region = tables["dynamic_region"]
        selections["dynamic_region"] = select(region).where(
            tuple_(region.c.dag_id, region.c.run_id).in_(
                select(parent_archive.c.dag_id, parent_archive.c.run_id)
            )
        )

    if not archives:
        archive_names = {}
        for name in selections:
            archive_name = _format_table_name(
                source.schema, f"{ARCHIVE_TABLE_PREFIX}{name}__{archive_suffix}"
            )
            if session.get_bind().dialect.name == "mysql":
                original_name = _format_table_name(source.schema, name)
                session.execute(text(f"CREATE TABLE {archive_name} LIKE {original_name}"))
            else:
                session.execute(CreateTableAs(archive_name, select(tables[name]).where(literal(False))))
            archive_names[name] = archive_name
        # MySQL DDL commits implicitly. Create every archive before taking row locks.
        session.commit()
        archive_metadata = reflect_tables(list(archive_names.values()), session)
        archives.update(
            {name: archive_metadata.tables[archive_name] for name, archive_name in archive_names.items()}
        )
    parent_ids = select(parent_archive.c.id)
    lock_queries = [select(source.c.id).where(source.c.id.in_(parent_ids))]
    if source.name == "dag_run":
        lock_queries.append(producer_ids)
    for query in lock_queries:
        for _ in session.execute(query.with_for_update().execution_options(yield_per=1000)):
            pass
    for name, query in selections.items():
        for _ in session.execute(query.with_for_update().execution_options(yield_per=1000)):
            pass
        archive = archives[name]
        session.execute(archive.insert().from_select(list(archive.c), query))


def _do_delete(
    *,
    query: Select,
    orm_model: Base,
    skip_archive: bool,
    session: Session,
    batch_size: int | None,
    skip_if_referenced: list[tuple[str, str]] | None = None,
    referenced_pk_column: str = "id",
) -> None:
    import itertools
    import re

    bind = session.get_bind()
    dialect_name = bind.dialect.name
    batch_counter = itertools.count(1)
    source_table_name = _format_table_name(orm_model.schema, orm_model.name)
    direct_source_table: Table | None = None
    attempt_archives: dict[str, Table] = {}
    attempt_archive_suffix = uuid4().hex[:16]

    while True:
        limited_query = query.limit(batch_size) if batch_size else query
        if not session.scalars(select(limited_query.exists())).one():  # nothing left to delete
            break

        batch_no = next(batch_counter)
        suffix = f"__b{batch_no}" if batch_size else ""

        if batch_size:
            print(f"Performing Delete from {source_table_name} (batch {batch_no}, max {batch_size} rows)...")
        else:
            print(f"Performing Delete from {source_table_name}...")

        if skip_archive:
            try:
                if direct_source_table is None:
                    metadata = reflect_tables([source_table_name], session)
                    direct_source_table = metadata.tables[source_table_name]
                _delete_directly(
                    limited_query=limited_query,
                    source_table=direct_source_table,
                    session=session,
                    dialect_name=dialect_name,
                )
                session.commit()
            except BaseException:
                with suppress(Exception):
                    session.rollback()
                raise
            # The direct DELETE embeds limited_query, so skip_if_referenced is re-evaluated in
            # that statement. The short-delete warning below is only needed after an archive copy.
            continue

        # using bulk delete
        # create a new table and copy the rows there
        timestamp_str = re.sub(r"[^\d]", "", timezone.utcnow().isoformat())[:14]
        target_table_name = _format_table_name(
            orm_model.schema,
            f"{ARCHIVE_TABLE_PREFIX}{orm_model.name}__{timestamp_str}{suffix}",
        )
        print(f"Moving data from {source_table_name} to table {target_table_name}")

        try:
            if dialect_name == "mysql":
                # MySQL with replication needs this split into two queries, so just do it for all MySQL
                # ERROR 1786 (HY000): Statement violates GTID consistency: CREATE TABLE ... SELECT.
                session.execute(text(f"CREATE TABLE {target_table_name} LIKE {source_table_name}"))
                metadata = reflect_tables([target_table_name], session)
                target_table = metadata.tables[target_table_name]
                insert_stm = target_table.insert().from_select(target_table.c, limited_query)
                logger.debug("insert statement:\n%s", insert_stm.compile())
                session.execute(insert_stm)
            else:
                stmt = CreateTableAs(target_table_name, limited_query.selectable)
                logger.debug("ctas query:\n%s", stmt.compile())
                session.execute(stmt)
            session.commit()

            # delete the rows from the old table
            metadata = reflect_tables([source_table_name, target_table_name], session)
            source_table = metadata.tables[source_table_name]
            target_table = metadata.tables[target_table_name]
            logger.debug("rows moved; purging from %s", source_table.name)
            if not skip_archive and source_table.name in {"task_instance", "dag_run"}:
                _archive_cascading_attempt_data(
                    source=source_table,
                    parent_archive=target_table,
                    archives=attempt_archives,
                    archive_suffix=attempt_archive_suffix,
                    session=session,
                )
            if dialect_name == "sqlite":
                pk_cols = source_table.primary_key.columns
                delete = source_table.delete().where(
                    tuple_(*pk_cols).in_(
                        select(*[target_table.c[x.name] for x in source_table.primary_key.columns])
                    )
                )
            else:
                delete = source_table.delete().where(
                    and_(*[col == target_table.c[col.name] for col in source_table.primary_key.columns])
                )
            # Re-apply skip_if_referenced on the DELETE to guard against a race where a new
            # referencing row is created after the archive INSERT committed but before the DELETE
            # runs. Without this the DELETE would violate the ON DELETE RESTRICT FK and fail.
            if skip_if_referenced:
                pk_col = source_table.c[referenced_pk_column]
                for referencing_table_name, fk_column in skip_if_referenced:
                    referencing = table(referencing_table_name, column(fk_column))
                    delete = delete.where(
                        ~select(literal(1))
                        .select_from(referencing)
                        .where(referencing.c[fk_column] == pk_col)
                        .correlate(source_table)
                        .exists()
                    )
            logger.debug("delete statement:\n%s", delete.compile())
            deleted = cast("CursorResult", session.execute(delete)).rowcount
            session.commit()
            row_label = "row" if deleted == 1 else "rows"
            if batch_size:
                print(f"Deleted {deleted} {row_label} from {source_table_name} (batch {batch_no}).")
            else:
                print(f"Deleted {deleted} {row_label} from {source_table_name}.")

            # A guarded DELETE (skip_if_referenced) may delete fewer rows than the SELECT
            # found. The SELECT includes the same NOT EXISTS guard, so the skipped row is
            # excluded on the next pass too and the loop drains naturally. With --batch-size
            # set, later batches still clean rows unaffected by the race.
            #
            # Compare against the archive rather than testing ``deleted == 0``: the archive
            # holds exactly the rows this pass found, so any shortfall is a skipped row. A
            # partial skip is the likely case and is also the harmful one, because the
            # archive has already committed a copy of a row that is still live.
            if skip_if_referenced:
                archived = session.scalars(select(func.count()).select_from(target_table)).one()
                if deleted < archived:
                    logger.warning(
                        "%s of %s rows from %s are still referenced by another table and were "
                        "not deleted; they remain live in %s and will be retried on the next "
                        "cleanup run.%s",
                        archived - deleted,
                        archived,
                        source_table_name,
                        source_table_name,
                        ""
                        if skip_archive
                        else f" {target_table_name} already holds an archived copy of them.",
                    )

        except BaseException:
            with suppress(Exception):
                session.rollback()
            raise

    print(f"Finished Performing Delete from {source_table_name}")


def _delete_directly(
    *,
    limited_query: Select,
    source_table: Table,
    session: Session,
    dialect_name: str,
) -> None:
    pk_cols = list(source_table.primary_key.columns)
    rows_to_delete = limited_query.with_only_columns(
        *[literal_column(f"{_BASE_TABLE_ALIAS}.{col.name}").label(col.name) for col in pk_cols]
    ).subquery("rows_to_delete")

    if dialect_name == "mysql":
        delete = source_table.delete().where(
            select(literal(1))
            .select_from(rows_to_delete)
            .where(and_(*[source_table.c[col.name] == rows_to_delete.c[col.name] for col in pk_cols]))
            .exists()
        )
    elif len(pk_cols) == 1:
        pk_col = pk_cols[0]
        delete = source_table.delete().where(
            source_table.c[pk_col.name].in_(select(rows_to_delete.c[pk_col.name]))
        )
    else:
        delete = source_table.delete().where(
            tuple_(*[source_table.c[col.name] for col in pk_cols]).in_(
                select(*[rows_to_delete.c[col.name] for col in pk_cols])
            )
        )

    logger.debug("direct delete statement:\n%s", delete.compile())
    session.execute(delete)


def _subquery_keep_last(
    *,
    keep_last_column,
    keep_last_filters,
    group_by_columns,
    max_date_colname,
    fallback_column=None,
):
    max_primary = func.max(keep_last_column)
    aggregates = (
        [
            max_primary.label("max_primary_per_group"),
            func.coalesce(max_primary, func.max(fallback_column)).label(max_date_colname),
        ]
        if fallback_column is not None
        else [max_primary.label(max_date_colname)]
    )
    subquery = select(*group_by_columns, *aggregates)

    if keep_last_filters is not None:
        for entry in keep_last_filters:
            subquery = subquery.where(entry)

    if group_by_columns is not None:
        subquery = subquery.group_by(*group_by_columns)

    return subquery.subquery(name="latest")


class CreateTableAs(Executable, ClauseElement):
    """Custom sqlalchemy clause element for CTAS operations."""

    inherit_cache = False

    def __init__(self, name, query):
        self.name = name
        self.query = query


@compiles(CreateTableAs)
def _compile_create_table_as__other(element, compiler, **kw):
    return f"CREATE TABLE {element.name} AS {compiler.process(element.query)}"


def _build_query(
    *,
    orm_model,
    recency_column,
    keep_last,
    keep_last_filters,
    keep_last_group_by,
    clean_before_timestamp: DateTime,
    session: Session,
    keep_last_column=None,
    dag_id_column=None,
    dag_id_scope: _IndirectDagScope | None = None,
    dag_ids: list[str] | None = None,
    exclude_dag_ids: list[str] | None = None,
    extra_filters: list[Any] | None = None,
    skip_if_referenced: list[tuple[str, str]] | None = None,
    referenced_pk_column: str = "id",
    **kwargs,
) -> Select:
    base_table_alias = _BASE_TABLE_ALIAS
    base_table = aliased(orm_model, name=base_table_alias)
    query = select(text(f"{base_table_alias}.*")).select_from(base_table)
    base_table_recency_col = base_table.c[recency_column.name]
    base_fallback_col = _build_unstarted_dag_run_recency(base_table) if orm_model.name == "dag_run" else None
    if base_fallback_col is None:
        conditions = [base_table_recency_col < clean_before_timestamp]
    else:
        conditions = [
            or_(
                base_table_recency_col < clean_before_timestamp,
                and_(
                    base_table_recency_col.is_(None),
                    base_fallback_col < clean_before_timestamp,
                ),
            )
        ]

    if extra_filters:
        conditions.extend(extra_filters)

    if skip_if_referenced:
        # Exclude rows still referenced by a RESTRICT foreign key; deleting them would fail the
        # constraint (and on MySQL leave the command blocked on metadata locks). correlate() is
        # explicit on purpose: this is a NOT EXISTS guard whose silent failure would delete
        # still-referenced rows, so we don't rely on implicit correlation of the base table.
        base_table_pk_col = base_table.c[referenced_pk_column]
        for referencing_table, fk_column in skip_if_referenced:
            referencing = table(referencing_table, column(fk_column))
            conditions.append(
                ~select(literal(1))
                .select_from(referencing)
                .where(referencing.c[fk_column] == base_table_pk_col)
                .correlate(base_table)
                .exists()
            )

    if (dag_ids or exclude_dag_ids) and dag_id_column is not None:
        base_table_dag_id_col = base_table.c[dag_id_column.name]

        if dag_ids:
            conditions.append(base_table_dag_id_col.in_(dag_ids))
        if exclude_dag_ids:
            # A NULL dag id belongs to no Dag, so it is not one of the excluded Dags' rows and stays
            # eligible. NOT IN alone would yield NULL for it and silently retain it forever -- which
            # is every `job` row, since core never sets Job.dag_id.
            conditions.append(
                or_(base_table_dag_id_col.is_(None), base_table_dag_id_col.not_in(exclude_dag_ids))
            )
    elif (dag_ids or exclude_dag_ids) and dag_id_scope is not None:
        fk_col = base_table.c[dag_id_scope.fk_column]
        referenced = table(
            dag_id_scope.referenced_table,
            column(dag_id_scope.referenced_pk_column),
            column(dag_id_scope.referenced_dag_id_column),
        )

        def _rows_for(target_dag_ids: list[str]):
            return select(referenced.c[dag_id_scope.referenced_pk_column]).where(
                referenced.c[dag_id_scope.referenced_dag_id_column].in_(target_dag_ids)
            )

        if dag_ids:
            conditions.append(fk_col.in_(_rows_for(dag_ids)))
        if exclude_dag_ids:
            # NULL-safe for the same reason as the direct-column branch above.
            conditions.append(or_(fk_col.is_(None), fk_col.not_in(_rows_for(exclude_dag_ids))))

    if keep_last:
        if keep_last_column is None:
            keep_last_column = recency_column
        max_date_col_name = "max_date_per_group"
        group_by_columns: list[Any] = [column(x) for x in keep_last_group_by]
        subquery = _subquery_keep_last(
            keep_last_column=keep_last_column,
            fallback_column=_build_unstarted_dag_run_recency(orm_model)
            if orm_model.name == "dag_run"
            else None,
            keep_last_filters=keep_last_filters,
            group_by_columns=group_by_columns,
            max_date_colname=max_date_col_name,
        )
        is_latest_date = (
            base_table.c[keep_last_column.name] == column(max_date_col_name)
            if base_fallback_col is None
            else or_(
                base_table_recency_col == subquery.c.max_primary_per_group,
                and_(
                    subquery.c.max_primary_per_group.is_(None),
                    base_table_recency_col.is_(None),
                    base_fallback_col == subquery.c[max_date_col_name],
                ),
            )
        )
        query = query.outerjoin(
            subquery,
            and_(
                *[base_table.c[x] == subquery.c[x] for x in keep_last_group_by],
                is_latest_date,
            ),
        )
        conditions.append(column(max_date_col_name).is_(None))
    query = query.where(and_(*conditions))
    return query


def _cleanup_table(
    *,
    orm_model,
    recency_column,
    keep_last,
    keep_last_filters,
    keep_last_group_by,
    clean_before_timestamp: DateTime,
    keep_last_column=None,
    dag_id_column=None,
    dag_id_scope: _IndirectDagScope | None = None,
    dag_ids=None,
    exclude_dag_ids=None,
    dry_run: bool = True,
    verbose: bool = False,
    skip_archive: bool = False,
    session: Session,
    batch_size: int | None = None,
    extra_filters: list[Any] | None = None,
    skip_if_referenced: list[tuple[str, str]] | None = None,
    referenced_pk_column: str = "id",
    **kwargs,
) -> None:
    print()
    if dry_run:
        print(f"Performing dry run for table {orm_model.name}")
    query = _build_query(
        orm_model=orm_model,
        recency_column=recency_column,
        dag_id_column=dag_id_column,
        dag_id_scope=dag_id_scope,
        dag_ids=dag_ids,
        exclude_dag_ids=exclude_dag_ids,
        keep_last=keep_last,
        keep_last_column=keep_last_column,
        keep_last_filters=keep_last_filters,
        keep_last_group_by=keep_last_group_by,
        clean_before_timestamp=clean_before_timestamp,
        extra_filters=extra_filters,
        skip_if_referenced=skip_if_referenced,
        referenced_pk_column=referenced_pk_column,
        session=session,
    )
    logger.debug("old rows query:\n%s", query.selectable.compile())
    print(f"Checking table {orm_model.name}")
    num_rows = _check_for_rows(
        session=session,
        query=query,
        table_name=_format_table_name(orm_model.schema, orm_model.name),
        print_rows=False,
    )

    if num_rows and not dry_run:
        if orm_model.name == "xcom_v2":
            legacy_query = _shadowed_legacy_xcom_query(query)
            _do_delete(
                query=legacy_query,
                orm_model=config_dict["xcom_v1"].orm_model,
                skip_archive=skip_archive,
                session=session,
                batch_size=batch_size,
            )
        _do_delete(
            query=query,
            orm_model=orm_model,
            skip_archive=skip_archive,
            session=session,
            batch_size=batch_size,
            skip_if_referenced=skip_if_referenced,
            referenced_pk_column=referenced_pk_column,
        )

    session.commit()


def _shadowed_legacy_xcom_query(v2_query: Select) -> Select:
    legacy = aliased(config_dict["xcom_v1"].orm_model, name=_BASE_TABLE_ALIAS)
    owner = table(
        "legacy_task_data_owner",
        column("dag_id"),
        column("task_id"),
        column("run_id"),
        column("map_index"),
        column("task_instance_id"),
    )
    selected_v2 = v2_query.subquery("selected_v2")
    coordinates = ("dag_id", "task_id", "run_id", "map_index")
    shadowed = (
        select(literal(1))
        .select_from(
            owner.join(
                selected_v2,
                owner.c.task_instance_id == literal_column("selected_v2.task_instance_id"),
            )
        )
        .where(
            *(literal_column(f"{_BASE_TABLE_ALIAS}.{name}") == owner.c[name] for name in coordinates),
            literal_column(f"{_BASE_TABLE_ALIAS}.key") == literal_column("selected_v2.key"),
        )
        .correlate(legacy)
        .exists()
    )
    return select(text(f"{_BASE_TABLE_ALIAS}.*")).select_from(legacy).where(shadowed)


def _confirm_delete(
    *,
    date: DateTime,
    tables: list[str],
    dag_ids: list[str] | None = None,
    exclude_dag_ids: list[str] | None = None,
    asset_ids: list[int] | None = None,
) -> None:
    for_tables = f" for tables {tables!r}" if tables else ""
    for_dags = f" for the following dags: {dag_ids!r}" if dag_ids else ""
    excluding_dags = f" excluding the following dags: {exclude_dag_ids!r}" if exclude_dag_ids else ""
    for_assets = f" for asset IDs {asset_ids!r}" if asset_ids is not None else ""
    question = (
        f"You have requested that we purge all data prior to "
        f"{date}{for_tables}{for_dags}{excluding_dags}{for_assets}.\n"
        f"This is irreversible.  Consider backing up the tables first and / or doing a dry run "
        f"with option --dry-run.\n"
        f"Enter 'delete rows' (without quotes) to proceed."
    )
    print(question)
    answer = input().strip()
    if answer != "delete rows":
        raise SystemExit("User did not confirm; exiting.")


def _confirm_drop_archives(*, tables: list[str]) -> None:
    # if length of tables is greater than 3, show the total count
    if len(tables) > 3:
        text_ = f"{len(tables)} archived tables prefixed with {ARCHIVE_TABLE_PREFIX}"
    else:
        text_ = f"the following archived tables: {', '.join(tables)}"
    question = (
        f"You have requested that we drop {text_}.\n"
        f"This is irreversible. Consider backing up the tables first.\n"
    )
    print(question)
    if len(tables) > 3:
        show_tables = ask_yesno("Show tables that will be dropped? (y/n): ")
        if show_tables:
            for table_name in tables:
                print(f"  {table_name}")
            print("\n")
    answer = input("Enter 'drop archived tables' (without quotes) to proceed.\n").strip()
    if answer != "drop archived tables":
        raise SystemExit("User did not confirm; exiting.")


def _print_config(*, configs: dict[str, _TableConfig]) -> None:
    data = [x.readable_config for x in configs.values()]
    AirflowConsole().print_as_table(data=data)


@contextmanager
def _suppress_with_logging(table: str, session: Session) -> Generator[SimpleNamespace, None, None]:
    """
    Suppress per-table cleanup errors, log them, and expose failure state to the caller.

    Yields a :class:`~types.SimpleNamespace` with a single attribute ``failed`` (bool).
    When an :class:`~sqlalchemy.exc.OperationalError` or
    :class:`~sqlalchemy.exc.ProgrammingError` is raised inside the ``with`` block the
    exception is swallowed, ``ctx.failed`` is set to ``True``, a WARNING is emitted for
    the table, and the session is rolled back.  The caller can inspect ``ctx.failed``
    after the block to decide whether to surface the error upstream.
    """
    ctx = SimpleNamespace(failed=False)
    try:
        yield ctx
    except (OperationalError, ProgrammingError):
        ctx.failed = True
        logger.warning("Encountered error when attempting to clean table '%s'. ", table)
        logger.debug("Traceback for table '%s'", table, exc_info=True)
        if session.is_active:
            logger.debug("Rolling back transaction")
            session.rollback()


def _effective_table_names(*, table_names: list[str] | None) -> tuple[list[str], dict[str, _TableConfig]]:
    desired_table_names = set(table_names or config_dict)
    desired_table_names = {
        expanded for name in desired_table_names for expanded in _LEGACY_TABLE_ALIASES.get(name, (name,))
    }

    outliers = desired_table_names - (config_dict.keys() | {"task_instance_history"})
    if outliers:
        logger.warning(
            "The following table(s) are not valid choices and will be skipped: %s",
            sorted(outliers),
        )
    desired_table_names = desired_table_names - outliers

    visited: set[str] = set()
    effective_table_names: list[str] = []

    def collect_deps(table: str):
        if table in visited:
            return
        visited.add(table)
        config = _HISTORY_CONFIG if table == "task_instance_history" else config_dict[table]
        for dep in config.dependent_tables or []:
            collect_deps(dep)
        effective_table_names.append(table)

    for table_name in desired_table_names:
        collect_deps(table_name)

    effective_config_dict = {
        n: _HISTORY_CONFIG if n == "task_instance_history" else config_dict[n] for n in effective_table_names
    }

    if not effective_config_dict:
        raise SystemExit("No tables selected for db cleanup. Please choose valid table names.")

    return effective_table_names, effective_config_dict


def _get_archived_table_names(table_names: list[str] | None, session: Session) -> list[str]:
    inspector = inspect(session.bind)
    _, effective_config_dict = _effective_table_names(table_names=table_names)
    schemas = {config.schema_name for config in effective_config_dict.values()}
    archive_sources = {
        config.bare_table_name
        for name, config in effective_config_dict.items()
        if name != "task_instance_history"
    }
    if "xcom_v2" in archive_sources:
        archive_sources.add("xcom_v1")
    if "xcom_v1" in archive_sources or "xcom_v2" in archive_sources:
        archive_sources.add("xcom")
    if "task_instance_history" in effective_config_dict or "task_instance" in archive_sources:
        archive_sources.add("task_instance_history")
    if archive_sources & {"task_instance", "dag_run"}:
        archive_sources.update(_ATTEMPT_ARCHIVE_TABLES)

    archived_table_names: list[str] = []
    for schema in schemas:
        db_table_names = [
            name
            for name in (inspector.get_table_names(schema=schema) if inspector else [])
            if name.startswith(ARCHIVE_TABLE_PREFIX)
            or (schema is None and name in ARCHIVED_TABLES_FROM_DB_MIGRATIONS)
        ]
        # Further filter to tables belonging to one of the effective configs
        archived_table_names.extend(
            _format_table_name(schema, name)
            for name in db_table_names
            if (
                any(f"__{source}__" in name for source in archive_sources)
                or (schema is None and name in ARCHIVED_TABLES_FROM_DB_MIGRATIONS)
            )
        )
    return archived_table_names


@provide_session
def run_cleanup(
    *,
    clean_before_timestamp: DateTime,
    table_names: list[str] | None = None,
    dag_ids: list[str] | None = None,
    exclude_dag_ids: list[str] | None = None,
    asset_ids: list[int] | None = None,
    dry_run: bool = False,
    verbose: bool = False,
    confirm: bool = True,
    skip_archive: bool = False,
    session: Session = NEW_SESSION,
    batch_size: int | None = None,
    error_on_cleanup_failure: bool = False,
) -> None:
    """
    Purges old records in airflow metadata database.

    The last non-externally-triggered dag run will always be kept in order to ensure
    continuity of scheduled dag runs.

    Where there are foreign key relationships, deletes will cascade, so that for
    example if you clean up old dag runs, the associated task instances will
    be deleted.

    :param clean_before_timestamp: The timestamp before which data should be purged
    :param table_names: Optional. List of table names to perform maintenance on.  If list not provided,
        will perform maintenance on all tables.
    :param dag_ids: Optional. List of dag ids to perform maintenance on.  If list not provided,
        will perform maintenance on all dags.
    :param exclude_dag_ids: Optional. List of dag ids to exclude from maintenance.
    :param asset_ids: Optional. Only clean events for these asset IDs. Requires table_names=["asset_event"].
        An empty list selects no events.
    :param dry_run: If true, print rows meeting deletion criteria
    :param verbose: If true, may provide more detailed output.
    :param confirm: Require user input to confirm before processing deletions.
    :param skip_archive: Set to True if you don't want the purged rows preserved in an archive table.
    :param session: Session representing connection to the metadata database.
    :param batch_size: Maximum number of rows to delete or archive in a single transaction.
    :param error_on_cleanup_failure: If True, raise a RuntimeError after processing all tables
        if any per-table cleanup encountered an error. By default errors are suppressed, a warning
        summary is logged, and the command exits 0 even if some tables were not cleaned.
    """
    if asset_ids is not None and set(table_names or []) != {"asset_event"}:
        raise SystemExit("--asset-ids requires explicitly selecting only --tables asset_event.")

    clean_before_timestamp = timezone.coerce_datetime(clean_before_timestamp)

    # Get all tables to clean (root + dependents)
    effective_table_names, effective_config_dict = _effective_table_names(table_names=table_names)
    if asset_ids is not None:
        asset_config = effective_config_dict["asset_event"]
        effective_config_dict["asset_event"] = dataclasses.replace(
            asset_config,
            extra_columns=[*(asset_config.extra_columns or []), "asset_id"],
            extra_filters=[
                *(asset_config.extra_filters or []),
                literal_column(f"{_BASE_TABLE_ALIAS}.asset_id").in_(asset_ids),
            ],
        )
    if dry_run:
        print("Performing dry run for db cleanup.")
        if asset_ids is not None:
            print(f"Restricting cleanup to asset IDs {asset_ids!r}.")
        print(
            f"Data prior to {clean_before_timestamp} would be purged "
            f"from tables {effective_table_names} with the following config:\n"
        )
        _print_config(configs=effective_config_dict)
    if not dry_run and confirm:
        _confirm_delete(
            date=clean_before_timestamp,
            tables=sorted(effective_table_names),
            dag_ids=dag_ids,
            exclude_dag_ids=exclude_dag_ids,
            asset_ids=asset_ids,
        )
    existing_tables: set[str] = {
        table
        for schema in {config.schema_name for config in effective_config_dict.values()}
        for table in reflect_tables(tables=None, session=session, schema=schema).tables
    }
    failed_tables: list[str] = []
    for table_name, table_config in effective_config_dict.items():
        physical_name = _format_table_name(table_config.schema_name, table_config.bare_table_name)
        if physical_name in existing_tables:
            with _suppress_with_logging(table_name, session) as ctx:
                _cleanup_table(
                    clean_before_timestamp=clean_before_timestamp,
                    dag_ids=dag_ids,
                    exclude_dag_ids=exclude_dag_ids,
                    dry_run=dry_run,
                    verbose=verbose,
                    **table_config.__dict__,
                    skip_archive=skip_archive,
                    session=session,
                    batch_size=batch_size,
                )
            if ctx.failed:
                failed_tables.append(table_name)
        else:
            logger.warning("Table %s not found.  Skipping.", table_name)

    if failed_tables:
        if error_on_cleanup_failure:
            raise RuntimeError(
                f"airflow db clean encountered errors on the following tables and did not clean them: "
                f"{failed_tables}. Check the logs above for details."
            )
        logger.warning(
            "The following tables were not cleaned due to errors: %s. Check the logs above for details.",
            failed_tables,
        )


@provide_session
def export_archived_records(
    export_format: str,
    output_path: str,
    table_names: list[str] | None = None,
    drop_archives: bool = False,
    needs_confirm: bool = True,
    *,
    session: Session = NEW_SESSION,
) -> None:
    """Export archived data to the given output path in the given format."""
    archived_table_names = _get_archived_table_names(table_names, session)
    # If user chose to drop archives, check there are archive tables that exists
    # before asking for confirmation
    if drop_archives and archived_table_names and needs_confirm:
        _confirm_drop_archives(tables=sorted(archived_table_names))
    export_count = 0
    dropped_count = 0
    for table_name in archived_table_names:
        logger.info("Exporting table %s", table_name)
        _dump_table_to_file(
            target_table=table_name,
            file_path=os.path.join(output_path, f"{table_name}.{export_format}"),
            export_format=export_format,
            session=session,
        )
        export_count += 1
        if drop_archives:
            logger.info("Dropping archived table %s", table_name)
            session.execute(text(f"DROP TABLE {table_name}"))
            dropped_count += 1
    logger.info("Total exported tables: %s, Total dropped tables: %s", export_count, dropped_count)


@provide_session
def drop_archived_tables(
    table_names: list[str] | None, needs_confirm: bool, *, session: Session = NEW_SESSION
) -> None:
    """Drop archived tables."""
    archived_table_names = _get_archived_table_names(table_names, session)
    if needs_confirm and archived_table_names:
        _confirm_drop_archives(tables=sorted(archived_table_names))
    dropped_count = 0
    for table_name in archived_table_names:
        logger.info("Dropping archived table %s", table_name)
        session.execute(text(f"DROP TABLE {table_name}"))
        dropped_count += 1
    logger.info("Total dropped tables: %s", dropped_count)
