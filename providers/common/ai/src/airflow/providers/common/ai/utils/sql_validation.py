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
SQL safety validation for LLM-generated queries.

Uses an allowlist approach: only explicitly permitted statement types pass.
This is safer than a denylist because new/unexpected statement types
(INSERT, UPDATE, MERGE, TRUNCATE, COPY, etc.) are blocked by default.
"""

from __future__ import annotations

import itertools
import string
from collections import Counter
from collections.abc import Callable, Collection, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, NamedTuple

import sqlglot
from sqlglot import exp
from sqlglot.dialects import Dialects
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import ErrorLevel, TokenError
from sqlglot.tokens import Token, TokenType

if TYPE_CHECKING:
    from collections.abc import Iterable

# Dialect names sqlglot recognizes. Used to drop unknown dialect names so a bad
# value never breaks parsing (sqlglot raises on an unknown dialect).
_KNOWN_SQLGLOT_DIALECTS: frozenset[str] = frozenset(d.value for d in Dialects)

# SQLAlchemy ``dialect_name`` → sqlglot dialect mapping for names that differ.
_SQLALCHEMY_TO_SQLGLOT_DIALECT: dict[str, str] = {
    "postgresql": "postgres",
    "mssql": "tsql",
}


def resolve_sqlglot_dialect(dialect_name: str | None) -> str | None:
    """
    Normalize a SQLAlchemy dialect name to a sqlglot dialect.

    Returns ``None`` (dialect-agnostic parsing) for empty, non-string, or
    unknown inputs, so a bad dialect value never breaks SQL validation.

    :param dialect_name: A SQLAlchemy ``dialect_name`` (e.g. ``"postgresql"``).
    :return: The matching sqlglot dialect (e.g. ``"postgres"``), or ``None``.
    """
    if not isinstance(dialect_name, str) or not dialect_name:
        return None
    mapped = _SQLALCHEMY_TO_SQLGLOT_DIALECT.get(dialect_name, dialect_name)
    return mapped if mapped in _KNOWN_SQLGLOT_DIALECTS else None


# Allowlist: only these top-level statement types pass validation by default.
# - Select: plain queries and CTE-wrapped queries (WITH ... AS ... SELECT is parsed
#   as Select with a `with` clause property — still a Select node at the top level)
# - Union/Intersect/Except: set operations on SELECT results
DEFAULT_ALLOWED_TYPES: tuple[type[exp.Expr], ...] = (
    exp.Select,
    exp.Union,
    exp.Intersect,
    exp.Except,
)

# Snowflake ``LIST``/``LS @stage``; sqlglot >= 30.22 only (older releases mis-parse it as exp.Alias).
_LIST_STAGE: type[exp.Expr] | None = getattr(exp, "ListStage", None)

# Read-only metadata statements that introspect the schema without touching data:
# - Describe: DESCRIBE / DESC <table> (and EXPLAIN on some dialects)
# - Show: SHOW TABLES / SHOW COLUMNS / SHOW DATABASES, etc.
# Opt-in via ``allow_read_only_metadata=True``. SHOW only parses to ``exp.Show``
# when a dialect that supports it is passed (e.g. snowflake, mysql); without a
# dialect sqlglot falls back to ``exp.Command``, which stays blocked.
READ_ONLY_METADATA_TYPES: tuple[type[exp.Expr], ...] = (
    exp.Describe,
    exp.Show,
)

# Denylist: expression types that mutate data or schema when found anywhere in the AST.
# This catches data-modifying CTEs (e.g. WITH del AS (DELETE …) SELECT …),
# SELECT INTO, DDL or DML wrapped behind DESCRIBE/EXPLAIN (e.g. DESCRIBE DROP TABLE …),
# and other constructs that bypass top-level type checks.
# Note: exp.Command is sqlglot's fallback for any syntax it doesn't recognize.
# Including it makes the denylist fail-closed (safer), but may block legitimate
# vendor-specific SQL that sqlglot can't parse. Callers who need such syntax can
# add exp.Command to a custom allowed_types, which also turns the deep scan off.
_DATA_MODIFYING_NODES: tuple[type[exp.Expr], ...] = (
    exp.Insert,
    exp.Update,
    exp.Delete,
    exp.Merge,
    exp.Into,
    exp.Command,
    # DDL — newly reachable through the DESCRIBE/SHOW allowlist, so deny it here too.
    exp.Create,
    exp.Drop,
    exp.Alter,
    exp.TruncateTable,
)

# T-SQL table hints (``FROM t WITH (...)``) that a read may carry: they pick an index, a
# lock granularity, or a weaker isolation level for one table. Every other hint --
# UPDLOCK, XLOCK, HOLDLOCK, TABLOCK, TABLOCKX, SERIALIZABLE, REPEATABLEREAD, or one
# sqlglot does not model -- takes or holds locks a plain read does not, so read-only
# mode rejects it.
_READ_TABLE_HINTS: frozenset[str] = frozenset(
    {
        "forcescan",
        "forceseek",
        "index",
        "noexpand",
        "nolock",
        "nowait",
        "paglock",
        "readcommitted",
        "readcommittedlock",
        "readpast",
        "readuncommitted",
        "rowlock",
        "snapshot",
    }
)

# T-SQL locking hints that SQL Server still accepts in the legacy form without ``WITH``:
# ``FROM t HOLDLOCK`` and ``FROM t (HOLDLOCK)``. sqlglot parses the first as a table alias
# and the second as a call of a table function, so neither reaches ``exp.WithTableHint``.
_LEGACY_LOCKING_TABLE_HINTS: frozenset[str] = frozenset(
    {
        "holdlock",
        "repeatableread",
        "serializable",
        "tablock",
        "tablockx",
        "updlock",
        "xlock",
    }
)

# Functions that read files or other servers, change session or server state, take
# locks, or sleep although they are called from a SELECT. Read-only mode rejects them
# for the dialect they are listed under only: the same name can be an ordinary builtin
# or a user function on another engine (``glob`` on SQLite), and no list is applied
# when the dialect is unknown. Within its dialect a name is refused whatever schema
# qualifies it, because extensions (``dblink``, adminpack) install into any schema; a
# user function that shares a listed name is refused too. This is a second layer under
# a read-only database role, not a replacement for one: a list of names cannot be
# complete.
_DIALECT_REJECTED_FUNCTIONS: dict[str, frozenset[str]] = {
    "postgres": frozenset(
        {
            "dblink",
            "dblink_connect",
            "dblink_connect_u",
            "dblink_exec",
            "dblink_open",
            "dblink_send_query",
            "lo_creat",
            "lo_create",
            "lo_export",
            "lo_from_bytea",
            "lo_import",
            "lo_put",
            "lo_truncate",
            "lo_truncate64",
            "lo_unlink",
            "lowrite",
            "nextval",
            "pg_advisory_lock",
            "pg_advisory_lock_shared",
            "pg_advisory_unlock",
            "pg_advisory_unlock_all",
            "pg_advisory_unlock_shared",
            "pg_advisory_xact_lock",
            "pg_advisory_xact_lock_shared",
            "pg_cancel_backend",
            "pg_backup_start",
            "pg_backup_stop",
            "pg_clear_attribute_stats",
            "pg_clear_relation_stats",
            "pg_copy_logical_replication_slot",
            "pg_copy_physical_replication_slot",
            "pg_create_logical_replication_slot",
            "pg_create_physical_replication_slot",
            "pg_create_restore_point",
            "pg_drop_replication_slot",
            "pg_file_rename",
            "pg_file_unlink",
            "pg_file_sync",
            "pg_file_write",
            "pg_import_system_collations",
            "pg_log_backend_memory_contexts",
            "pg_log_standby_snapshot",
            "pg_logdir_ls",
            "pg_logical_emit_message",
            "pg_logical_slot_get_binary_changes",
            "pg_logical_slot_get_changes",
            "pg_logical_slot_peek_binary_changes",
            "pg_logical_slot_peek_changes",
            "pg_ls_archive_statusdir",
            "pg_ls_dir",
            "pg_ls_logdir",
            "pg_ls_logicalmapdir",
            "pg_ls_logicalsnapdir",
            "pg_ls_replslotdir",
            "pg_ls_tmpdir",
            "pg_ls_waldir",
            "pg_notify",
            "pg_promote",
            "pg_read_binary_file",
            "pg_read_file",
            "pg_reload_conf",
            "pg_replication_origin_advance",
            "pg_replication_origin_create",
            "pg_replication_origin_drop",
            "pg_replication_origin_session_reset",
            "pg_replication_origin_session_setup",
            "pg_replication_origin_xact_reset",
            "pg_replication_origin_xact_setup",
            "pg_replication_slot_advance",
            "pg_restore_attribute_stats",
            "pg_restore_relation_stats",
            "pg_rotate_logfile",
            "pg_sleep",
            "pg_sleep_for",
            "pg_sleep_until",
            "pg_start_backup",
            "pg_stat_file",
            "pg_stat_reset",
            "pg_stat_reset_backend_stats",
            "pg_stat_reset_replication_slot",
            "pg_stat_reset_shared",
            "pg_stat_reset_single_function_counters",
            "pg_stat_reset_single_table_counters",
            "pg_stat_reset_slru",
            "pg_stat_reset_subscription_stats",
            "pg_stop_backup",
            "pg_switch_wal",
            "pg_switch_xlog",
            "pg_sync_replication_slots",
            "pg_terminate_backend",
            "pg_try_advisory_lock",
            "pg_try_advisory_lock_shared",
            "pg_try_advisory_xact_lock",
            "pg_try_advisory_xact_lock_shared",
            "pg_wal_replay_pause",
            "pg_wal_replay_resume",
            "pg_xlog_replay_pause",
            "pg_xlog_replay_resume",
            "query_to_xml",
            "query_to_xml_and_xmlschema",
            "query_to_xmlschema",
            "set_config",
            "setval",
            "ts_rewrite",
            "ts_stat",
        }
    ),
    "mysql": frozenset(
        {
            "benchmark",
            "get_lock",
            "load_file",
            "master_pos_wait",
            "release_all_locks",
            "release_lock",
            "sleep",
            "source_pos_wait",
            "wait_for_executed_gtid_set",
        }
    ),
    "duckdb": frozenset(
        {
            "delta_scan",
            "getenv",
            "glob",
            "iceberg_metadata",
            "iceberg_scan",
            "iceberg_snapshots",
            "json_execute_serialized_sql",
            "mysql_execute",
            "mysql_query",
            "parquet_bloom_probe",
            "parquet_file_metadata",
            "parquet_full_metadata",
            "parquet_kv_metadata",
            "parquet_metadata",
            "parquet_page_index",
            "parquet_scan",
            "parquet_schema",
            "postgres_execute",
            "postgres_query",
            "postgres_scan",
            "postgres_scan_pushdown",
            "query",
            "query_table",
            "read_blob",
            "read_csv",
            "read_csv_auto",
            "read_duckdb",
            "read_json",
            "read_json_auto",
            "read_json_objects",
            "read_json_objects_auto",
            "read_ndjson",
            "read_ndjson_auto",
            "read_ndjson_objects",
            "read_parquet",
            "read_single_csv_file",
            "read_single_json_file",
            "read_single_parquet_file",
            "read_text",
            "read_xlsx",
            "sleep_ms",
            "sniff_csv",
            "sqlite_attach",
            "sqlite_scan",
            "st_read",
        }
    ),
    "sqlite": frozenset({"edit", "fsdir", "load_extension", "readfile", "writefile"}),
    "tsql": frozenset({"opendatasource", "openquery", "openrowset"}),
    "snowflake": frozenset(
        {
            "system$abort_session",
            "system$abort_transaction",
            "system$cancel_all_queries",
            "system$cancel_query",
            "system$wait",
        }
    ),
    "clickhouse": frozenset(
        {
            "azureblobstorage",
            "cluster",
            "clusterallreplicas",
            "executable",
            "file",
            "gcs",
            "hdfs",
            "jdbc",
            "mongodb",
            "mysql",
            "odbc",
            "postgresql",
            "redis",
            "remote",
            "remotesecure",
            "s3",
            "s3cluster",
            "sleep",
            "sleepeachrow",
            "sqlite",
            "url",
            "urlcluster",
        }
    ),
    # Oracle reaches these through packages (below); httpuritype is an object type
    # whose constructor fetches a URL.
    "oracle": frozenset({"httpuritype"}),
}

# Package-qualified calls rejected per dialect (``dbms_lock.sleep(1)``,
# ``sys.dbms_lock.sleep(1)``): package name -> the rejected members, or ``None`` for
# every member of the package. Matched on the package and member names, whatever
# schema owns the package.
_DIALECT_REJECTED_PACKAGES: dict[str, dict[str, frozenset[str] | None]] = {
    "oracle": {
        "dbms_java": None,
        "dbms_lock": frozenset({"sleep"}),
        "dbms_pipe": None,
        "dbms_scheduler": None,
        "dbms_session": frozenset({"sleep"}),
        "dbms_xmlgen": None,
        "utl_file": None,
        "utl_http": None,
        "utl_inaddr": None,
        "utl_smtp": None,
        "utl_tcp": None,
    },
}

# Name endings that make a double-quoted DuckDB table name read as a file path
# (``FROM "data.csv"``). A compression suffix counts on its own, which also covers a
# data extension followed by one (``data.csv.gz``).
_FILE_NAME_EXTENSIONS: tuple[str, ...] = (
    ".csv",
    ".tsv",
    ".txt",
    ".json",
    ".jsonl",
    ".ndjson",
    ".parquet",
    ".arrow",
    ".avro",
    ".xlsx",
    ".xls",
    ".db",
    ".duckdb",
    ".sqlite",
)
_COMPRESSION_EXTENSIONS: tuple[str, ...] = (".gz", ".zst", ".bz2", ".xz", ".zip")
# Characters that make a quoted DuckDB table name a path, URL or glob pattern.
_FILE_NAME_MARKERS: tuple[str, ...] = ("/", "\\", "://", "*", "?", "[")


class SQLSafetyError(Exception):
    """Generated SQL failed safety validation."""


def parse_sql(
    sql: str,
    *,
    dialect: str | None = None,
    allow_multiple_statements: bool = False,
) -> list[exp.Expr]:
    """
    Parse SQL into statements, enforcing the empty- and multi-statement guards only.

    Shared by :func:`validate_sql` (which then applies statement-type checks) and by
    callers that need the parsed AST for their own analysis -- e.g. table-reference
    extraction for ``allowed_tables`` enforcement -- without the read-only allow-list.

    :param sql: SQL string to parse.
    :param dialect: SQL dialect for parsing (``postgres``, ``mysql``, etc.).
    :param allow_multiple_statements: Whether to allow multiple semicolon-separated
        statements. Default ``False`` -- multi-statement input can hide a dangerous
        operation after a benign one.
    :return: List of parsed sqlglot Expression objects (never empty).
    :raises SQLSafetyError: If the SQL is empty, cannot be parsed, or contains multiple
        statements when not permitted.
    """
    if not sql or not sql.strip():
        raise SQLSafetyError("Empty SQL input.")

    try:
        statements = sqlglot.parse(sql, dialect=dialect, error_level=ErrorLevel.RAISE)
    except sqlglot.errors.SqlglotError as e:
        raise SQLSafetyError(f"SQL parse error: {e}") from e

    # sqlglot.parse can return [None] for empty input
    parsed = [s for s in statements if s is not None]
    if not parsed:
        raise SQLSafetyError("Empty SQL input.")

    if not allow_multiple_statements and len(parsed) > 1:
        raise SQLSafetyError(
            f"Multiple statements detected ({len(parsed)}). Only single statements are allowed by default."
        )
    return parsed


class TableScan(NamedTuple):
    """Result of :func:`collect_table_references`."""

    #: ``(catalog, schema, table)`` for every real base table referenced anywhere in
    #: the AST. ``catalog`` and ``schema`` are ``""`` when the reference omits them.
    #: In-scope CTE references are excluded. Catalog is reported so the caller can
    #: reject cross-database references (``otherdb.public.orders``) that a
    #: ``schema.table`` allow-list cannot describe.
    tables: list[tuple[str, str, str]]
    #: Human-readable descriptions of constructs that cannot be checked against an
    #: allow-list and so must be rejected while one is active: table-valued functions
    #: (``dblink``), ``TABLE('name')`` row sources, ``SHOW``, dynamic SQL
    #: (``EXEC``/``Command``), inline comments (a parser-vs-engine differential), the
    #: ``TABLE <name>`` shorthand, a quoted identifier (case-sensitive on the engine but
    #: matched case-insensitively here), ``COPY`` (file/program I/O), and any function
    #: sqlglot cannot type (``exp.Anonymous``) that is not in ``allowed_functions`` -- the
    #: channel through which ``pg_read_file`` / ``query_to_xml`` / scalar ``dblink`` reach
    #: data with no table node. Empty when every construct is verifiable.
    unverifiable_sources: list[str]
    #: Maps a name in ``tables`` (no catalog or schema, unquoted) to the unquoted CTEs in scope
    #: whose name differs from it only in case, sorted. Only for error messages: it must not
    #: affect what is allowed.
    near_miss_ctes: Mapping[str, tuple[str, ...]]


# Starts the unverifiable_sources entry for a quoted table reference.
_QUOTED_IDENTIFIER_SOURCE = "a quoted identifier"

_DML_TYPES: tuple[type[exp.Expr], ...] = (exp.Insert, exp.Update, exp.Delete, exp.Merge)

# Table generators accepted under LATERAL / APPLY only for the dialects that have them: elsewhere
# the same name can be a user function that reads other tables. Keyed by function name; the value
# is the sqlglot class name (releases without it parse the call as exp.Anonymous) and the dialects.
_DIALECT_GENERATORS: dict[str, tuple[str, frozenset[str]]] = {
    "split_to_table": ("SplitToTable", frozenset({"snowflake"})),
    "strtok_split_to_table": ("StrtokSplitToTable", frozenset({"snowflake"})),
    "stack": ("Stack", frozenset({"databricks", "hive", "spark", "spark2"})),
}

# Sources under LATERAL / APPLY that can be checked: a subquery (its tables are scanned) and
# column generators (UNNEST, EXPLODE/FLATTEN, INLINE, OPENJSON) that only expand their
# arguments, which the scans still walk.
_CHECKABLE_LATERAL_SOURCES: tuple[type[exp.Expr], ...] = (
    exp.Subquery,
    exp.Unnest,
    exp.Explode,
    exp.Inline,
    exp.OpenJSON,
)


def _same_identifier(a: exp.Identifier, b: exp.Identifier) -> bool:
    """
    Compare two identifiers exactly, without folding case.

    A quoted name is distinct from an unquoted one. Unquoted names are not folded either: an
    engine such as MySQL on Linux (``lower_case_table_names=0``) compares CTE names
    case-sensitively and reads the real table for ``customers`` after ``WITH CUSTOMERS``. Used to
    decide whether a table reference names a CTE: being *stricter* here is safe -- a near-miss
    falls through to the allow-list check and to narrowing.
    """
    aq, bq = bool(a.args.get("quoted")), bool(b.args.get("quoted"))
    return aq == bq and str(a.this) == str(b.this)


def _enclosing_cte(table: exp.Expr, with_: exp.With) -> exp.CTE | None:
    """Return the CTE of ``with_`` whose *definition* contains ``table`` (else ``None``)."""
    node = table.parent
    while node is not None and node is not with_.parent:
        if isinstance(node, exp.CTE) and node.parent is with_:
            return node
        node = node.parent
    return None


# The args a body can set and still count as a recursive ``UNION`` or ``UNION ALL``: its branches,
# ``DISTINCT``, a ``WITH`` on the body, and ``ORDER BY``/``LIMIT``/``OFFSET`` on the union, with which
# SQLite still reads the CTE in the last branch and DuckDB rejects the query. Any other set arg makes
# the body not count as recursive, since it was not checked against an engine: DuckDB reads the table
# of the CTE's name in the last branch of a ``UNION ALL BY NAME``.
_PLAIN_UNION_ARGS = frozenset({"this", "expression", "distinct", "with_", "order", "limit", "offset"})


def _is_in_recursive_member(table: exp.Table, cte: exp.CTE) -> bool:
    """
    Report whether ``table`` sits in the recursive member of ``cte``.

    That is the last branch of a ``UNION`` or ``UNION ALL`` body that sets no arg outside
    ``_PLAIN_UNION_ARGS`` (a plain one, so not DuckDB ``BY NAME``). Only there is a reference to
    the CTE's own name taken for the CTE. Anywhere else in the body, even with ``RECURSIVE`` -- a body
    with no plain ``UNION``, the first branch, a middle branch of three -- DuckDB reads the table of
    that name.
    """
    body = cte.this
    if not isinstance(body, exp.Union) or any(
        value is not None and value is not False and value != []
        for key, value in body.args.items()
        if key not in _PLAIN_UNION_ARGS
    ):
        return False
    member = body.expression
    return any(node is member for node in _list_ancestors(table))


def _iter_scope_cte_names(table: exp.Table, *, any_self_reference: bool = False) -> Iterator[exp.Identifier]:
    """Yield the alias of every CTE visible at the scope of ``table``; the rules are in :func:`_is_in_scope_cte`."""
    if not isinstance(table.this, exp.Identifier):
        return
    node: exp.Expr | None = table.parent
    while node is not None:
        # A WITH attaches to its owning query (Select/Union/DML) as a sibling of the
        # body, so the query -- an ancestor of the table -- holds it. Find it by type
        # rather than a fixed arg key (sqlglot has used both ``with`` and ``with_``).
        with_ = (
            next((v for v in node.args.values() if isinstance(v, exp.With)), None)
            if isinstance(node, exp.Expression)
            else None
        )
        if isinstance(with_, exp.With):
            recursive = bool(with_.args.get("recursive"))
            ctes = list(with_.expressions)
            enclosing = _enclosing_cte(table, with_)
            # If the reference sits inside CTE E's own body, only CTEs defined *before*
            # E are visible there (plus E itself in its recursive member when RECURSIVE); a
            # CTE defined after E is not yet in scope. In the main query body every CTE is visible.
            enclosing_idx = next((i for i, c in enumerate(ctes) if c is enclosing), None)
            for idx, cte in enumerate(ctes):
                if enclosing_idx is not None:
                    if idx > enclosing_idx:
                        continue
                    if idx == enclosing_idx and not (
                        recursive and (any_self_reference or _is_in_recursive_member(table, cte))
                    ):
                        continue
                alias = cte.args.get("alias")
                cte_ident = alias.this if isinstance(alias, exp.TableAlias) else None
                if isinstance(cte_ident, exp.Identifier):
                    yield cte_ident
        node = node.parent


def _is_in_scope_cte(table: exp.Table, *, any_self_reference: bool = False) -> bool:
    """
    Report whether ``table`` is a bare reference resolved by a CTE visible at its scope.

    Walks the ancestor chain (lexical scope) collecting CTE names from each enclosing
    ``WITH``. A CTE defined in a *sibling* or *inner* subquery is not an ancestor, so a
    real top-level table is never excluded by an unrelated same-named CTE
    (``SELECT * FROM secret WHERE id IN (WITH secret AS (...) SELECT ...)``). A
    non-recursive CTE is not visible inside its own definition, so
    ``WITH secret AS (SELECT * FROM secret) ...`` still reports the real ``secret``.
    CTE order matters too: inside one CTE's body only *earlier* siblings are in scope
    (forward references need ``RECURSIVE``), so ``WITH a AS (SELECT * FROM secret),
    secret AS (...) SELECT * FROM a`` still reports the real ``secret`` read by ``a``.
    With ``RECURSIVE``, a CTE is in scope inside its own body only in its recursive member
    (see :func:`_is_in_recursive_member`); ``any_self_reference`` takes it to be in scope
    anywhere in its own body.
    """
    ref = table.this
    if not isinstance(ref, exp.Identifier):
        return False
    return any(
        _same_identifier(name, ref)
        for name in _iter_scope_cte_names(table, any_self_reference=any_self_reference)
    )


def _find_write_target_ids(statement: exp.Expr) -> set[int]:
    """
    Return the ``id`` of every table node in the target of a DML ``statement``.

    A DML statement's *target* (the table written to) is always a real table -- you cannot
    INSERT/UPDATE/DELETE/MERGE into a CTE, so even a same-named CTE does not shadow it. Its
    *sources* (the SELECT/USING/subqueries) follow normal CTE scoping, so a CTE used as a source
    is not mistaken for a base table.
    """
    target = statement.args.get("this") if isinstance(statement, _DML_TYPES) else None
    return {id(t) for t in target.find_all(exp.Table)} if target is not None else set()


def _is_cte_reference(
    table: exp.Table, target_ids: Collection[int], *, any_self_reference: bool = False
) -> bool:
    """
    Report whether ``table`` reads a CTE rather than a real table.

    A bare, non-target reference may be a CTE; a qualified one or a DML target (see
    :func:`_find_write_target_ids`) never is. ``any_self_reference`` is passed on to
    :func:`_is_in_scope_cte`.
    """
    return (
        id(table) not in target_ids
        and not table.db
        and not table.catalog
        and _is_in_scope_cte(table, any_self_reference=any_self_reference)
    )


def _find_cte_spellings_in_other_case(table: exp.Table) -> list[str]:
    """
    Return the unquoted CTEs in scope whose name differs from ``table`` only in case, sorted.

    Only for error messages: it never affects what is allowed.
    """
    ref = table.this
    if not isinstance(ref, exp.Identifier) or ref.args.get("quoted"):
        return []
    folded = fold_ascii_case(str(ref.this))
    return sorted(
        {
            str(cte.this)
            for cte in _iter_scope_cte_names(table)
            if not cte.args.get("quoted")
            and str(cte.this) != str(ref.this)
            and fold_ascii_case(str(cte.this)) == folded
        }
    )


def _build_cte_case_hint(near_miss_ctes: Mapping[str, tuple[str, ...]], disallowed: Collection[str]) -> str:
    """
    Return a note for each name in ``disallowed`` that matches, up to case, a CTE in scope.

    Names are written without quotes: both are unquoted, and a quoted name cannot be checked
    against a table list. Empty when no name has such a CTE.
    """
    notes = []
    for name in sorted(set(disallowed)):
        if name in near_miss_ctes:
            spellings = " or ".join(near_miss_ctes[name])
            notes.append(
                f"Note: {name} was read as a table, not as the CTE {spellings} that is in scope, "
                f"because a CTE is matched by its exact spelling. To read the CTE, write {spellings}."
            )
    return _escape_unprintable(" ".join(notes))


def _is_dialect_generator(source: exp.Expr, dialect: str | None) -> bool:
    """Report whether ``source`` is a generator of ``_DIALECT_GENERATORS`` that ``dialect`` has."""
    for name, (class_name, dialects) in _DIALECT_GENERATORS.items():
        if dialect not in dialects:
            continue
        node = getattr(exp, class_name, None)
        if node is not None and isinstance(source, node):
            return True
        if isinstance(source, exp.Anonymous) and fold_ascii_case(source.name) == name:
            return True
    return False


def _is_function_name_quoted(function: exp.Func) -> bool:
    """Report whether the name of ``function`` was written with quotes, or cannot be shown not to be."""
    if isinstance(function, exp.Anonymous):
        return not isinstance(function.this, str)
    # A typed function does not record the quotes, but they make its span in the SQL longer.
    start, end = function.meta.get("start"), function.meta.get("end")
    return start is None or end is None or end - start + 1 != len(function.sql_name())


def _escape_unprintable(text: str) -> str:
    """Return ``text`` with line breaks and other unprintable characters escaped, so it stays on one line."""
    return "".join(char if char.isprintable() else repr(char)[1:-1] for char in text)


def _join_name_parts(parts: Iterable[str]) -> str:
    """Join ``catalog, schema, table``, dropping missing leading parts and keeping a gap as ``..``."""
    return ".".join(itertools.dropwhile(lambda part: not part, parts))


def _build_source_label(source: exp.Expr, dialect: str | None) -> str:
    """Return ``source`` as one line of SQL for a message, or its node type when sqlglot cannot render it."""
    try:
        # In the parsed dialect, so the message shows functions and quotes the way they were written.
        return _escape_unprintable(source.sql(dialect=dialect))
    # Rendering for a dialect can fail in many ways, and none of them may replace the refusal.
    except Exception:
        return type(source).__name__


def collect_table_references(
    statements: list[exp.Expr],
    allowed_functions: frozenset[str] = frozenset(),
    *,
    dialect: str | None = None,
) -> TableScan:
    """
    Walk parsed statements and report every real table they reach, scope-correctly.

    This is the AST half of ``allowed_tables`` enforcement: it returns the concrete
    base tables a query reaches (including those nested in subqueries, CTEs, JOINs, set
    operations, ``DESCRIBE``, and DML) as ``(catalog, schema, table)`` so the caller can
    check each against its allow-list, plus a list of constructs that cannot be checked
    and must therefore be rejected while an allow-list is active.

    Handled carefully (each was a confirmed bypass before it was closed):

    - **CTE references are excluded by lexical scope, not by name.** A table is treated
      as a CTE only when a ``WITH`` *enclosing that reference* defines the name (see
      :func:`_is_in_scope_cte`); a same-named CTE in a sibling/inner query no longer
      hides a real top-level table. A DML *target* is always a real table (you cannot
      write to a CTE, so a same-named CTE does not shadow it), but DML *sources* follow
      normal CTE scoping -- a CTE used as an INSERT/UPDATE source is not flagged.
    - **Catalog-qualified references are reported with their catalog**, so the caller
      rejects ``otherdb.public.orders`` instead of matching it to ``public.orders``.
    - **An unrecognized function, ``TABLE(...)`` or ``IN <name>`` does not end the scan**, so a
      caller that only logs can still name the tables the statement reaches.
    - **Unverifiable constructs are listed, not silently dropped:** nameless
      table-valued functions (``dblink``), including one under ``LATERAL``,
      ``TABLE('name')`` row sources
      (``exp.TableFromRows``), ``SHOW``, dynamic SQL (``EXEC``/``Command``), the
      ``TABLE <name>`` shorthand (which sqlglot parses incorrectly, leaking the
      ``TABLE`` keyword as a column), ``x IN <name>`` (a table on SQLite and ClickHouse, parsed as
      a column), a **quoted identifier** (case-sensitive on the engine but
      matched case-insensitively here, so ``"Orders"`` could otherwise reach a table
      distinct from the allow-listed ``orders``), **any inline comment** --
      comments are where parser-vs-engine differentials hide (MySQL executable
      ``/*! ... */``, ``--`` not followed by whitespace, ``#``) -- and **COPY**
      (file/program I/O whose data channel is not a table).
    - **Any function sqlglot does not recognize is rejected (fail-closed).** A function
      whose argument is a file path or a SQL string -- ``pg_read_file`` (a file),
      ``query_to_xml`` (SQL over another table), a scalar ``dblink`` (a remote database) --
      reaches data with no ``exp.Table`` node for the walk to catch. Rather than enumerate
      every such function (a denylist is unbounded, engine-specific, and fails *open* on
      anything missed), this rejects every unrecognized function: sqlglot models these as
      ``exp.Anonymous``, while ordinary builtins (``count``, ``lower``) parse to typed
      ``exp.Func`` subclasses. Legitimate builtins sqlglot does not type
      (``json_build_object``, ``jsonb_agg``, ``age``) and bespoke UDFs are also
      ``exp.Anonymous``; pass their names in ``allowed_functions`` to permit them. This is
      consistent with the module's allowlist philosophy -- an incomplete allow-list refuses
      a query (recoverable), it never leaks.
    - **An unquoted reference that is a table only because a CTE in scope is spelled in another
      case** is reported in ``near_miss_ctes``, for the error message only; it never changes what
      is allowed.

    :param statements: Parsed sqlglot statements (from :func:`parse_sql`).
    :param allowed_functions: ASCII-case-folded names of otherwise-unrecognized functions to
        allow (e.g. ``{"json_build_object"}``). Empty by default, so every function
        sqlglot cannot type is rejected while an allow-list is active.
    :param dialect: sqlglot dialect the statements were parsed with. Table generators such as
        ``split_to_table`` pass under ``LATERAL`` only for the dialects that have them; with
        ``None`` they are reported as unverifiable.

    :return: A :class:`TableScan` of real table references and unverifiable constructs.
    """
    tables: list[tuple[str, str, str]] = []
    unverifiable: list[str] = []
    near_miss_ctes: dict[str, set[str]] = {}
    for stmt in statements:
        # SHOW enumerates objects / leaks a table's columns outside any single table.
        if isinstance(stmt, exp.Show):
            unverifiable.append("a SHOW statement")
            continue
        # Dynamic SQL and anything sqlglot can only represent as a raw Command reach
        # data through text the parser cannot inspect.
        if isinstance(stmt, (exp.Command, exp.Execute)):
            unverifiable.append(f"a {type(stmt).__name__.lower()} statement")
            continue
        # COPY moves data between a table and the server filesystem or a spawned program
        # (``COPY t FROM/TO PROGRAM '...'``, ``COPY t FROM/TO '<file>'``). The table it
        # names is real and allow-listed, but the data channel -- a file or a program --
        # is not a table the allow-list can describe, and ``FROM PROGRAM`` is arbitrary
        # command execution. Top-level COPY is already blocked in read-only mode by the
        # statement-type allow-list; this also refuses it under ``allow_writes`` while an
        # allow-list is active, where only this scan runs.
        if isinstance(stmt, exp.Copy):
            unverifiable.append("a COPY statement")
            continue
        # A bare aliased expression is never a valid top-level statement -- sqlglot only
        # produces one by mis-parsing input it does not model. Snowflake ``LIST @stage`` /
        # ``LS @stage`` (list a stage's files) parse this way, as ``Column AS Parameter``,
        # before sqlglot 30.22, which models them as ``exp.ListStage`` instead.
        # Read-only mode already rejects both via the statement-type allow-list; this also
        # refuses them on the ``allow_writes`` path, where only this scan runs.
        if isinstance(stmt, exp.Alias) or (_LIST_STAGE is not None and isinstance(stmt, _LIST_STAGE)):
            unverifiable.append("a statement sqlglot could not parse as a query (e.g. Snowflake LIST @stage)")
            continue
        # A function whose string argument reaches a file, another table, or a program
        # (``pg_read_file``, ``query_to_xml``, scalar ``dblink``, ...) carries no
        # ``exp.Table`` node, so the table scan below cannot see it. sqlglot parses any
        # function it cannot type as ``exp.Anonymous`` (typed builtins like ``count`` are
        # ``exp.Func`` subclasses), so reject every ``exp.Anonymous`` not explicitly
        # allow-listed rather than chase an unbounded denylist of dangerous names. A
        # schema-qualified call (``pg_catalog.pg_read_file(...)``) parses as
        # ``Dot(this=..., expression=Anonymous)`` with the bare name on the nested
        # ``Anonymous``, so ``find_all`` still reaches it.
        unknown = sorted(
            {
                name
                for fn in stmt.find_all(exp.Anonymous)
                if (name := fold_ascii_case(fn.name)) not in allowed_functions
            }
        )
        if unknown:
            unverifiable.append(
                f"function(s) the parser cannot verify ({_escape_unprintable(', '.join(unknown))}); "
                "if these functions are trusted, permit them via allowed_functions, "
                "which does not cover a function used as a table, except the dialect's own column "
                "generators under LATERAL"
            )

        # A comment is a parser-vs-engine differential vector: sqlglot drops it, but the
        # engine may execute it (MySQL `/*! ... */`) or tokenize it differently (`--`
        # without a trailing space, `#`). sqlglot tokenizes string literals correctly,
        # so a `--` inside a quoted string is not flagged here.
        if any(node.comments for node in stmt.walk()):
            unverifiable.append("an inline comment")
            continue

        # `TABLE('name')` / `TABLE($$name$$)` name a table through a string the parser
        # cannot resolve; sqlglot models them as TableFromRows, not exp.Table.
        row_sources = dict.fromkeys(
            _build_source_label(node, dialect) for node in stmt.find_all(exp.TableFromRows)
        )
        if row_sources:
            unverifiable.append(f"a TABLE(...) row source ({', '.join(row_sources)})")

        # A function under LATERAL (DuckDB `LATERAL read_parquet('...')`, Postgres
        # `LATERAL generate_series(...)`) has no exp.Table node, so the table-valued
        # function check below never sees it. Anything that is neither in
        # _CHECKABLE_LATERAL_SOURCES nor a generator the dialect has -- including an
        # allow-listed or schema-qualified function -- is refused.
        for lateral in stmt.find_all(exp.Lateral):
            source = lateral.this
            if isinstance(source, _CHECKABLE_LATERAL_SOURCES):
                continue
            kind = "a LATERAL or APPLY source"
            if _is_dialect_generator(source, dialect):
                # A quoted name is case-sensitive, so it can be a user function that reads other tables.
                if not _is_function_name_quoted(source):
                    continue
                kind += " with a quoted function name"
            unverifiable.append(f"{kind} ({_build_source_label(source, dialect)})")

        # `TABLE <name>` (Postgres/MySQL shorthand for SELECT * FROM <name>) parses
        # incorrectly in older sqlglot, leaking the reserved word TABLE as an unquoted
        # column identifier; newer versions parse it as a SELECT whose table the scan
        # below reports. No real query has an unquoted column named TABLE.
        if any(
            isinstance(col.this, exp.Identifier)
            and not col.this.args.get("quoted")
            and str(col.this.this).upper() == "TABLE"
            for col in stmt.find_all(exp.Column)
        ):
            unverifiable.append("a TABLE <name> shorthand")
            continue

        # SQLite and ClickHouse read ``x IN customers`` as a table, but sqlglot
        # models the name as a column in ``exp.In``'s ``field`` arg, with no ``exp.Table``.
        # A function there (``IN json_each(...)``) is a row source too, even when it is in
        # allowed_functions.
        in_sources = dict.fromkeys(
            _build_source_label(field, dialect)
            for node in stmt.find_all(exp.In)
            if (field := node.args.get("field"))
        )
        if in_sources:
            unverifiable.append(f"an IN <table name> form ({', '.join(in_sources)})")

        target_ids = _find_write_target_ids(stmt)
        for table in stmt.find_all(exp.Table):
            name = table.name
            if not name:
                unverifiable.append(f"table-valued function ({_build_source_label(table, dialect)})")
                continue
            if _is_cte_reference(table, target_ids):
                continue
            # A quoted identifier is case-sensitive on the engine, but the allow-list is
            # matched case-insensitively (and a plain ``schema.table`` string cannot
            # carry quoting), so a quoted reference cannot be matched soundly: on
            # Postgres/Snowflake ``"Orders"`` is a *different* table from the allow-listed
            # ``orders``. Reject rather than risk reaching a case-distinct table.
            parts = [table.args.get(key) for key in ("catalog", "db", "this")]
            if any(isinstance(part, exp.Identifier) and part.args.get("quoted") for part in parts):
                labels = (_build_source_label(part, dialect) if part else "" for part in parts)
                unverifiable.append(f"{_QUOTED_IDENTIFIER_SOURCE} ({_join_name_parts(labels)})")
                continue
            tables.append((table.catalog, table.db, name))
            if not table.db and not table.catalog and id(table) not in target_ids:
                near_miss = _find_cte_spellings_in_other_case(table)
                if near_miss:
                    near_miss_ctes.setdefault(name, set()).update(near_miss)
    return TableScan(
        tables=tables,
        unverifiable_sources=list(dict.fromkeys(unverifiable)),
        near_miss_ctes={name: tuple(sorted(spellings)) for name, spellings in near_miss_ctes.items()},
    )


#: ``(catalog, schema, table)``, each part ASCII-case-folded, ``None`` when absent.
_TableKey = tuple[str | None, str | None, str]


def build_table_key(catalog: str | None, schema: str | None, table: str) -> _TableKey:
    """Return the ASCII-case-folded ``(catalog, schema, table)`` key used to compare table references."""
    return (
        fold_ascii_case(catalog) if catalog else None,
        fold_ascii_case(schema) if schema else None,
        fold_ascii_case(table),
    )


def _get_table_key(table: exp.Table, default_schema: str | None) -> _TableKey:
    """Return the ASCII-case-folded key of ``table``, filling in ``default_schema`` for an unqualified one."""
    return build_table_key(table.catalog, table.db or default_schema, table.name)


def _list_ancestors(node: exp.Expr) -> list[exp.Expr]:
    """Return the nodes that contain ``node``, nearest first."""
    ancestors: list[exp.Expr] = []
    current = node.parent
    while current is not None:
        ancestors.append(current)
        current = current.parent
    return ancestors


# Only A-Z: str.lower() and str.casefold() also fold non-ASCII letters, which would make two
# different columns ("salary" and "ſalary", "STRASSE" and "straße") one name.
_ASCII_LOWER_CASE = str.maketrans(string.ascii_uppercase, string.ascii_lowercase)


def fold_ascii_case(name: str) -> str:
    """Return ``name`` with its ASCII upper-case letters lower-cased and every other character kept."""
    return name.translate(_ASCII_LOWER_CASE)


def find_visible_column_names(names: Sequence[str], allowed: Collection[str]) -> list[str]:
    """
    Return the reflected ``names`` of a restricted table that ``allowed`` lets a query read.

    An allowed name stands for the one reflected name it equals after ASCII case folding. When it
    equals none, or several that differ only in case (``Email`` and ``email``), it stands for none:
    the name does not say which of them it means. The reflected name objects are returned as they
    are, so a ``quoted_name`` keeps its quoting.
    """
    allowed_names = {fold_ascii_case(name) for name in allowed}
    # Count every reflected entry, not distinct strings: two different columns can reflect as equal strings.
    spellings = Counter(fold_ascii_case(name) for name in names)
    return [
        name
        for name in names
        if (folded := fold_ascii_case(name)) in allowed_names and spellings[folded] == 1
    ]


def _describe_statement(statement: exp.Expr, where: str | None = None) -> str:
    """Name a statement type for a message, with the article that fits it, and where it is when given."""
    name = type(statement).__name__
    described = f"{'an' if name[0] in 'AEIOU' else 'a'} {name} statement"
    return f"{described} on {where}" if where else described


# The parts of a table reference that narrowing keeps as written: its name and its alias.
_NARROWABLE_TABLE_ARGS = frozenset({"this", "db", "catalog", "alias"})

# How a refusal names the syntax that each of these args of a table reference holds. The syntax is
# tied to the table, so it cannot stay outside the subquery that replaces the table.
_TABLE_ARG_SYNTAX: dict[str, str] = {
    "sample": "TABLESAMPLE",
    "pivots": "PIVOT",
    "only": "ONLY",
    "hints": "a table hint",
    "indexed": "INDEXED BY or NOT INDEXED",
    "version": "time travel",
    "when": "time travel",
    "changes": "CHANGES",
    "partition": "PARTITION",
    "ordinality": "WITH ORDINALITY",
}

# Output column of the subquery for a restricted table that allows no column, which keeps its rows.
_NO_ALLOWED_COLUMNS = "no_allowed_columns"

_NOT_NARROWED = "Query could not be narrowed to allowed_columns."

# Statements that can name a table without sqlglot making a table node of it, so the tables they
# reach are not known: SQLite ``PRAGMA table_info(customers)`` returns the column names of one.
_TABLELESS_STATEMENT_TYPES: tuple[type[exp.Expr], ...] = (
    exp.Pragma,
    exp.Show,
    exp.Command,
    exp.Execute,
    exp.Alias,
    *((_LIST_STAGE,) if _LIST_STAGE is not None else ()),
)


def _has_value(value: object) -> bool:
    """Report whether a sqlglot arg is set: ``False`` is (``NOT INDEXED``), ``None`` and ``[]`` are not."""
    return value is not None and not (isinstance(value, list) and not value)


def _get_display_name(table: exp.Table) -> str:
    """Return ``table`` as ``catalog.schema.name``, leaving out the parts it does not have."""
    return ".".join(part for part in (table.catalog, table.db, table.name) if part)


def _find_same_named_cte(table: exp.Table) -> exp.CTE | None:
    """
    Return the CTE whose definition contains ``table`` and that has the same name, else ``None``.

    A CTE spelled exactly like ``table`` is preferred over the nearest one that differs in case, so the
    refusal names the cause the agent has to fix first.

    Folds ASCII case on purpose, unlike :func:`_same_identifier`: PostgreSQL, SQLite and DuckDB treat a
    CTE name and a reference that differ only in case as one name, so this refuses whenever any of
    them could. Comparing exactly would let a restricted table read inside such a CTE be taken for
    another CTE and skip narrowing. The cost is also refusing on case-sensitive engines such as MySQL.
    """
    name = fold_ascii_case(table.name)
    same_named = [
        node
        for node in _list_ancestors(table)
        if isinstance(node, exp.CTE) and fold_ascii_case(node.alias) == name
    ]
    return next(
        (node for node in same_named if node.alias == table.name), same_named[0] if same_named else None
    )


def _find_restricted_references(
    statement: exp.Expr, column_policy: Mapping[_TableKey, frozenset[str]], default_schema: str | None
) -> list[tuple[exp.Table, _TableKey]]:
    """
    Return every reference in ``statement`` to a table with a column policy, with its key.

    A reference taken for a CTE that sits inside a same-named CTE's own definition is refused: with
    ``RECURSIVE`` it is taken for that CTE wherever it sits in the definition, but DuckDB reads the
    table there when the definition is not a recursive ``UNION`` and in the first branch of one.
    """
    target_ids = _find_write_target_ids(statement)
    references = []
    for table in statement.find_all(exp.Table):
        key = _get_table_key(table, default_schema)
        if _is_cte_reference(table, target_ids, any_self_reference=True):
            same_named = _find_same_named_cte(table)
            if key in column_policy and same_named is not None:
                if same_named.alias == table.name:
                    raise SQLSafetyError(
                        f"Query uses a CTE named {_get_display_name(table)} inside its own definition, "
                        "which is not supported on a table with allowed_columns. Rename the CTE."
                    )
                raise SQLSafetyError(
                    f"Query uses a CTE named {_get_display_name(table)} inside the definition of a CTE named "
                    f"{same_named.alias}, whose name differs from it only in case. "
                    "That is not supported on a table with allowed_columns. Rename one of the CTEs."
                )
            continue
        if key in column_policy:
            references.append((table, key))
    return references


def _check_table_form(table: exp.Table) -> None:
    """Refuse a restricted table reference that is not a plain name, with an optional alias, in FROM or JOIN."""
    if not isinstance(table.parent, (exp.From, exp.Join)) or table.arg_key != "this":
        syntax = ["a reference outside FROM or JOIN"]
    else:
        syntax = sorted(
            {
                _TABLE_ARG_SYNTAX.get(key, key)
                for key, value in table.args.items()
                if key not in _NARROWABLE_TABLE_ARGS and _has_value(value)
            }
        )
    if syntax:
        raise SQLSafetyError(
            f"Query uses a table form that cannot be narrowed to allowed_columns: {', '.join(syntax)} "
            f"on {_get_display_name(table)}. Use a plain table reference with an optional alias."
        )


def _find_table_span(table: exp.Table, sql: str) -> tuple[int, int] | None:
    """
    Return the ``[start, end)`` range of ``sql`` that holds the name of ``table``.

    ``None`` when a part of the name has no position, or its position does not hold the name:
    the name is then not where the parser says it is.
    """
    starts: list[int] = []
    ends: list[int] = []
    for key in ("catalog", "db", "this"):
        part = table.args.get(key)
        if part is None:
            continue
        if not isinstance(part, exp.Identifier):
            return None
        start, end = part.meta.get("start"), part.meta.get("end")
        if not isinstance(start, int) or not isinstance(end, int) or sql[start : end + 1] != part.name:
            return None
        starts.append(start)
        ends.append(end + 1)
    if not starts:
        return None
    return min(starts), max(ends)


def _quote_column(name: str, dialect: str) -> str:
    """
    Quote a column name for ``dialect``.

    Always quoted: sqlglot leaves reserved words such as ``order`` bare. SQLite reads a
    double-quoted name that is not a column as a string literal, so a column renamed after it was
    reflected would come back as its old name's text; a backtick-quoted one is an error instead.
    """
    if dialect == "sqlite":
        return "`" + name.replace("`", "``") + "`"
    return exp.to_identifier(name, quoted=True).sql(dialect=dialect)


def _build_narrowed_table(
    table_text: str, columns: Sequence[str], alias_text: str | None, *, dialect: str
) -> str:
    """Return the subquery text that reads only ``columns`` of the table written as ``table_text``."""
    if columns:
        projection = ", ".join(_quote_column(name, dialect) for name in columns)
    else:
        projection = f"1 AS {_quote_column(_NO_ALLOWED_COLUMNS, dialect)}"
    narrowed = f"(SELECT {projection} FROM {table_text})"
    # No AS before the alias: Oracle does not accept it on a table alias.
    return f"{narrowed} {alias_text}" if alias_text is not None else narrowed


def _is_quoted_name(identifier: object, name: str) -> bool:
    """Report whether ``identifier`` is the quoted identifier ``name``."""
    return (
        isinstance(identifier, exp.Identifier)
        and bool(identifier.args.get("quoted"))
        and identifier.this == name
    )


def _is_narrowed(table: exp.Table, columns: Sequence[str]) -> bool:
    """Report whether ``table`` is the only source of a subquery that selects exactly ``columns``."""
    from_ = table.parent
    select = from_.parent if from_ is not None else None
    if not (
        isinstance(from_, exp.From)
        and table.arg_key == "this"
        and isinstance(select, exp.Select)
        and select.arg_key == "this"
        and isinstance(select.parent, exp.Subquery)
    ):
        return False
    if {key for key, value in table.args.items() if _has_value(value)} - {"this", "db", "catalog"}:
        return False
    if {key for key, value in from_.args.items() if _has_value(value)} != {"this"}:
        return False
    if {key for key, value in select.args.items() if _has_value(value)} != {"expressions", from_.arg_key}:
        return False
    projections = select.expressions
    if not columns:
        return (
            len(projections) == 1
            and isinstance(projections[0], exp.Alias)
            and isinstance(projections[0].this, exp.Literal)
            and projections[0].this.is_number
            and projections[0].this.name == "1"
            and _is_quoted_name(projections[0].args.get("alias"), _NO_ALLOWED_COLUMNS)
        )
    return len(projections) == len(columns) and all(
        isinstance(projection, exp.Column)
        and len(projection.parts) == 1
        and _is_quoted_name(projection.this, name)
        for projection, name in zip(projections, columns)
    )


def _check_narrowed_sql(
    narrowed_sql: str,
    columns: Mapping[_TableKey, Sequence[str]],
    expected: Counter[_TableKey],
    *,
    column_policy: Mapping[_TableKey, frozenset[str]],
    default_schema: str | None,
    dialect: str,
) -> None:
    """
    Refuse ``narrowed_sql`` unless every restricted table in it reads through its subquery.

    Parsed again with the same dialect, it must still be one statement, reach each restricted table
    as often as the original did, and reach each only as the source of a subquery that selects its
    ``columns``. So a wrong position or a dialect that reads the inserted text differently is refused
    rather than run.
    """
    statements = [
        statement
        for statement in sqlglot.parse(narrowed_sql, dialect=dialect, error_level=ErrorLevel.RAISE)
        if statement is not None
    ]
    if len(statements) != 1:
        raise SQLSafetyError(_NOT_NARROWED)
    references = _find_restricted_references(statements[0], column_policy, default_schema)
    if Counter(key for _, key in references) != expected:
        raise SQLSafetyError(_NOT_NARROWED)
    if not all(_is_narrowed(table, columns[key]) for table, key in references):
        raise SQLSafetyError(_NOT_NARROWED)


def narrow_restricted_tables(
    statement: exp.Expr,
    sql: str,
    *,
    column_policy: Mapping[_TableKey, frozenset[str]],
    get_column_names: Callable[[_TableKey], Sequence[str]],
    spell_column: Callable[[str], str],
    default_schema: str | None,
    dialect: str | None,
    schema_tool_name: str = "get_schema",
) -> str:
    """
    Return ``sql`` with each restricted table replaced by a subquery of its allowed columns.

    Only the text of each restricted table's name changes: ``FROM customers c`` becomes
    ``FROM (SELECT "id", "name" FROM customers) c``, and a reference without an alias gets the
    table's name as one. The database then resolves every column itself, and a column the policy
    does not allow does not exist for the query. A table is restricted when its key is in
    ``column_policy``; a reference that reads a CTE is not one (the same test as
    :func:`collect_table_references`).

    Anything that cannot be narrowed is refused: an unknown dialect, a statement that is not a
    query or that writes, a statement that may name a table without a table node (``PRAGMA``,
    ``SHOW``, a statement sqlglot keeps as a command), a reference taken for a CTE inside a
    same-named CTE's own definition, a restricted table outside FROM or JOIN or with syntax
    attached to it (``TABLESAMPLE``, ``PIVOT``, hints, ...), ``x IN <name>`` while any table is
    restricted (SQLite and ClickHouse read the name as a table, sqlglot as a column), and a result
    that does not parse back to the expected subqueries.

    :param statement: The one statement parsed from ``sql``, not a copy: the positions of its
        names in ``sql`` are used.
    :param sql: The SQL text ``statement`` was parsed from. It must hold that one statement only,
        which the caller ensures: a second statement in it is neither checked nor narrowed.
    :param column_policy: Allowed column names of each restricted table, matched to the reflected
        names by :func:`find_visible_column_names`.
    :param get_column_names: Returns the reflected column names of a restricted table. Called only
        for the restricted tables the statement reaches; what it raises is passed on.
    :param spell_column: Returns the spelling the database needs for a reflected column name.
    :param default_schema: Schema of an unqualified table reference, or ``None``.
    :param dialect: sqlglot dialect of ``sql``.
    :param schema_tool_name: Name of the tool that lists a table's allowed columns, as the agent
        sees it, for the refusal messages.
    :return: The SQL to run; ``sql`` itself when the statement reaches no restricted table.
    :raises SQLSafetyError: If the statement cannot be narrowed. The message names only tables and
        syntax, never the parser's own text.
    """
    if column_policy and isinstance(statement, _TABLELESS_STATEMENT_TYPES):
        raise SQLSafetyError(
            "Query uses a statement that cannot be narrowed to allowed_columns: "
            f"{_describe_statement(statement)}. Use {schema_tool_name} to see the columns you may query."
        )
    # SQLite and ClickHouse read ``x IN customers`` as a table, but sqlglot parses
    # the name as a column, not a table. It cannot be told which table it names, so it is refused
    # whenever any table is restricted, and not only when the statement also names one.
    if column_policy and any(node.args.get("field") for node in statement.find_all(exp.In)):
        raise SQLSafetyError(
            "Query uses a form that cannot be narrowed to allowed_columns: IN <name> with a table name. "
            "Use IN (SELECT <allowed column> FROM <table>) instead."
        )
    references = _find_restricted_references(statement, column_policy, default_schema)
    if not references:
        return sql
    where = ", ".join(sorted({_get_display_name(table) for table, _ in references}))
    # Without the dialect the column quoting is unknown: MySQL reads "id" as a string by default.
    if dialect is None:
        raise SQLSafetyError(
            f"allowed_columns needs the connection's SQL dialect to narrow {where}, "
            "and it could not be resolved."
        )
    # DESCRIBE returns a table's column names, and a written table cannot be narrowed
    # (``UPDATE t SET a = secret`` reads through its target), so both are refused outright.
    unnarrowable = (
        statement
        if not isinstance(statement, exp.Query)
        else next((node for node in statement.walk() if isinstance(node, _DML_TYPES)), None)
    )
    if unnarrowable is not None:
        raise SQLSafetyError(
            "Query uses a statement that cannot be narrowed to allowed_columns: "
            f"{_describe_statement(unnarrowable, where)}. Use {schema_tool_name} to see the columns you may query."
        )
    spans = []
    for table, key in references:
        _check_table_form(table)
        span = _find_table_span(table, sql)
        if span is None:
            raise SQLSafetyError(_NOT_NARROWED)
        spans.append((span, table, key))
    # Read outside the try below, so that what reading raises (a lost connection) is passed on as is.
    columns = {
        key: [
            spell_column(name)
            for name in find_visible_column_names(get_column_names(key), column_policy[key])
        ]
        for key in {key for _, key in references}
    }
    try:
        edits = [
            (
                start,
                end,
                _build_narrowed_table(
                    sql[start:end],
                    columns[key],
                    None if table.args.get("alias") is not None else table.name,
                    dialect=dialect,
                ),
            )
            for (start, end), table, key in spans
        ]
        narrowed = sql
        for start, end, text in sorted(edits, key=lambda edit: edit[0], reverse=True):
            narrowed = narrowed[:start] + text + narrowed[end:]
        _check_narrowed_sql(
            narrowed,
            columns,
            Counter(key for _, key in references),
            column_policy=column_policy,
            default_schema=default_schema,
            dialect=dialect,
        )
    except SQLSafetyError:
        raise
    except Exception as e:
        # One fixed sentence: the parser's text would quote the narrowed SQL, not what the agent wrote.
        raise SQLSafetyError(_NOT_NARROWED) from e
    return narrowed


def canonical_allowed_tables(
    allowed_tables: Iterable[str], default_schema: str | None = None
) -> frozenset[_TableKey]:
    """
    Return the comparison keys for ``allowed_tables`` entries (``table`` or ``schema.table``).

    Keys are built with :func:`build_table_key`. Unqualified entries resolve to
    ``default_schema`` so that ``"orders"`` and ``"<schema>.orders"`` denote the same table.
    Entries carry no catalog, so any catalog-qualified reference (``otherdb.public.orders``)
    cannot match -- that closes cross-database access a single-connection allow-list cannot
    describe.

    :raises TypeError: if ``allowed_tables`` is a string rather than a list of names.
    :raises ValueError: if an entry is not ``table`` or ``schema.table``.
    """
    _reject_bare_string("allowed_tables", allowed_tables)
    keys: set[_TableKey] = set()
    for entry in allowed_tables:
        if not isinstance(entry, str):
            raise TypeError(f"allowed_tables entries must be strings, got {entry!r}.")
        parts = entry.split(".")
        if len(parts) > 2 or not all(parts):
            raise ValueError(f"allowed_tables entries must be 'table' or 'schema.table', got {entry!r}.")
        keys.add(build_table_key(None, parts[0] if len(parts) == 2 else default_schema, parts[-1]))
    return frozenset(keys)


def canonical_allowed_functions(allowed_functions: Iterable[str] | None) -> frozenset[str]:
    """
    Return the ASCII-case-folded ``allowed_functions`` names compared against a query's functions.

    :raises TypeError: if ``allowed_functions`` is a string rather than a list of names, or an
        entry is not a string.
    """
    if allowed_functions is None:
        return frozenset()
    _reject_bare_string("allowed_functions", allowed_functions)
    names: set[str] = set()
    for name in allowed_functions:
        if not isinstance(name, str):
            raise TypeError(f"allowed_functions entries must be strings, got {name!r}.")
        names.add(fold_ascii_case(name))
    return frozenset(names)


def _reject_bare_string(argument: str, value: Iterable[str]) -> None:
    """Refuse a ``str`` where a list of names is expected; iterating it would yield single characters."""
    if isinstance(value, str):
        raise TypeError(f"{argument} must be a list of names, not a string: use [{value!r}].")


class AllowedTablesViolations(NamedTuple):
    """Result of :func:`find_allowed_tables_violations`; both lists are empty when the query complies."""

    #: Constructs that cannot be checked against the allow-list (see :class:`TableScan`).
    unverifiable_sources: list[str]
    #: Sorted, de-duplicated names of referenced tables that are not on the allow-list.
    disallowed_tables: list[str]
    #: In-scope CTEs whose name differs from a referenced table only in case, for error
    #: messages only (see :attr:`TableScan.near_miss_ctes`).
    near_miss_ctes: Mapping[str, tuple[str, ...]]


def find_allowed_tables_violations(
    statements: list[exp.Expr],
    allowed: frozenset[_TableKey],
    *,
    default_schema: str | None = None,
    allowed_functions: frozenset[str] = frozenset(),
    dialect: str | None = None,
) -> AllowedTablesViolations:
    """
    Report what in parsed ``statements`` an ``allowed_tables`` list does not permit.

    Every table the statements reach (resolved scope-correctly by
    :func:`collect_table_references`) must match a key in ``allowed``, built with
    :func:`canonical_allowed_tables`; unqualified references resolve to ``default_schema``.
    Callers turn a non-empty result into an error worded for their own context.

    :param statements: Parsed statements, e.g. as returned by :func:`validate_sql`.
    :param allowed: Comparison keys of the allowed tables.
    :param default_schema: Schema assumed for references that do not name one.
    :param allowed_functions: ASCII-case-folded names of functions sqlglot cannot type that
        are still permitted (see :func:`collect_table_references`).
    :param dialect: sqlglot dialect the statements were parsed with (see
        :func:`collect_table_references`).
    """
    scan = collect_table_references(statements, allowed_functions=allowed_functions, dialect=dialect)
    disallowed = {
        _join_name_parts((catalog, schema, table))
        for catalog, schema, table in scan.tables
        if build_table_key(catalog, schema or default_schema, table) not in allowed
    }
    return AllowedTablesViolations(
        unverifiable_sources=scan.unverifiable_sources,
        disallowed_tables=sorted(disallowed),
        near_miss_ctes=scan.near_miss_ctes,
    )


def validate_sql(
    sql: str,
    *,
    allowed_types: tuple[type[exp.Expr], ...] | None = None,
    dialect: str | None = None,
    allow_multiple_statements: bool = False,
    allow_read_only_metadata: bool = False,
    dialect_readings: tuple[str | None, ...] | None = None,
    allowed_functions: frozenset[str] = frozenset(),
) -> list[exp.Expr]:
    """
    Parse SQL and verify all statements are in the allowed types list.

    By default, only a single SELECT-family statement is allowed. Multi-statement
    SQL (separated by semicolons) is rejected unless ``allow_multiple_statements=True``,
    because multi-statement inputs can hide dangerous operations after a benign SELECT.

    Unless ``allowed_types`` admits a write, the statement must also be a plain read: a
    nested write, a locking clause (``FOR UPDATE``, ``FOR SHARE``, ``LOCK IN SHARE MODE``)
    or a T-SQL locking table hint (``WITH (UPDLOCK)``) is rejected, and so is a call to a
    function that reads files or other servers, changes state, takes locks or sleeps on
    the engine ``dialect`` names (``pg_sleep`` and ``set_config`` on PostgreSQL,
    ``read_csv`` on DuckDB, ``sleep`` and ``load_file`` on MySQL). That function list
    is applied only for a known ``dialect`` and cannot be complete; a read-only database
    role is what keeps a query read-only.

    SQL that contains a comment or a Unicode-escaped identifier or string such as
    ``U&"..."`` is rejected: callers execute ``sql`` itself rather than the parsed
    statements, so the checks only hold while the engine and sqlglot read the same
    statement. Without a ``dialect``, the SQL is also read as MySQL and PostgreSQL would
    read it, unless ``dialect_readings`` names the readings to use instead.

    Returns parsed statements on success, raises :class:`SQLSafetyError` on violation.

    :param sql: SQL string to validate.
    :param allowed_types: Tuple of sqlglot expression types to permit.
        Defaults to ``(Select, Union, Intersect, Except)``. When supplied, the
        caller takes full control of the allow-list and ``allow_read_only_metadata``
        is ignored. The deep scan for data-modifying nodes still runs unless the
        allow-list admits a write, directly (``exp.Insert``) or through a base class
        (``exp.DML``).
    :param dialect: SQL dialect for parsing (``postgres``, ``mysql``, etc.).
    :param allow_multiple_statements: Whether to allow multiple semicolon-separated
        statements. Default ``False``.
    :param allow_read_only_metadata: Also permit read-only metadata statements
        (``DESCRIBE``/``SHOW``) on top of the default read-only allow-list. Ignored
        when ``allowed_types`` is supplied. Note ``SHOW`` only parses to a metadata
        statement when a ``dialect`` that supports it is given. Default ``False``.
    :param dialect_readings: Dialects to use when checking for comments and Unicode
        escapes if no ``dialect`` is given. By default, these checks use sqlglot's
        default dialect (``None``), MySQL, and PostgreSQL.
        Pass :data:`DATAFUSION_DIALECT_READINGS` for DataFusion.
    :param allowed_functions: ASCII-case-folded names of functions to let through although they
        are listed for ``dialect`` (``read_parquet`` on DuckDB); a package member is named
        with its package (``dbms_lock.sleep``). Every other check still applies.
    :return: List of parsed sqlglot Expression objects.
    :raises SQLSafetyError: If the SQL is empty, contains disallowed statement types,
        contains a comment or a Unicode escape, or has multiple statements when not
        permitted; also, unless ``allowed_types`` admits a write, if it takes row or
        table locks or calls a function rejected for ``dialect``.
    """
    if allowed_types is None:
        types: tuple[type[exp.Expr], ...] = DEFAULT_ALLOWED_TYPES
        if allow_read_only_metadata:
            types = types + READ_ONLY_METADATA_TYPES
    else:
        types = allowed_types
    # Only an allow-list that admits a write opts out of the deep scan, whether it names
    # the write type (``exp.Insert``) or a base of it (``exp.DML``). Comparing to
    # DEFAULT_ALLOWED_TYPES would also switch it off for a narrower or reordered
    # read-only list such as ``(exp.Select,)``, letting ``WITH d AS (DELETE ...)
    # SELECT ...`` through. Scanning a list that admits writes would instead reject the
    # writes it allows: MERGE nests Insert and Update, ALTER ... DROP COLUMN nests Drop.
    run_data_modifying_scan = not any(
        issubclass(allowed, node) or issubclass(node, allowed)
        for allowed in types
        for node in _DATA_MODIFYING_NODES
    )

    parsed = parse_sql(sql, dialect=dialect, allow_multiple_statements=allow_multiple_statements)
    _reject_comments_and_unicode_escapes(sql, dialect=dialect, dialect_readings=dialect_readings)

    for stmt in parsed:
        if not isinstance(stmt, types):
            allowed_names = ", ".join(t.__name__ for t in types)
            raise SQLSafetyError(
                f"Statement type '{type(stmt).__name__}' is not allowed. Allowed types: {allowed_names}"
            )

    # Deep scan: reject data-modifying nodes hidden inside otherwise-allowed statements
    # (e.g. data-modifying CTEs, SELECT INTO, EXPLAIN <write>).
    if run_data_modifying_scan:
        _check_for_data_modifying_nodes(parsed)
        _check_for_locking_reads(parsed)
        _check_for_rejected_functions(parsed, sql=sql, dialect=dialect, allowed_functions=allowed_functions)

    return parsed


# Tokenizers that also read SQL given without a dialect. The default tokenizer treats a
# backslash in a string as a plain character and has no ``$$`` quoting, so text that is
# inside a string for it can be a comment for MySQL (``'\''``) or PostgreSQL (``$$``).
_UNKNOWN_DIALECT_READINGS: tuple[str | None, ...] = (None, "mysql", "postgres")

#: Readings for SQL that DataFusion runs. DataFusion reads a backslash in a string as a plain
#: character, as sqlglot's default tokenizer does, so the MySQL reading would refuse valid
#: SQL such as ``SELECT 'C:\' AS p``; it accepts PostgreSQL's ``$$...$$`` and ``E'...'``.
DATAFUSION_DIALECT_READINGS: tuple[str | None, ...] = (None, "postgres")

# How deep command bodies are read: ``EXPLAIN EXECUTE p`` is a command whose body is itself
# a command. Each level is tokenized again, so without a limit ``EXPLAIN EXPLAIN ... SELECT``
# costs time quadratic in its length.
_MAX_COMMAND_NESTING = 2

# Source text that opens a Unicode-escaped identifier or string (compared casefolded).
_UNICODE_ESCAPE_PREFIXES: frozenset[str] = frozenset({'u&"', "u&'"})


def _reject_comments_and_unicode_escapes(
    sql: str,
    *,
    dialect: str | None = None,
    dialect_readings: tuple[str | None, ...] | None = None,
) -> None:
    r"""
    Reject SQL that contains a comment or a Unicode-escaped identifier or string.

    The checks in this module see the statement sqlglot parsed, while callers send the
    original text to the engine, so the two have to read the same statement:

    * A comment, including a ``/*+ ... */`` hint, is inert in the parsed statement, but
      engines do not all agree with sqlglot on what a comment is or where it ends (MySQL
      runs the body of ``/*! ... */``; a carriage return ends a ``--`` comment for sqlglot
      but not for every engine).
    * PostgreSQL decodes ``U&"..."`` and ``U&'...'``, so ``U&"n\0065xtval"`` names
      ``nextval``. Whether sqlglot decodes it, keeps the escape sequence as the name, or
      reads ``U & "..."`` as a bitwise AND depends on the sqlglot release and the dialect,
      so the escape is refused rather than trusted. The prefix only counts when ``U&`` and
      the opening quote touch, as PostgreSQL requires.

    This reads sqlglot's tokens rather than the AST, because the parser drops comments it
    has no node for and turns ``/*+ ... */`` into a hint. It also reads the body of a
    statement sqlglot keeps as raw text (``exp.Command``, e.g. ``EXPLAIN SELECT ...`` in
    most dialects). A ``--``, ``/*`` or ``U&`` inside a string literal or a quoted
    identifier is part of it and passes.

    Without a ``dialect`` the engine is unknown, so the SQL is also read as MySQL and
    PostgreSQL would read it (or with ``dialect_readings``), and rejected if any reading
    finds a comment or an escape or cannot tokenize it.

    :param sql: SQL string to check. It must tokenize (run :func:`parse_sql` first).
    :param dialect: SQL dialect used to parse the statement (``postgres``, ``mysql``, etc.).
    :param dialect_readings: Dialects to check when ``dialect`` is ``None``.
    :raises SQLSafetyError: If the SQL contains a comment or a Unicode escape.
    """
    if dialect is not None:
        readings: tuple[str | None, ...] = (dialect,)
    else:
        readings = _UNKNOWN_DIALECT_READINGS if dialect_readings is None else dialect_readings
    for reading in readings:
        try:
            runs = _token_runs(sql, reading)
        except SQLSafetyError as e:
            if reading == dialect:
                raise
            raise SQLSafetyError(
                f"{e}. The SQL was given without a dialect, so it is also read as {reading} would "
                "read it, and that reading could not split it into tokens (for example a string "
                "that ends in a backslash, which MySQL reads as an escaped quote). Set the "
                "connection's dialect, or write the SQL so that every reading agrees."
            ) from e
        for text, tokens in runs:
            if any(token.comments for token in tokens):
                raise SQLSafetyError(
                    "SQL comments (including /*+ ... */ optimizer hints) are not allowed. "
                    "Remove them and try again."
                )
            # How the prefix is tokenized depends on the dialect and the sqlglot release
            # (one UNICODE_STRING token, an IDENTIFIER whose text is already decoded, or
            # ``U``, ``&`` and a quoted token), so this reads the source text each token
            # was cut from.
            if any(
                token.token_type == TokenType.UNICODE_STRING
                or text[token.start : token.start + 3].casefold() in _UNICODE_ESCAPE_PREFIXES
                for token in tokens
            ):
                raise SQLSafetyError(
                    "Unicode-escaped identifiers and strings (U&\"...\", U&'...') are not allowed. "
                    "Write the name or text directly."
                )


def _token_runs(sql: str, dialect: str | None) -> list[tuple[str, list[Token]]]:
    """
    Tokenize ``sql``, and separately tokenize the body of each command statement in it.

    For a statement that starts with a command keyword sqlglot has no grammar for (such as
    ``EXPLAIN`` in most dialects), the tokenizer scans the rest of the statement and then
    replaces it with one ``STRING`` token holding the raw text, which the parser turns
    into an ``exp.Command``. Comments and quoted tokens in that text are not in the token
    list, so the body is tokenized again here. Each run is a ``(text, tokens)`` pair: the
    text that was tokenized and its tokens, whose positions are relative to that text.

    :param sql: SQL string to tokenize.
    :param dialect: SQL dialect used to parse the statement (``postgres``, ``mysql``, etc.).
    :raises SQLSafetyError: If a command body does not tokenize, or commands are nested more
        than ``_MAX_COMMAND_NESTING`` levels deep.
    """
    tokenizer_class = Dialect.get_or_raise(dialect).tokenizer_class
    commands = tokenizer_class.COMMANDS
    command_prefixes = tokenizer_class.COMMAND_PREFIX_TOKENS

    runs: list[tuple[str, list[Token]]] = []
    pending = [(sql, 0)]
    while pending:
        text, depth = pending.pop()
        try:
            tokens = sqlglot.tokenize(text, read=dialect)
        except TokenError as e:
            raise SQLSafetyError(f"SQL could not be tokenized: {e}") from e
        runs.append((text, tokens))
        # Mirror the tokenizer's rule: a command token at the start of the text or right
        # after ``;`` / ``BEGIN`` is followed by its body as a single STRING token.
        for index, token in enumerate(tokens[:-1]):
            body = tokens[index + 1]
            if (
                token.token_type in commands
                and (index == 0 or tokens[index - 1].token_type in command_prefixes)
                and body.token_type == TokenType.STRING
            ):
                if depth == _MAX_COMMAND_NESTING:
                    raise SQLSafetyError(
                        f"Commands nested more than {_MAX_COMMAND_NESTING} levels deep "
                        "(such as EXPLAIN EXPLAIN EXPLAIN ...) are not allowed."
                    )
                pending.append((body.text, depth + 1))
    return runs


def _check_for_data_modifying_nodes(statements: list[exp.Expr]) -> None:
    """
    Walk the full AST of each statement and reject data-modifying expressions.

    This catches bypass vectors like:
    - Data-modifying CTEs: ``WITH d AS (DELETE FROM t RETURNING *) SELECT * FROM d``
    - SELECT INTO: ``SELECT * INTO new_table FROM t``
    - INSERT/UPDATE/DELETE hidden inside subqueries or CTEs

    :raises SQLSafetyError: If any data-modifying node is found in the AST.
    """
    for stmt in statements:
        for node in stmt.walk():
            if isinstance(node, _DATA_MODIFYING_NODES):
                raise SQLSafetyError(
                    f"Data-modifying operation '{type(node).__name__}' found inside statement. "
                    f"Only pure read operations are allowed in read-only mode."
                )


def _check_for_locking_reads(statements: list[exp.Expr]) -> None:
    """
    Reject reads that take row or table locks a plain read does not.

    Covers locking clauses (``FOR UPDATE``, ``FOR NO KEY UPDATE``, ``FOR SHARE``,
    ``FOR KEY SHARE``, MySQL ``LOCK IN SHARE MODE``), which sqlglot parses to
    ``exp.Lock``, and T-SQL table hints outside ``_READ_TABLE_HINTS`` (``UPDLOCK``,
    ``XLOCK``, ``HOLDLOCK``, ``TABLOCKX``, ...), which it parses to ``exp.WithTableHint``,
    and locking hints in the legacy form without ``WITH`` (``FROM t HOLDLOCK``).

    :raises SQLSafetyError: If a statement contains a locking clause or a locking hint.
    """
    for stmt in statements:
        for node in stmt.walk():
            if isinstance(node, exp.Lock):
                raise SQLSafetyError(
                    "Locking clauses (FOR UPDATE, FOR SHARE, LOCK IN SHARE MODE) are not allowed "
                    "in read-only mode."
                )
            if isinstance(node, exp.WithTableHint):
                for hint in node.expressions:
                    name = hint.name if isinstance(hint, (exp.Var, exp.Anonymous)) else ""
                    if name.casefold() not in _READ_TABLE_HINTS:
                        raise SQLSafetyError(
                            f"Table hint '{hint.sql(dialect='tsql')}' is not allowed in read-only mode: "
                            f"only index, lock-granularity and isolation hints that take no "
                            f"stronger locks than a plain read are allowed."
                        )
            if isinstance(node, exp.Table) and (hint_name := _legacy_locking_hint(node)):
                raise SQLSafetyError(
                    f"Table hint '{hint_name}' is not allowed in read-only mode. A table alias "
                    f"with the name of a locking hint is refused too, as SQL Server reads it as the hint."
                )


def _legacy_locking_hint(table: exp.Table) -> str | None:
    """Return the locking hint ``table`` carries in the legacy form without ``WITH``, if any."""
    alias = table.args.get("alias")
    if isinstance(alias, exp.TableAlias):
        if alias.name.casefold() in _LEGACY_LOCKING_TABLE_HINTS:
            return alias.name
        # Without a dialect, ``FROM t a (UPDLOCK)`` reads the hint as a column alias.
        for column in alias.columns:
            if isinstance(column, exp.Identifier) and column.name.casefold() in _LEGACY_LOCKING_TABLE_HINTS:
                return column.name
    if isinstance(table.this, exp.Anonymous):
        for arg in table.this.expressions:
            if (
                isinstance(arg, exp.Column)
                and not arg.table
                and arg.name.casefold() in _LEGACY_LOCKING_TABLE_HINTS
            ):
                return arg.name
    return None


def _name_parts(node: exp.Expr) -> list[str] | None:
    """Return the dotted name ``node`` spells (``sys.dbms_lock``), or ``None`` if it is not a plain name."""
    if isinstance(node, exp.Dot):
        left, right = _name_parts(node.this), _name_parts(node.expression)
        return None if left is None or right is None else left + right
    if isinstance(node, exp.Column):
        return [part.name for part in node.parts]
    if isinstance(node, exp.Identifier):
        return [node.name]
    return None


def _function_qualifier(node: exp.Func) -> list[str] | None:
    """
    Return the names a function call is qualified with (``[]`` when unqualified).

    ``None`` means the call is a method on a value (``httpuritype(...).getclob()``)
    rather than a qualified name.
    """
    parent = node.parent
    if isinstance(parent, exp.Dot) and parent.expression is node:
        return _name_parts(parent.this)
    if isinstance(parent, exp.Table) and parent.this is node:
        return [part for part in (parent.catalog, parent.db) if part]
    return []


def _is_string_literal_table(table: exp.Table, sql: str) -> bool:
    """
    Report whether a DuckDB table reference was written as a string literal (``FROM 'x.csv'``).

    sqlglot turns both ``'x.csv'`` and ``"x.csv"`` into a quoted identifier; the source
    position sqlglot records on the identifier tells the two apart. A double-quoted name
    is checked separately by :func:`_is_file_like_quoted_table`.
    """
    ident = table.this
    if not isinstance(ident, exp.Identifier) or not ident.args.get("quoted"):
        return False
    start = ident.meta.get("start")
    if isinstance(start, int) and 0 <= start < len(sql):
        return sql[start] == "'"
    # No position recorded: fall back to the tokens, refusing when the name only ever
    # appears as a string.
    tokens = sqlglot.tokenize(sql, read="duckdb")
    as_string = any(t.token_type == TokenType.STRING and t.text == ident.name for t in tokens)
    as_identifier = any(t.token_type == TokenType.IDENTIFIER and t.text == ident.name for t in tokens)
    return as_string and not as_identifier


def _is_file_like_quoted_table(table: exp.Table) -> bool:
    r"""
    Report whether a quoted DuckDB table name looks like a file path, URL or glob pattern.

    DuckDB reads a table name it cannot find as a file when the name looks like one, so a
    quoted name is refused when it contains ``/``, ``\``, ``://``, ``*``, ``?`` or ``[``, or
    ends (case-insensitively) in a data-file extension such as ``.csv`` or ``.parquet`` or
    a compression suffix such as ``.gz`` (``.csv.gz`` included). Other quoted names
    (``"My Table"``, ``"a.b"``) pass. Every part of a qualified name counts, as DuckDB reads
    ``"/dir/data".csv`` as the file ``/dir/data.csv``.
    """
    parts = [part for part in table.parts if isinstance(part, exp.Identifier)]
    if not any(part.args.get("quoted") for part in parts):
        return False
    name = ".".join(part.name for part in parts).casefold()
    if any(marker in name for marker in _FILE_NAME_MARKERS):
        return True
    if name.endswith(_COMPRESSION_EXTENSIONS):
        return True
    return name.endswith(_FILE_NAME_EXTENSIONS)


def _check_for_rejected_functions(
    statements: list[exp.Expr],
    *,
    sql: str,
    dialect: str | None,
    allowed_functions: frozenset[str] = frozenset(),
) -> None:
    """
    Reject calls to the functions listed for ``dialect``.

    ``_DIALECT_REJECTED_FUNCTIONS`` lists plain names and ``_DIALECT_REJECTED_PACKAGES``
    package members (Oracle ``dbms_lock.sleep``). A listed name is refused whatever schema
    qualifies it, since extensions install their functions into any schema. On DuckDB, a table
    reference written as a string literal (``FROM 'data.csv'``) is rejected too, since it
    reads the file like ``read_csv``, and so is a double-quoted table name that looks like a
    file path, URL or glob pattern (``FROM "data.csv"``, ``FROM "dir/data"``), and
    ``SUMMARIZE`` over a string literal, which summarizes that file.

    :param statements: Parsed sqlglot statements.
    :param sql: The SQL text the statements were parsed from.
    :param dialect: The sqlglot dialect the statements were parsed with. Nothing is
        checked when it is ``None`` or has no list.
    :param allowed_functions: ASCII-case-folded names (``dbms_lock.sleep`` for a package member)
        to let through although they are listed.
    :raises SQLSafetyError: If a statement calls a listed function.
    """
    key = dialect or ""
    rejected = _DIALECT_REJECTED_FUNCTIONS.get(key, frozenset())
    packages = _DIALECT_REJECTED_PACKAGES.get(key, {})
    if not rejected and not packages:
        return
    for stmt in statements:
        for node in stmt.walk():
            if isinstance(node, exp.Func):
                name = node.name if isinstance(node, exp.Anonymous) else node.sql_name()
                folded = name.casefold()
                denied = folded in rejected
                qualifier = _function_qualifier(node)
                if not denied and qualifier and (package := qualifier[-1].casefold()) in packages:
                    members = packages[package]
                    if members is None or folded in members:
                        denied = True
                        name = f"{qualifier[-1]}.{name}"
                if denied and fold_ascii_case(name) not in allowed_functions:
                    raise SQLSafetyError(
                        f"Function '{name}' is not allowed in read-only mode on {dialect}: it reads "
                        f"files or other servers, changes state, takes locks or waits."
                    )
            if (
                dialect == "duckdb"
                and isinstance(node, exp.Table)
                and (_is_string_literal_table(node, sql) or _is_file_like_quoted_table(node))
            ):
                raise SQLSafetyError(
                    f"Table reference '{node.name}' names a file, which is not allowed in read-only mode."
                )
            if (
                dialect == "duckdb"
                and isinstance(node, exp.Summarize)
                and isinstance(node.this, exp.Literal)
                and node.this.is_string
            ):
                raise SQLSafetyError(
                    f"SUMMARIZE '{node.this.name}' reads a file, which is not allowed in read-only mode."
                )
