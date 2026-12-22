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
"""Curated SQL toolset wrapping DbApiHook for agentic database workflows."""

from __future__ import annotations

import copy
import hashlib
import json
import logging
from contextlib import suppress
from typing import TYPE_CHECKING, Any

try:
    from sqlalchemy.exc import DBAPIError

    from airflow.providers.common.ai.utils.sql_validation import (
        SQLSafetyError,
        _reject_comments_and_unicode_escapes,
        build_table_key,
        canonical_allowed_functions,
        canonical_allowed_tables,
        find_allowed_tables_violations,
        find_visible_column_names,
        fold_ascii_case,
        narrow_restricted_tables,
        parse_sql as _parse_sql,
        resolve_sqlglot_dialect,
        validate_sql as _validate_sql,
    )
    from airflow.providers.common.sql.hooks.handlers import get_row_count
    from airflow.providers.common.sql.hooks.sql import DbApiHook
except ImportError as e:
    from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

    raise AirflowOptionalProviderFeatureException(e)

from pydantic_ai.exceptions import ModelRetry
from pydantic_ai.tools import ToolDefinition
from pydantic_ai.toolsets.abstract import ToolsetTool

from airflow.providers.common.ai.exceptions import SQLToolsetConnectionError
from airflow.providers.common.ai.utils.masking import dumps_masked, mask_secrets
from airflow.providers.common.ai.utils.query_results import (
    DEFAULT_MAX_COLUMNS,
    DEFAULT_MAX_RESULT_BYTES,
    QUERY_TOOL_DESCRIPTION as _QUERY_DESCRIPTION,
    build_get_schema_description,
    build_query_result,
    build_schema_result,
    truncate_comment,
)
from airflow.providers.common.ai.utils.tool_definition import build_args_validator, return_schema_kwargs
from airflow.providers.common.ai.utils.tool_prefix import ToolPrefixMixin
from airflow.providers.common.ai.utils.toolset_base import AirflowToolset, validate_max_retries
from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from collections.abc import Callable, Collection, Mapping, Sequence

    from pydantic_ai._run_context import RunContext
    from sqlalchemy.engine.reflection import Inspector

    from airflow.providers.common.ai.utils.sql_search import SQLTableSearchBackend, TableEntry


log = logging.getLogger(__name__)

# Sentinel distinguishing "caller did not pass ``allowed_tables``" (expose every
# table) from an explicit value. Every explicit falsy value -- ``None`` as much as
# ``[]`` -- is rejected, so an allow-list a Dag builds at runtime can never widen to
# allow-all by resolving to nothing. Allow-all is reachable only by omitting the
# argument, which is a static, visible decision in the Dag file.
_UNSET: Any = object()

# JSON Schemas for the four SQL tools.
_LIST_TABLES_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {},
}

_GET_SCHEMA_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "table_name": {"type": "string", "description": "Name of the table to inspect."},
        "name_contains": {
            "type": "string",
            "description": (
                "Return only columns whose name contains this substring (case-insensitive). "
                "Use it to find the relevant columns on a very wide table."
            ),
        },
    },
    "required": ["table_name"],
}

_DEFAULT_SEARCH_LIMIT = 10
_MAX_SEARCH_LIMIT = 50

_SEARCH_TABLES_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "query": {
            "type": "string",
            "description": "Words describing the data you are looking for, matched against table names and comments.",
        },
        "limit": {
            "type": "integer",
            "description": "Maximum number of tables to return (default 10, at most 50).",
            "minimum": 1,
            "maximum": 50,
        },
    },
    "required": ["query"],
}

_QUERY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "sql": {"type": "string", "description": "SQL query to execute."},
    },
    "required": ["sql"],
}

_CHECK_QUERY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "sql": {"type": "string", "description": "SQL query to validate."},
    },
    "required": ["sql"],
}


class _NarrowedQueryError(Exception):
    """The database refused a query that ran with its restricted tables narrowed to their allowed columns."""


def _build_connection_error(conn_id: str, error: Exception) -> SQLToolsetConnectionError:
    return SQLToolsetConnectionError(f"Could not reach the database of connection {conn_id!r}: {error}")


def _build_cte_case_hint(near_miss_ctes: Mapping[str, tuple[str, ...]], disallowed: Collection[str]) -> str:
    """
    Return a note for each refused table name that matches, up to case, a CTE in scope.

    Names are written without quotes: both are unquoted, and a quoted name is refused while
    ``allowed_tables`` is set. Empty when no refused table has such a CTE.
    """
    notes = []
    for name in sorted(set(disallowed)):
        if name in near_miss_ctes:
            spellings = " or ".join(near_miss_ctes[name])
            notes.append(
                f"Note: {name} was read as a table, not as the CTE {spellings} that is in scope, "
                f"because a CTE is matched by its exact spelling. To read the CTE, write {spellings}."
            )
    return " ".join(notes)


def _raise_connection_failures(get_conn: Callable[[], Any], conn_id: str) -> Callable[[], Any]:
    """Wrap a hook's ``get_conn`` so a failure to connect is told apart from a failing statement."""

    def wrapper() -> Any:
        try:
            return get_conn()
        except Exception as e:
            raise _build_connection_error(conn_id, e) from e

    return wrapper


def _is_lost_connection(error: Exception) -> bool:
    """
    Whether SQLAlchemy reports ``error`` as a connection failure rather than a failing statement.

    ``list_tables`` and ``get_schema`` go through the SQLAlchemy inspector, which raises a
    failure to connect without a statement and marks a connection lost mid-statement as
    invalidated.
    """
    return isinstance(error, DBAPIError) and (error.statement is None or error.connection_invalidated)


def _trusted_row_count(cursor: Any, *, fetched: int) -> int | None:
    """
    Return the driver's row count for the query, or ``None`` when it cannot mean that.

    ``rowcount`` is only a query total on drivers that buffer the whole result before
    handing back the first row. Others report rows fetched *so far* -- python-oracledb
    documents exactly that for ``SELECT`` -- which after a capped fetch equals the cap,
    not the total. Handing an agent ``total_rows: 51`` for a ten-million-row table is
    worse than handing it nothing: it reads as authoritative and it is wrong.

    A count no larger than what was fetched is indistinguishable from that failure mode,
    so it is discarded. Nothing is lost when the result was not truncated -- ``row_count``
    is already the total there.
    """
    row_count = get_row_count(cursor)
    if row_count is None or row_count <= fetched:
        return None
    return row_count


class _CappedFetch:
    """
    ``DbApiHook.run`` handler that fetches at most ``limit`` rows instead of all of them.

    The counterpart in ``common.sql``,
    :func:`~airflow.providers.common.sql.hooks.handlers.fetch_all_handler`, pulls the
    whole result set into the worker; the toolset then discards all but ``max_rows`` of
    it, having already paid for the transfer. Fetching through the cursor keeps the cost
    proportional to what the agent is actually shown.

    How much this saves depends on the driver: with a server-side cursor the unfetched
    rows are never sent, while a driver that buffers client-side (psycopg2's default
    cursor, MySQLdb) has already received them and only the per-row conversion is
    skipped. The result handed to the model is bounded either way.

    Not every hook hands its handler a DBAPI cursor -- ``ExasolHook`` passes a pyexasol
    statement, which signals "this produced rows" through ``result_type`` rather than
    ``description``. Bounding the fetch is not possible without knowing that per driver,
    so those fall back to a full fetch, which is what the toolset did everywhere before.
    The payload is still bounded; only the transfer is not.

    Instances are single-use -- ``total_rows`` refers to the last query run.
    """

    def __init__(self, limit: int) -> None:
        self._limit = limit
        #: Rows the driver reports for the query, or ``None`` when it reports none.
        self.total_rows: int | None = None

    def __call__(self, cursor: Any) -> list[tuple] | None:
        if not hasattr(cursor, "description"):
            fetchall = getattr(cursor, "fetchall", None)
            if not callable(fetchall):
                raise RuntimeError(
                    "The database we interact with does not support DBAPI 2.0. Use a "
                    "connection whose hook exposes a DBAPI 2.0 cursor."
                )
            rows = fetchall()
            # Nothing was left behind, so the fetched count is the exact total.
            self.total_rows = len(rows) if rows is not None else 0
            return rows
        if cursor.description is None:
            # A statement that returned no result set (DDL, or DML without RETURNING).
            return None
        rows = cursor.fetchmany(self._limit)
        self.total_rows = _trusted_row_count(cursor, fetched=len(rows or []))
        return rows


class SQLToolset(ToolPrefixMixin, AirflowToolset):
    """
    Curated toolset that gives an LLM agent safe access to a SQL database.

    Provides four tools — ``list_tables``, ``get_schema``, ``query``, and
    ``check_query`` — inspired by LangChain's ``SQLDatabaseToolkit`` pattern.

    Uses a :class:`~airflow.providers.common.sql.hooks.sql.DbApiHook` resolved
    lazily from the given ``db_conn_id``.

    When the statement fails, the database's error message is returned to the agent as
    a retry (:class:`pydantic_ai.ModelRetry`) so the model can correct its SQL within
    the run, bounded by the tool's ``max_retries``. When the toolset cannot reach the
    database -- the connection is missing or misconfigured, the host is unreachable,
    the credentials are rejected, or SQLAlchemy reports the connection lost -- the
    error is raised instead, failing the attempt for Airflow to retry: no change to
    the SQL can fix it. Under durable execution a raised call is not recorded, so the
    retry runs it against the database again rather than replaying the failure.

    :param db_conn_id: Airflow connection ID for the database. Templated when the
        toolset is passed to ``AgentOperator`` / ``@task.agent``, so each task
        instance can reach its own database, e.g. one connection per customer.
    :param hook_params: Keyword arguments for the constructor of the connection's hook,
        as on the SQL operators, e.g. ``{"database": "ANALYTICS"}`` to query a database other
        than the connection's default with the same credentials. Which keys a hook takes
        is up to the hook, and most ignore a key they do not know, so check the spelling
        against the hook's parameters. Introspection and unqualified table names use
        the one database the hook is built with; only ``allowed_tables`` stops a query
        from naming another. Templated like ``db_conn_id``. When set, the toolset's
        ``id`` ends in a digest of the values, so a different database is a different
        toolset to durable execution and to tool approval. The values must therefore
        be JSON (strings, numbers, booleans, ``None``, lists and dicts with string
        keys); anything else raises ``TypeError``. The digest keeps the values out of
        the task log but does not protect a secret, so keep credentials on the
        connection.
    :param allowed_tables: Restrict the agent to a fixed set of tables. Omit the
        argument (the default) to expose every table in ``schema``. No *value* means
        allow-all: ``None`` and an empty list both raise ``ValueError``, so an allow-list
        built at runtime (a ``Variable.get`` with a ``None`` default, a config lookup, a
        filtered comprehension) that resolves to nothing fails at import instead of
        silently handing the agent the whole schema. Entries may be
        schema-qualified (``"SCHEMA.TABLE"``) to span multiple schemas in one database
        -- common on warehouses such as Snowflake. ``list_tables`` introspects each referenced
        schema and returns the matching tables fully qualified, and ``get_schema``
        routes to the table's own schema. Unqualified entries use ``schema``.
        Matching is case-insensitive, since databases reflect identifiers in their
        own case. Each entry must be ``TABLE`` or ``SCHEMA.TABLE``: anything else, such
        as the three-part ``"db.public.orders"``, raises ``ValueError``, and a single
        string instead of a list raises ``TypeError``.

        When set, the list is enforced on the ``query`` and ``check_query`` tools as
        well as on discovery: every table a query reaches -- through subqueries, CTEs,
        JOINs, set operations, ``DESCRIBE``, catalog views such as
        ``information_schema``, or DML -- must be on the list, resolved with its
        database/catalog, or the query is rejected before it runs. CTE references are
        excluded by lexical scope (a same-named CTE in another scope never hides a real
        table). Constructs the list cannot describe are rejected outright while it is
        active: table-valued functions (``dblink``), including one under ``LATERAL``
        other than a subquery or a column generator such as ``UNNEST``, ``x IN <name>``
        sources (on SQLite they read a table), ``TABLE('name')`` row sources, the
        ``TABLE <name>`` shorthand, ``SHOW``, dynamic SQL, ``COPY`` (file/program I/O),
        **inline comments** (where parser-vs-engine differences such as MySQL
        ``/*! ... */`` executable comments hide), and **any function the parser cannot
        recognize** -- the channel through which ``pg_read_file`` (a file),
        ``query_to_xml`` (SQL over another table), or a scalar ``dblink`` (a remote
        database) reach data with no table node for the walk to catch. Ordinary builtins
        (``count``, ``lower``) are recognized and pass; a legitimate function sqlglot does
        not recognize (``json_build_object``, a bespoke UDF) is rejected unless named in
        ``allowed_functions``. Naming it there only permits calling it on values: a
        table-valued function, in ``FROM`` or under ``LATERAL``, is refused even when
        listed. Under ``LATERAL``, ``split_to_table`` and ``strtok_split_to_table`` count
        as column generators on Snowflake, and ``stack`` on Hive, Spark and Databricks;
        a sqlglot release that does not recognize one of them also needs it listed.

        .. note::
            This is an application-level guardrail, enforced by parsing the SQL with
            sqlglot. It is strong defense-in-depth but not a substitute for database
            permissions: an engine or query that sqlglot parses differently is a residual
            gap. For a hard guarantee, point ``db_conn_id`` at a least-privilege role whose
            ``SELECT`` grants are limited to the same tables -- the database role is the
            boundary that holds even when the parser cannot see through a function.

    :param allowed_functions: Names of functions that are safe to run -- e.g.
        ``["json_build_object"]``, a project UDF, or ``["read_parquet"]`` on DuckDB.
        Matching is case-insensitive. In read-only mode a function listed here is let
        through the per-engine list of functions that read files or other servers,
        change state, take locks or wait (``dbms_lock.sleep`` names an Oracle package
        member). With ``allowed_tables`` set, it is also let through the check that
        rejects functions sqlglot does not recognize, but it is still refused when it is
        used as a table source, in ``FROM`` or under ``LATERAL``, since the tables it reads
        cannot be checked. The only exceptions are the generators named under
        ``allowed_tables``, and only under ``LATERAL``. ``None`` (default) lets nothing through either check. Every
        other check still applies.
    :param allowed_columns: Narrow the columns the agent may read on some of the
        ``allowed_tables``, e.g. ``{"customers": ["id", "name"]}`` to keep ``customers.email``
        out of reach. Keys use the same format as ``allowed_tables`` and must be on that list,
        which this requires; matching is case-insensitive. Only the tables listed here are
        narrowed. With no ``schema``, a table listed both bare and schema-qualified in
        ``allowed_tables`` needs an entry for each spelling with the same columns, or
        ``ValueError`` is raised.

        Before a query runs, each reference to a narrowed table is replaced by a subquery of its
        allowed columns: ``FROM customers c`` runs as ``FROM (SELECT "id", "name" FROM customers) c``,
        and the rest of the query runs as written. The database resolves every column itself, so
        a column that is not allowed does not exist for the query. The database's error is passed
        back to the agent with a sentence saying why, and may show the narrowed query. ``*`` and
        ``t.*`` expand to the allowed columns. On SQLite, a system column such as ``rowid`` on a
        restricted table is refused or read as NULL, depending on the SQLite version. A column
        qualified with its schema (``main.customers.id``) does not resolve on SQLite, DuckDB or
        PostgreSQL, while MySQL still resolves it for an allowed column.
        ``NATURAL JOIN`` matches on the allowed columns only. A bare column name that a
        narrowed table does not expose can resolve to another table or to an outer query instead of
        failing, so qualify every column with its table alias. An empty list allows no column:
        ``COUNT(*)`` still counts the rows, and ``SELECT *`` returns one placeholder column,
        ``no_allowed_columns``.

        A query that cannot be narrowed is refused before it runs: ``DESCRIBE`` of a narrowed
        table; ``PRAGMA`` and ``SHOW``, whatever they name; an ``INSERT``, ``UPDATE``, ``DELETE``,
        ``MERGE`` or ``CREATE TABLE ... AS`` that reaches a narrowed table (``SELECT ... INTO``
        from one is narrowed like any other query); a narrowed table outside ``FROM`` and
        ``JOIN`` or with syntax attached to it (``TABLESAMPLE``, ``PIVOT``, ``ONLY``, a table hint,
        time travel); a ``WITH RECURSIVE`` CTE named like a narrowed table that reads that name
        inside its own definition; and any query that reaches a narrowed table when the
        connection's SQL dialect cannot be resolved. ``check_query`` makes these checks without
        running the query, so it does not report a column that is not allowed: the database
        reports it when ``query`` runs.

        ``get_schema`` lists only the allowed columns, and its summary of a wide table counts
        only those. The columns ``get_schema`` lists and the columns the subquery selects follow
        the same rule: an allowed name allows the one column whose name equals it when only ASCII
        letters are compared case-insensitively (``customerid`` allows ``"CustomerId"``). When the
        table has several such columns (``"Email"`` beside ``email``), it allows none of them.

        The first query that reaches a narrowed table reads that table's columns from the
        database, and the toolset keeps them. ``check_query`` therefore needs the database for
        such a query. A column added after that stays out of the subquery, and one renamed after
        it makes the query fail: create a new toolset after a schema change. Table comments are
        not filtered. Columns are restricted by name: a hidden column renamed to an allowed name,
        or the same data exposed by a view or another allowed table, can be read, and so can
        anything a function in ``allowed_functions`` reads by itself. See the note under
        ``allowed_tables``: the same limits apply, and a column-level ``GRANT`` or a masking
        policy is the boundary that holds.

    :param schema: Default schema/namespace for table listing and introspection,
        used for unqualified ``allowed_tables`` entries and unqualified
        ``get_schema`` calls. Schema-qualified ``allowed_tables`` entries override
        it per table.
    :param allow_writes: Allow data-modifying SQL (INSERT, UPDATE, DELETE, etc.).
        Default ``False`` — only SELECT-family statements are permitted.
    :param max_rows: Maximum number of rows returned from the ``query`` tool.
        Default ``50``. Rows beyond it are not pulled out of the cursor. How much that
        saves is the driver's call, not this toolset's: a client-buffering driver
        (psycopg2's default cursor, MySQLdb) has already received the whole result by
        the time the first row is read, so only the per-row Python conversion is
        skipped. Treat this as a bound on what the agent is shown, not as a guarantee
        that ``SELECT * FROM huge_table`` is cheap.
    :param max_result_bytes: Budget for the serialized ``query`` result, in bytes, and the
        byte backstop that also triggers the ``get_schema`` summary (see ``max_columns``).
        Default 64 KiB. ``max_rows`` bounds rows, which says nothing about size: one
        row of a 3000-column table is larger than a thousand rows of a narrow one, and
        a tool result stays in the model's message history for the rest of the run, so
        its cost is re-paid on every subsequent request. Rows are returned as a
        contiguous prefix, stopping at the first that does not fit the remaining budget
        rather than skipping it and packing later ones, so one wide row early in the
        result ends it. The result reports which limit it hit so the agent can narrow
        its projection rather than page through the table.
    :param max_columns: Maximum number of columns ``get_schema`` returns in full. Default
        ``100``. Above it -- or when the serialized columns exceed ``max_result_bytes`` --
        the full list is replaced by a bounded summary (column count, a type histogram, a
        sample of columns) that points the agent at the ``name_contains`` filter, so a
        several-thousand-column table cannot exhaust the context before a query is written.
    :param tool_prefix: Optional prefix joined to each tool name with an underscore
        (e.g. ``"pg"`` produces ``"pg_query"``). Must be a valid Python identifier. Set it
        when one agent has another toolset with the same tool names, such as a second
        ``SQLToolset``, since duplicate tool names are rejected.
    :param max_retries: How many times the model may correct a failed call to one of these
        tools before the run fails. ``None`` (the default) uses the agent's tool retry
        budget, its ``retries``, as pydantic-ai's own toolsets do.
    :param include_table_comments: When ``True``, ``list_tables`` returns
        ``{"name": ..., "comment": ...}`` objects instead of bare names, with ``comment``
        present only for tables that have one (each capped to 200 characters). Without a
        ``search_backend`` the list has no size limit: the total is not bound by
        ``max_result_bytes``. Default ``False`` keeps the list of names. ``get_schema`` always
        returns table and column comments where the database reports them, regardless of this flag.
    :param search_backend: Registers a ``search_tables`` tool that finds tables by a free-text
        query, for databases with too many tables to list. Pass
        :class:`~airflow.providers.common.ai.utils.sql_search.KeywordTableSearchBackend` for a
        keyword match over table names and comments, or any object implementing
        :class:`~airflow.providers.common.ai.utils.sql_search.SQLTableSearchBackend`. Whatever it
        returns is filtered through ``allowed_tables``. ``None`` (the default) registers no search tool.
    :param max_listed_tables: With a ``search_backend``, ``list_tables`` returns only the number of
        tables and a pointer to ``search_tables`` once there are more than this many. Default ``100``.
        Without a ``search_backend`` there is no limit.
    """

    # Rendered, on a copy, by AgentOperator. Deliberately not ``template_fields``, which
    # Airflow's templater would render in place wherever the toolset is nested.
    agent_template_fields: Sequence[str] = ("_db_conn_id", "_hook_params")

    def __init__(
        self,
        db_conn_id: str,
        *,
        hook_params: dict[str, Any] | None = None,
        allowed_tables: list[str] = _UNSET,
        allowed_functions: list[str] | None = None,
        allowed_columns: dict[str, list[str]] | None = None,
        schema: str | None = None,
        allow_writes: bool = False,
        max_rows: int = 50,
        max_result_bytes: int = DEFAULT_MAX_RESULT_BYTES,
        max_columns: int = DEFAULT_MAX_COLUMNS,
        tool_prefix: str = "",
        max_retries: int | None = None,
        include_table_comments: bool = False,
        search_backend: SQLTableSearchBackend | None = None,
        max_listed_tables: int = 100,
    ) -> None:
        self._max_retries = validate_max_retries(max_retries)
        self._set_tool_prefix(tool_prefix)
        self._allowed_tables: frozenset[str] | None
        if allowed_tables is _UNSET:
            self._allowed_tables = None
        elif not allowed_tables:
            raise ValueError(
                f"allowed_tables must name at least one table, got {allowed_tables!r}. Omit the "
                "argument to expose every table in the schema. An empty or missing value is "
                "rejected rather than read as 'no restriction' so that an allow-list built at "
                "runtime cannot silently widen to every table."
            )
        else:
            self._allowed_tables = frozenset(allowed_tables)
        self._db_conn_id = db_conn_id
        self._hook_params = hook_params
        # Computed for its check: a value the id cannot represent fails here, when the
        # Dag is parsed, and not at the first read of ``id`` inside a running task.
        self._get_hook_params_id_suffix()
        # ASCII-case-folded so matching a query's function names (folded the same way)
        # ignores ASCII case only, mirroring how allowed_tables is compared.
        self._allowed_functions: frozenset[str] = canonical_allowed_functions(allowed_functions)
        self._schema = schema
        self._allow_writes = allow_writes
        self._max_rows = max_rows
        self._max_result_bytes = max_result_bytes
        self._max_columns = max_columns
        self._include_table_comments = include_table_comments
        self._search_backend = search_backend
        self._max_listed_tables = max_listed_tables
        self._catalog: list[TableEntry] | None = None
        self._hook: DbApiHook | None = None

        # Canonical ``(catalog, schema, table)`` view of allowed_tables for membership
        # tests, plus the schemas to introspect. Built once: every reference -- a
        # discovery hit, a get_schema arg, or a table parsed out of a query -- is
        # normalised to the same shape (see ``canonical_allowed_tables``) and matched
        # against this set.
        self._allowed_canonical: frozenset[tuple[str | None, str | None, str]] | None = None
        # Qualified entries ("SCHEMA.TABLE") are listed under their own schema and
        # returned fully qualified; unqualified entries (and allow-all) use the
        # default ``schema``.
        self._qualified_schemas: frozenset[str] = frozenset()
        self._include_default_schema: bool = True
        if self._allowed_tables is not None:
            self._allowed_canonical = canonical_allowed_tables(allowed_tables, self._schema)
            self._qualified_schemas = frozenset(
                entry.rpartition(".")[0] for entry in self._allowed_tables if "." in entry
            )
            self._include_default_schema = any("." not in entry for entry in self._allowed_tables)

        self._column_policy: dict[tuple[str | None, str | None, str], frozenset[str]] = {}
        if allowed_columns is not None:
            self._column_policy = self._build_column_policy(
                allowed_columns, allowed_tables_set=self._allowed_tables is not None
            )
        # Reflected names of the exposed tables and their columns, read on first use and
        # kept for the lifetime of the toolset like ``_catalog``.
        self._reflected_tables: dict[tuple[str | None, str | None, str], tuple[str | None, str]] | None = None
        self._table_column_names: dict[tuple[str, tuple[str | None, str | None, str]], tuple[str, ...]] = {}

    def _build_column_policy(
        self, allowed_columns: dict[str, list[str]], *, allowed_tables_set: bool
    ) -> dict[tuple[str | None, str | None, str], frozenset[str]]:
        """Map each ``allowed_columns`` entry to its canonical table key and ASCII-case-folded column names."""
        if not allowed_tables_set:
            raise ValueError(
                "allowed_columns requires allowed_tables: it narrows the columns of tables on that "
                "list, and without the list every table is open."
            )
        policy: dict[tuple[str | None, str | None, str], frozenset[str]] = {}
        entries: dict[tuple[str | None, str | None, str], str] = {}
        for entry, columns in allowed_columns.items():
            entry_schema, sep, table = entry.rpartition(".")
            key = self._build_canonical_ref("", entry_schema if sep else self._schema, table)
            if key not in (self._allowed_canonical or ()):
                raise ValueError(f"allowed_columns names {entry!r}, which is not in allowed_tables.")
            if key in policy:
                raise ValueError(
                    f"allowed_columns names the same table twice: {entries[key]!r} and {entry!r}."
                )
            # A bare "id" would otherwise be read as the columns "i" and "d".
            if not isinstance(columns, (list, tuple, set, frozenset)) or not all(
                isinstance(column, str) for column in columns
            ):
                raise ValueError(
                    f"allowed_columns[{entry!r}] must be a list of column names, got {columns!r}."
                )
            entries[key] = entry
            policy[key] = frozenset(fold_ascii_case(column) for column in columns)
        # With no default schema, "customers" and "public.customers" can be one table (the
        # database's search path decides), so a rule written for one spelling would not bind the other.
        for key in self._allowed_canonical or ():
            bare_key = (None, None, key[2])
            if (
                self._schema is None
                and key[1] is not None
                and bare_key in (self._allowed_canonical or ())
                and policy.get(key) != policy.get(bare_key)
            ):
                raise ValueError(
                    f"allowed_tables lists {key[2]!r} both with and without a schema, and "
                    "allowed_columns does not give both the same columns. Without a default schema they "
                    "can be the same table, so give each spelling an allowed_columns entry with the "
                    "same list."
                )
        return policy

    @staticmethod
    def _build_canonical_ref(
        catalog: str | None, schema: str | None, table: str
    ) -> tuple[str | None, str | None, str]:
        """Normalise a ``(catalog, schema, table)`` reference to its ASCII-case-folded comparison key."""
        return build_table_key(catalog, schema, table)

    def _is_ref_allowed(self, catalog: str | None, schema: str | None, table: str) -> bool:
        """Membership test for a resolved ``(catalog, schema, table)`` reference (allow-all when unset)."""
        if self._allowed_canonical is None:
            return True
        return self._build_canonical_ref(catalog, schema, table) in self._allowed_canonical

    @property
    def id(self) -> str:
        # The id is what the approval-resume check, durable step names and the "Rendered
        # toolset" log line compare, so anything that changes which database the hook
        # reaches is part of it. A digest keeps the values out of the log; it is short and
        # unsalted, so it does not protect a secret passed in hook_params.
        return f"sql-{self._db_conn_id}{self._get_tool_prefix_id_suffix()}{self._get_hook_params_id_suffix()}"

    def _get_hook_params_id_suffix(self) -> str:
        if not self._hook_params:
            return ""
        # No ``default=``: a repr (of a set, or of an object) can differ between
        # processes, and the id has to be the same in every process of one task.
        try:
            serialized = json.dumps(self._hook_params, sort_keys=True)
        except TypeError as e:
            raise TypeError(
                "hook_params must hold JSON values (strings, numbers, booleans, None, lists, "
                f"and dicts with string keys), because the toolset id is derived from them: {e}"
            ) from e
        return f"-{hashlib.sha256(serialized.encode()).hexdigest()[:8]}"

    # ------------------------------------------------------------------
    # Lazy hook resolution
    # ------------------------------------------------------------------

    def _get_db_hook(self) -> DbApiHook:
        if self._hook is None:
            try:
                # A copy: get_hook unpacks only the top level, and a hook or driver that
                # writes into a nested value would otherwise change this toolset's id mid-run.
                hook = BaseHook.get_connection(self._db_conn_id).get_hook(
                    hook_params=copy.deepcopy(self._hook_params)
                )
            except Exception as e:
                raise _build_connection_error(self._db_conn_id, e) from e
            if not isinstance(hook, DbApiHook):
                raise SQLToolsetConnectionError(
                    f"Connection {self._db_conn_id!r} does not provide a DbApiHook. "
                    f"Got {type(hook).__name__}."
                )
            # DbApiHook.run and every in-tree override connect through get_conn, so this is
            # where the query tool's connection failures surface.
            hook.get_conn = _raise_connection_failures(hook.get_conn, self._db_conn_id)  # type: ignore[method-assign]
            self._hook = hook
        return self._hook

    def _get_inspector(self) -> Inspector:
        hook = self._get_db_hook()
        # Building the inspector fetches credentials (Databricks), loads the SQLAlchemy dialect
        # and connects, none of which goes through get_conn.
        try:
            return hook.inspector
        except Exception as e:
            raise _build_connection_error(self._db_conn_id, e) from e

    # ------------------------------------------------------------------
    # AbstractToolset interface
    # ------------------------------------------------------------------

    async def get_tools(self, ctx: RunContext[Any]) -> dict[str, ToolsetTool[Any]]:
        max_retries = self._get_tool_max_retries(ctx)
        tools: dict[str, ToolsetTool[Any]] = {}

        definitions = [
            ("list_tables", "List available table names in the database.", _LIST_TABLES_SCHEMA),
            (
                "get_schema",
                build_get_schema_description(
                    tool_name=self._build_tool_name("get_schema"), include_comments=True
                ),
                _GET_SCHEMA_SCHEMA,
            ),
            ("query", _QUERY_DESCRIPTION, _QUERY_SCHEMA),
            (
                "check_query",
                "Validate SQL without executing it: its syntax and the checks "
                f"{self._build_tool_name('query')} makes before running it. Since the query does not "
                "run, a column that does not exist or that "
                f"{self._build_tool_name('get_schema')} does not list is not reported here; the "
                f"database reports it when {self._build_tool_name('query')} runs.",
                _CHECK_QUERY_SCHEMA,
            ),
        ]
        if self._search_backend is not None:
            definitions.append(
                (
                    "search_tables",
                    "Find tables by words describing the data you need, matched against table names "
                    "and comments. Returns JSON of the form "
                    '{"tables": [{"name": ..., "comment": ...}, ...]}; pass a returned name to '
                    f"{self._build_tool_name('get_schema')}.",
                    _SEARCH_TABLES_SCHEMA,
                )
            )
        for base, description, schema in definitions:
            # sequential=True keeps pydantic-ai from running these calls concurrently
            # within a turn; run_blocking's process-wide lock serializes them with the
            # blocking calls of the other toolsets that use it.
            # return_schema is "string": every tool returns a JSON-encoded string
            # (json.dumps), so code mode renders `-> str` instead of `-> Any`.
            name = self._build_tool_name(base)
            tool_def = ToolDefinition(
                name=name,
                description=description,
                parameters_json_schema=schema,
                sequential=True,
                **return_schema_kwargs({"type": "string"}),
            )
            tools[name] = ToolsetTool(
                toolset=self,
                tool_def=tool_def,
                max_retries=max_retries,
                args_validator=build_args_validator(schema),
            )
        return tools

    async def execute_tool(
        self,
        name: str,
        tool_args: dict[str, Any],
        *,
        ctx: RunContext[Any],
        tool: ToolsetTool[Any],
    ) -> Any:
        base = self._find_base_tool_name(name)
        if base not in self._get_tool_names():
            raise ValueError(f"Unknown tool: {name!r}")
        try:
            return await self.run_blocking(self._run_tool, base, tool_args)
        except SQLToolsetConnectionError:
            # Handed to the model as a retry, a connection failure makes it give up and
            # answer without data, or spend its retries on something no SQL can fix.
            raise
        except Exception as e:
            if _is_lost_connection(e):
                raise _build_connection_error(self._db_conn_id, e) from e
            # The statement failed: hand the database's own error back to the agent so it
            # can fix its SQL within the run, bounded by the tool's max_retries.
            raise ModelRetry(
                f"The {name} tool failed: {e}\n"
                f"Use the {' and '.join(self._build_tool_name(n) for n in self._get_discovery_tool_names())} tools "
                "to inspect the database, then fix the query and try again."
            ) from e

    def _get_tool_names(self) -> tuple[str, ...]:
        names = ("list_tables", "get_schema", "query", "check_query")
        return (*names, "search_tables") if self._search_backend is not None else names

    def _get_discovery_tool_names(self) -> tuple[str, ...]:
        names = ("list_tables", "get_schema")
        return (*names, "search_tables") if self._search_backend is not None else names

    def _run_tool(self, name: str, tool_args: dict[str, Any]) -> str:
        if name == "list_tables":
            return self._list_tables()
        if name == "search_tables":
            return self._search_tables(tool_args["query"], tool_args.get("limit"))
        if name == "get_schema":
            return self._get_schema(tool_args["table_name"], tool_args.get("name_contains"))
        if name == "query":
            return self._query(tool_args["sql"])
        return self._check_query(tool_args["sql"])

    # ------------------------------------------------------------------
    # Tool implementations
    # ------------------------------------------------------------------

    def _split_table_identifier(self, table_name: str) -> tuple[str | None, str]:
        """Split ``"SCHEMA.TABLE"`` into ``(schema, table)``; unqualified uses the default schema."""
        schema, sep, table = table_name.rpartition(".")
        if not sep:
            return self._schema, table_name
        return schema, table

    def _find_allowed_tables(self, *, include_views: bool = False) -> list[tuple[str | None, str, str]]:
        """
        Introspect the exposed schemas; return ``(schema, name, display name)`` per allowed table.

        Views and materialized views are included only when ``include_views`` is set: the table
        listing stays tables only, while column introspection also has to resolve a view named in
        ``allowed_tables``.
        """
        inspector = self._get_inspector()

        def get_names(schema: str | None) -> list[str]:
            names = list(inspector.get_table_names(schema=schema))
            if include_views:
                names.extend(inspector.get_view_names(schema=schema))
                # SQLAlchemy 2.x lists PostgreSQL materialized views apart from views; 1.4 has no
                # such method, and the base dialect raises NotImplementedError.
                if (get_materialized := getattr(inspector, "get_materialized_view_names", None)) is not None:
                    with suppress(NotImplementedError):
                        names.extend(get_materialized(schema=schema))
            return names

        tables: list[tuple[str | None, str, str]] = []
        # Dedupe by (schema, table) so a table reachable both qualified and via the
        # default schema (e.g. "public.users" and "users" with schema="public") is
        # listed once. ASCII-case-folded because databases reflect identifiers in their case.
        seen: set[tuple[str | None, str | None, str]] = set()

        def add(schema: str | None, name: str, display: str) -> None:
            key = self._build_canonical_ref("", schema, name)
            if self._is_ref_allowed("", schema, name) and key not in seen:
                seen.add(key)
                tables.append((schema, name, display))

        # Schemas referenced by qualified allowed_tables entries: introspect each
        # and return matching tables fully qualified so they round-trip to get_schema.
        for schema in sorted(self._qualified_schemas):
            for name in get_names(schema):
                add(schema, name, f"{schema}.{name}")

        # Default schema: used for allow-all and unqualified allowed_tables entries.
        # Names stay bare to preserve the single-schema behaviour.
        if self._include_default_schema:
            for name in get_names(self._schema):
                add(self._schema, name, name)
        return tables

    def _list_tables(self) -> str:
        tables = self._find_allowed_tables()
        if self._search_backend is not None and len(tables) > self._max_listed_tables:
            return dumps_masked(
                {
                    "table_count": len(tables),
                    "hint": (
                        f"There are {len(tables)} tables, too many to list (the limit is "
                        f"{self._max_listed_tables}). Use {self._build_tool_name('search_tables')} to find the ones you need."
                    ),
                }
            )
        if not self._include_table_comments:
            return dumps_masked([display for _, _, display in tables])
        return dumps_masked(
            [
                {"name": name, **({"comment": truncate_comment(comment)} if comment else {})}
                for name, comment in self._get_table_entries(tables)
            ]
        )

    def _get_table_entries(self, tables: list[tuple[str | None, str, str]]) -> list[TableEntry]:
        """Pair each table's display name with its full comment, registered secrets masked, read once per schema."""
        inspector = self._get_inspector()
        names_by_schema: dict[str | None, list[str]] = {}
        for table_schema, name, _ in tables:
            names_by_schema.setdefault(table_schema, []).append(name)
        # Names come from `tables` (as reflected), not from allowed_tables: SQLAlchemy's
        # filter_names match is case-sensitive while allowed_tables matching is not.
        comments = {
            table_schema: self._get_table_comments(
                inspector, table_schema, None if self._allowed_canonical is None else names
            )
            for table_schema, names in names_by_schema.items()
        }
        # Full text so search sees the whole comment; masked because the catalog is handed to `search_backend`.
        return [
            (display, mask_secrets(comment) if (comment := comments[table_schema].get(name)) else None)
            for table_schema, name, display in tables
        ]

    def _get_catalog(self) -> list[TableEntry]:
        """Return the exposed tables with comments, introspected on first use and kept for this toolset."""
        if self._catalog is None:
            self._catalog = self._get_table_entries(self._find_allowed_tables())
        return self._catalog

    def _search_tables(self, query: str, limit: int | None) -> str:
        if self._search_backend is None:
            raise ValueError("search_tables requires a search_backend")
        # The schema's maximum is only advice to the model; the cap has to hold here.
        limit = min(max(_DEFAULT_SEARCH_LIMIT if limit is None else limit, 1), _MAX_SEARCH_LIMIT)
        found = self._search_backend.search_tables(query, limit, get_catalog=self._get_catalog)
        tables: list[dict[str, str]] = []
        for display, comment in found:
            schema, table = self._split_table_identifier(display)
            if not self._is_ref_allowed("", schema, table):
                continue
            tables.append({"name": display, **({"comment": truncate_comment(comment)} if comment else {})})
            if len(tables) == limit:
                break
        return dumps_masked({"tables": tables})

    @staticmethod
    def _get_table_comments(
        inspector: Inspector, schema: str | None, table_names: Sequence[str] | None
    ) -> dict[str, str]:
        """
        Return ``{table name: comment}`` for a schema in one call; empty when the dialect has none.

        ``table_names`` limits the read to those tables; ``None`` reads the whole schema.
        """
        # SQLAlchemy 1.4, which common-sql still supports, has no get_multi_table_comment.
        # Reading comments one table at a time instead would cost a query per table, so
        # on 1.4 the tables simply come back without comments.
        if (get_comments := getattr(inspector, "get_multi_table_comment", None)) is None:
            return {}
        try:
            reflected = get_comments(schema=schema, filter_names=table_names)
        except NotImplementedError:
            return {}
        except Exception as e:
            # A lost connection is not degraded: the result is cached by the search catalog.
            if _is_lost_connection(e):
                raise
            # Unreadable comments (a role without access to the comment catalog, a driver
            # error) must not take the table names down with them.
            log.debug("Could not read the table comments of schema %s", schema, exc_info=True)
            return {}
        return {name: text for (_, name), info in reflected.items() if (text := info.get("text"))}

    def _get_schema(self, table_name: str, name_contains: str | None = None) -> str:
        schema, table = self._split_table_identifier(table_name)
        if not self._is_ref_allowed("", schema, table):
            return dumps_masked({"error": f"Table {table_name!r} is not in the allowed tables list."})
        # Called only for its side effect: SQLAlchemy setup failures surface here as
        # SQLToolsetConnectionError; dropping it lets them escape the hook as plain errors.
        self._get_inspector()
        hook = self._get_db_hook()
        columns = hook.get_table_columns_with_comments(table, schema=schema)
        if (allowed := self._column_policy.get(self._build_canonical_ref("", schema, table))) is not None:
            visible = set(find_visible_column_names([column["name"] for column in columns], allowed))
            columns = [column for column in columns if column["name"] in visible]
        table_comment: str | None = None
        # Broad on purpose: a hook-level failure reading only the comment must not
        # take get_schema down when the columns were read fine.
        try:
            table_comment = hook.get_table_comment(table, schema=schema)
        except Exception:
            log.debug("Could not read the comment of table %s", table, exc_info=True)
        return build_schema_result(
            columns,
            max_columns=self._max_columns,
            max_result_bytes=self._max_result_bytes,
            name_contains=name_contains,
            tool_name=self._build_tool_name("get_schema"),
            table_comment=table_comment,
        )

    def _dialect_for_validation(self) -> str | None:
        """Resolve the hook's sqlglot dialect so DESCRIBE/SHOW validate correctly."""
        hook = self._get_db_hook()
        # dialect_name builds the hook's URI, which can fetch credentials (Databricks).
        try:
            dialect_name = getattr(hook, "dialect_name", None)
        except Exception as e:
            raise _build_connection_error(self._db_conn_id, e) from e
        return resolve_sqlglot_dialect(dialect_name)

    def _query(self, sql: str) -> str:
        hook = self._get_db_hook()
        dialect = self._dialect_for_validation()
        to_run = self._validate_for_execution(sql, dialect=dialect, require_parse=False)

        # One row beyond the cap, so "there is more" is knowable without fetching the
        # rest. strip_sql_string mirrors what get_records did for the hooks that
        # override it (Trino rejects a trailing semicolon) and is a no-op elsewhere.
        fetch = _CappedFetch(self._max_rows + 1)
        try:
            rows = hook.run(hook.strip_sql_string(to_run), handler=fetch) or []
        except Exception as e:
            if to_run == sql or isinstance(e, SQLToolsetConnectionError) or _is_lost_connection(e):
                raise
            # Added whenever the query was narrowed, whatever the database said, so whether it
            # appears tells nothing about which columns exist.
            raise _NarrowedQueryError(
                f"{e}\nThe query ran with each table that allowed_columns narrows replaced by a "
                "subquery of its allowed columns, so a column that "
                f"{self._build_tool_name('get_schema')} does not list cannot be read and is reported "
                "by the database as missing. Qualify each column with its table alias."
            ) from e

        col_names: list[str] = []
        if hook.last_description:
            col_names = [desc[0] for desc in hook.last_description]

        return build_query_result(
            col_names,
            rows[: self._max_rows],
            max_rows=self._max_rows,
            max_result_bytes=self._max_result_bytes,
            more_rows_available=len(rows) > self._max_rows,
            total_rows=fetch.total_rows,
        )

    def _validate_for_execution(self, sql: str, *, dialect: str | None, require_parse: bool) -> str:
        """
        Apply the checks ``query`` runs before executing ``sql`` and return the SQL to execute.

        That is ``sql`` with each table ``allowed_columns`` narrows replaced by a subquery of its
        allowed columns, and ``sql`` itself when the query reaches none. Raises when the query
        would be refused. ``check_query`` shares this so it never reports valid for a statement
        ``query`` refuses. ``require_parse`` makes ``check_query`` syntax-check writes too;
        ``query`` leaves a write unparsed unless ``allowed_tables`` needs the AST, so a statement
        sqlglot cannot parse still reaches the database.
        """
        statements: list[Any] | None = None
        if not self._allow_writes:
            # allow_read_only_metadata lets agents inspect schemas with DESCRIBE/SHOW
            # (a common first move) instead of hard-failing; the deep scan still
            # rejects any data-modifying statement, including EXPLAIN <write>.
            statements = _validate_sql(
                sql,
                dialect=dialect,
                allow_read_only_metadata=True,
                allowed_functions=self._allowed_functions,
            )
        elif require_parse or self._allowed_canonical is not None:
            # Writes are allowed, so only parse: the allow-list, when set, still
            # governs which tables a write may touch. Without one, ``query`` sends the
            # string to the hook unparsed, multi-statement included, so don't reject it here.
            statements = _parse_sql(
                sql, dialect=dialect, allow_multiple_statements=self._allowed_canonical is None
            )
            if self._allowed_canonical is not None:
                # The table check only sees the comments sqlglot keeps on the AST.
                _reject_comments_and_unicode_escapes(sql, dialect=dialect)
        if statements is None:
            return sql
        self._enforce_allowed_tables(statements, dialect=dialect)
        return self._narrow_allowed_columns(statements, dialect=dialect, sql=sql)

    def _check_query(self, sql: str) -> str:
        # Resolve the dialect best-effort: if the connection can't be reached we
        # still syntax-check dialect-agnostically rather than reporting invalid.
        dialect: str | None = None
        with suppress(Exception):
            dialect = self._dialect_for_validation()
        try:
            self._validate_for_execution(sql, dialect=dialect, require_parse=True)
            return dumps_masked({"valid": True})
        except Exception as e:
            return dumps_masked({"valid": False, "error": str(e)})

    def _enforce_allowed_tables(self, statements: list[Any], *, dialect: str | None) -> None:
        """
        Reject a parsed query that reaches any table outside ``allowed_tables``.

        No-op when ``allowed_tables`` is unset (allow-all). Otherwise every table the
        query references (resolved scope-correctly, including catalog) must be on the
        list, and any construct the list cannot describe -- a table-valued function
        (including one under ``LATERAL``, even if it is in ``allowed_functions``, unless
        it is a column generator that ``dialect`` has), an
        ``x IN <name>`` source, ``SHOW``, dynamic SQL, an inline comment, the
        ``TABLE <name>`` shorthand,
        ``COPY``, or any function the parser cannot verify (``pg_read_file``,
        ``query_to_xml``, ``dblink``, or any UDF not in ``allowed_functions``) -- is
        refused. Raises :class:`SQLSafetyError` -- ``call_tool`` turns it into a
        ``ModelRetry`` so the agent can re-target an allowed table, while
        ``check_query`` reports it invalid. The message names an in-scope CTE spelled in
        another case, if any, so the agent can fix the spelling.
        """
        if self._allowed_canonical is None:
            return
        violations = find_allowed_tables_violations(
            statements,
            self._allowed_canonical,
            default_schema=self._schema,
            allowed_functions=self._allowed_functions,
            dialect=dialect,
        )
        if violations.unverifiable_sources:
            raise SQLSafetyError(
                f"Query uses a data source that cannot be checked against allowed_tables: "
                f"{'; '.join(violations.unverifiable_sources)}. Query the allowed tables directly: "
                f"use {self._build_tool_name('list_tables')} to see them."
            )
        if violations.disallowed_tables:
            message = (
                f"Query references tables that are not in the allowed tables list: "
                f"{', '.join(violations.disallowed_tables)}. "
                f"Use {self._build_tool_name('list_tables')} to see the allowed tables."
            )
            hint = _build_cte_case_hint(violations.near_miss_ctes, violations.disallowed_tables)
            raise SQLSafetyError(f"{message} {hint}" if hint else message)

    def _narrow_allowed_columns(self, statements: list[Any], *, dialect: str | None, sql: str) -> str:
        """
        Return ``sql`` with each table ``allowed_columns`` narrows replaced by a subquery of its allowed columns.

        ``sql`` itself when ``allowed_columns`` is unset or the query reaches no table it narrows:
        no column is read from the database for those. See :func:`narrow_restricted_tables`; a
        query it cannot narrow raises :class:`SQLSafetyError`, which ``call_tool`` turns into a
        ``ModelRetry`` and ``check_query`` reports as invalid.
        """
        if not self._column_policy:
            return sql
        # allowed_columns requires allowed_tables, which keeps the query to one statement.
        if len(statements) != 1:
            raise SQLSafetyError("allowed_columns can narrow only a single statement: send one at a time.")
        return narrow_restricted_tables(
            statements[0],
            sql,
            column_policy=self._column_policy,
            get_column_names=self._get_table_column_names,
            spell_column=self._spell_column,
            default_schema=self._schema,
            dialect=dialect,
            schema_tool_name=self._build_tool_name("get_schema"),
        )

    def _spell_column(self, name: str) -> str:
        """
        Return the spelling the database needs for a column name as SQLAlchemy reflected it.

        SQLAlchemy reflects a case-insensitive name in lower case on databases that store it in
        upper case (Snowflake, Oracle), and the subquery quotes every column name.
        """
        dialect = self._get_inspector().dialect
        return dialect.denormalize_name(name) if dialect.requires_name_normalize else name

    def _get_table_column_names(self, key: tuple[str | None, str | None, str]) -> tuple[str, ...]:
        """Return the columns of the table with canonical ``key``, read from the database once."""
        cache_key = (self._db_conn_id, key)
        if cache_key in self._table_column_names:
            return self._table_column_names[cache_key]
        if self._reflected_tables is None:
            self._reflected_tables = {
                self._build_canonical_ref("", schema, name): (schema, name)
                for schema, name, _ in self._find_allowed_tables(include_views=True)
            }
        display = ".".join(part for part in key if part)
        if key not in self._reflected_tables:
            raise SQLSafetyError(
                f"Table {display} was not found in the database, so it cannot be narrowed to allowed_columns."
            )
        schema, name = self._reflected_tables[key]
        # Called for its side effect, as in get_schema: setup failures surface as SQLToolsetConnectionError.
        self._get_inspector()
        try:
            columns = self._get_db_hook().get_table_columns_with_comments(name, schema=schema)
        except Exception as e:
            if _is_lost_connection(e):
                raise
            raise SQLSafetyError(
                f"Could not read the columns of table {display} to narrow it to allowed_columns: {e}"
            ) from e
        names = tuple(column["name"] for column in columns)
        self._table_column_names = {**self._table_column_names, cache_key: names}
        return names
