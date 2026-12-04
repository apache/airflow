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

from collections import Counter
from collections.abc import Callable, Collection, Iterable, Mapping, Sequence
from typing import Any, NamedTuple

import sqlglot
from sqlglot import exp
from sqlglot.dialects import Dialects
from sqlglot.dialects.dialect import Dialect
from sqlglot.errors import ErrorLevel, TokenError
from sqlglot.optimizer.normalize_identifiers import normalize_identifiers
from sqlglot.optimizer.qualify import qualify
from sqlglot.optimizer.scope import Scope, ScopeType, traverse_scope
from sqlglot.schema import MappingSchema
from sqlglot.tokens import Token, TokenType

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
    except sqlglot.errors.ParseError as e:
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


_DML_TYPES: tuple[type[exp.Expr], ...] = (exp.Insert, exp.Update, exp.Delete, exp.Merge)


def _same_identifier(a: exp.Identifier, b: exp.Identifier) -> bool:
    """
    Compare two identifiers under standard identifier-folding rules.

    Unquoted names fold (case-insensitive); quoted names are case-preserving and
    distinct from unquoted ones. Used to decide whether a table reference names a CTE:
    being *stricter* here is safe -- a near-miss falls through to the allow-list check.
    """
    aq, bq = bool(a.args.get("quoted")), bool(b.args.get("quoted"))
    if not aq and not bq:
        return str(a.this).casefold() == str(b.this).casefold()
    if aq and bq:
        return str(a.this) == str(b.this)
    return False


def _enclosing_cte(table: exp.Expr, with_: exp.With) -> exp.CTE | None:
    """Return the CTE of ``with_`` whose *definition* contains ``table`` (else ``None``)."""
    node = table.parent
    while node is not None and node is not with_.parent:
        if isinstance(node, exp.CTE) and node.parent is with_:
            return node
        node = node.parent
    return None


def _is_in_scope_cte(table: exp.Table) -> bool:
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
    """
    ref = table.this
    if not isinstance(ref, exp.Identifier):
        return False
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
            # E are visible there (plus E itself when RECURSIVE); a CTE defined after E
            # is not yet in scope. In the main query body every CTE is visible.
            enclosing_idx = next((i for i, c in enumerate(ctes) if c is enclosing), None)
            for idx, cte in enumerate(ctes):
                if enclosing_idx is not None:
                    if idx > enclosing_idx:
                        continue
                    if idx == enclosing_idx and not recursive:
                        continue
                alias = cte.args.get("alias")
                cte_ident = alias.this if isinstance(alias, exp.TableAlias) else None
                if isinstance(cte_ident, exp.Identifier) and _same_identifier(cte_ident, ref):
                    return True
        node = node.parent
    return False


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


def _is_cte_reference(table: exp.Table, target_ids: Collection[int]) -> bool:
    """
    Report whether ``table`` reads a CTE rather than a real table.

    A bare, non-target reference may be a CTE; a qualified one or a DML target (see
    :func:`_find_write_target_ids`) never is.
    """
    return id(table) not in target_ids and not table.db and not table.catalog and _is_in_scope_cte(table)


def collect_table_references(
    statements: list[exp.Expr], allowed_functions: frozenset[str] = frozenset()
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
    - **Unverifiable constructs are listed, not silently dropped:** nameless
      table-valued functions (``dblink``), ``TABLE('name')`` row sources
      (``exp.TableFromRows``), ``SHOW``, dynamic SQL (``EXEC``/``Command``), the
      ``TABLE <name>`` shorthand (which sqlglot parses incorrectly, leaking the
      ``TABLE`` keyword as a column), a **quoted identifier** (case-sensitive on the engine but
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

    :param statements: Parsed sqlglot statements (from :func:`parse_sql`).
    :param allowed_functions: Case-folded names of otherwise-unrecognized functions to
        allow (e.g. ``{"json_build_object"}``). Empty by default, so every function
        sqlglot cannot type is rejected while an allow-list is active.
    :return: A :class:`TableScan` of real table references and unverifiable constructs.
    """
    tables: list[tuple[str, str, str]] = []
    unverifiable: list[str] = []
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
                if (name := fn.name.casefold()) not in allowed_functions
            }
        )
        if unknown:
            unverifiable.append(
                f"function(s) the parser cannot verify against allowed_tables "
                f"({', '.join(unknown)}); if these functions are trusted, permit them via allowed_functions"
            )
            continue

        # A comment is a parser-vs-engine differential vector: sqlglot drops it, but the
        # engine may execute it (MySQL `/*! ... */`) or tokenize it differently (`--`
        # without a trailing space, `#`). sqlglot tokenizes string literals correctly,
        # so a `--` inside a quoted string is not flagged here.
        if any(node.comments for node in stmt.walk()):
            unverifiable.append("an inline comment")
            continue

        # `TABLE('name')` / `TABLE($$name$$)` name a table through a string the parser
        # cannot resolve; sqlglot models them as TableFromRows, not exp.Table.
        if any(True for _ in stmt.find_all(exp.TableFromRows)):
            unverifiable.append("a TABLE(...) row source")
            continue

        # `TABLE <name>` (Postgres/MySQL shorthand for SELECT * FROM <name>) is not
        # modelled by sqlglot; it parses incorrectly, leaking the reserved word TABLE as an
        # unquoted column identifier. No real query has an unquoted column named TABLE.
        if any(
            isinstance(col.this, exp.Identifier)
            and not col.this.args.get("quoted")
            and str(col.this.this).upper() == "TABLE"
            for col in stmt.find_all(exp.Column)
        ):
            unverifiable.append("a TABLE <name> shorthand")
            continue

        target_ids = _find_write_target_ids(stmt)
        for table in stmt.find_all(exp.Table):
            name = table.name
            if not name:
                unverifiable.append(f"table-valued function ({table.sql()})")
                continue
            if _is_cte_reference(table, target_ids):
                continue
            # A quoted identifier is case-sensitive on the engine, but the allow-list is
            # matched case-insensitively (and a plain ``schema.table`` string cannot
            # carry quoting), so a quoted reference cannot be matched soundly: on
            # Postgres/Snowflake ``"Orders"`` is a *different* table from the allow-listed
            # ``orders``. Reject rather than risk reaching a case-distinct table.
            if any(
                isinstance(part, exp.Identifier) and part.args.get("quoted")
                for part in (table.this, table.args.get("db"), table.args.get("catalog"))
            ):
                unverifiable.append("a quoted identifier")
                continue
            tables.append((table.catalog, table.db, name))
    return TableScan(tables=tables, unverifiable_sources=unverifiable)


#: ``(catalog, schema, table)``, each part case-folded, ``None`` when absent.
_TableKey = tuple[str | None, str | None, str]

# Stands in for "no default schema" when handing tables to sqlglot, which wants every
# table in its schema mapping at the same depth. The qualified SQL never leaves this module.
_DEFAULT_SCHEMA_PLACEHOLDER = "__airflow_default_schema__"

# Key in ``Expression.meta`` under which every column the statement was written with carries a
# ``_WrittenColumn``, set before qualification. A column without it was added by qualification;
# a copy qualification makes (``GROUP BY 1`` becomes the projection) keeps the original's.
_WRITTEN_COLUMN = "airflow_written_column"

# Key in ``Expression.meta`` under which every SELECT carries the names its output columns were
# given as written (see ``_build_written_output_names``), set before qualification.
_WRITTEN_OUTPUT_NAMES = "airflow_written_output_names"

# Key in ``Expression.meta`` under which every SELECT carries the names a bare name in its own
# ORDER BY may stand for (see ``_build_order_by_output_names``), set before qualification.
_ORDER_BY_OUTPUT_NAMES = "airflow_order_by_output_names"

# Key in ``Expression.meta`` under which every SELECT carries the names its own select list gives,
# which the ORDER BY of a set operation it leads may use (see ``_get_set_operation_output_names``).
_SELECT_LIST_OUTPUT_NAMES = "airflow_select_list_output_names"


class _WrittenColumn(NamedTuple):
    """How a column was written, before qualification rewrote it."""

    qualified: bool
    in_projection: bool


class ColumnScan(NamedTuple):
    """Result of :func:`find_column_violations`."""

    #: ``table.column`` for every column read of a restricted table that is not allowed, or
    #: not found on it, and a bare name that resolves to nothing with no restricted table to
    #: name. Sorted and unique.
    denied: list[str]
    #: Bare column names that more than one allowed source has, so no table can be named.
    ambiguous: list[str]
    #: Constructs whose column reads cannot be traced (``SELECT *`` on a restricted table, a
    #: quoted column identifier, syntax outside the allowlist, a statement that is not a query).
    unverifiable: list[str]
    #: Names in ``denied`` or ``ambiguous`` that are an output alias of their SELECT, written
    #: outside its select list. Whether the name is a column of any table plays no part.
    output_aliases: list[str]


def build_table_key(catalog: str | None, schema: str | None, table: str) -> _TableKey:
    """Return the case-folded ``(catalog, schema, table)`` key used to compare table references."""
    return (
        catalog.casefold() if catalog else None,
        schema.casefold() if schema else None,
        table.casefold(),
    )


def _get_table_key(table: exp.Table, default_schema: str | None) -> _TableKey:
    """Return the case-folded key of ``table``, filling in ``default_schema`` for an unqualified one."""
    return build_table_key(table.catalog, table.db or default_schema, table.name)


def _find_restricted_tables(
    statement: exp.Expr, column_policy: Mapping[_TableKey, frozenset[str]], default_schema: str | None
) -> list[str]:
    """
    List the tables in ``statement`` that have a column policy.

    A table is matched by name only, so a CTE that shares a restricted table's name is
    counted too. Over-matching just means the full column check runs on a query that did
    not need it.
    """
    return sorted(
        {
            ".".join(part for part in (table.catalog, table.db, table.name) if part)
            for table in statement.find_all(exp.Table)
            if table.name and _get_table_key(table, default_schema) in column_policy
        }
    )


# The syntax a query that reaches a restricted table may use. The column check follows column
# reads through these and nothing else, so anything missing here (a DuckDB ``#3``, a ``COLUMNS(...)``
# pattern, a lambda, PIVOT) is refused rather than read past. Matched by exact type: sqlglot models
# some dialect forms as subclasses, which then need an entry of their own.
_COLUMN_CHECKED_SYNTAX: frozenset[type[exp.Expr]] = frozenset(
    {
        # Query structure. The names these carry are allowed only in the slots of _NAME_SLOTS.
        exp.Select,
        exp.Union,
        exp.Intersect,
        exp.Except,
        exp.Subquery,
        exp.With,
        exp.CTE,
        exp.From,
        exp.Join,
        exp.Lateral,
        exp.Where,
        exp.Group,
        exp.Having,
        exp.Qualify,
        exp.Order,
        exp.Ordered,
        exp.Limit,
        exp.Offset,
        exp.Fetch,
        exp.LimitOptions,
        exp.Distinct,
        exp.Table,
        exp.TableAlias,
        exp.Alias,
        exp.Values,
        exp.Tuple,
        exp.Unnest,
        exp.Window,
        exp.WindowSpec,
        exp.GroupingSets,
        exp.Cube,
        exp.Rollup,
        # A column read, resolved by _ColumnReadFinder, and a wildcard, refused by _find_star_reads.
        exp.Column,
        exp.Star,
        # Operators and predicates.
        exp.And,
        exp.Or,
        exp.Not,
        exp.Paren,
        exp.Neg,
        exp.EQ,
        exp.NEQ,
        exp.NullSafeEQ,
        exp.NullSafeNEQ,
        exp.GT,
        exp.GTE,
        exp.LT,
        exp.LTE,
        exp.Is,
        exp.In,
        exp.Exists,
        exp.Between,
        exp.Like,
        exp.ILike,
        exp.Add,
        exp.Sub,
        exp.Mul,
        exp.Div,
        exp.Mod,
        exp.DPipe,
        # Literals and types.
        exp.Literal,
        exp.Null,
        exp.Boolean,
        exp.Array,
        exp.Interval,
        exp.Cast,
        exp.TryCast,
        exp.DataType,
        exp.DataTypeParam,
        # Conditionals.
        exp.Case,
        exp.If,
        exp.Coalesce,
        exp.Nullif,
        exp.Greatest,
        exp.Least,
        # Aggregates and their clauses.
        exp.Count,
        exp.CountIf,
        exp.Sum,
        exp.Avg,
        exp.Min,
        exp.Max,
        exp.Stddev,
        exp.StddevPop,
        exp.Variance,
        exp.VariancePop,
        exp.LogicalAnd,
        exp.LogicalOr,
        exp.ArrayAgg,
        exp.GroupConcat,
        exp.PercentileCont,
        exp.PercentileDisc,
        exp.Median,
        exp.WithinGroup,
        exp.Filter,
        # Window functions.
        exp.RowNumber,
        exp.Rank,
        exp.DenseRank,
        exp.PercentRank,
        exp.Ntile,
        exp.Lag,
        exp.Lead,
        exp.FirstValue,
        exp.LastValue,
        exp.NthValue,
        exp.CumeDist,
        # Math.
        exp.Abs,
        exp.Round,
        exp.Floor,
        exp.Ceil,
        exp.Sqrt,
        exp.Log,
        exp.Exp,
        exp.Trunc,
        exp.Rand,
        exp.Pow,
        exp.Ln,
        exp.Sign,
        exp.SafeDivide,
        # Strings. A LIKE or regex pattern is matched against the value, never against column names.
        exp.Lower,
        exp.Upper,
        exp.Length,
        exp.Substring,
        exp.Trim,
        exp.Replace,
        exp.Concat,
        exp.Left,
        exp.Right,
        exp.Pad,
        exp.Initcap,
        exp.Reverse,
        exp.Repeat,
        exp.StartsWith,
        exp.StrPosition,
        exp.SplitPart,
        exp.StringToArray,
        exp.ArraySize,
        exp.MD5,
        exp.MD5Digest,
        exp.RegexpLike,
        exp.RegexpReplace,
        # Dates. A unit is a Var, allowed in the slots of _NAME_SLOTS.
        exp.CurrentDate,
        exp.CurrentTimestamp,
        exp.Date,
        exp.DateAdd,
        exp.DateSub,
        exp.DateDiff,
        exp.DateTrunc,
        exp.TimestampTrunc,
        exp.Extract,
        exp.TimeToStr,
        exp.ToChar,
        exp.TsOrDsToTimestamp,
        exp.TsOrDsToDate,
        exp.UnixToTime,
        # JSON. A path names keys inside the value, not columns.
        exp.JSONExtract,
        exp.JSONExtractScalar,
        exp.JSONPath,
        exp.JSONPathRoot,
        exp.JSONPathKey,
        exp.JSONPathSubscript,
        # A function sqlglot cannot type. Only those in allowed_functions get this far.
        exp.Anonymous,
    }
)

# Where a bare name may appear, as (parent type, arg key). A name anywhere else may be read as a
# column through syntax the check does not follow (a lambda parameter, an UNPIVOT column list).
_NAME_SLOTS: Mapping[type[exp.Expr], frozenset[tuple[type[exp.Expr], str]]] = {
    exp.Identifier: frozenset(
        {
            # Read as a column: checked by _ColumnReadFinder and _find_denied_using_names.
            (exp.Column, "this"),
            (exp.Column, "table"),
            (exp.Column, "db"),
            (exp.Column, "catalog"),
            (exp.Join, "using"),
            # A table, an alias, or a name the query gives; never looked up as a column.
            (exp.Table, "this"),
            (exp.Table, "db"),
            (exp.Table, "catalog"),
            (exp.TableAlias, "this"),
            (exp.TableAlias, "columns"),
            (exp.Alias, "alias"),
            (exp.Window, "this"),
            (exp.Window, "alias"),
        }
    ),
    # A date or time unit.
    exp.Var: frozenset(
        {
            (exp.Extract, "this"),
            (exp.Interval, "unit"),
            (exp.DateAdd, "unit"),
            (exp.DateSub, "unit"),
            (exp.DateDiff, "unit"),
            (exp.TimestampTrunc, "unit"),
        }
    ),
}

# Where sqlglot puts the date part of a date function or an INTERVAL, as a Var or a Literal. It
# makes one out of whatever was written there, a string, a keyword or a column name alike.
_DATE_PART_SLOTS: frozenset[tuple[type[exp.Expr], str]] = frozenset(
    {
        (exp.Extract, "this"),
        (exp.Interval, "unit"),
        (exp.DateAdd, "unit"),
        (exp.DateSub, "unit"),
        (exp.DateDiff, "unit"),
        (exp.DateTrunc, "unit"),
        (exp.TimestampTrunc, "unit"),
    }
)

# Date part names, case-folded, across the dialects. A name outside this set in a date part slot
# may be a column the database reads (DuckDB ``date_diff(email, ...)``), so it is refused.
_DATE_PARTS: frozenset[str] = frozenset(
    {
        *("millennium", "millenniums", "millennia", "century", "centuries", "decade", "decades"),
        *("year", "years", "yr", "yrs", "y", "yy", "yyyy", "isoyear", "yearofweek", "yearofweekiso"),
        *("quarter", "quarters", "qtr", "qtrs", "q", "qq"),
        *("month", "months", "mon", "mons", "mm", "m"),
        *("week", "weeks", "w", "wk", "wks", "ww", "weekday", "weekofyear", "isoweek", "weekiso"),
        *("day", "days", "d", "dd", "dayofmonth", "dayofweek", "dayofweekiso", "dow", "dw", "isodow"),
        *("dayofyear", "doy", "dy"),
        *("hour", "hours", "h", "hh", "hr", "hrs"),
        *("minute", "minutes", "mi", "min", "mins", "n"),
        *("second", "seconds", "s", "sec", "secs", "ss"),
        *("millisecond", "milliseconds", "ms", "msec", "msecs"),
        *("microsecond", "microseconds", "us", "usec", "usecs", "mcs"),
        *("nanosecond", "nanoseconds", "ns", "nsec", "nsecs"),
        *("epoch", "epoch_second", "epoch_millisecond", "epoch_microsecond", "epoch_nanosecond"),
        *("timezone", "timezone_hour", "timezone_minute", "tz", "tzh", "tzm"),
    }
)

# Dialects whose date functions take the date part as a keyword, never as an expression, so an
# unquoted ``day`` there cannot be a column. Every other dialect, the unknown one included, is
# treated as DuckDB is: ``date_trunc(day, x)`` reads a column named ``day`` when the table has one.
_DATE_PART_KEYWORD_DIALECTS: frozenset[str] = frozenset({"snowflake", "bigquery", "tsql", "mysql"})


def _count_date_parts(expression: exp.Expr) -> int:
    """Count the known date parts of date functions in ``expression``; INTERVAL units are keywords."""
    return sum(
        1
        for node in expression.walk()
        if node.parent is not None
        and (type(node.parent), node.arg_key) in _DATE_PART_SLOTS
        and not isinstance(node.parent, exp.Interval)
        and isinstance(node, (exp.Var, exp.Literal))
        and node.name.casefold() in _DATE_PARTS
    )


def _count_keyword_extracts(sql: str | None, dialect: str | None) -> int:
    """
    Count the calls in ``sql`` written exactly ``EXTRACT(<unit> FROM ...)`` that sqlglot parses as one.

    The field of that form is a keyword in the grammar, so it never names a column; sqlglot makes
    the same node out of ``extract(day, x)`` and ``date_part(day, x)``, where ``day`` may be one.
    Each counted call makes its own date part in the statement, so the caller's count of date parts
    exceeds this one whenever any other date part is present. Nothing counts when the text is
    missing, does not tokenize or holds more than one statement.
    """
    if sql is None:
        return 0
    try:
        tokens = sqlglot.tokenize(sql, read=dialect)
    except Exception:
        return 0
    kinds = [token.token_type for token in tokens]
    if any(
        kind == TokenType.SEMICOLON and following != TokenType.SEMICOLON
        for kind, following in zip(kinds, kinds[1:])
    ):
        return 0
    count = 0
    for index, token in enumerate(tokens[:-3]):
        unit = tokens[index + 2]
        if not (
            token.text.casefold() == "extract"
            # A quoted "extract" names a function, which may take its first argument as an expression.
            and token.token_type != TokenType.IDENTIFIER
            and kinds[index + 1] == TokenType.L_PAREN
            and unit.token_type not in (TokenType.STRING, TokenType.IDENTIFIER)
            and unit.text.casefold() in _DATE_PARTS
            and kinds[index + 3] == TokenType.FROM
        ):
            continue
        depth = 0
        for end in range(index + 1, len(tokens)):
            depth += {TokenType.L_PAREN: 1, TokenType.R_PAREN: -1}.get(kinds[end], 0)
            if depth == 0:
                break
        else:
            continue
        try:
            call = sqlglot.parse_one(
                "SELECT " + sql[token.start : tokens[end].end + 1], read=dialect, error_level=ErrorLevel.RAISE
            )
        except Exception:
            continue
        # A sqlglot that parsed this form into something else would make it vouch for nothing.
        if call.expressions and isinstance(call.expressions[0], exp.Extract):
            count += 1
    return count


def _find_unchecked_date_parts(statement: exp.Expr, sql: str | None, dialect: str | None) -> list[str]:
    """
    Describe the date parts of ``statement`` that a database may read as a column.

    A date part must be a known date part name. Outside ``_DATE_PART_KEYWORD_DIALECTS`` a date
    function may read its date part as an expression, from whichever argument sqlglot took it
    (``date_add('epoch', INTERVAL '1 day', timezone)`` on PostgreSQL), so every date part a function
    makes is refused there, except ``EXTRACT(<unit> FROM ...)`` written in exactly that form (see
    :func:`_count_keyword_extracts`). The unit of an ``INTERVAL`` is a keyword and is not affected;
    one that sqlglot folds into a date function is a date part of that function and is refused.
    """
    found: set[str] = set()
    for node in statement.walk():
        if (
            node.parent is not None
            and (type(node.parent), node.arg_key) in _DATE_PART_SLOTS
            and isinstance(node, (exp.Var, exp.Literal))
            and node.name.casefold() not in _DATE_PARTS
        ):
            found.add("a date part that is not a known unit")
    if dialect not in _DATE_PART_KEYWORD_DIALECTS and (parts := _count_date_parts(statement)):
        # Each counted EXTRACT makes one date part of the statement; more counted than there are
        # means one was not parsed alike in context, so it vouches for nothing.
        if parts != _count_keyword_extracts(sql, dialect):
            found.add("a date function with a date part, other than EXTRACT(<unit> FROM ...)")
    return sorted(found)


# How a refusal names syntax outside the allowlist; anything else is named by its sqlglot type.
_SYNTAX_LABELS: Mapping[type[exp.Expr], str] = {
    exp.Parameter: "a $ parameter such as $1 or $name",
    exp.PositionalColumn: "a positional column reference such as #1",
    exp.Columns: "a COLUMNS(...) expression",
    exp.Dot: "a dotted name that is not a plain column reference, such as 't'.'col'",
}


def _describe_syntax(node: exp.Expr) -> str:
    """Name the syntax of ``node`` for a refusal."""
    return _SYNTAX_LABELS.get(type(node), f"the {type(node).__name__} syntax")


def _find_unchecked_syntax(
    statement: exp.Expr,
    column_policy: Mapping[_TableKey, frozenset[str]],
    default_schema: str | None,
    *,
    dialect: str | None,
    sql: str | None,
) -> list[str]:
    """
    Describe each part of ``statement`` the column check does not know to be safe, sorted and unique.

    Decided by the statement, its SQL text, the dialect and the names of the restricted tables
    alone. Besides the type and position of each node: every part of a column and every ``USING``
    name must be an unquoted identifier, a join must not be ``NATURAL``, a ``LATERAL VIEW`` is
    refused, a restricted table must not rename its columns with an alias column list
    (``customers AS t(x, y, id)``), and a date part must not be one a database may read as a column
    (see :func:`_find_unchecked_date_parts`).
    """
    found: set[str] = set(_find_unchecked_date_parts(statement, sql, dialect))
    for node in statement.walk():
        kind = type(node)
        if kind in _NAME_SLOTS:
            parent = node.parent
            if parent is None or (type(parent), node.arg_key) not in _NAME_SLOTS[kind]:
                found.add(f"a name in the {type(parent).__name__} syntax")
        elif kind not in _COLUMN_CHECKED_SYNTAX:
            found.add(_describe_syntax(node))
        elif kind is exp.Column:
            for key in ("this", "table", "db", "catalog"):
                part = node.args.get(key)
                if part is None or (key == "this" and isinstance(part, exp.Star)):
                    continue
                if not isinstance(part, exp.Identifier):
                    found.add(_SYNTAX_LABELS.get(type(part), "a column name that is not a plain identifier"))
                elif part.args.get("quoted"):
                    found.add("a quoted column identifier")
        elif kind is exp.Join:
            # NATURAL JOIN reads every column the two tables share without naming any of them.
            if node.args.get("method") == "NATURAL":
                found.add("a NATURAL JOIN")
            for item in node.args.get("using") or []:
                if not isinstance(item, exp.Identifier):
                    found.add("a JOIN ... USING item that is not a plain name")
                elif item.args.get("quoted"):
                    found.add("a quoted column identifier")
        elif kind is exp.Lateral and node.args.get("view"):
            found.add("a LATERAL VIEW")
        elif isinstance(node, exp.TableAlias) and node.columns:
            table = node.parent
            if isinstance(table, exp.Table) and _get_table_key(table, default_schema) in column_policy:
                # The list renames the table's columns by position, so ``id`` could be any of them.
                name = ".".join(part for part in (table.catalog, table.db, table.name) if part)
                found.add(f"a column alias list on {name}")
    return sorted(found)


def _find_source(scope: Scope, name: str) -> exp.Table | Scope | None:
    """
    Resolve a table alias in ``scope``, then in the enclosing scopes (a correlated subquery).

    A query is never its own source, nor a source of a query nested in it, so an alias that names
    ``scope`` or one of the scopes around it resolves to nothing.
    """
    chain = _list_enclosing_scopes(scope)
    for current in chain:
        source = current.sources.get(name)
        if source is not None and not any(source is outer for outer in chain):
            return source
    return None


def _list_sources(scope: Scope) -> list[exp.Table | Scope]:
    """Return what the ``FROM`` of ``scope`` reads; for a LATERAL scope, the items before it."""
    if isinstance(scope.expression, exp.Select):
        return [source for _, source in scope.selected_sources.values()]
    return list(scope.sources.values())


def _list_ancestors(node: exp.Expr) -> list[exp.Expr]:
    """Return the nodes that contain ``node``, nearest first."""
    ancestors: list[exp.Expr] = []
    current = node.parent
    while current is not None:
        ancestors.append(current)
        current = current.parent
    return ancestors


def _list_enclosing_scopes(scope: Scope) -> list[Scope]:
    """Return ``scope`` followed by every scope that contains it, innermost first."""
    chain: list[Scope] = []
    current: Scope | None = scope
    while current is not None:
        chain.append(current)
        current = current.parent
    return chain


def _find_enclosing_scope(node: exp.Expr, scope_by_node: Mapping[int, Scope]) -> Scope | None:
    """Return the scope of the nearest query that contains ``node``."""
    current: exp.Expr | None = node.parent
    while current is not None and id(current) not in scope_by_node:
        current = current.parent
    return scope_by_node[id(current)] if current is not None else None


def _get_sqlglot_output_names(scope: Scope) -> set[str]:
    """Return the case-folded names sqlglot gives the columns a query scope produces."""
    expression = scope.expression
    return (
        {name.casefold() for name in expression.named_selects} if isinstance(expression, exp.Query) else set()
    )


def _get_unquoted_name(identifier: exp.Expr | None) -> str | None:
    """
    Return the name of an unquoted identifier, or ``None``.

    A quoted name is case-sensitive on the database (``"EMAIL"`` is not ``email`` on PostgreSQL),
    while the check compares names case-folded, so a quoted name names nothing here.
    """
    if not isinstance(identifier, exp.Identifier) or identifier.args.get("quoted"):
        return None
    return identifier.name


def _list_alias_column_names(select: exp.Select) -> list[str | None]:
    """Return the column list of the derived table, CTE or LATERAL subquery that ``select`` is the body of."""
    node: exp.Expr = select
    while (parent := node.parent) is not None:
        if isinstance(parent, exp.SetOperation) and node.arg_key == "this":
            node = parent
            continue
        if not isinstance(parent, (exp.Subquery, exp.Lateral, exp.CTE)):
            break
        alias = parent.args.get("alias")
        if isinstance(alias, exp.TableAlias) and alias.columns:
            return [_get_unquoted_name(column) for column in alias.columns]
        node = parent
    return []


def _list_projection_names(select: exp.Select, *, include_columns: bool) -> list[str | None]:
    """Return the name each projection of ``select`` is given as written, or ``None`` for none."""
    names: list[str | None] = []
    for projection in select.expressions:
        if isinstance(projection, exp.Alias):
            names.append(_get_unquoted_name(projection.args.get("alias")))
        elif (
            include_columns
            and isinstance(projection, exp.Column)
            and not isinstance(projection.this, exp.Star)
        ):
            names.append(_get_unquoted_name(projection.this))
        else:
            names.append(None)
    return names


def _build_written_output_names(select: exp.Select) -> frozenset[str]:
    """
    Return the case-folded names the SQL as written gives the output columns of ``select``.

    A column list on the derived table, CTE or LATERAL subquery around it names the first columns;
    otherwise an unquoted ``AS`` alias or a column written directly gives the name. A literal,
    ``CAST`` or function without an alias gets none, though sqlglot and the databases make one up,
    and neither does a quoted name.
    """
    names = _list_projection_names(select, include_columns=True)
    listed = _list_alias_column_names(select)
    return frozenset(name.casefold() for name in [*listed, *names[len(listed) :]] if name)


def _build_select_list_output_names(select: exp.Select, *, include_columns: bool) -> frozenset[str]:
    """Return the case-folded names ``select`` gives its output columns, with or without plain columns."""
    names = _list_projection_names(select, include_columns=include_columns)
    return frozenset(name.casefold() for name in names if name)


def _build_order_by_output_names(select: exp.Select, *, dialect: str | None) -> frozenset[str]:
    """
    Return the case-folded output names a bare name in the ``ORDER BY`` of ``select`` may stand for.

    Only the select list gives them. A column list on the derived table or CTE around ``select``
    names its columns for the query outside, not inside: in
    ``WITH d(email) AS (SELECT id FROM customers ORDER BY email)`` the ``email`` is the table's.
    On SQLite only an ``AS`` alias counts, since a column written in the select list is read as an
    input column there.
    """
    return _build_select_list_output_names(
        select, include_columns=dialect not in _ORDER_BY_ALIAS_ONLY_DIALECTS
    )


def _get_order_by_output_names(query: exp.Expr) -> frozenset[str]:
    """Return the names recorded for ``query``; a SELECT that qualification replaced names nothing."""
    return (
        frozenset(query.meta.get(_ORDER_BY_OUTPUT_NAMES, ()))
        if isinstance(query, exp.Select)
        else frozenset()
    )


def _get_leftmost_select(expression: exp.Expr) -> exp.Expr:
    """Return the leftmost SELECT of a set operation, looking through parentheses and nesting."""
    while isinstance(expression, (exp.SetOperation, exp.Subquery)):
        expression = expression.this
    return expression


def _get_set_operation_output_names(scope: Scope) -> frozenset[str] | set[str]:
    """
    Return the names a bare name in the ``ORDER BY`` of a set operation may stand for.

    A set operation is named by the select list of its leftmost SELECT, not by a column list on the
    derived table or CTE around it. A SELECT that qualification replaced has no record of its names,
    so it names nothing.
    """
    expression = _get_leftmost_select(scope.expression)
    if isinstance(expression, exp.Select):
        return frozenset(expression.meta.get(_SELECT_LIST_OUTPUT_NAMES, ()))
    return _get_sqlglot_output_names(scope)


def _get_written_output_names(scope: Scope) -> frozenset[str] | set[str]:
    """
    Return the names a query scope's output columns were given in the SQL as written.

    A set operation is named by its leftmost SELECT. A SELECT that qualification replaced has no
    record of its names, so it names nothing: a name is then refused rather than trusted.
    """
    expression = _get_leftmost_select(scope.expression)
    if isinstance(expression, exp.Select):
        return frozenset(expression.meta.get(_WRITTEN_OUTPUT_NAMES, ()))
    return _get_sqlglot_output_names(scope)


_UNMATCHED_STAR_QUALIFIER = "a qualified * whose qualifier names no table or subquery in the query"


def _find_star_reads(
    statement: exp.Expr,
    column_policy: Mapping[_TableKey, frozenset[str]],
    default_schema: str | None,
    *,
    dialect: str | None,
) -> list[str]:
    """
    Describe every wildcard that expands to the columns of a restricted table.

    Any ``*`` counts, wherever it sits, because a function can take it (Snowflake
    ``OBJECT_CONSTRUCT(*)``) and a filter can read through it. The one exception is the
    argument of a plain ``COUNT(*)``, which reads no column; ``COUNT(* EXCLUDE (...))`` or
    ``COUNT(* ILIKE ...)`` is not plain.

    A ``t.*`` qualifier is matched the way the dialect folds names. A qualified ``*`` whose
    qualifier names no table or subquery in the query is refused, because there is no telling which
    table it expands (a struct field's ``s.*`` is included).
    """
    found: set[str] = set()
    copy = normalize_identifiers(statement.copy(), dialect=dialect)
    scopes = traverse_scope(copy)
    scope_by_node = {id(scope.expression): scope for scope in scopes}

    def list_restricted(sources: Sequence[exp.Table | Scope | None]) -> list[str]:
        return [
            source.name.casefold()
            for source in sources
            if isinstance(source, exp.Table) and _get_table_key(source, default_schema) in column_policy
        ]

    for node in copy.find_all(exp.Star):
        scope = _find_enclosing_scope(node, scope_by_node)
        parent = node.parent
        # Any modifier counts, so one sqlglot adds later is not exempt either.
        if isinstance(parent, exp.Count) and parent.this is node and not any(node.args.values()):
            continue
        if isinstance(parent, exp.Column):
            source = _find_source(scope, parent.table) if scope is not None else None
            if scope is not None and source is None:
                found.add(_UNMATCHED_STAR_QUALIFIER)
            sources = [source]
        else:
            sources = [source for _, source in scope.selected_sources.values()] if scope is not None else []
        found.update(f"SELECT * on {name}" for name in list_restricted(sources))
        if scope is None:
            found.add("a * wildcard outside any query")
    return sorted(found)


def _get_qualified_key(table: exp.Table) -> _TableKey:
    """Return the key of a table in qualified SQL, where "no default schema" is the placeholder."""
    catalog, schema, name = _get_table_key(table, None)
    return (catalog, None if schema == _DEFAULT_SCHEMA_PLACEHOLDER else schema, name)


# Dialects where a bare name in ORDER BY is the output column of that name, not an input column.
# PostgreSQL and MySQL document it; SQLite and DuckDB were run against a table with a same-named
# column; SQLite only for an ``AS`` alias, see ``_ORDER_BY_ALIAS_ONLY_DIALECTS``. The sqlglot name
# of an unresolved dialect is ``None``, which is not in the set: the name is then read as a column,
# so a restricted table's column is not hidden behind an alias.
_ORDER_BY_OUTPUT_NAME_DIALECTS: frozenset[str] = frozenset({"postgres", "mysql", "sqlite", "duckdb"})

# Dialects where a bare ORDER BY name matches only an AS alias, not a column written in the select
# list: SQLite resolves that name as an input column (run with a same-named column of another table).
_ORDER_BY_ALIAS_ONLY_DIALECTS: frozenset[str] = frozenset({"sqlite"})

# Dialects whose databases match a column name case-insensitively even when it was quoted, so a
# reflected "Email" is the column email there. SQLite and DuckDB were run; MySQL documents it.
_CASE_INSENSITIVE_COLUMN_DIALECTS: frozenset[str] = frozenset({"sqlite", "duckdb", "mysql"})


def is_case_sensitive_column_name(name: str, *, dialect: str | None) -> bool:
    """
    Report whether the database tells reflected column ``name`` apart from its lower-case spelling.

    SQLAlchemy reflects a case-insensitive name in lower case. A name with an upper-case letter is
    case-sensitive, and so is a ``quoted_name`` with ``quote`` set, which Oracle and Snowflake
    return for a column created as ``"email"``.
    """
    if dialect in _CASE_INSENSITIVE_COLUMN_DIALECTS:
        return False
    return getattr(name, "quote", None) is True or name != name.lower()


def _find_case_sensitive_spellings(names: Iterable[str], *, dialect: str | None) -> set[str]:
    """Return the case-folded form of each of ``names`` that the database tells apart from its lower case."""
    return {name.casefold() for name in names if is_case_sensitive_column_name(name, dialect=dialect)}


def find_visible_column_names(
    names: Sequence[str], allowed: frozenset[str] | None, *, dialect: str | None
) -> list[str]:
    """
    Return the reflected ``names`` the check may resolve a column to.

    Of an unrestricted table (``allowed`` is ``None``), every name but a case-sensitive one: a bare
    ``email`` does not read a column ``"Email"``. Of a restricted table, the allowed names that no
    case-sensitive column of the table spells another way.
    """
    if allowed is None:
        return [name for name in names if not is_case_sensitive_column_name(name, dialect=dialect)]
    # allowed_columns is case-folded and cannot say which of "Email" and email it names: neither is
    # readable.
    readable = allowed - _find_case_sensitive_spellings(names, dialect=dialect)
    return [name for name in names if name.casefold() in readable]


def _drop_case_sensitive_names(
    column_policy: Mapping[_TableKey, frozenset[str]],
    table_columns: Mapping[_TableKey, Sequence[str]],
    *,
    dialect: str | None,
) -> dict[_TableKey, frozenset[str]]:
    """
    Return ``column_policy`` without the allowed names that have a case-sensitive spelling.

    The spelling is looked up among the columns of the table the policy is for.
    """
    return {
        key: allowed - _find_case_sensitive_spellings(table_columns.get(key, ()), dialect=dialect)
        for key, allowed in column_policy.items()
    }


class _ColumnReadFinder:
    """Settles, for one qualified statement, which column reads a restricted table does not allow."""

    def __init__(
        self,
        column_policy: Mapping[_TableKey, frozenset[str]],
        mapped_names: Mapping[_TableKey, set[str]],
        scope_by_node: Mapping[int, Scope],
        dialect: str | None,
    ) -> None:
        self._orders_by_output_name = dialect in _ORDER_BY_OUTPUT_NAME_DIALECTS
        self._column_policy = column_policy
        self._mapped_names = mapped_names
        self._scope_by_node = scope_by_node
        self.denied: set[str] = set()
        self.ambiguous: set[str] = set()
        self.unverifiable: set[str] = set()

    def _is_restricted(self, source: exp.Table | Scope) -> bool:
        return isinstance(source, exp.Table) and _get_qualified_key(source) in self._column_policy

    def check_table_column(self, table: exp.Table, column: str) -> None:
        """Record a read of ``column`` on ``table`` that is not allowed or not found."""
        key = _get_qualified_key(table)
        name = column.casefold()
        if key in self._column_policy and (
            name not in self._column_policy[key] or name not in self._mapped_names[key]
        ):
            self.denied.add(f"{table.name.casefold()}.{name}")

    def _has_column(self, source: exp.Table | Scope, name: str) -> bool:
        if isinstance(source, exp.Table):
            return name in self._mapped_names.get(_get_qualified_key(source), ())
        return name in _get_written_output_names(source)

    def check_whole_row_references(self, qualified: exp.Expr) -> None:
        """Refuse a bare table alias (``SELECT c FROM t c``, ``row_to_json(c)``), which is the whole row."""
        for whole_row in qualified.find_all(exp.TableColumn):
            enclosing = _find_enclosing_scope(whole_row, self._scope_by_node)
            source = _find_source(enclosing, whole_row.name) if enclosing is not None else None
            if isinstance(source, exp.Table) and self._is_restricted(source):
                self.unverifiable.add(f"a whole-row reference to {source.name}")

    def check_columns(self, qualified: exp.Expr) -> None:
        """
        Check every column of ``qualified``, a statement whose columns were marked before qualification.

        A column written with a table alias is checked on that table. A column written bare is
        resolved here, never by the table qualification gave it: qualification also binds a name to
        an output alias of its own query (``l.ssn`` inside ``LATERAL (...) l``), which is not what
        the database reads. A bare column that qualification added names a projection (an ORDER BY
        position, or an item repeating a projection), and the projection itself is checked.
        """
        for column in qualified.find_all(exp.Column):
            if isinstance(column.this, exp.Star):
                continue
            name = column.name.casefold()
            scope = _find_enclosing_scope(column, self._scope_by_node)
            written: _WrittenColumn | None = column.meta.get(_WRITTEN_COLUMN)
            if scope is None:
                self.denied.add(name)
            elif column.table and (written is None or written.qualified):
                self._check_qualified_column(column, scope)
            elif not self._is_output_column_name(column, name, scope, added=written is None):
                self._resolve_bare_column(name, scope)

    def check_lost_columns(self, lost: Sequence[tuple[exp.Column, Sequence[exp.Expr]]]) -> None:
        """
        Check the written columns that qualification replaced, as they were written.

        ``lost`` pairs each such column with its ancestors before qualification. The column is
        checked in the scope of its nearest ancestor that is still a query, without the bare
        ``ORDER BY`` exception; with no such ancestor nothing can be checked, so it is refused.
        """
        for column, ancestors in lost:
            scope = next(
                (self._scope_by_node[id(node)] for node in ancestors if id(node) in self._scope_by_node), None
            )
            if scope is None:
                self.unverifiable.add("a column reference the check cannot follow")
            elif column.table:
                self._check_qualified_column(column, scope)
            else:
                self._resolve_bare_column(column.name.casefold(), scope)

    def _check_qualified_column(self, column: exp.Column, scope: Scope) -> None:
        """
        Check a column written with qualifiers, such as ``c.email`` or ``c.address.city``.

        The leftmost qualifier that names a source picks the table, and the part after it is the
        column read. When no qualifier names a source, the leftmost one is a column whose field is
        read (``address.city``, a struct field), so it is resolved as a bare name: the answer
        then does not depend on whether a restricted table has a column of that name.
        """
        parts = [part.name for part in column.parts]
        for index, qualifier in enumerate(parts[:-1]):
            source = _find_source(scope, qualifier)
            if isinstance(source, exp.Table):
                self.check_table_column(source, parts[index + 1])
                return
            if source is not None:
                return
        self._resolve_bare_column(parts[0].casefold(), scope)

    def _is_output_column_name(self, column: exp.Column, name: str, scope: Scope, *, added: bool) -> bool:
        """
        Report whether a bare ``column`` can only be an output column of its own query.

        A column qualification added names a projection it named itself. Otherwise only a name the
        SQL as written gives an output column counts: the database reads ``ORDER BY email`` after
        ``SELECT 'email'`` as a column of the table, not as the literal sqlglot calls ``email``. The
        column list of a derived table or CTE around the query does not count.
        """
        query = scope.expression
        if added:
            return name in _get_sqlglot_output_names(scope)
        if isinstance(query, exp.SetOperation):
            return name in _get_set_operation_output_names(scope)
        ordered = column.parent
        return (
            self._orders_by_output_name
            and isinstance(ordered, exp.Ordered)
            and isinstance(ordered.parent, exp.Order)
            and ordered.parent.parent is query
            and name in _get_order_by_output_names(query)
        )

    def _resolve_bare_column(self, name: str, scope: Scope) -> None:
        """
        Resolve a bare column name the way the database does, refusing whenever that is in doubt.

        The name is looked up in the sources of its own query, then in those of each enclosing
        query a correlated subquery or a LATERAL subquery can see. A source is a table, or a derived
        table, CTE or LATERAL subquery whose output columns are matched; the query the name sits in
        and the queries around it are never sources, so their output aliases resolve nothing.

        At every level passed, including those a derived table or CTE cannot see, a restricted
        table that does not allow the name refuses it, whether or not that table has the column:
        the answer must not depend on columns the cached list may miss or the agent may not learn
        of. A name that resolves to nothing is refused too.
        """
        chain = _list_enclosing_scopes(scope)
        restricted_seen: list[exp.Table] = []
        sees_level = True
        for level in chain:
            sources = [
                source for source in _list_sources(level) if not any(source is outer for outer in chain)
            ]
            restricted = [
                source for source in sources if isinstance(source, exp.Table) and self._is_restricted(source)
            ]
            restricted_seen.extend(restricted)
            blocking = [
                table for table in restricted if name not in self._column_policy[_get_qualified_key(table)]
            ]
            if blocking:
                self.denied.update(f"{table.name.casefold()}.{name}" for table in blocking)
                return
            matches = [source for source in sources if self._has_column(source, name)] if sees_level else []
            if matches:
                if len(matches) > 1:
                    self.ambiguous.add(name)
                return
            # Only a subquery in an expression, LATERAL included, sees the FROM of the query around it.
            sees_level = level.scope_type == ScopeType.SUBQUERY
        if restricted_seen:
            self.denied.update(f"{table.name.casefold()}.{name}" for table in restricted_seen)
        else:
            self.denied.add(name)

    def find_output_aliases(self, qualified: exp.Expr) -> set[str]:
        """
        Return the reported names that are also an output alias where they are used.

        Decided by the name and where it was written alone, never by whether a table has such a
        column, and over every column whichever way it was resolved, so that it cannot tell the two
        apart. A projection that qualification copied into ``GROUP BY`` for a position does not count.
        """
        reported = {entry.rsplit(".", 1)[-1] for entry in (*self.denied, *self.ambiguous)}
        aliases: set[str] = set()
        for column in qualified.find_all(exp.Column):
            name = column.name.casefold()
            scope = _find_enclosing_scope(column, self._scope_by_node)
            written: _WrittenColumn | None = column.meta.get(_WRITTEN_COLUMN)
            if (
                name in reported
                and written is not None
                and not written.qualified
                and not written.in_projection
                and scope is not None
                and isinstance(scope.expression, exp.Select)
                and name in _get_order_by_output_names(scope.expression)
            ):
                aliases.add(name)
        return aliases


_UNCHECKABLE_QUERY = (
    "Query could not be checked against allowed_columns. Write it with plainer SQL that names each "
    "column with its table alias."
)


def _list_using_names(select: exp.Select) -> set[str]:
    """Return the case-folded names in the ``JOIN ... USING`` lists of ``select``."""
    return {
        item.name.casefold()
        for join in select.args.get("joins") or []
        for item in join.args.get("using") or []
    }


def _find_denied_using_names(
    statement: exp.Expr, column_policy: Mapping[_TableKey, frozenset[str]], default_schema: str | None
) -> list[str]:
    """
    Report each ``JOIN ... USING`` name that a restricted table joined so far does not allow.

    The name is read from both sides of the join, so it is checked here, from the policy alone,
    before sqlglot would try to find it on each side.
    """
    denied: set[str] = set()
    for select in statement.find_all(exp.Select):
        from_ = select.args.get("from_")
        joined = [from_.this] if from_ is not None else []
        for join in select.args.get("joins") or []:
            joined.append(join.this)
            for item in join.args.get("using") or []:
                name = item.name.casefold()
                for table in joined:
                    if not isinstance(table, exp.Table):
                        continue
                    key = _get_table_key(table, default_schema)
                    if key in column_policy and name not in column_policy[key]:
                        denied.add(f"{table.name.casefold()}.{name}")
    return sorted(denied)


def has_bare_column_beside_other_sources(statement: exp.Expr, names: Collection[str]) -> bool:
    """
    Report whether a column in ``names`` is written bare inside a query that reads more than one source.

    Decided by how the query is written alone, so it can say whether qualifying the column could
    help without saying anything about which columns a table has.
    """
    for column in statement.find_all(exp.Column):
        if column.table or column.name.casefold() not in names:
            continue
        for select in (node for node in _list_ancestors(column) if isinstance(node, exp.Select)):
            if (select.args.get("from_") is not None) + len(select.args.get("joins") or []) > 1:
                return True
    return False


def find_qualifiers_read_as_columns(statement: exp.Expr, names: Collection[str]) -> list[str]:
    """
    Return the leftmost qualifiers in ``names`` that name no table or subquery where they are used.

    Such a qualifier is checked as a column of that name (``l.n`` inside ``LATERAL (...) l``,
    ``address.city``), so a refusal names it as one. Found from how the query is written alone,
    case-folded and sorted.
    """
    found = set()
    for column in statement.find_all(exp.Column):
        qualifier = column.parts[0].name.casefold()
        if column.table and qualifier in names and not _is_source_name_in_scope(column, qualifier):
            found.add(qualifier)
    return sorted(found)


def _is_source_name_in_scope(column: exp.Column, name: str) -> bool:
    """Report whether ``name`` is a table, subquery or CTE read by a query around ``column``, not its own."""
    ancestors = _list_ancestors(column)
    # A CTE can hang on a set operation as well as on a SELECT.
    for query in (node for node in ancestors if isinstance(node, (exp.Select, exp.SetOperation))):
        from_ = query.args.get("from_")
        items = [from_.this] if from_ is not None else []
        items.extend(join.this for join in query.args.get("joins") or [])
        with_ = query.args.get("with_")
        items.extend(with_.expressions if with_ is not None else [])
        if any(
            item.alias_or_name.casefold() == name and not any(item is ancestor for ancestor in ancestors)
            for item in items
        ):
            return True
    return False


def _describe_statement(statement: exp.Expr, where: str) -> str:
    """Name a statement type for a message, with the article that fits it."""
    name = type(statement).__name__
    return f"{'an' if name[0] in 'AEIOU' else 'a'} {name} statement on {where}"


def _is_projection(column: exp.Column, select: exp.Expr) -> bool:
    """Report whether ``column`` sits in the select list of ``select`` rather than a clause."""
    node: exp.Expr = column
    while node.parent is not None and node.parent is not select:
        node = node.parent
    return node.arg_key == "expressions"


def find_column_violations(
    statement: exp.Expr,
    *,
    column_policy: Mapping[_TableKey, frozenset[str]],
    table_columns: Mapping[_TableKey, Sequence[str]],
    default_schema: str | None,
    dialect: str | None,
    sql: str | None = None,
) -> ColumnScan:
    """
    Report every read of a column that a restricted table does not allow.

    A column is read whenever the result depends on it: in the select list, but also in
    ``WHERE``, ``JOIN``, ``GROUP BY``, a window, or a CTE body reached through an alias.
    So each column is resolved to its table with sqlglot's scope analysis, not by looking at
    the select list. Anything that cannot be resolved to a table is reported, never allowed:
    this is a guardrail, so a doubt means refuse.

    A statement that reaches a restricted table may use only the syntax in
    ``_COLUMN_CHECKED_SYNTAX``, with names only where ``_NAME_SLOTS`` allows them; anything else
    is reported by name before any column is resolved (see :func:`_find_unchecked_syntax`).

    The columns of a restricted table that the policy does not allow are dropped from
    ``table_columns`` first, so nothing below, sqlglot included, can depend on them: the report
    is a function of the statement, the allowed columns and the unrestricted tables' columns, and of
    whether an allowed name has a case-sensitive spelling on its restricted table, which involves
    only names the policy allows.

    A bare name resolves only to a column of a table or to an output column of a derived
    table, CTE or ``LATERAL`` subquery it reads from, named as the SQL is written (a column
    list, an ``AS`` alias or a column written directly), never to an output alias of its own query
    or of a query around it, nor to a column list of the derived table or CTE its own ``ORDER BY``
    sits in. Wherever the name is looked up, a restricted table that does not
    allow it reports it, whether or not the table (or the cached column list) has such a
    column. So a denied column, a column the restricted table lacks, and an output alias read
    in any clause at any depth are reported the same way, and the result never tells whether
    the restricted table has a column of a given name. A bare ``ORDER BY`` name passes only on
    a dialect known to read it as the output column, and only when the SQL gives an output
    column that name (a literal without an alias does not), and the ``ORDER BY`` of a set operation
    only names result columns. An ``ORDER BY`` or ``GROUP BY`` position, or an item that
    repeats a projection, is checked as that projection. A ``JOIN ... USING`` name is checked
    against the restricted tables joined so far, and a struct field ``name.field`` whose
    qualifier names no source is checked as the bare name ``name``. A written column that
    qualification replaced is checked from its written form.

    :param statement: One parsed statement. It is not modified; the work runs on copies.
    :param column_policy: Allowed column names (case-folded) of each restricted table.
    :param table_columns: Every column of each table the statement reaches, restricted or
        not (resolving an unqualified column needs all the tables in scope). A case-sensitive name
        of an unrestricted table (see :func:`is_case_sensitive_column_name`) is not matched by a
        bare name.
    :param default_schema: Schema of an unqualified table reference, or ``None``.
    :param dialect: sqlglot dialect used to normalize identifiers.
    :param sql: The SQL text ``statement`` was parsed from. It shows whether an ``EXTRACT`` was
        written ``EXTRACT(<unit> FROM ...)``, which the parsed statement does not; without it, that
        ``EXTRACT`` is refused like any other date function where the date part may be a column.
    :raises SQLSafetyError: With one fixed sentence if the statement cannot be analyzed, for
        whatever reason; the cause's text is not passed on, since it could name a column.
    """
    restricted = _find_restricted_tables(statement, column_policy, default_schema)
    if not restricted:
        return ColumnScan([], [], [], [])
    where = ", ".join(restricted)
    # The names the check cannot resolve are not allowed either: a restricted table that does not
    # allow a name must block it from being looked up further out, as it does a name it lacks.
    column_policy = _drop_case_sensitive_names(column_policy, table_columns, dialect=dialect)

    # DESCRIBE, EXPLAIN and DML can read a column (``UPDATE t SET a = secret``) through scopes
    # qualification is not verified to cover, so they are refused outright.
    if not isinstance(statement, exp.Query):
        return ColumnScan([], [], [_describe_statement(statement, where)], [])
    if (nested := next((n for n in statement.walk() if isinstance(n, _DML_TYPES)), None)) is not None:
        return ColumnScan([], [], [_describe_statement(nested, where)], [])

    # Returned before sqlglot sees the statement: qualification is not known to handle this syntax,
    # and an error it raised would hide the label behind _UNCHECKABLE_QUERY.
    if syntax := _find_unchecked_syntax(statement, column_policy, default_schema, dialect=dialect, sql=sql):
        return ColumnScan([], [], syntax, [])

    # A restricted table's columns that it does not allow never reach sqlglot or the checks below.
    # Every step after this one can then depend on the agent's query, the allowed columns and the
    # unrestricted tables only, never on whether a restricted table has some other column: no
    # error, rewrite or refusal can tell the agent that.
    visible_columns = {
        key: find_visible_column_names(names, column_policy.get(key), dialect=dialect)
        for key, names in table_columns.items()
    }
    if using_denied := _find_denied_using_names(statement, column_policy, default_schema):
        return ColumnScan(using_denied, [], [], [])

    mapped_names = {key: {name.casefold() for name in names} for key, names in visible_columns.items()}
    tree: dict[str, Any] = {}
    for (catalog, schema, table), names in visible_columns.items():
        # sqlglot rejects a table with no columns; one whose columns are all denied stays unknown.
        if catalog is None and names:
            # The type is irrelevant to qualification, and a reflected type string
            # (``USER-DEFINED``) may not parse.
            tree.setdefault(schema or _DEFAULT_SCHEMA_PLACEHOLDER, {})[table] = dict.fromkeys(names, "TEXT")

    # Broad on purpose: whatever sqlglot raises, its text may name a column, so none of it is
    # passed on, and the query is refused.
    try:
        unverifiable = set(_find_star_reads(statement, column_policy, default_schema, dialect=dialect))
        written = statement.copy()
        for query in written.find_all(exp.Select):
            query.meta[_WRITTEN_OUTPUT_NAMES] = _build_written_output_names(query)
            query.meta[_ORDER_BY_OUTPUT_NAMES] = _build_order_by_output_names(query, dialect=dialect)
            query.meta[_SELECT_LIST_OUTPUT_NAMES] = _build_select_list_output_names(
                query, include_columns=True
            )
        written_columns: list[tuple[exp.Column, list[exp.Expr]]] = []
        for column in written.find_all(exp.Column):
            select = column.find_ancestor(exp.Select)
            column.meta[_WRITTEN_COLUMN] = _WrittenColumn(
                qualified=bool(column.table),
                in_projection=select is not None and _is_projection(column, select),
            )
            # qualify replaces a bare USING column with the joined columns, which are checked, and
            # the USING name itself was checked above.
            if column.table or select is None or column.name.casefold() not in _list_using_names(select):
                written_columns.append((column, _list_ancestors(column)))
        qualified = qualify(
            written,
            dialect=dialect,
            db=default_schema or _DEFAULT_SCHEMA_PLACEHOLDER,
            schema=MappingSchema(tree, dialect=dialect, normalize=True),
            expand_alias_refs=False,
            # Left to the column check below: sqlglot's own "Unknown column" error would tell a
            # column that does not exist from one that is denied.
            allow_partial_qualification=True,
            validate_qualify_columns=False,
            quote_identifiers=False,
        )
        scopes = traverse_scope(qualified)
        finder = _ColumnReadFinder(
            column_policy, mapped_names, {id(scope.expression): scope for scope in scopes}, dialect
        )
        finder.check_columns(qualified)
        # A written column that qualification replaced is not in the qualified tree any more.
        kept = {id(column) for column in qualified.find_all(exp.Column)}
        finder.check_lost_columns([entry for entry in written_columns if id(entry[0]) not in kept])
        finder.check_whole_row_references(qualified)
        output_aliases = finder.find_output_aliases(qualified)
    except Exception as e:
        raise SQLSafetyError(_UNCHECKABLE_QUERY) from e
    unverifiable.update(finder.unverifiable)
    return ColumnScan(
        sorted(finder.denied),
        sorted(finder.ambiguous),
        sorted(unverifiable),
        sorted(output_aliases),
    )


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


def _is_in_same_named_cte(table: exp.Table) -> bool:
    """Report whether ``table`` sits inside the definition of a CTE with the same name."""
    name = table.name.casefold()
    return any(isinstance(node, exp.CTE) and node.alias.casefold() == name for node in _list_ancestors(table))


def _find_restricted_references(
    statement: exp.Expr, column_policy: Mapping[_TableKey, frozenset[str]], default_schema: str | None
) -> list[tuple[exp.Table, _TableKey]]:
    """
    Return every reference in ``statement`` to a table with a column policy, with its key.

    A reference taken for a CTE that sits inside a same-named CTE's own definition is refused: with
    ``RECURSIVE`` it is taken for that CTE, but DuckDB reads the table there when the definition is
    not a recursive ``UNION`` and in the first branch of one.
    """
    target_ids = _find_write_target_ids(statement)
    references = []
    for table in statement.find_all(exp.Table):
        key = _get_table_key(table, default_schema)
        if _is_cte_reference(table, target_ids):
            if key in column_policy and _is_in_same_named_cte(table):
                raise SQLSafetyError(
                    f"Query uses a CTE named {_get_display_name(table)} inside its own definition, "
                    "which is not supported on a table with allowed_columns. Rename the CTE."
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
    attached to it (``TABLESAMPLE``, ``PIVOT``, hints, ...), and a result that does not parse back
    to the expected subqueries.

    :param statement: The one statement parsed from ``sql``, not a copy: the positions of its
        names in ``sql`` are used.
    :param sql: The SQL text ``statement`` was parsed from. It must hold that one statement only,
        which the caller ensures: a second statement in it is neither checked nor narrowed.
    :param column_policy: Allowed column names (case-folded) of each restricted table.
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
        name = type(statement).__name__
        raise SQLSafetyError(
            "Query uses a statement that cannot be narrowed to allowed_columns: "
            f"{'an' if name[0] in 'AEIOU' else 'a'} {name} statement. "
            f"Use {schema_tool_name} to see the columns you may query."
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
            for name in find_visible_column_names(get_column_names(key), column_policy[key], dialect=dialect)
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


def validate_sql(
    sql: str,
    *,
    allowed_types: tuple[type[exp.Expr], ...] | None = None,
    dialect: str | None = None,
    allow_multiple_statements: bool = False,
    allow_read_only_metadata: bool = False,
    dialect_readings: tuple[str | None, ...] | None = None,
) -> list[exp.Expr]:
    """
    Parse SQL and verify all statements are in the allowed types list.

    By default, only a single SELECT-family statement is allowed. Multi-statement
    SQL (separated by semicolons) is rejected unless ``allow_multiple_statements=True``,
    because multi-statement inputs can hide dangerous operations after a benign SELECT.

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
    :return: List of parsed sqlglot Expression objects.
    :raises SQLSafetyError: If the SQL is empty, contains disallowed statement types,
        contains a comment or a Unicode escape, or has multiple statements when not
        permitted.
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
