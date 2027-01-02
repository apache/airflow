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
"""Operator for generating SQL queries from natural language using LLMs."""

from __future__ import annotations

from collections.abc import Sequence
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar

try:
    from airflow.providers.common.ai.utils.sql_validation import (
        _QUOTED_IDENTIFIER_SOURCE,
        DATAFUSION_DIALECT_READINGS,
        DEFAULT_ALLOWED_TYPES,
        SQLSafetyError,
        _escape_unprintable,
        canonical_allowed_functions,
        canonical_allowed_tables,
        find_allowed_tables_violations,
        parse_sql as _parse_sql,
        resolve_sqlglot_dialect,
        validate_sql as _validate_sql,
    )
except ImportError as e:
    from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

    raise AirflowOptionalProviderFeatureException(e)

from pydantic_ai.exceptions import ModelRetry, UnexpectedModelBehavior

from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.providers.common.ai.utils.schema_context import format_columns_for_prompt
from airflow.providers.common.ai.utils.usage import coerce_usage_limits
from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from pydantic_ai import Agent
    from sqlglot import exp

    from airflow.providers.common.ai.utils.sql_validation import AllowedTablesViolations
    from airflow.providers.common.sql.config import DataSourceConfig
    from airflow.providers.common.sql.hooks.sql import DbApiHook
    from airflow.sdk import Context

# Distinguishes "allowed_tables not passed" (no restriction) from an explicit value, as in
# SQLToolset: an explicit None is rejected like [], so an allow-list a Dag builds at parse
# time (e.g. from a missing Variable) can never resolve to "allow every table".
_UNSET: Any = object()


def _last_sql_refusal(error: BaseException) -> SQLSafetyError | None:
    """Return the ``SQLSafetyError`` behind pydantic-ai giving up on output retries, if any."""
    cause = error.__cause__
    while cause is not None:
        if isinstance(cause, SQLSafetyError):
            return cause
        cause = cause.__cause__
    return None


_TABLE_WARNINGS_URL = (
    "https://airflow.apache.org/docs/apache-airflow-providers-common-ai/stable/operators/llm_sql.html"
    "#howto-operator-llm-sql-table-warnings"
)


class LLMSQLQueryOperator(LLMOperator):
    """
    Generate SQL queries from natural language using an LLM.

    Inherits from :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`
    for LLM access and optionally uses a
    :class:`~airflow.providers.common.sql.hooks.sql.DbApiHook`
    for schema introspection. The operator generates SQL but does not execute it —
    the generated SQL is returned as XCom and can be passed to
    ``SQLExecuteQueryOperator`` or used in downstream tasks.

    When ``system_prompt`` is provided, it is appended to the built-in SQL safety
    instructions — use it for domain-specific guidance (e.g. "prefer CTEs over
    subqueries", "always use LEFT JOINs").

    :param prompt: Natural language description of the desired query.
    :param llm_conn_id: Connection ID for the LLM provider.
    :param model_id: Model identifier (e.g. ``"openai:gpt-6.1-sol"``).
        Overrides the model stored in the connection's extra field.
    :param fallback_conn_ids: Connection IDs to fail over to, in order, when
        the primary provider is unavailable. Overrides the ``fallback_conn_ids``
        set in the connection's extra field. ``None`` (default) reads the
        connection's own extra field; an explicit ``[]`` disables a chain
        configured there. See
        :class:`~airflow.providers.common.ai.hooks.pydantic_ai.PydanticAIHook`
        for how blank entries in the list are dropped.
    :param system_prompt: Additional instructions appended to the built-in SQL
        safety prompt. Use for domain-specific guidance.
    :param model_settings: Pydantic AI ``ModelSettings`` for the model call, such as
        ``temperature`` or ``max_tokens``. See :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.
    :param output_retries: How many times the model is asked again when its output
        fails validation. See :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.
    :param db_conn_id: Connection ID for database schema introspection.
        The connection must resolve to a ``DbApiHook``.
    :param table_names: Tables to include in the LLM's schema context.
        Requires ``db_conn_id`` for automatic introspection unless ``schema_context`` is provided.
        With validation enabled and no ``allowed_tables``, SQL that references a table other than
        these and ``datasource_config.table_name`` is still returned, and the task logs a warning.
        Entries are ``table`` or ``schema.table``. For most databases, introspection cannot read a
        ``schema.table`` entry, so describe it with ``schema_context``. A value the check
        cannot use, including one that is empty once rendered, is logged as a warning too; the check
        itself does not fail the task.
        With ``datasource_config`` set, its table is still compared when ``table_names`` is empty.
    :param schema_context: Manual schema context string. When provided, it replaces schema
        introspection for every table, including ``datasource_config``'s, so it must cover
        every table the query needs.
    :param validate_sql: Whether to validate generated SQL via AST parsing.
        Default ``True`` (safe by default).
    :param allowed_sql_types: SQL statement types to allow.
        Default: ``(Select, Union, Intersect, Except)``.
    :param allowed_tables: Tables the generated SQL may reference, as ``table`` or
        ``schema.table`` entries. When set, SQL that reaches any other table, or uses a
        construct that cannot be checked against the list, is rejected with
        ``SQLSafetyError``: this includes SQL comments, quoted identifiers, table-valued
        functions and functions sqlglot does not recognize. The model is told the allowed
        tables, and a refused answer is sent back to it as long as ``output_retries``
        allows. Matching ignores ASCII case; without ``default_schema``, an unqualified entry
        matches only unqualified references (``orders`` does not match ``sales.orders``)
        and catalog-qualified references never match. Not a template field, so the
        allow-list is fixed when the Dag is parsed rather than at run time. Requires
        ``validate_sql=True`` and a SQL dialect (``dialect``, or ``db_conn_id`` to detect it),
        and must name at least one table. Replaces ``table_names`` and ``datasource_config`` in
        the table check; an explicit ``None`` is rejected like an empty list.
    :param allowed_functions: Trusted functions that may run even if the SQL dialect
        normally blocks them, e.g. ``["read_parquet"]`` on DuckDB. Use the package name
        for package members (``dbms_lock.sleep``). Matching ignores ASCII case. The table
        check also permits listed scalar functions that sqlglot does not recognize.
        By default, unrecognized functions trigger a refusal with ``allowed_tables``
        or a warning with ``table_names`` or ``datasource_config``. Listing a function
        does not permit its use as a table source.
    :param default_schema: Schema that unqualified names resolve to in the table check, so that
        ``orders`` and ``<default_schema>.orders`` are the same table. Does not change schema
        introspection. Without it, ``orders`` does not match ``public.orders``.
    :param dialect: SQL dialect for parsing (``postgres``, ``mysql``, etc.).
        Auto-detected from the database hook if not set.
    :param datasource_config: A
        :class:`~airflow.providers.common.sql.config.DataSourceConfig` for an object-storage
        table whose schema is introspected through DataFusion. The DataFusion engine of
        ``common.sql`` pins ``datafusion`` below 52. Without ``db_conn_id`` or ``dialect``,
        ``validate_sql`` reads the generated SQL as DataFusion would, so run it on DataFusion.

    ``usage_limits`` is inherited from
    :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.

    Human-in-the-Loop approval parameters are inherited from
    :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`
    (``require_approval``, ``approval_timeout``, ``on_approval_timeout``,
    ``allow_modifications``, ``approval_notifiers``, ``approval_assigned_users``,
    ``fail_on_reject``, ``ignore_downstream_trigger_rules``).
    When ``allow_modifications=True`` and the reviewer edits the SQL, the
    modified query is re-validated against the same safety rules before being
    returned, unless ``validate_sql=False``.
    """

    template_fields: Sequence[str] = (
        *LLMOperator.template_fields,
        "db_conn_id",
        "table_names",
        "schema_context",
    )

    # Runs its own execute() without the confidence gate; a decision_policy is rejected at construction.
    supports_decision_policy: ClassVar[bool] = False

    def __init__(
        self,
        *,
        db_conn_id: str | None = None,
        table_names: list[str] | None = None,
        schema_context: str | None = None,
        validate_sql: bool = True,
        allowed_sql_types: tuple[type[exp.Expr], ...] = DEFAULT_ALLOWED_TYPES,
        allowed_tables: list[str] = _UNSET,
        allowed_functions: list[str] | None = None,
        dialect: str | None = None,
        datasource_config: DataSourceConfig | None = None,
        default_schema: str | None = None,
        **kwargs: Any,
    ) -> None:
        if "output_type" in kwargs:
            raise TypeError(
                "LLMSQLQueryOperator does not accept 'output_type'; it always returns the generated SQL as str."
            )
        if allowed_tables is not _UNSET:
            if not allowed_tables:
                raise ValueError(
                    f"allowed_tables must name at least one table, got {allowed_tables!r}. Omit the "
                    "argument to allow every table. An empty or missing value is rejected rather than "
                    "read as 'no restriction' so that an allow-list built at runtime cannot silently widen."
                )
            if not validate_sql:
                raise ValueError(
                    "allowed_tables requires validate_sql=True; it is enforced on the parsed SQL."
                )
            if not dialect and not db_conn_id:
                raise ValueError(
                    "allowed_tables requires a SQL dialect so the query is parsed the way the database "
                    "reads it: set dialect, or db_conn_id to detect it from the database hook."
                )
            # Called for validation only, so a malformed list fails when the Dag is parsed;
            # _check_sql recomputes both from the attributes it enforces.
            canonical_allowed_tables(allowed_tables)
        # A generator can be read only once, and the check reads the names on every call. A string
        # is left as is so the check refuses it instead of reading its characters as names.
        if allowed_functions is not None and not isinstance(allowed_functions, str):
            allowed_functions = list(allowed_functions)
        canonical_allowed_functions(allowed_functions)
        if default_schema is not None and (not default_schema.strip() or "." in default_schema):
            raise ValueError(f"default_schema must be a single schema name, got {default_schema!r}.")
        super().__init__(**kwargs)
        self.default_schema = default_schema.strip() if default_schema is not None else None
        self.db_conn_id = db_conn_id
        self.table_names = table_names
        # Tells a template that rendered to None apart from an omitted argument.
        self._has_table_names = table_names is not None
        self.schema_context = schema_context
        self.validate_sql = validate_sql
        self.allowed_sql_types = allowed_sql_types
        self.allowed_tables: list[str] | None = None if allowed_tables is _UNSET else allowed_tables
        self.allowed_functions = allowed_functions
        self.dialect = dialect
        self.datasource_config = datasource_config

    @cached_property
    def db_hook(self) -> DbApiHook | None:
        """Return DbApiHook for the configured database connection, or None."""
        if not self.db_conn_id:
            return None
        from airflow.providers.common.sql.hooks.sql import DbApiHook

        connection = BaseHook.get_connection(self.db_conn_id)
        hook = connection.get_hook()
        if not isinstance(hook, DbApiHook):
            raise ValueError(
                f"Connection {self.db_conn_id!r} does not provide a DbApiHook. Got {type(hook).__name__}."
            )
        return hook

    def build_agent(self) -> Agent[object, Any]:
        """
        Build the agent this task runs.

        Reads the table schemas to build the system prompt, so it needs the database
        connection, as ``execute`` does.
        """
        agent = self._create_agent(
            output_type=str, instructions=self._build_system_prompt(self._get_schema_context())
        )
        if self.allowed_tables is not None:
            agent.output_validator(self._retry_unsafe_sql)
        return agent

    def execute(self, context: Context) -> str:
        if self.require_approval:
            self.validate_approval_prompt()  # type: ignore[misc]

        # Coerced first so a bad rendered value fails before the expensive setup below.
        usage_limits = coerce_usage_limits(self.usage_limits)

        if self.allowed_tables is not None:
            self._require_dialect()  # before any tokens are spent; _check_sql repeats it

        agent = self.build_agent()
        try:
            result = self._run_llm(context, agent, self.prompt, usage_limits=usage_limits)
        except UnexpectedModelBehavior as e:
            # Once output_retries run out, pydantic-ai reports its own error with the last
            # refusal only in the cause chain; surface the documented SQLSafetyError instead.
            refusal = _last_sql_refusal(e)
            if refusal is None:
                raise
            raise SQLSafetyError(str(refusal)) from e
        sql = self._strip_llm_output(result.output, dialect=self._resolved_dialect)

        if self.validate_sql:
            self._check_sql(sql)

        self.log.info("Generated SQL:\n%s", sql)

        if self.require_approval:
            self.defer_for_approval(context, sql)  # type: ignore[misc]

        self._clear_usage_budget(context)
        return sql

    def execute_complete(
        self,
        context: Context,
        generated_output: str,
        event: dict[str, Any],
        decision: dict[str, Any] | None = None,
    ) -> Any:
        """Resume after human review, re-validating if the reviewer modified the SQL."""
        output = self._complete_review(context, generated_output, event, decision)
        if output is not None and output != generated_output:
            output = self._strip_llm_output(output, dialect=self._resolved_dialect)
            if self.validate_sql:
                self._check_sql(output)
        self._clear_usage_budget(context)
        return output

    def _retry_unsafe_sql(self, output: str) -> str:
        """Send a refusal back to the model so ``output_retries`` lets it rewrite the query."""
        try:
            self._check_sql(self._strip_llm_output(output, dialect=self._resolved_dialect))
        except SQLSafetyError as e:
            raise ModelRetry(str(e)) from e
        return output

    def _check_sql(self, sql: str) -> None:
        """
        Validate the statement types of ``sql`` and the tables it references.

        A table outside ``allowed_tables`` is refused. Without ``allowed_tables``, one outside
        ``table_names`` and ``datasource_config`` is only logged.
        """
        statements = _validate_sql(
            sql,
            allowed_types=self.allowed_sql_types,
            dialect=self._resolved_dialect,
            dialect_readings=self._dialect_readings,
            allowed_functions=canonical_allowed_functions(self.allowed_functions),
        )
        if self.allowed_tables is not None:
            self._enforce_allowed_tables(statements)
            return
        try:
            self._warn_outside_table_scope(sql, statements)
        except Exception:
            # Dags setting only table_names or datasource_config ran without this check, so a
            # failure inside it must not fail them.
            self.log.warning(
                "Could not check the generated SQL against table_names and datasource_config. "
                "The SQL is returned unchanged.",
                exc_info=True,
            )

    def _enforce_allowed_tables(self, statements: list[exp.Expr]) -> None:
        """Refuse SQL that reaches past ``allowed_tables``."""
        # Also reached when Human-in-the-Loop review resumes, possibly on another worker.
        self._require_dialect()
        if not self.allowed_tables:
            raise ValueError("allowed_tables must name at least one table.")
        violations = self._find_table_violations(statements, self.allowed_tables)
        if violations.unverifiable_sources:
            raise SQLSafetyError(
                "SQL uses a data source that cannot be checked against allowed_tables: "
                f"{'; '.join(violations.unverifiable_sources)}."
            )
        if violations.disallowed_tables:
            raise SQLSafetyError(
                "SQL references tables that are not in allowed_tables: "
                f"{_escape_unprintable(', '.join(violations.disallowed_tables))}. "
                f"Allowed tables: {', '.join(self.allowed_tables)}."
            )

    def _warn_outside_table_scope(self, sql: str, statements: list[exp.Expr]) -> None:
        """Log what ``sql`` reaches past ``table_names`` and ``datasource_config``."""
        scope = self._get_table_scope()
        if not scope:
            return
        if self._resolved_dialect is None:
            # A datasource_config alone, so DataFusion SQL. The postgres reading recognizes
            # functions such as now() and to_date() that the default one does not.
            statements = _parse_sql(sql, dialect="postgres")
        violations = self._find_table_violations(statements, scope)
        if violations.unverifiable_sources:
            quoted = any(
                source.startswith(_QUOTED_IDENTIFIER_SOURCE) for source in violations.unverifiable_sources
            )
            self.log.warning(
                "Parts of the generated SQL cannot be checked against table_names and datasource_config: "
                "%s. The SQL is returned unchanged. Set allowed_tables to reject such SQL.%s",
                "; ".join(violations.unverifiable_sources),
                " If a table name does not need quotes, ask for unquoted table names in system_prompt."
                if quoted
                else "",
            )
        if violations.disallowed_tables:
            # Adding a catalog-qualified name to table_names turns the check off, and adding a
            # misspelled CTE declares a table that does not exist, so both come before adding.
            misspelled = [name for name in violations.disallowed_tables if name in violations.near_miss_ctes]
            if any(name.count(".") > 1 for name in violations.disallowed_tables):
                fix = "A name with a catalog never matches, so ask for names without one in system_prompt."
            elif misspelled:
                spellings = ", ".join(" or ".join(violations.near_miss_ctes[name]) for name in misspelled)
                fix = f"To read the CTE, write {_escape_unprintable(spellings)}."
            else:
                fix = "If the query should read them, add them to table_names"
                # Without these, the added entry can fail the task during schema introspection.
                if not self.db_conn_id or any("." in name for name in violations.disallowed_tables):
                    fix += " and describe the tables in schema_context"
                fix += "."
            self.log.warning(
                "The generated SQL references tables that are not in table_names or datasource_config: %s. "
                "%s See %s",
                _escape_unprintable(", ".join(violations.disallowed_tables)),
                fix,
                _TABLE_WARNINGS_URL,
            )

    def _find_table_violations(
        self, statements: list[exp.Expr], tables: list[str]
    ) -> AllowedTablesViolations:
        """Compare what ``statements`` reference with ``tables``."""
        return find_allowed_tables_violations(
            statements,
            canonical_allowed_tables(tables, self.default_schema),
            default_schema=self.default_schema,
            allowed_functions=canonical_allowed_functions(self.allowed_functions),
            dialect=self._resolved_dialect,
        )

    def _get_table_scope(self) -> list[str]:
        """
        Return the tables ``table_names`` and ``datasource_config`` declare for the SQL to reference.

        Empty means there is nothing to check against; a value that cannot be used is logged.
        Read from the current attributes on each call, because ``table_names`` is rendered after
        construction and a resumed review may run on another worker.
        """
        if isinstance(self.table_names, str) and self.table_names.strip():
            self.log.warning(
                "table_names must be a list of table names, got the string %r. "
                "The generated SQL is not checked against table_names and datasource_config.",
                self.table_names,
            )
            return []
        names = [] if isinstance(self.table_names, str) else list(self.table_names or [])
        if not names and self._has_table_names:
            self.log.warning(
                "table_names is empty (%r), so the generated SQL is not checked against it. "
                "Fix the value it renders from, or omit table_names.",
                self.table_names,
            )
        if self.datasource_config:
            names.append(self.datasource_config.table_name)
        if not names:
            return []
        if self._resolved_dialect is None and not self._dialect_readings:
            self.log.warning(
                "No SQL dialect could be resolved from dialect=%r or db_conn_id=%r, so the generated SQL "
                "is not checked against table_names and datasource_config. Set dialect to check it.",
                self.dialect,
                self.db_conn_id,
            )
            return []
        for name in names:
            if not isinstance(name, str):
                self.log.warning(
                    "table_names entries must be strings, got %r. The generated SQL is not checked "
                    "against table_names and datasource_config.",
                    name,
                )
                return []
            schema, _, table = name.rpartition(".")
            if not table or "." in schema or name.startswith("."):
                self.log.warning(
                    "Only 'table' or 'schema.table' names can be compared, got %r. The generated SQL "
                    "is not checked against table_names and datasource_config.",
                    name,
                )
                return []
        return names

    def _require_dialect(self) -> None:
        """Refuse to enforce ``allowed_tables`` without a dialect, which could misread the SQL."""
        if self._resolved_dialect is None:
            raise ValueError(
                f"allowed_tables requires a SQL dialect, but none could be resolved from "
                f"dialect={self.dialect!r} or the hook of db_conn_id={self.db_conn_id!r}. Set dialect."
            )

    @staticmethod
    def _strip_llm_output(raw: str, *, dialect: str | None = None) -> str:
        """Strip whitespace and markdown code fences from LLM output."""
        text = raw.strip()
        if text.startswith("```"):
            lines = text.split("\n")
            if len(lines) >= 2:
                # Remove opening fence (```sql, ```, etc.) and closing fence
                end = -1 if lines[-1].strip().startswith("```") else len(lines)
                text = "\n".join(lines[1:end]).strip()
            elif text.endswith("```") and len(text) > 6:
                # Whole fenced block on one line, e.g. "```sql SELECT 1```" -> "SELECT 1".
                # Only drop the leading word if it's a known tag, so a real keyword
                # like "SELECT" is never mistaken for one.
                inner = text[3:-3].strip()
                tags = {"sql", *([dialect.lower()] if dialect else [])}
                first_word, sep, rest = inner.partition(" ")
                if sep and first_word.lower() in tags:
                    inner = rest.strip()
                text = inner
        return text

    def _get_schema_context(self) -> str:
        """Return schema context from manual override or database introspection."""
        if self.schema_context:
            return self.schema_context
        if self.table_names and not self.db_conn_id:
            raise ValueError(
                "'db_conn_id' is required when using 'table_names'; "
                "alternatively, provide 'schema_context' to supply the schema manually."
            )
        if (self.db_hook and self.table_names) or self.datasource_config:
            return self._introspect_schemas()

        return ""

    def _introspect_schemas(self) -> str:
        """Build schema context by introspecting tables via the database hook."""
        parts: list[str] = []
        if isinstance(self.table_names, str) and self.table_names:
            self.log.warning(
                "table_names is the string %r, not a list, so each of its characters is looked up as a "
                "table name. Pass a list of table names.",
                self.table_names,
            )
        for table in self.table_names or []:
            columns = self.db_hook.get_table_schema(table)  # type: ignore[union-attr]
            if not columns:
                self.log.warning("Table %r returned no columns — it may not exist.", table)
                continue
            col_info = format_columns_for_prompt(columns)
            parts.append(f"Table: {table}\nColumns: {col_info}")
        if not parts and self.table_names:
            raise ValueError(
                f"None of the requested tables ({self.table_names}) returned schema information. "
                "Check that the table names are correct and the database connection has access."
            )

        if self.datasource_config:
            object_storage_schema = self._introspect_object_storage_schema(self.datasource_config)
            col_info = format_columns_for_prompt(object_storage_schema)
            parts.append(f"Table: {self.datasource_config.table_name}\nColumns: {col_info}")

        return "\n\n".join(parts)

    def _introspect_object_storage_schema(self, ds_config: DataSourceConfig) -> list[dict[str, str]]:
        """Use DataFusion Engine to get the schema of object stores."""
        try:
            from airflow.providers.common.sql.datafusion.engine import DataFusionEngine
        except ImportError as e:
            from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

            raise AirflowOptionalProviderFeatureException(
                "Object-storage schema introspection requires the `datafusion` extra of "
                "apache-airflow-providers-common-sql. Install it with: "
                'pip install "apache-airflow-providers-common-sql[datafusion]"'
            ) from e

        engine = DataFusionEngine()
        engine.register_datasource(ds_config)
        return engine.get_table_schema(ds_config.table_name)

    def _build_system_prompt(self, schema_info: str) -> str:
        """Construct the system prompt for the LLM."""
        dialect_label = self._resolved_dialect or "SQL"
        prompt = (
            f"You are a {dialect_label} expert. "
            "Generate a single SQL query based on the user's request.\n"
            "Return ONLY the SQL query, no explanation or markdown.\n"
        )
        if schema_info:
            prompt += f"\nAvailable schema:\n{schema_info}\n"
        prompt += (
            "\nRules:\n"
            "- Generate only SELECT queries (including CTEs, JOINs, subqueries, UNION)\n"
            "- Never generate data modification statements "
            "(INSERT, UPDATE, DELETE, DROP, etc.)\n"
            "- Use proper syntax for the specified dialect\n"
            "- Do not include SQL comments or /*+ ... */ optimizer hints\n"
        )
        if self.allowed_tables is not None:
            prompt += (
                f"- Only reference these tables: {', '.join(self.allowed_tables)}\n"
                "- Write table names unquoted and exactly as listed\n"
            )
        if self.system_prompt:
            prompt += f"\nAdditional instructions:\n{self.system_prompt}\n"
        return prompt

    @cached_property
    def _resolved_dialect(self) -> str | None:
        """
        Resolve the SQL dialect from explicit parameter or database hook.

        Normalizes SQLAlchemy dialect names to sqlglot equivalents
        (e.g. ``postgresql`` → ``postgres``).
        """
        raw = self.dialect
        if not raw and self.db_hook and hasattr(self.db_hook, "dialect_name"):
            raw = self.db_hook.dialect_name
        return resolve_sqlglot_dialect(raw)

    @property
    def _dialect_readings(self) -> tuple[str | None, ...] | None:
        """
        Readings for SQL given without a dialect.

        Only SQL generated for a ``datasource_config`` alone is meant for DataFusion. With a
        ``db_conn_id`` too, it may run on that database, so every reading is kept.
        """
        if self.datasource_config and not self.db_conn_id:
            return DATAFUSION_DIALECT_READINGS
        return None
