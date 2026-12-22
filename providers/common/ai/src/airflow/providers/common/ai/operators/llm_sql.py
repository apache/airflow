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
    from sqlglot.errors import SqlglotError

    from airflow.providers.common.ai.utils.sql_validation import (
        DATAFUSION_DIALECT_READINGS,
        DEFAULT_ALLOWED_TYPES,
        SQLSafetyError,
        build_table_key,
        canonical_allowed_functions,
        canonical_allowed_tables,
        collect_table_references,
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
        With validation enabled, the default scope includes only these tables and
        ``datasource_config.table_name``. Entries are ``table`` or ``schema.table``. A value that
        is empty once rendered raises ``ValueError``; omit the parameter to set no scope.
    :param schema_context: Manual schema context string. When provided,
        this is used instead of ``db_conn_id`` introspection.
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
        and must name at least one table. Overrides the inferred table scope; an explicit ``None``
        is rejected like an empty list.
    :param allowed_functions: Names of functions that are safe to run. A listed function
        is let through the per-engine list of functions that read files or other servers,
        change state, take locks or wait, e.g. ``["read_parquet"]`` on DuckDB; a package
        member is named with its package (``dbms_lock.sleep``). With a table scope,
        it is also let through the check that rejects functions sqlglot does not recognize,
        e.g. ``["json_build_object"]`` or a project UDF, but not as a table source, in
        ``FROM`` or under ``LATERAL``. Matching ignores ASCII case. ``None`` (default) lets
        nothing through either check. Every other check still applies.
    :param default_schema: Schema that unqualified names resolve to in the table scope check, so
        that ``orders`` and ``<default_schema>.orders`` are the same table. Does not change schema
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
                    "argument to infer the table scope. An empty or missing value is rejected rather than "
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
        if allowed_functions is not None and not all(isinstance(name, str) for name in allowed_functions):
            raise TypeError(f"allowed_functions entries must be strings, got {allowed_functions!r}.")
        canonical_allowed_functions(allowed_functions)
        if default_schema is not None and (not default_schema.strip() or "." in default_schema):
            raise ValueError(f"default_schema must be a single schema name, got {default_schema!r}.")
        super().__init__(**kwargs)
        self.default_schema = default_schema
        self.db_conn_id = db_conn_id
        self.table_names = table_names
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
        if self.validate_sql and output is not None and output != generated_output:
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
        """Validate the statement types of ``sql`` and, when set, the tables it may reference."""
        allowed_functions = canonical_allowed_functions(self.allowed_functions)
        statements = _validate_sql(
            sql,
            allowed_types=self.allowed_sql_types,
            dialect=self._resolved_dialect,
            dialect_readings=self._dialect_readings,
            allowed_functions=allowed_functions,
        )
        scope = self._get_table_scope()
        if not scope:
            return
        readings = [statements]
        if self._resolved_dialect is None and self._dialect_readings:
            readings = [_parse_sql(sql, dialect=reading) for reading in self._dialect_readings]
        allowed = canonical_allowed_tables(scope, self.default_schema)
        scans = [
            find_allowed_tables_violations(
                parsed, allowed, default_schema=self.default_schema, allowed_functions=allowed_functions
            )
            for parsed in readings
        ]
        unverifiable = sorted({source for scan in scans for source in scan.unverifiable_sources})
        if unverifiable:
            source = (
                "allowed_tables" if self.allowed_tables is not None else "table_names and datasource_config"
            )
            raise SQLSafetyError(
                f"SQL uses a data source that cannot be checked against {source}: {'; '.join(unverifiable)}."
            )
        outside = sorted({name for scan in scans for name in scan.disallowed_tables})
        if outside:
            source = (
                "allowed_tables" if self.allowed_tables is not None else "table_names or datasource_config"
            )
            raise SQLSafetyError(
                f"SQL references tables that are not in {source}: "
                f"{', '.join(outside)}. Allowed tables: {', '.join(scope)}."
            )

    def _get_table_scope(self) -> list[str]:
        """
        Return the tables the SQL may reference, deduplicated by comparison key. Empty means no restriction.

        Read from the current attributes on each call, because ``table_names`` is rendered after
        construction and a resumed review may run on another worker.
        """
        if not self.validate_sql:
            return []
        if self.allowed_tables is not None:
            self._require_dialect()
            if not self.allowed_tables:
                raise ValueError("allowed_tables must name at least one table.")
            return self.allowed_tables
        if isinstance(self.table_names, str) and self.table_names.strip():
            raise TypeError(
                f"table_names must be a list of table names, got the string {self.table_names!r}."
            )
        names = [] if isinstance(self.table_names, str) else list(self.table_names or [])
        if self.datasource_config:
            names.append(self.datasource_config.table_name)
        if not names:
            if self.table_names is None:
                return []
            # Reading an empty value as "no restriction" would let a missing Variable turn the check off.
            raise ValueError(
                f"table_names is empty ({self.table_names!r}), so the tables the generated SQL may "
                "reference are unknown. Fix the value it renders from, omit table_names, or pass "
                "validate_sql=False."
            )
        if self._resolved_dialect is None and not self._dialect_readings:
            raise ValueError(
                "The generated SQL is limited to the tables in table_names and datasource_config, and "
                f"that check needs a SQL dialect, but none could be resolved from dialect={self.dialect!r} "
                f"or db_conn_id={self.db_conn_id!r}. Set dialect, or pass validate_sql=False."
            )
        scope: dict[tuple[str | None, str | None, str], str] = {}
        for name in names:
            if not isinstance(name, str):
                raise TypeError(f"table_names entries must be strings, got {name!r}.")
            schema, _, table = name.rpartition(".")
            if not table or "." in schema or name.startswith("."):
                raise ValueError(f"table_names entries must be 'table' or 'schema.table', got {name!r}.")
            self._require_unquoted_name(name, schema, table)
            scope.setdefault(build_table_key(None, schema or self.default_schema, table), name)
        return list(scope.values())

    def _require_dialect(self) -> None:
        """Refuse to enforce ``allowed_tables`` without a dialect, which could misread the SQL."""
        if self._resolved_dialect is None:
            raise ValueError(
                f"allowed_tables requires a SQL dialect, but none could be resolved from "
                f"dialect={self.dialect!r} or the hook of db_conn_id={self.db_conn_id!r}. Set dialect."
            )

    def _require_unquoted_name(self, name: str, schema: str, table: str) -> None:
        """Refuse a scope entry that no SQL passing the table check could reference."""
        readings = (self._resolved_dialect,) if self._resolved_dialect else self._dialect_readings or ()
        for reading in readings:
            try:
                scan = collect_table_references(_parse_sql(f"SELECT * FROM {name}", dialect=reading))
            except (SQLSafetyError, SqlglotError):
                scan = None
            if scan is None or scan.unverifiable_sources or scan.tables != [("", schema, table)]:
                raise ValueError(
                    f"Table {name!r} from table_names or datasource_config cannot be written without "
                    "quotes, and quoted names cannot be checked. Use a name that needs no quoting, "
                    "or pass validate_sql=False."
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

    def _require_schema_source(self) -> None:
        """Refuse ``table_names`` that nothing describes to the model."""
        if self.table_names and not self.db_conn_id and not self.schema_context:
            raise ValueError(
                "'db_conn_id' is required when using 'table_names'; "
                "alternatively, provide 'schema_context' to supply the schema manually."
            )

    def _get_schema_context(self) -> str:
        """Return schema context from manual override or database introspection."""
        if self.schema_context:
            return self.schema_context
        self._require_schema_source()
        if (self.db_hook and self.table_names) or self.datasource_config:
            return self._introspect_schemas()

        return ""

    def _introspect_schemas(self) -> str:
        """Build schema context by introspecting tables via the database hook."""
        parts: list[str] = []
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
        if scope := self._get_table_scope():
            prompt += (
                f"- Only reference these tables: {', '.join(scope)}\n"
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
