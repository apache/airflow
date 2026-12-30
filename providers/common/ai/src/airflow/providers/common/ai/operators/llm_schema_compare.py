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
"""Operator for cross-system schema drift detection powered by LLM reasoning."""

from __future__ import annotations

import json
from collections import Counter
from collections.abc import Collection, Iterator, Mapping, Sequence
from functools import cached_property
from numbers import Number
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from pydantic import BaseModel, Field

from airflow.providers.common.ai.operators.llm import LLMOperator
from airflow.providers.common.ai.utils.prompt import describe_prompt
from airflow.providers.common.ai.utils.schema_context import format_columns_for_prompt
from airflow.providers.common.ai.utils.usage import coerce_usage_limits
from airflow.providers.common.compat.sdk import AirflowException, BaseHook

if TYPE_CHECKING:
    from pydantic_ai import Agent

    from airflow.providers.common.sql.config import DataSourceConfig
    from airflow.providers.common.sql.hooks.sql import DbApiHook
    from airflow.sdk import Context


class SchemaMismatch(BaseModel):
    """A single schema mismatch between data sources."""

    source: str = Field(description="Source table")
    target: str = Field(description="Target table")
    column: str = Field(description="Column name where the mismatch was detected")
    source_type: str = Field(description="Data type in the source system")
    target_type: str = Field(description="Data type in the target system")
    severity: Literal["critical", "warning", "info"] = Field(description="Mismatch severity")
    description: str = Field(description="Human-readable description of the mismatch")
    suggested_action: str = Field(description="Recommended action to resolve the mismatch")
    migration_query: str = Field(description="Provide migration query to resolve the mismatch")


class SchemaCompareResult(BaseModel):
    """Structured output from schema comparison."""

    compatible: bool = Field(description="Whether the schemas are compatible for data loading")
    mismatches: list[SchemaMismatch] = Field(default_factory=list)
    summary: str = Field(description="High-level summary of the comparison")


DEFAULT_SYSTEM_PROMPT = (
    "Consider cross-system type equivalences:\n"
    "- varchar(n) / text / string / TEXT may be compatible\n"
    "- int / integer / int4 / INT32 are equivalent\n"
    "- bigint / int8 / int64 / BIGINT are equivalent\n"
    "- timestamp / timestamptz / TIMESTAMP_NTZ / datetime may differ in timezone handling\n"
    "- numeric(p,s) / decimal(p,s) / NUMBER — check precision and scale\n"
    "- boolean / bool / BOOLEAN / tinyint(1) — check semantic equivalence\n\n"
    "Severity levels:\n"
    "- critical: Will cause data loading failures or data loss "
    "(e.g., column missing in target, incompatible types)\n"
    "- warning: May cause data quality issues "
    "(e.g., precision loss, timezone mismatch)\n"
    "- info: Cosmetic differences that won't affect data loading "
    "(e.g., varchar length differences within safe range)\n\n"
)


class LLMSchemaCompareOperator(LLMOperator):
    """
    Compare schemas across different database systems and detect drift using LLM reasoning.

    The LLM handles complex cross-system type mapping that simple equality checks
    miss (e.g., ``varchar(255)`` vs ``string``, ``timestamp`` vs ``timestamptz``).

    Accepts data sources via two patterns:

    1. **data_sources** — a list of
       :class:`~airflow.providers.common.sql.config.DataSourceConfig` for each
       system. If the connection resolves to a
       :class:`~airflow.providers.common.sql.hooks.sql.DbApiHook`, schema is
       introspected via SQLAlchemy; otherwise DataFusion is used.
    2. **db_conn_ids + table_names** — shorthand for comparing the same table
       across multiple database connections (all must resolve to ``DbApiHook``).

    ``data_sources``, ``db_conn_ids`` and ``table_names`` are template fields and also accept
    an upstream task's output. A list, tuple or set is counted when the task is created. A non-empty
    dict, a non-zero number, ``True`` or a single ``DataSourceConfig`` in place of a list is rejected
    then too (for ``table_names``, when ``db_conn_ids`` is a non-empty list, tuple or set). A value
    written as ``None``, ``0``, ``False`` or an empty container means the argument is not given. An
    argument that is itself a template or an upstream output is checked after rendering. When the
    task runs, the type of every argument in use and of each ``data_sources`` item is checked.
    ``data_sources`` or ``db_conn_ids`` rendering to ``None`` fails the task; use ``[]`` for no
    sources.

    :param prompt: Instructions for the LLM on what to compare and flag.
    :param llm_conn_id: Connection ID for the LLM provider.
    :param model_id: Model identifier (e.g. ``"openai:gpt-6.1-sol"``).
    :param fallback_conn_ids: Connection IDs to fail over to, in order, when
        the primary provider is unavailable. Overrides the ``fallback_conn_ids``
        set in the connection's extra field. ``None`` (default) reads the
        connection's own extra field; an explicit ``[]`` disables a chain
        configured there. See
        :class:`~airflow.providers.common.ai.hooks.pydantic_ai.PydanticAIHook`
        for how blank entries in the list are dropped.
    :param system_prompt: Instructions included in the LLM system prompt. Defaults to
        ``DEFAULT_SYSTEM_PROMPT`` which contains cross-system type equivalences and
        severity definitions. Passing a value **replaces** the default system prompt
    :param model_settings: Pydantic AI ``ModelSettings`` for the model call, such as
        ``temperature`` or ``max_tokens``. See :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.
    :param output_retries: How many times the model is asked again when its output
        fails validation. See :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.
    :param data_sources: List of DataSourceConfig objects, one per system. A
        source whose connection is not a ``DbApiHook`` is read through DataFusion, which
        ``common.sql`` pins below 52.
    :param db_conn_ids: Connection IDs for databases to compare (used with
        ``table_names``).
    :param table_names: Tables to introspect from each ``db_conn_id``.
    :param context_strategy: ``"basic"`` for column names and types only;
        ``"full"`` to include primary keys, foreign keys, and indexes.
        Default ``"full"``.

    ``usage_limits`` is inherited from
    :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`.

    Human-in-the-Loop approval parameters are inherited from
    :class:`~airflow.providers.common.ai.operators.llm.LLMOperator`
    (``require_approval``, ``approval_timeout``, ``on_approval_timeout``,
    ``allow_modifications``, ``approval_notifiers``, ``approval_assigned_users``,
    ``fail_on_reject``, ``ignore_downstream_trigger_rules``).
    The task pauses after the comparison and only returns the result once a
    reviewer approves. The review body shows the compatibility verdict, a
    mismatch severity summary, and the full result JSON.
    """

    template_fields: Sequence[str] = (
        *LLMOperator.template_fields,
        "data_sources",
        "db_conn_ids",
        "table_names",
        "context_strategy",
    )

    # Runs its own execute() without the confidence gate; a decision_policy is rejected at construction.
    supports_decision_policy: ClassVar[bool] = False

    def __init__(
        self,
        *,
        data_sources: list[DataSourceConfig] | None = None,
        db_conn_ids: list[str] | None = None,
        table_names: list[str] | None = None,
        context_strategy: Literal["basic", "full"] = "full",
        system_prompt: str = DEFAULT_SYSTEM_PROMPT,
        **kwargs: Any,
    ) -> None:
        if "output_type" in kwargs:
            raise TypeError(
                "LLMSchemaCompareOperator does not accept 'output_type'; it always returns SchemaCompareResult."
            )
        kwargs["output_type"] = SchemaCompareResult
        # execute() always returns a dict, so the approval resume path must too
        kwargs["serialize_output"] = True
        super().__init__(**kwargs)
        self.data_sources = data_sources or []
        self.db_conn_ids = db_conn_ids or []
        self.table_names = table_names or []
        self.context_strategy = context_strategy
        self.system_prompt = system_prompt

        # Template fields are not rendered yet, so judge only what rendering cannot turn into a valid value:
        # the type of a dict, number or DataSourceConfig, and the length of a literal container (a set can
        # only shrink). Strings may be templates. _validate_sources checks again after rendering.
        self._reject_literal_non_list("data_sources", self.data_sources)
        self._reject_literal_non_list("db_conn_ids", self.db_conn_ids)
        db_conn_count = self._get_literal_length(self.db_conn_ids)
        # Without db_conn_ids, table_names is unused and may hold anything.
        if db_conn_count:
            self._reject_literal_non_list("table_names", self.table_names)
        self._check_source_counts(
            self._get_literal_length(self.data_sources),
            db_conn_count,
            self._get_literal_length(self.table_names),
        )

    @classmethod
    def _reject_literal_non_list(cls, name: str, value: object) -> None:
        """Raise for a dict, a number or a single DataSourceConfig; empty values are already ``[]``."""
        if isinstance(value, (Mapping, Number)) or cls._is_data_source_config(value):
            raise cls._build_not_a_list_error(name, value)

    @staticmethod
    def _is_data_source_config(value: object) -> bool:
        """Check for a DataSourceConfig without requiring common.sql to be installed."""
        try:
            from airflow.providers.common.sql.config import DataSourceConfig
        except ImportError:
            return False
        return isinstance(value, DataSourceConfig)

    @staticmethod
    def _build_not_a_list_error(name: str, value: object) -> ValueError:
        """Build the error for a source argument that is not a list."""
        hint = (
            " A Jinja template renders a list only with render_template_as_native_obj=True "
            "on the Dag, or on the task from Airflow 3.2."
            if isinstance(value, str)
            else ""
        )
        return ValueError(f"'{name}' must be a list, got {type(value).__name__}.{hint}")

    @staticmethod
    def _get_literal_length(value: object) -> int | None:
        """Return the length of a literal container, or None for a value only known when the task runs."""
        return len(value) if isinstance(value, (list, tuple, set, frozenset)) else None

    @staticmethod
    def _check_source_counts(
        data_source_count: int | None, db_conn_count: int | None, table_count: int | None
    ) -> None:
        """
        Check how many sources there are; ``None`` is a count that is not known yet.

        Raises only when no value of the unknown counts could pass.
        """
        if data_source_count == 0 and db_conn_count == 0:
            raise ValueError("Provide at least one of 'data_sources' or 'db_conn_ids'.")

        # An unknown db_conn_ids can still be empty, which passes only with two or more data_sources.
        if table_count == 0 and (
            db_conn_count
            or (db_conn_count is None and data_source_count is not None and data_source_count < 2)
        ):
            raise ValueError("'table_names' is required when using 'db_conn_ids'.")

        if data_source_count is None or db_conn_count is None:
            return
        db_source_count = 0
        if db_conn_count:
            if table_count is None:
                return
            db_source_count = db_conn_count * table_count
        if data_source_count + db_source_count < 2:
            raise ValueError(
                "Provide at-least two combinations of 'db_conn_ids' and 'table_names' or 'data_sources' "
                "to compare."
            )

    def _validate_sources(self) -> None:
        """Validate the data source arguments after templates are rendered."""
        # Native rendering returns a generator for filters such as map and select.
        for name in ("data_sources", "db_conn_ids", "table_names"):
            value = getattr(self, name)
            if isinstance(value, Iterator):
                setattr(self, name, list(value))

        # __init__ turns None into [], including a None that .expand() passes to a mapped task, so
        # None here was rendered from a template or XCom. Treating it as empty would compare without
        # that source and could report the schemas as compatible.
        for name in ("data_sources", "db_conn_ids"):
            if getattr(self, name) is None:
                raise ValueError(f"'{name}' rendered to None. Use [] when there are no sources.")
        self.table_names = self.table_names or []

        names = ["data_sources", "db_conn_ids"]
        if self.db_conn_ids:
            names.append("table_names")
        for name in names:
            value = getattr(self, name)
            # A string or a mapping is a collection too, but of characters or keys.
            if isinstance(value, (str, bytes, Mapping)) or not isinstance(value, Collection):
                raise self._build_not_a_list_error(name, value)

        if self.data_sources:
            # common.sql is an optional dependency of this provider.
            from airflow.providers.common.sql.config import DataSourceConfig

            for index, source in enumerate(self.data_sources):
                if not isinstance(source, DataSourceConfig):
                    raise ValueError(
                        f"'data_sources[{index}]' must be a DataSourceConfig, got {type(source).__name__}."
                    )

        # table_names is unused, and not type-checked, without db_conn_ids.
        self._check_source_counts(
            len(self.data_sources),
            len(self.db_conn_ids),
            len(self.table_names) if self.db_conn_ids else None,
        )

    @staticmethod
    def _get_db_hook(conn_id: str) -> DbApiHook:
        """Resolve a connection ID to a DbApiHook."""
        from airflow.providers.common.sql.hooks.sql import DbApiHook

        connection = BaseHook.get_connection(conn_id)
        hook = connection.get_hook()
        if not isinstance(hook, DbApiHook):
            raise ValueError(
                f"Connection {conn_id!r} does not provide a DbApiHook. Got {type(hook).__name__}."
            )
        return hook

    def _is_dbapi_connection(self, conn_id: str) -> bool:
        """Check whether a connection resolves to a DbApiHook."""
        from airflow.providers.common.sql.hooks.sql import DbApiHook

        try:
            connection = BaseHook.get_connection(conn_id)
            hook = connection.get_hook()
            return isinstance(hook, DbApiHook)
        except (AirflowException, ValueError) as exc:
            self.log.debug("Connection %s does not resolve to a DbApiHook: %s", conn_id, exc, exc_info=True)
            return False

    def _introspect_db_schema(self, hook: DbApiHook, table_name: str) -> str:
        """Introspect schema from a database connection via DbApiHook."""
        columns = hook.get_table_schema(table_name)
        if not columns:
            self.log.warning("Table %r returned no columns — it may not exist.", table_name)
            return ""

        col_info = format_columns_for_prompt(columns)
        parts = [f"Columns: {col_info}"]

        if self.context_strategy == "full":
            try:
                pks = hook.dialect.get_primary_keys(table_name)
                if pks:
                    parts.append(f"Primary Key: {', '.join(pks)}")
            except NotImplementedError:
                self.log.warning(
                    "primary key introspection not implemented for dialect %s", hook.dialect_name
                )
            except Exception as ex:
                self.log.warning("Could not retrieve PK for %r: %s", table_name, ex)

            try:
                fks = hook.inspector.get_foreign_keys(table_name)
                for fk in fks:
                    cols = ", ".join(fk.get("constrained_columns", []))
                    ref = fk.get("referred_table", "?")
                    ref_cols = ", ".join(fk.get("referred_columns", []))
                    parts.append(f"Foreign Key: ({cols}) -> {ref}({ref_cols})")
            except NotImplementedError:
                self.log.warning(
                    "foreign key introspection not implemented for dialect %s", hook.dialect_name
                )
            except Exception as ex:
                self.log.warning("Could not retrieve FK for %r: %s", table_name, ex)

            try:
                indexes = hook.inspector.get_indexes(table_name)
                for idx in indexes:
                    column_names = [c for c in idx.get("column_names", []) if c is not None]
                    idx_cols = ", ".join(column_names)
                    unique = " UNIQUE" if idx.get("unique") else ""
                    parts.append(f"Index{unique}: {idx.get('name', '?')} ({idx_cols})")
            except NotImplementedError:
                self.log.warning("index introspection not implemented for dialect %s", hook.dialect_name)
            except Exception as ex:
                self.log.warning("Could not retrieve index for %r: %s", table_name, ex)

            return "\n".join(parts)

        if self.context_strategy == "basic":
            return "\n".join(parts)

        raise ValueError(f"Invalid context_strategy: {self.context_strategy}")

    def _introspect_datasource_schema(self, ds_config: DataSourceConfig) -> str:
        """Introspect schema from a DataSourceConfig, choosing DbApiHook or DataFusion."""
        if self._is_dbapi_connection(ds_config.conn_id):
            hook = self._get_db_hook(ds_config.conn_id)
            dialect_name = getattr(hook, "dialect_name", "unknown")
            schema_text = self._introspect_db_schema(hook, ds_config.table_name)
            return (
                f"Source: {ds_config.conn_id} ({dialect_name})\nTable: {ds_config.table_name}\n{schema_text}"
            )

        return self._introspect_schema_from_datafusion(ds_config)

    @cached_property
    def _df_engine(self):
        try:
            from airflow.providers.common.sql.datafusion.engine import DataFusionEngine
        except ImportError as e:
            from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

            raise AirflowOptionalProviderFeatureException(e)
        engine = DataFusionEngine()
        return engine

    def _introspect_schema_from_datafusion(self, ds_config: DataSourceConfig) -> str:
        self._df_engine.register_datasource(ds_config)
        columns = self._df_engine.get_table_schema(ds_config.table_name)
        col_info = format_columns_for_prompt(columns)

        return (
            f"Source: {ds_config.conn_id} \n"
            f"Format: ({ds_config.format})\n"
            f"Table: {ds_config.table_name}\n"
            f"Columns: {col_info}"
        )

    def _build_schema_context(self) -> str:
        """Collect schemas from all configured sources each clearly."""
        self._validate_sources()
        sections: list[str] = []

        for conn_id in self.db_conn_ids:
            hook = self._get_db_hook(conn_id)
            dialect_name = getattr(hook, "dialect_name", "unknown")
            for table in self.table_names:
                schema_text = self._introspect_db_schema(hook, table)
                if schema_text:
                    sections.append(f"Source: {conn_id} ({dialect_name})\nTable: {table}\n{schema_text}")

        for ds_config in self.data_sources:
            sections.append(self._introspect_datasource_schema(ds_config))

        if not sections:
            raise ValueError(
                "No schema information could be retrieved from any of the configured sources. "
                "Check that connection IDs, table names, and data source configs are correct."
            )

        return "\n\n".join(sections)

    def _build_system_prompt(self, schema_context: str) -> str:
        """Construct the system prompt for cross-system schema comparison."""
        parts = [
            "You are a database schema comparison expert. "
            "You understand type systems across PostgreSQL, MySQL, Snowflake, BigQuery, "
            "Redshift, S3 Parquet/CSV, Iceberg, and other data systems.\n\n"
            "Analyze the schemas from the following data sources and identify mismatches "
            "that could break data loading, cause data loss, or produce unexpected behavior.\n\n"
        ]

        if self.system_prompt:
            parts.append(f"Additional instructions:\n{self.system_prompt}\n")

        parts.append(f"Schemas to compare:\n\n{schema_context}\n")

        return "".join(parts)

    def build_agent(self) -> Agent[object, Any]:
        """
        Build the agent this task runs.

        Reads the schemas of the tables being compared to build the system prompt, so it
        needs the database connections, as ``execute`` does.
        """
        schema_context = self._build_schema_context()

        self.log.info("Schema comparison context:\n%s", schema_context)

        return self._create_agent(
            output_type=SchemaCompareResult,
            instructions=self._build_system_prompt(schema_context),
        )

    def execute(self, context: Context) -> dict[str, Any]:
        if self.require_approval:
            self.validate_approval_prompt()  # type: ignore[misc]

        # Coerced first so a bad rendered value fails before the expensive setup below.
        usage_limits = coerce_usage_limits(self.usage_limits)

        agent = self.build_agent()
        self.log.info("Running LLM schema comparison...")
        result = self._run_llm(context, agent, self.prompt, usage_limits=usage_limits)
        output = result.output

        output_result = output.model_dump()
        self.log.info("Schema comparison result: \n %s", json.dumps(output_result, indent=2))

        if self.require_approval:
            severity_counts = Counter(mismatch.severity for mismatch in output.mismatches)
            summary = ", ".join(
                f"{severity_counts[severity]} {severity}"
                for severity in ("critical", "warning", "info")
                if severity_counts[severity]
            )
            body = (
                f"Compatible: {output.compatible}"
                + (f" (mismatches: {summary})" if summary else "")
                + f"\n\n```\nPrompt: {describe_prompt(self.prompt)}\n\n{output.model_dump_json(indent=2)}\n```"
            )
            self.defer_for_approval(context, output, body=body)  # type: ignore[misc]

        self._clear_usage_budget(context)
        return output_result
