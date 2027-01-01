#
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

import ast
import copy
import re
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import cached_property
from typing import TYPE_CHECKING, Any, ClassVar, NoReturn, SupportsAbs

from airflow.providers.common.compat.openlineage.check import require_openlineage_version
from airflow.providers.common.compat.sdk import (
    AirflowException,
    AirflowFailException,
    AirflowOptionalProviderFeatureException,
    AirflowSkipException,
    BaseHook,
    BaseOperator,
    SkipMixin,
    XComArg,
)
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler, return_single_query_results
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.utils.helpers import merge_dicts

if TYPE_CHECKING:
    import jinja2

    from airflow.providers.common.compat.sdk import Context
    from airflow.providers.openlineage.extractors import OperatorLineage


def _convert_to_float_if_possible(s: str) -> float | str:
    try:
        return float(s)
    except (ValueError, TypeError):
        return s


def _parse_boolean(val: str) -> str | bool:
    """
    Try to parse a string into boolean.

    Raises ValueError if the input is not a valid true- or false-like string value.
    """
    val = val.lower()
    if val in ("y", "yes", "t", "true", "on", "1"):
        return True
    if val in ("n", "no", "f", "false", "off", "0"):
        return False
    raise ValueError(f"{val!r} is not a boolean-like string value")


def _get_failed_checks(checks, col=None):
    """
    Get failed checks.

    IMPORTANT!!! Keep it for compatibility with released 8.4.0 version of google provider.

    Unfortunately the provider used _get_failed_checks and parse_boolean as imports and we should
    keep those methods to avoid 8.4.0 version from failing.
    """
    if col:
        return [
            f"Column: {col}\nCheck: {check},\nCheck Values: {check_values}\n"
            for check, check_values in checks.items()
            if not check_values["success"]
        ]
    return [
        f"\tCheck: {check},\n\tCheck Values: {check_values}\n"
        for check, check_values in checks.items()
        if not check_values["success"]
    ]


parse_boolean = _parse_boolean
"""
:sphinx-autoapi-skip:

IMPORTANT!!! Keep it for compatibility with released 8.4.0 version of google provider.

Unfortunately the provider used _get_failed_checks and parse_boolean as imports and we should
keep those methods to avoid 8.4.0 version from failing.
"""


_PROVIDERS_MATCHER = re.compile(r"airflow\.providers\.(.*?)\.hooks.*")

_MIN_SUPPORTED_PROVIDERS_VERSION = {
    "amazon": "4.1.0",
    "apache.drill": "2.1.0",
    "apache.druid": "3.1.0",
    "apache.hive": "3.1.0",
    "apache.pinot": "3.1.0",
    "databricks": "3.1.0",
    "elasticsearch": "4.1.0",
    "exasol": "3.1.0",
    "google": "8.2.0",
    "jdbc": "3.1.0",
    "mssql": "3.1.0",
    "mysql": "3.1.0",
    "odbc": "3.1.0",
    "oracle": "3.1.0",
    "postgres": "5.1.0",
    "presto": "3.1.0",
    "qubole": "3.1.0",
    "slack": "5.1.0",
    "snowflake": "3.1.0",
    "sqlite": "3.1.0",
    "trino": "3.1.0",
    "vertica": "3.1.0",
}


def default_output_processor(results: list[Any], descriptions: list[Sequence[Sequence] | None]) -> list[Any]:
    return results


@dataclass
class SQLCheckResult:
    """Record of a single SQL check result."""

    name: str
    """Unique name identifying this check."""

    check_type: str
    """Classification of the check, e.g. ``"not_null"``, ``"row_count"``, ``"unique"``."""

    success: bool
    """Whether the check found no issues (``True``) or found issues (``False``)."""

    severity: str = "error"
    """How severe a failure of this check is: ``"error"`` (raises, default), ``"warn"`` (logs a warning only),
     or ``"info"`` (informational, never causes task failure, like branching operator)."""

    column: str | None = None
    """Column the check refers to. When set, the assertion targets a specific column rather than
    the whole table. Should match the column name in the schema."""

    table: str | None = None
    """Table the check was performed against."""

    expected: str | None = None
    """The expected value or threshold, serialized as a string, e.g. ``"> 0"`` or ``"[10, 100]"``."""

    actual: str | None = None
    """The actual value observed during the check, serialized as a string."""

    content: str | None = None
    """The check body — typically the SQL expression used to perform the check."""

    description: str | None = None
    """Human-readable description of what the check verifies."""

    params: dict | None = None
    """Arbitrary key-value pairs with check-specific context, e.g. accept_none or partition_clause."""


# Arguments with nested keys that operators look up by name, such as "check_statement", and how many levels of
# them there are. Those keys are never part of the SQL. A dict anywhere else can end up in the SQL with its keys.
_NESTED_KEY_LEVELS = {"checks": 1, "column_mapping": 2}


def _build_sql_with_variables(
    operator: Any, value_ids: set[int], context: Context, jinja_env: jinja2.Environment
) -> tuple[Any, Context]:
    """
    Build the SQL of an operator so that rendering it leaves the given values as they are.

    The SQL reads each value from a Jinja variable, such as ``FROM {{ _sql_values[0] | safe }}``. The
    ``_build_sql()`` method of the operator must use its arguments unchanged. Does not change *operator* or
    *context*.

    :param value_ids: ids of the values that must not be rendered, such as values from upstream tasks.
    :return: the SQL, and a copy of *context* that holds the values.
    """
    sql_values: list[Any] = []

    def replace(value: Any) -> Any:
        # ``if partition_clause`` must stay false for an empty value, and days_back is used inside a Jinja
        # expression.
        if (
            value is None
            or isinstance(value, (int, float))
            or (isinstance(value, (str, list, dict)) and not value)
        ):
            return value
        sql_values.append(value)
        # "safe" stops a Dag with autoescape from escaping the value for HTML.
        variable = f"_sql_values[{len(sql_values) - 1}] | safe"
        return f"{jinja_env.variable_start_string} {variable} {jinja_env.variable_end_string}"

    def replace_nested(value: Any, levels: int) -> Any:
        if levels and isinstance(value, dict):
            return {k: replace_nested(v, levels - 1) for k, v in value.items()}
        return replace(value)

    operator_copy = copy.copy(operator)
    for name, value in vars(operator).items():
        if id(value) not in value_ids:
            continue
        if name in _NESTED_KEY_LEVELS and isinstance(value, dict):
            # Top-level keys are check or column names in the SQL.
            new_value: Any = {
                replace(k): replace_nested(v, _NESTED_KEY_LEVELS[name]) for k, v in value.items()
            }
        elif name == "metrics_sorted":
            new_value = [replace(v) for v in value]
        else:
            new_value = replace(value)
        setattr(operator_copy, name, new_value)
    context_copy = copy.copy(context)
    context_copy["_sql_values"] = sql_values  # type: ignore[typeddict-unknown-key]
    return operator_copy._build_sql(), context_copy


def _warn_about_mismatched_sql(operator: BaseSQLOperator) -> None:
    operator.log.warning(
        "The SQL of %s does not match its arguments, so values from upstream tasks in it can be rendered as "
        "templates. To change the SQL, override the method that builds it.",
        type(operator).__name__,
    )


class BaseSQLOperator(BaseOperator):
    """
    This is a base class for generic SQL Operator to get a DB Hook.

    The provided method is .get_db_hook(). The default behavior will try to
    retrieve the DB hook based on connection type.
    You can customize the behavior by overriding the .get_db_hook() method.

    :param conn_id: reference to a specific database
    """

    conn_id_field = "conn_id"

    template_fields: Sequence[str] = ("conn_id", "database", "hook_params")

    def __init__(
        self,
        *,
        conn_id: str | None = None,
        database: str | None = None,
        hook_params: dict | None = None,
        retry_on_failure: bool = True,
        **kwargs,
    ):
        super().__init__(**kwargs)
        self.conn_id = conn_id
        self.database = database
        self.hook_params = hook_params or {}
        self.retry_on_failure = retry_on_failure
        self.check_results: list[SQLCheckResult] = []  # Used by listeners

    @classmethod
    # TODO: can be removed once Airflow min version for this provider is 3.0.0 or higher
    def get_hook(cls, conn_id: str, hook_params: dict | None = None) -> BaseHook:
        """
        Return default hook for this connection id.

        :param conn_id: connection id
        :param hook_params: hook parameters
        :return: default hook for this connection
        """
        hook_params = hook_params or {}
        connection = BaseHook.get_connection(conn_id)
        conn_params = connection.extra_dejson
        for conn_param in conn_params:
            if conn_param not in hook_params:
                hook_params[conn_param] = conn_params[conn_param]
        return connection.get_hook(hook_params=hook_params)

    @cached_property
    def _hook(self):
        """Get DB Hook based on connection type."""
        conn_id = getattr(self, self.conn_id_field)
        self.log.debug("Get connection for %s", conn_id)
        hook = self.get_hook(conn_id=conn_id, hook_params=self.hook_params)
        if not isinstance(hook, DbApiHook):
            raise AirflowException(
                f"You are trying to use `common-sql` with {hook.__class__.__name__},"
                " but its provider does not support it. Please upgrade the provider to a version that"
                " supports `common-sql`. The hook class should be a subclass of"
                " `airflow.providers.common.sql.hooks.sql.DbApiHook`."
                f" Got {hook.__class__.__name__} Hook with class hierarchy: {hook.__class__.mro()}"
            )

        if self.database:
            if hook.conn_type == "postgres":
                hook.database = self.database
            else:
                hook.schema = self.database

        return hook

    def get_db_hook(self) -> DbApiHook:
        """
        Get the database hook for the connection.

        :return: the database hook object.
        """
        return self._hook

    def _raise_exception(self, exception_string: str) -> NoReturn:
        if self.retry_on_failure:
            raise AirflowException(exception_string)
        raise AirflowFailException(exception_string)

    def get_openlineage_facets_on_start(self) -> OperatorLineage | None:
        """Generate OpenLineage facets on start for SQL operators."""
        try:
            from airflow.providers.openlineage.extractors import OperatorLineage
            from airflow.providers.openlineage.sqlparser import SQLParser
        except ImportError:
            self.log.debug("OpenLineage could not import required classes. Skipping.")
            return None

        sql = getattr(self, "sql", None)

        if not sql:
            self.log.debug("OpenLineage could not find 'sql' attribute on `%s`.", type(self).__name__)
            return OperatorLineage()

        # Handle scenario where sql is not a string or a list of strings AND the string/strings in list are
        # all empty
        if (
            not isinstance(sql, (str, list))
            or (isinstance(sql, str) and not sql.strip())
            or (isinstance(sql, list) and not all(isinstance(s, str) and s.strip() for s in sql))
        ):
            self.log.debug(
                "OpenLineage found unsupported type of 'sql' attribute on `%s`, type=`%s`, value=`%s`. "
                "Expected non-empty string or list of non-empty strings.",
                type(self).__name__,
                type(sql),
                sql,
            )
            return OperatorLineage()

        hook = self.get_db_hook()

        try:
            from airflow.providers.openlineage.utils.utils import should_use_external_connection

            use_external_connection = should_use_external_connection(hook)
        except ImportError:
            # OpenLineage provider release < 1.8.0 - we always use connection
            use_external_connection = True

        conn_id = getattr(hook, hook.conn_name_attr)
        connection = hook.get_connection(conn_id)
        get_database_info = getattr(hook, "get_openlineage_database_info", None)
        database_info = None
        if get_database_info is not None:
            try:
                database_info = get_database_info(connection)
            except Exception as e:
                self.log.warning("Failed to get OpenLineage database info for %s: %s", conn_id, e)
                self.log.debug("OpenLineage failure details:", exc_info=True)

        if database_info is None:
            self.log.debug("OpenLineage could not retrieve database information. Skipping.")
            return OperatorLineage()

        get_dialect = getattr(hook, "get_openlineage_database_dialect", None)
        get_default_schema = getattr(hook, "get_openlineage_default_schema", None)
        if get_dialect is None or get_default_schema is None:
            self.log.debug("%s has no database dialect or default schema provided", conn_id)
            return None
        try:
            sql_parser = SQLParser(dialect=get_dialect(connection), default_schema=get_default_schema())
        except Exception as e:
            self.log.warning(
                "Failed to get OpenLineage database dialect or default schema for %s: %s", conn_id, e
            )
            self.log.debug("OpenLineage failure details:", exc_info=True)
            return None

        sqlalchemy_engine = None
        try:
            sqlalchemy_engine = hook.get_sqlalchemy_engine()
        except Exception as e:
            self.log.debug("Failed to get sql alchemy engine: %s", e)

        operator_lineage = sql_parser.generate_openlineage_metadata_from_sql(
            sql=sql,
            hook=hook,
            database_info=database_info,
            database=self.database,
            sqlalchemy_engine=sqlalchemy_engine,
            use_connection=use_external_connection,
        )

        return operator_lineage

    def get_openlineage_facets_on_complete(self, task_instance) -> OperatorLineage | None:
        """Generate OpenLineage facets when task completes."""
        try:
            from airflow.providers.openlineage.extractors import OperatorLineage
        except ImportError:
            self.log.debug("OpenLineage could not import required classes. Skipping.")
            return None

        operator_lineage = self.get_openlineage_facets_on_start() or OperatorLineage()
        hook = self.get_db_hook()
        conn_id = getattr(hook, hook.conn_name_attr)
        get_specific_lineage = getattr(hook, "get_openlineage_database_specific_lineage", None)
        database_specific_lineage = None
        if get_specific_lineage is None:
            self.log.debug("%s has no database specific lineage provided", conn_id)
        else:
            try:
                database_specific_lineage = get_specific_lineage(task_instance)
            except Exception as e:
                self.log.warning("Failed to get OpenLineage database specific lineage for %s: %s", conn_id, e)
                self.log.debug("OpenLineage failure details:", exc_info=True)

        if database_specific_lineage is None:
            if not self.check_results:
                return operator_lineage
            try:
                return self._attach_check_facets(operator_lineage)
            except AirflowOptionalProviderFeatureException as err:
                self.log.debug("OpenLineage could not attach check facets: %s", err)
                return operator_lineage

        merged = OperatorLineage(
            inputs=operator_lineage.inputs + database_specific_lineage.inputs,
            outputs=operator_lineage.outputs + database_specific_lineage.outputs,
            run_facets=merge_dicts(operator_lineage.run_facets, database_specific_lineage.run_facets),
            job_facets=merge_dicts(operator_lineage.job_facets, database_specific_lineage.job_facets),
        )
        if not self.check_results:
            return merged
        try:
            return self._attach_check_facets(merged)
        except AirflowOptionalProviderFeatureException as err:
            self.log.debug("OpenLineage could not attach check facets: %s", err)
            return merged

    @require_openlineage_version(client_min_version="1.47.0")
    def _attach_check_facets(self, operator_lineage: OperatorLineage) -> OperatorLineage:
        """
        Attach OpenLineage check-result facets to the given lineage object.

        Requires openlineage-python >= 1.47.0, which introduced the extended ``Assertion``
        and ``TestExecution`` schemas (``name``, ``description``, ``expected``, ``actual``, ``content``,
        ``params`` fields).  The decorator raises ``AirflowOptionalProviderFeatureException`` when
        the client is absent or too old; callers are expected to catch that exception.

        Results with a ``table`` set are attached as``DataQualityAssertionsDatasetFacet`` on the matching
        dataset (matched by suffix).  Unmatched results, and results without a table, fall back
        to a run-level ``TestRunFacet``.
        """
        from openlineage.client.facet_v2 import data_quality_assertions_dataset, test_run

        by_table: dict[str | None, list[SQLCheckResult]] = {}
        for r in self.check_results:
            by_table.setdefault(r.table, []).append(r)

        run_level: list[SQLCheckResult] = list(by_table.pop(None, []))

        for table, results in by_table.items():
            assertions = [
                data_quality_assertions_dataset.Assertion(
                    assertion=r.check_type,
                    success=r.success,
                    severity=r.severity,
                    column=r.column,
                    name=r.name,
                    description=r.description,
                    expected=r.expected,
                    actual=r.actual,
                    content=r.content,
                    contentType="sql",
                    params=r.params,
                )
                for r in results
            ]
            table_lower = table.lower()  # type: ignore[union-attr]
            matched = False
            for group in (operator_lineage.inputs, operator_lineage.outputs):
                # Exact match takes priority over suffix match when both are present in the same group.
                target = next(
                    (ds for ds in group if ds.name.lower() == table_lower),
                    None,
                ) or next(
                    (ds for ds in group if ds.name.lower().endswith(f".{table_lower}")),
                    None,
                )
                if target is not None:
                    target.facets = target.facets or {}
                    existing = target.facets.get("dataQualityAssertions")
                    facet_assertions = (
                        existing.assertions + assertions if existing is not None else assertions
                    )
                    target.facets["dataQualityAssertions"] = (
                        data_quality_assertions_dataset.DataQualityAssertionsDatasetFacet(
                            assertions=facet_assertions
                        )
                    )
                    matched = True
            if not matched:
                run_level.extend(results)

        if run_level:
            tests = [
                test_run.TestExecution(
                    name=r.name,
                    status="pass" if r.success else "fail",
                    severity=r.severity,
                    type=r.check_type,
                    description=r.description,
                    expected=r.expected,
                    actual=r.actual,
                    content=r.content,
                    contentType="sql",
                    params={"tested_column": r.column, "tested_table": r.table, **(r.params or {})},
                )
                for r in run_level
            ]
            operator_lineage.run_facets = operator_lineage.run_facets or {}
            existing = operator_lineage.run_facets.get("test")
            if existing is not None:
                tests = existing.tests + tests
            operator_lineage.run_facets["test"] = test_run.TestRunFacet(tests=tests)

        return operator_lineage


class SQLExecuteQueryOperator(BaseSQLOperator):
    """
    Executes SQL code in a specific database.

    When implementing a specific Operator, you can also implement `_process_output` method in the
    hook to perform additional processing of values returned by the DB Hook of yours. For example, you
    can join description retrieved from the cursors of your statements with returned values, or save
    the output of your operator to a file.

    :param sql: the SQL code or string pointing to a template file to be executed (templated).
        File must have a '.sql' extension.
    :param autocommit: (optional) if True, each command is automatically committed (default: False).
    :param parameters: (optional) the parameters to render the SQL query with.
    :param handler: (optional) the function that will be applied to the cursor (default: fetch_all_handler).
    :param output_processor: (optional) the function that will be applied to the result
        (default: default_output_processor).
    :param split_statements: (optional) if split single SQL string into statements. By default, defers
        to the default value in the ``run`` method of the configured hook.
    :param conn_id: the connection ID used to connect to the database
    :param database: name of database which overwrite the defined one in connection
    :param return_last: (optional) return the result of only last statement (default: True).
    :param show_return_value_in_logs: (optional) if true operator output will be printed to the task log.
        Use with caution. It's not recommended to dump large datasets to the log. (default: False).
    :param requires_result_fetch: (optional) if True, ensures that query results are fetched before
        completing execution. If `do_xcom_push` is True, results are fetched automatically,
        making this parameter redundant.  (default: False).
    :param cancel_on_kill: (optional) if True, the SQL statement that is still running when the task
        instance is killed is cancelled on the database. Set it to False to let the statement run to
        completion instead. When the ``execution_timeout`` elapses, the cursor and the connection are still
        closed as the timeout propagates, and some drivers stop the statement at that point anyway (e.g.
        ``trino`` cancels the query when the cursor is closed). (default: True).

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:SQLExecuteQueryOperator`
    """

    template_fields: Sequence[str] = ("sql", "parameters", *BaseSQLOperator.template_fields)
    template_ext: Sequence[str] = (".sql", ".json")
    template_fields_renderers: ClassVar[dict] = {"sql": "sql", "parameters": "json"}
    ui_color = "#cdaaed"

    def __init__(
        self,
        *,
        sql: str | list[str],
        autocommit: bool = False,
        parameters: Mapping | Iterable | None = None,
        handler: Callable[[Any], list[tuple] | None] = fetch_all_handler,
        output_processor: (
            Callable[
                [list[Any], list[Sequence[Sequence] | None]],
                list[Any] | tuple[list[Sequence[Sequence] | None], list],
            ]
            | None
        ) = None,
        conn_id: str | None = None,
        database: str | None = None,
        split_statements: bool | None = None,
        return_last: bool = True,
        show_return_value_in_logs: bool = False,
        requires_result_fetch: bool = False,
        cancel_on_kill: bool = True,
        **kwargs,
    ) -> None:
        super().__init__(conn_id=conn_id, database=database, **kwargs)
        self.sql = sql
        self.autocommit = autocommit
        self.parameters = parameters
        self.handler = handler
        self._output_processor = output_processor or default_output_processor
        self.split_statements = split_statements
        self.return_last = return_last
        self.show_return_value_in_logs = show_return_value_in_logs
        self.requires_result_fetch = requires_result_fetch
        # Kept when a subclass set it before calling this ``__init__``, as ``SnowflakeSqlApiOperator`` does
        # (released in apache-airflow-providers-snowflake 6.17.0 and later)
        if "cancel_on_kill" not in self.__dict__:
            self.cancel_on_kill = cancel_on_kill
        # The hook ``execute`` runs the statements on, for ``on_kill``
        self._running_hook: DbApiHook | None = None
        self._killed = False
        # What ``on_kill`` got from ``cancel_query``, logged by ``execute`` (``on_kill`` must not log)
        self._kill_cancel_sent = False
        self._kill_cancel_error: Exception | None = None

    def _process_output(
        self, results: list[Any], descriptions: list[Sequence[Sequence] | None]
    ) -> list[Any] | tuple[list[Sequence[Sequence] | None], list]:
        """
        Process output before it is returned by the operator.

        It can be overridden by the subclass in case some extra processing is needed. Note that unlike
        DBApiHook return values returned - the results passed and returned by ``_process_output`` should
        always be lists of results - each element of the list is a result from a single SQL statement
        (typically this will be list of Rows). You have to make sure that this is the same for returned
        values = there should be one element in the list for each statement executed by the hook..

        The "process_output" method can override the returned output - augmenting or processing the
        output as needed - the output returned will be returned as execute return value and if
        do_xcom_push is set to True, it will be set as XCom returned.

        :param results: results in the form of list of rows.
        :param descriptions: list of descriptions returned by ``cur.description`` in the Python DBAPI
        """
        if self.show_return_value_in_logs:
            self.log.info("Operator output is: %s", results)
        return self._output_processor(results, descriptions)

    def _should_run_output_processing(self) -> bool:
        return self.do_xcom_push

    def execute(self, context):
        self.log.info("Executing: %s", self.sql)
        self._killed = False
        self._kill_cancel_sent = False
        self._kill_cancel_error = None
        hook = self.get_db_hook()
        # The hook cancels a statement interrupted by the ``execution_timeout`` itself, before ``on_kill``
        hook.cancel_on_interrupt = self.cancel_on_kill
        self._running_hook = hook
        if self._killed:
            # Killed while ``get_db_hook()`` ran, before ``on_kill`` could reach the hook
            hook.cancel_query()
        if self.split_statements is not None:
            extra_kwargs = {"split_statements": self.split_statements}
        else:
            extra_kwargs = {}
        try:
            output = hook.run(
                sql=self.sql,
                autocommit=self.autocommit,
                parameters=self.parameters,
                handler=self.handler
                if self._should_run_output_processing() or self.requires_result_fetch
                else None,
                return_last=self.return_last,
                **extra_kwargs,
            )
        finally:
            # ``on_kill`` is called again after an ``execution_timeout``, when nothing is running anymore
            self._running_hook = None
            if self._killed:
                self._log_kill(hook)
        if not self._should_run_output_processing():
            return None
        if return_single_query_results(self.sql, self.return_last, self.split_statements):
            # For simplicity, we pass always list as input to _process_output, regardless if
            # single query results are going to be returned, and we return the first element
            # of the list in this case from the (always) list returned by _process_output
            return self._process_output([output], hook.descriptions)[-1]
        result = self._process_output(output, hook.descriptions)
        self.log.info("result: %s", result)
        return result

    def on_kill(self) -> None:
        """
        Cancel the SQL statement that is still running when the task instance is killed.

        Airflow calls this method from the ``SIGTERM`` handler of the task process, i.e. while ``execute``
        may still be waiting in the database driver for the statement to finish (with drivers that return to
        Python to handle signals during a statement, see ``DbApiHook.cancel_query``). Cancellation is
        delegated to :meth:`~airflow.providers.common.sql.hooks.sql.DbApiHook.cancel_query`, so every
        database hook can use the mechanism its driver offers. It is best effort and never raises. A
        statement interrupted by the ``execution_timeout`` of the task is already cancelled by the hook
        before this method is called. When the task instance is killed while ``execute`` is still creating
        the hook, no statement is started.

        It does not log: the ``SIGTERM`` handler can run while the main thread is writing a log line, and a
        log call here would then wait forever for the lock that line holds, before the statement is
        cancelled. ``execute`` logs what happened once ``run`` has returned.
        """
        if not self.cancel_on_kill:
            return
        self._killed = True
        # Not ``get_db_hook()``: it can build a new hook, with a connection lookup inside the signal handler,
        # that has nothing to cancel
        hook = self._running_hook
        if hook is None:
            return
        try:
            self._kill_cancel_sent = hook.cancel_query()
        except Exception as e:
            self._kill_cancel_error = e

    def _log_kill(self, hook: DbApiHook) -> None:
        """Log what ``on_kill`` did, from ``execute`` rather than from the signal handler."""
        if self._kill_cancel_error is not None:
            self.log.error(
                "Failed to cancel the running SQL statement when the task instance was killed",
                exc_info=self._kill_cancel_error,
            )
        elif self._kill_cancel_sent:
            self.log.info("Task instance was killed, the running SQL statement was cancelled")
        else:
            self.log.info(
                "Task instance was killed, %s sent no cancellation to the database", type(hook).__name__
            )

    def prepare_template(self) -> None:
        """Parse template file for attribute parameters."""
        if isinstance(self.parameters, str):
            self.parameters = ast.literal_eval(self.parameters)


class SQLColumnCheckOperator(BaseSQLOperator):
    """
    Performs one or more of the templated checks in the column_checks dictionary.

    Checks are performed on a per-column basis specified by the column_mapping.

    Each check can take one or more of the following options:

    * ``equal_to``: an exact value to equal, cannot be used with other comparison options
    * ``greater_than``: value that result should be strictly greater than
    * ``less_than``: value that results should be strictly less than
    * ``geq_to``: value that results should be greater than or equal to
    * ``leq_to``: value that results should be less than or equal to
    * ``tolerance``: the percentage that the result may be off from the expected value
    * ``partition_clause``: an extra clause passed into a WHERE statement to partition data

    :param table: the table to run checks on
    :param column_mapping: the dictionary of columns and their associated checks, e.g.

        .. code-block:: python

            {
                "col_name": {
                    "null_check": {
                        "equal_to": 0,
                        "partition_clause": "foreign_key IS NOT NULL",
                    },
                    "min": {
                        "greater_than": 5,
                        "leq_to": 10,
                        "tolerance": 0.2,
                    },
                    "max": {"less_than": 1000, "geq_to": 10, "tolerance": 0.01},
                }
            }

    :param partition_clause: a partial SQL statement that is added to a WHERE clause in the query built by
        the operator that creates partition_clauses for the checks to run on, e.g.

        .. code-block:: python

            "date = '1970-01-01'"

    :param conn_id: the connection ID used to connect to the database
    :param database: name of database which overwrite the defined one in connection
    :param accept_none: whether or not to accept None values returned by the query. If true, converts None
        to 0.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:SQLColumnCheckOperator`
    """

    template_fields: Sequence[str] = ("table", "partition_clause", "sql", *BaseSQLOperator.template_fields)
    template_fields_renderers: ClassVar[dict] = {"sql": "sql"}

    sql_check_template = """
        SELECT '{column}' AS col_name, '{check}' AS check_type, {column}_{check} AS check_result
        FROM (SELECT {check_statement} AS {column}_{check} FROM {table} {partition_clause}) AS sq
    """

    column_checks = {
        "null_check": "SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END)",
        "distinct_check": "COUNT(DISTINCT({column}))",
        "unique_check": "COUNT({column}) - COUNT(DISTINCT({column}))",
        "min": "MIN({column})",
        "max": "MAX({column})",
    }

    def __init__(
        self,
        *,
        table: str,
        column_mapping: dict[str, dict[str, Any]],
        partition_clause: str | None = None,
        conn_id: str | None = None,
        database: str | None = None,
        accept_none: bool = True,
        **kwargs,
    ):
        super().__init__(conn_id=conn_id, database=database, **kwargs)

        self.table = table
        self.column_mapping = column_mapping
        self.partition_clause = _initialize_partition_clause(partition_clause)
        self.accept_none = accept_none

        for checks in self.column_mapping.values():
            for check, check_values in checks.items():
                self._column_mapping_validation(check, check_values)

        self.sql = self._build_sql()

    def _build_sql(self) -> str:
        checks_sql = "UNION ALL".join(
            self._generate_sql_query(column, checks) for column, checks in self.column_mapping.items()
        )
        return f"SELECT col_name, check_type, check_result FROM ({checks_sql}) AS check_columns"

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        """
        Render the template fields, except the values in ``sql`` whose ids are in *seen_oids*.

        Builds ``sql`` again if *seen_oids* is not empty, unless it no longer matches the arguments.
        """
        if parent is self and seen_oids:
            if self.sql == self._build_sql():
                self.sql, context = _build_sql_with_variables(self, seen_oids, context, jinja_env)
            else:
                _warn_about_mismatched_sql(self)
        super()._do_render_template_fields(parent, template_fields, context, jinja_env, seen_oids)

    def execute(self, context: Context):
        hook = self.get_db_hook()
        records = hook.get_records(self.sql)

        if not records:
            self._raise_exception(f"The following query returned zero rows: {self.sql}")

        self.log.info("Record: %s", records)

        for column, check, result in records:
            tolerance = self.column_mapping[column][check].get("tolerance")

            self.column_mapping[column][check]["result"] = result
            self.column_mapping[column][check]["success"] = self._get_match(
                self.column_mapping[column][check], result, tolerance
            )

        # Save check results before raising exception, to be used by listeners
        self.check_results = self._build_check_results()

        failed_tests = [
            f"Column: {col}\n\tCheck: {check},\n\tCheck Values: {check_values}\n"
            for col, checks in self.column_mapping.items()
            for check, check_values in checks.items()
            if not check_values["success"]
        ]
        if failed_tests:
            exception_string = (
                f"Test failed.\nResults:\n{records!s}\n"
                f"The following tests have failed:\n{''.join(failed_tests)}"
            )
            self._raise_exception(exception_string)

        self.log.info("All tests have passed")

    def _generate_sql_query(self, column, checks):
        def _generate_partition_clause(check):
            if self.partition_clause and "partition_clause" not in checks[check]:
                return f"WHERE {self.partition_clause}"
            if not self.partition_clause and "partition_clause" in checks[check]:
                return f"WHERE {checks[check]['partition_clause']}"
            if self.partition_clause and "partition_clause" in checks[check]:
                return f"WHERE {self.partition_clause} AND {checks[check]['partition_clause']}"
            return ""

        checks_sql = "UNION ALL".join(
            self.sql_check_template.format(
                check_statement=self.column_checks[check].format(column=column),
                check=check,
                table=self.table,
                column=column,
                partition_clause=_generate_partition_clause(check),
            )
            for check in checks
        )
        return checks_sql

    def _get_match(self, check_values, record, tolerance=None) -> bool:
        if record is None and self.accept_none:
            record = 0
        match_boolean = True

        # abs() so the tolerance margin widens the bound outward for negative expected values too.
        # Without a tolerance the bound is compared as-is: a min/max check may be declared on a
        # date or text column, where arithmetic on the bound raises TypeError.
        def _lower(expected):
            return expected - abs(expected) * tolerance if tolerance is not None else expected

        def _upper(expected):
            return expected + abs(expected) * tolerance if tolerance is not None else expected

        if "geq_to" in check_values:
            match_boolean = record >= _lower(check_values["geq_to"])
        elif "greater_than" in check_values:
            match_boolean = record > _lower(check_values["greater_than"])
        if "leq_to" in check_values:
            match_boolean = record <= _upper(check_values["leq_to"]) and match_boolean
        elif "less_than" in check_values:
            match_boolean = record < _upper(check_values["less_than"]) and match_boolean
        if "equal_to" in check_values:
            expected = check_values["equal_to"]
            if tolerance is None:
                # Equality, not a degenerate range: a NULL result must fail the check rather
                # than raise on an ordering comparison against None.
                match_boolean = record == expected and match_boolean
            else:
                match_boolean = (_lower(expected) <= record <= _upper(expected)) and match_boolean
        return match_boolean

    def _column_mapping_validation(self, check, check_values):
        if check not in self.column_checks:
            raise AirflowException(f"Invalid column check: {check}.")
        if (
            "greater_than" not in check_values
            and "geq_to" not in check_values
            and "less_than" not in check_values
            and "leq_to" not in check_values
            and "equal_to" not in check_values
        ):
            raise ValueError(
                "Please provide one or more of: less_than, leq_to, "
                "greater_than, geq_to, or equal_to in the check's dict."
            )

        if "greater_than" in check_values and "less_than" in check_values:
            if check_values["greater_than"] >= check_values["less_than"]:
                raise ValueError(
                    "greater_than should be strictly less than "
                    "less_than. Use geq_to or leq_to for "
                    "overlapping equality."
                )

        if "greater_than" in check_values and "leq_to" in check_values:
            if check_values["greater_than"] >= check_values["leq_to"]:
                raise ValueError(
                    "greater_than must be strictly less than leq_to. "
                    "Use geq_to with leq_to for overlapping equality."
                )

        if "geq_to" in check_values and "less_than" in check_values:
            if check_values["geq_to"] >= check_values["less_than"]:
                raise ValueError(
                    "geq_to should be strictly less than less_than. "
                    "Use leq_to with geq_to for overlapping equality."
                )

        if "geq_to" in check_values and "leq_to" in check_values:
            if check_values["geq_to"] > check_values["leq_to"]:
                raise ValueError("geq_to should be less than or equal to leq_to.")

        if "greater_than" in check_values and "geq_to" in check_values:
            raise ValueError("Only supply one of greater_than or geq_to.")

        if "less_than" in check_values and "leq_to" in check_values:
            raise ValueError("Only supply one of less_than or leq_to.")

        if (
            "greater_than" in check_values
            or "geq_to" in check_values
            or "less_than" in check_values
            or "leq_to" in check_values
        ) and "equal_to" in check_values:
            raise ValueError(
                "equal_to cannot be passed with a greater or less than "
                "function. To specify 'greater than or equal to' or "
                "'less than or equal to', use geq_to or leq_to."
            )

    def _build_check_results(self) -> list[SQLCheckResult]:
        try:
            return [
                SQLCheckResult(
                    name=f"{col}.{check}",
                    check_type=self._get_column_check_type(check, check_values),
                    success=check_values.get("success", False),
                    column=col,
                    table=self.table,
                    expected=self._format_column_expected(check_values),
                    actual=str(check_values["result"]) if "result" in check_values else None,
                    content=self.column_checks[check].format(column=col),
                    description="Column-level statistical check against the configured threshold",
                    params={
                        k: v
                        for k, v in {
                            "equal_to": check_values.get("equal_to"),
                            "greater_than": check_values.get("greater_than"),
                            "geq_to": check_values.get("geq_to"),
                            "less_than": check_values.get("less_than"),
                            "leq_to": check_values.get("leq_to"),
                            "tolerance": check_values.get("tolerance"),
                            "accept_none": self.accept_none,
                            "partition_clause": self.partition_clause,
                            "check_partition_clause": check_values.get("partition_clause"),
                        }.items()
                        if v is not None
                    }
                    or None,
                )
                for col, checks in self.column_mapping.items()
                for check, check_values in checks.items()
            ]
        except Exception as err:
            self.log.debug("Failed to build check results %s", err)
            return []

    @staticmethod
    def _get_column_check_type(check: str, check_values: dict) -> str:
        """
        Return a dbt-style check type for a column check based on the metric and comparison operators.

        Range operators (``greater_than``, ``geq_to``, ``less_than``, ``leq_to``) always yield
        ``accepted_range``.  ``equal_to`` with a non-zero tolerance also yields ``accepted_range``
        because the check expands to ``[value*(1-tol), value*(1+tol)]``.  For ``equal_to``-only
        checks without tolerance, ``null_check`` and ``unique_check`` use their semantic names
        (``not_null``, ``unique``) when asserting the canonical zero value; any other target becomes
        ``accepted_values``.  Custom check names fall through unchanged.
        """
        if any(k in check_values for k in ("greater_than", "geq_to", "less_than", "leq_to")):
            return "accepted_range"
        if "equal_to" in check_values:
            if check_values.get("tolerance") and check_values["equal_to"] != 0:
                return "accepted_range"
            if check == "null_check" and check_values["equal_to"] == 0:
                return "not_null"
            if check == "unique_check" and check_values["equal_to"] == 0:
                return "unique"
            return "accepted_values"
        return check

    @staticmethod
    def _format_column_expected(check_values: dict) -> str:
        """
        Return the expected string for a column check, expanding tolerance into actual bounds.

        Without tolerance: shows raw comparison operators (e.g. ``">5, <=10"``).
        With tolerance: computes and shows the actual relaxed bounds using the same arithmetic
        as ``_get_match``, so ``equal_to=5, tolerance=0.1`` becomes ``">= 4.5, <= 5.5"``.
        """
        tol = check_values.get("tolerance")
        if tol is None:
            return ", ".join(
                f"{op}{check_values[key]}"
                for key, op in {
                    "equal_to": "",
                    "greater_than": ">",
                    "geq_to": ">=",
                    "less_than": "<",
                    "leq_to": "<=",
                }.items()
                if key in check_values
            )
        tol = float(tol)  # The operator already treats is as numeric in `_get_match`.
        parts = []
        if "equal_to" in check_values:
            v = check_values["equal_to"]
            parts.append(f">= {v * (1 - tol)}")
            parts.append(f"<= {v * (1 + tol)}")
        if "greater_than" in check_values:
            parts.append(f"> {check_values['greater_than'] * (1 - tol)}")
        if "geq_to" in check_values:
            parts.append(f">= {check_values['geq_to'] * (1 - tol)}")
        if "less_than" in check_values:
            parts.append(f"< {check_values['less_than'] * (1 + tol)}")
        if "leq_to" in check_values:
            parts.append(f"<= {check_values['leq_to'] * (1 + tol)}")
        return ", ".join(parts)


class SQLTableCheckOperator(BaseSQLOperator):
    """
    Performs one or more of the checks provided in the checks dictionary.

    Checks should be written to return a boolean result.

    :param table: the table to run checks on
    :param checks: the dictionary of checks, where check names are followed by a dictionary containing at
        least a check statement, and optionally a partition clause, e.g.:

        .. code-block:: python

            {
                "row_count_check": {"check_statement": "COUNT(*) = 1000"},
                "column_sum_check": {"check_statement": "col_a + col_b < col_c"},
                "third_check": {"check_statement": "MIN(col) = 1", "partition_clause": "col IS NOT NULL"},
            }


    :param partition_clause: a partial SQL statement that is added to a WHERE clause in the query built by
        the operator that creates partition_clauses for the checks to run on, e.g.

        .. code-block:: python

            "date = '1970-01-01'"

    :param conn_id: the connection ID used to connect to the database
    :param database: name of database which overwrite the defined one in connection
    :param accept_none: If True, an empty table (row count=0) will not trigger a failure.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:SQLTableCheckOperator`
    """

    template_fields: Sequence[str] = ("table", "partition_clause", "sql", *BaseSQLOperator.template_fields)

    template_fields_renderers: ClassVar[dict] = {"sql": "sql"}

    sql_check_template = """
    SELECT '{check_name}' AS check_name, MIN({check_name}) AS check_result
    FROM (SELECT CASE WHEN {check_statement} THEN 1 ELSE 0 END AS {check_name}
          FROM {table} {partition_clause}) AS sq
    """

    def __init__(
        self,
        *,
        table: str,
        checks: dict[str, dict[str, Any]],
        partition_clause: str | None = None,
        conn_id: str | None = None,
        database: str | None = None,
        accept_none: bool = False,
        **kwargs,
    ):
        super().__init__(conn_id=conn_id, database=database, **kwargs)

        self.table = table
        self.checks = checks
        self.partition_clause = _initialize_partition_clause(partition_clause)
        self.accept_none = accept_none
        self.sql = self._build_sql()

    def _build_sql(self) -> str:
        return f"SELECT check_name, check_result FROM ({self._generate_sql_query()}) AS check_table"

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        """
        Render the template fields, except the values in ``sql`` whose ids are in *seen_oids*.

        Builds ``sql`` again if *seen_oids* is not empty, unless it no longer matches the arguments.
        """
        if parent is self and seen_oids:
            if self.sql == self._build_sql():
                self.sql, context = _build_sql_with_variables(self, seen_oids, context, jinja_env)
            else:
                _warn_about_mismatched_sql(self)
        super()._do_render_template_fields(parent, template_fields, context, jinja_env, seen_oids)

    def execute(self, context: Context):
        hook = self.get_db_hook()
        records = hook.get_records(self.sql)

        if records:
            self.log.info("Record:\n%s", records)
            for row in records:
                check, result = row
                self.checks[check]["result"] = str(result)
                self.checks[check]["success"] = _parse_boolean(str(result))

        # Save check results before raising exception, to be used by listeners
        self.check_results = self._build_check_results(records)

        if not records:
            # accept_none prevents an error from being thrown if there are no records in the table
            if self.accept_none:
                self.log.warning(
                    "No records found for table: %s, but accept_none=True, "
                    "therefore, no tests are being marked as failed.",
                    self.table,
                )
                return

            # Otherwise, we'll raise an exception
            self._raise_exception(f"The following query returned zero rows: {self.sql}")

        failed_tests = [
            f"\tCheck: {check},\n\tCheck Values: {check_values}\n"
            for check, check_values in self.checks.items()
            if not check_values["success"]
        ]
        if failed_tests:
            exception_string = (
                f"Test failed.\nQuery:\n{self.sql}\nResults:\n{records!s}\n"
                f"The following tests have failed:\n{', '.join(failed_tests)}"
            )
            self._raise_exception(exception_string)

        self.log.info("All tests have passed")

    def _generate_sql_query(self):
        self.log.debug("Partition clause: %s", self.partition_clause)

        def _generate_partition_clause(check_name):
            if self.partition_clause and "partition_clause" not in self.checks[check_name]:
                return f"WHERE {self.partition_clause}"
            if not self.partition_clause and "partition_clause" in self.checks[check_name]:
                return f"WHERE {self.checks[check_name]['partition_clause']}"
            if self.partition_clause and "partition_clause" in self.checks[check_name]:
                return f"WHERE {self.partition_clause} AND {self.checks[check_name]['partition_clause']}"
            return ""

        return "UNION ALL".join(
            self.sql_check_template.format(
                check_statement=value["check_statement"],
                check_name=check_name,
                table=self.table,
                partition_clause=_generate_partition_clause(check_name),
            )
            for check_name, value in self.checks.items()
        )

    def _build_check_results(self, records) -> list[SQLCheckResult]:
        try:
            return [
                SQLCheckResult(
                    name=check_name,
                    check_type="expression_is_true",
                    success=check_values.get("success", False),
                    table=self.table,
                    content=check_values.get("check_statement"),
                    expected="all truthy",
                    actual=check_values.get("result"),
                    severity="warn" if (not records and self.accept_none) else "error",
                    description="User-defined SQL expression must evaluate to true",
                    params={
                        k: v
                        for k, v in {
                            "accept_none": self.accept_none,
                            "partition_clause": self.partition_clause,
                            "check_partition_clause": check_values.get("partition_clause"),
                        }.items()
                        if v is not None
                    }
                    or None,
                )
                for check_name, check_values in self.checks.items()
            ]
        except Exception as err:
            self.log.debug("Failed to build check results %s", err)
            return []


class SQLCheckOperator(BaseSQLOperator):
    """
    Performs checks against a db.

    The ``SQLCheckOperator`` expects a sql query that will return a single row.
    Each value on that first row is evaluated using python ``bool`` casting.
    If any of the values return ``False`` the check is failed and errors out.
    If a Python dict is returned, and any values in the Python dict are ``False``,
    the check is failed and errors out.

    Note that Python bool casting evals the following as ``False``:

    * ``False``
    * ``0``
    * Empty string (``""``)
    * Empty list (``[]``)
    * Empty dictionary or set (``{}``)
    * Dictionary with value = ``False`` (``{'DUPLICATE_ID_CHECK': False}``)

    Given a query like ``SELECT COUNT(*) FROM foo``, it will fail only if
    the count ``== 0``. You can craft much more complex query that could,
    for instance, check that the table has the same number of rows as
    the source table upstream, or that the count of today's partition is
    greater than yesterday's partition, or that a set of metrics are less
    than 3 standard deviation for the 7 day average.

    This operator can be used as a data quality check in your pipeline, and
    depending on where you put it in your DAG, you have the choice to
    stop the critical path, preventing from
    publishing dubious data, or on the side and receive email alerts
    without stopping the progress of the DAG.

    :param sql: the sql to be executed. (templated)
    :param conn_id: the connection ID used to connect to the database.
    :param database: name of database which overwrite the defined one in connection
    :param parameters: (optional) the parameters to render the SQL query with.
    """

    template_fields: Sequence[str] = ("sql", *BaseSQLOperator.template_fields)
    template_ext: Sequence[str] = (
        ".hql",
        ".sql",
    )
    template_fields_renderers: ClassVar[dict] = {"sql": "sql"}
    ui_color = "#fff7e6"

    def __init__(
        self,
        *,
        sql: str,
        conn_id: str | None = None,
        database: str | None = None,
        parameters: Iterable | Mapping[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(conn_id=conn_id, database=database, **kwargs)
        self.sql = sql
        self.parameters = parameters

    def execute(self, context: Context):
        self.log.info("Executing SQL check: %s", self.sql)
        records = self.get_db_hook().get_first(self.sql, self.parameters)

        self.log.info("Record: %s", records)

        # Save check results before raising exception, to be used by listeners
        self.check_results = self._build_check_results(records)

        if not records:
            self._raise_exception(f"The following query returned zero rows: {self.sql}")
        elif isinstance(records, dict) and not all(records.values()):
            self._raise_exception(f"Test failed.\nQuery:\n{self.sql}\nResults:\n{records!s}")
        elif not all(records):
            self._raise_exception(f"Test failed.\nQuery:\n{self.sql}\nResults:\n{records!s}")

        self.log.info("Success.")

    def _build_check_results(self, records) -> list[SQLCheckResult]:
        try:
            if not records:
                success = False
            elif isinstance(records, dict):
                success = all(records.values())
            else:
                success = all(records)

            return [
                SQLCheckResult(
                    name=self.task_id,
                    check_type="expression_is_true",
                    success=success,
                    expected="all truthy",
                    actual=str(records) if records else None,
                    content=self.sql,
                    description="All values in the first returned row must evaluate to true",
                    params={"parameters": self.parameters} if self.parameters else None,
                )
            ]
        except Exception as err:
            self.log.debug("Failed to build check results %s", err)
            return []


class SQLValueCheckOperator(BaseSQLOperator):
    """
    Performs a simple value check using sql code.

    :param sql: the sql to be executed. (templated)
    :param conn_id: the connection ID used to connect to the database.
    :param database: name of database which overwrite the defined one in connection
    :param pass_value: the value to check against
    :param tolerance: (optional) the tolerance allowed to pass records within for
        numeric queries
    """

    __mapper_args__ = {"polymorphic_identity": "SQLValueCheckOperator"}
    template_fields: Sequence[str] = ("sql", "pass_value", *BaseSQLOperator.template_fields)
    template_ext: Sequence[str] = (
        ".hql",
        ".sql",
    )
    template_fields_renderers: ClassVar[dict] = {"sql": "sql"}
    ui_color = "#fff7e6"

    def __init__(
        self,
        *,
        sql: str,
        pass_value: Any,
        tolerance: Any = None,
        conn_id: str | None = None,
        database: str | None = None,
        parameters: Iterable | Mapping[str, Any] | None = None,
        **kwargs,
    ):
        super().__init__(conn_id=conn_id, database=database, **kwargs)
        self.sql = sql
        self.pass_value = str(pass_value)
        tol = _convert_to_float_if_possible(tolerance)
        self.tol = tol if isinstance(tol, float) else None
        self.has_tolerance = self.tol is not None
        self.parameters = parameters

    def check_value(self, records):
        if not records:
            self._raise_exception(f"The following query returned zero rows: {self.sql}")

        pass_value_conv = _convert_to_float_if_possible(self.pass_value)
        is_numeric_value_check = isinstance(pass_value_conv, float)

        error_msg = (
            f"Test failed.\n"
            f"Pass value:{pass_value_conv}\n"
            f"Tolerance:{f'{self.tol:.1%}' if self.tol is not None else None}\n"
            f"Query:\n{self.sql}\n"
            f"Results:\n{records!s}"
        )

        if not is_numeric_value_check:
            tests = self._get_string_matches(records, pass_value_conv)
        elif is_numeric_value_check:
            try:
                numeric_records = self._to_float(records)
            except (ValueError, TypeError):
                raise AirflowException(f"Converting a result to float failed.\n{error_msg}")
            tests = self._get_numeric_matches(numeric_records, pass_value_conv)
        else:
            tests = []

        if not all(tests):
            self._raise_exception(error_msg)

    def execute(self, context: Context):
        self.log.info("Executing SQL check: %s", self.sql)
        records = self.get_db_hook().get_first(self.sql, self.parameters)

        # Save check results before raising exception, to be used by listeners
        self.check_results = self._build_check_results(records)

        self.check_value(records)

    def _to_float(self, records):
        return [float(record) for record in records]

    def _get_string_matches(self, records, pass_value_conv):
        return [str(record) == pass_value_conv for record in records]

    def _get_tolerance_bounds(self, numeric_pass_value_conv):
        margin = abs(numeric_pass_value_conv) * self.tol
        return numeric_pass_value_conv - margin, numeric_pass_value_conv + margin

    def _get_numeric_matches(self, numeric_records, numeric_pass_value_conv):
        if self.has_tolerance:
            lower_bound, upper_bound = self._get_tolerance_bounds(numeric_pass_value_conv)
            return [lower_bound <= record <= upper_bound for record in numeric_records]

        return [record == numeric_pass_value_conv for record in numeric_records]

    def _evaluate_check_value(self, records) -> bool:
        """Return whether the value check passes without raising."""
        if not records:
            return False
        pass_value_conv = _convert_to_float_if_possible(self.pass_value)
        if not isinstance(pass_value_conv, float):
            return all(self._get_string_matches(records, pass_value_conv))
        try:
            numeric_records = self._to_float(records)
        except (ValueError, TypeError):
            return False
        return all(self._get_numeric_matches(numeric_records, pass_value_conv))

    def _build_check_results(self, records) -> list[SQLCheckResult]:
        try:
            expected_str = self.pass_value
            check_type = "accepted_values"

            pass_value_conv = _convert_to_float_if_possible(self.pass_value)
            if isinstance(pass_value_conv, float) and isinstance(self.tol, float):
                lower_bound, upper_bound = self._get_tolerance_bounds(pass_value_conv)
                expected_str = f">= {lower_bound}, <= {upper_bound}"
                check_type = "accepted_range"

            return [
                SQLCheckResult(
                    name=self.task_id,
                    check_type=check_type,
                    success=self._evaluate_check_value(records),
                    expected=expected_str,
                    actual=str(records) if records else None,
                    content=self.sql,
                    description="All values in the first returned row must match the expected value",
                    params={
                        k: v
                        for k, v in {
                            "pass_value": self.pass_value,
                            "tolerance": self.tol,
                            "parameters": self.parameters,
                        }.items()
                        if v is not None
                    }
                    or None,
                )
            ]
        except Exception as err:
            self.log.debug("Failed to build check results %s", err)
            return []


class SQLIntervalCheckOperator(BaseSQLOperator):
    """
    Check that metrics given as SQL expressions are within tolerance of the ones from days_back before.

    :param table: the table name
    :param conn_id: the connection ID used to connect to the database.
    :param database: name of database which will overwrite the defined one in connection
    :param days_back: number of days between ds and the ds we want to check
        against. Defaults to 7 days
    :param date_filter_column: The column name for the dates to filter on. Defaults to 'ds'
    :param ratio_formula: which formula to use to compute the ratio between
        the two metrics. Assuming cur is the metric of today and ref is
        the metric to today - days_back. Default: 'max_over_min'

        * ``max_over_min``: computes max(cur, ref) / min(cur, ref)
        * ``relative_diff``: computes abs(cur-ref) / ref

    :param ignore_zero: whether we should ignore zero metrics
    :param metrics_thresholds: a dictionary of ratios indexed by metrics
    """

    __mapper_args__ = {"polymorphic_identity": "SQLIntervalCheckOperator"}
    template_fields: Sequence[str] = ("sql1", "sql2", *BaseSQLOperator.template_fields)
    template_ext: Sequence[str] = (
        ".hql",
        ".sql",
    )
    template_fields_renderers: ClassVar[dict] = {"sql1": "sql", "sql2": "sql"}
    ui_color = "#fff7e6"

    ratio_formulas = {
        "max_over_min": lambda cur, ref: max(cur, ref) / min(cur, ref),
        "relative_diff": lambda cur, ref: abs(cur - ref) / ref,
    }

    ratio_formula_expressions = {
        "max_over_min": "max({current}, {past}) / min({current}, {past})",
        "relative_diff": "abs({current} - {past}) / {past}",
    }

    def __init__(
        self,
        *,
        table: str,
        metrics_thresholds: dict[str, int],
        date_filter_column: str | None = "ds",
        days_back: SupportsAbs[int] = -7,
        ratio_formula: str | None = "max_over_min",
        ignore_zero: bool = True,
        conn_id: str | None = None,
        database: str | None = None,
        **kwargs,
    ):
        super().__init__(conn_id=conn_id, database=database, **kwargs)
        if ratio_formula not in self.ratio_formulas:
            msg_template = "Invalid diff_method: {diff_method}. Supported diff methods are: {diff_methods}"

            raise AirflowFailException(
                msg_template.format(diff_method=ratio_formula, diff_methods=self.ratio_formulas)
            )
        self.ratio_formula = ratio_formula
        self.ignore_zero = ignore_zero
        self.table = table
        self.metrics_thresholds = metrics_thresholds
        self.metrics_sorted = sorted(metrics_thresholds.keys())
        self.date_filter_column = date_filter_column
        self.days_back = -abs(days_back)
        # Save all queries as `sql` attr - similar to other sql operators (to be used by listeners).
        self.sql: list[str] = self._build_sql()
        self.sql1 = self.sql[0]
        self.sql2 = self.sql[1]

    def _build_sql(self) -> list[str]:
        select = f"SELECT {', '.join(self.metrics_sorted)} FROM {self.table} WHERE {self.date_filter_column}="
        return [f"{select}'{{{{ ds }}}}'", f"{select}'{{{{ macros.ds_add(ds, {self.days_back}) }}}}'"]

    def _do_render_template_fields(
        self,
        parent: Any,
        template_fields: Iterable[str],
        context: Context,
        jinja_env: jinja2.Environment,
        seen_oids: set[int],
    ) -> None:
        """
        Render the template fields, except the values in ``sql1`` and ``sql2`` whose ids are in *seen_oids*.

        Builds ``sql1`` and ``sql2`` again if *seen_oids* is not empty, unless they no longer match the arguments.
        """
        if parent is self and seen_oids:
            if [self.sql1, self.sql2] == self._build_sql():
                value_ids = set(seen_oids)
                if id(self.metrics_thresholds) in seen_oids:
                    # metrics_sorted is a new list of the metrics_thresholds keys, so its id is not in seen_oids.
                    value_ids.add(id(self.metrics_sorted))
                (self.sql1, self.sql2), context = _build_sql_with_variables(
                    self, value_ids, context, jinja_env
                )
            else:
                _warn_about_mismatched_sql(self)
        super()._do_render_template_fields(parent, template_fields, context, jinja_env, seen_oids)

    def execute(self, context: Context):
        # Re-set with templated queries
        self.sql = [self.sql1, self.sql2]

        hook = self.get_db_hook()
        self.log.info("Using ratio formula: %s", self.ratio_formula)
        self.log.info("Executing SQL check: %s", self.sql2)
        row2 = hook.get_first(self.sql2)
        self.log.info("Executing SQL check: %s", self.sql1)
        row1 = hook.get_first(self.sql1)

        if not row2:
            self._raise_exception(f"The following query returned zero rows: {self.sql2}")
        if not row1:
            self._raise_exception(f"The following query returned zero rows: {self.sql1}")

        current = dict(zip(self.metrics_sorted, row1))
        reference = dict(zip(self.metrics_sorted, row2))

        ratios: dict[str, int | None] = {}
        # Save all details about all tests to be used in error message if needed
        all_tests_results: dict[str, dict[str, Any]] = {}

        for metric in self.metrics_sorted:
            cur = current[metric]
            ref = reference[metric]
            threshold = self.metrics_thresholds[metric]
            single_metric_results = {
                "metric": metric,
                "current_metric": cur,
                "past_metric": ref,
                "threshold": threshold,
                "ignore_zero": self.ignore_zero,
            }
            if cur is None or ref is None:
                # Aggregates such as SUM return NULL over no rows; a missing metric fails even with ignore_zero.
                ratios[metric] = None
                single_metric_results["ratio"] = None
                single_metric_results["success"] = False
            elif cur == 0 or ref == 0:
                ratios[metric] = None
                single_metric_results["ratio"] = None
                single_metric_results["success"] = self.ignore_zero
            else:
                ratio_metric = self.ratio_formulas[self.ratio_formula](current[metric], reference[metric])
                ratios[metric] = ratio_metric
                single_metric_results["ratio"] = ratio_metric
                if ratio_metric is not None:
                    single_metric_results["success"] = ratio_metric < threshold
                else:
                    single_metric_results["success"] = self.ignore_zero

            all_tests_results[metric] = single_metric_results
            self.log.info(
                "Current metric for %s: %s\nPast metric for %s: %s\nRatio for %s: %s\nThreshold: %s\n",
                metric,
                cur,
                metric,
                ref,
                metric,
                ratios[metric],
                threshold,
            )

        # Save check results before raising exception, to be used by listeners
        self.check_results = self._build_check_results(all_tests_results)

        failed_tests = [single for single in all_tests_results.values() if not single["success"]]
        if failed_tests:
            self.log.warning(
                "The following %s tests out of %s failed:",
                len(failed_tests),
                len(self.metrics_sorted),
            )
            for single_filed_test in failed_tests:
                self.log.warning(
                    "'%s' check failed. %s is above %s",
                    single_filed_test["metric"],
                    single_filed_test["ratio"],
                    single_filed_test["threshold"],
                )
            failed_test_details = "; ".join(
                f"{t['metric']}: {t}" for t in sorted(failed_tests, key=lambda x: x["metric"])
            )
            self._raise_exception(f"The following tests have failed:\n {failed_test_details}")

        self.log.info("All tests have passed")

    @staticmethod
    def _get_actual_ratio(details: dict[str, Any]) -> str:
        if details["ratio"] is not None:
            return str(details["ratio"])
        # No ratio is computed for a NULL or zero metric; keep missing data apart from a real zero.
        if details["current_metric"] is None or details["past_metric"] is None:
            return "NULL"
        return "0"

    def _build_check_results(self, all_tests_results: dict[str, dict[str, Any]]) -> list[SQLCheckResult]:
        try:
            return [
                SQLCheckResult(
                    name=f"interval_{metric}",
                    check_type="accepted_range",
                    success=details["success"],
                    table=self.table,
                    expected=f"< {details['threshold']}",
                    content=self.ratio_formula_expressions.get(self.ratio_formula, self.ratio_formula).format(
                        current=details["current_metric"], past=details["past_metric"]
                    ),
                    actual=self._get_actual_ratio(details),
                    description="Ratio of current metric to historical baseline must be below the threshold",
                    params={
                        "threshold": details["threshold"],
                        "days_back": self.days_back,
                        "ratio_formula_name": self.ratio_formula,
                        "ratio_formula": self.ratio_formula_expressions.get(self.ratio_formula),
                        "date_filter_column": self.date_filter_column,
                        "ignore_zero": self.ignore_zero,
                        "current_metric": details["current_metric"],
                        "past_metric": details["past_metric"],
                    },
                )
                for metric, details in all_tests_results.items()
            ]
        except Exception as err:
            self.log.debug("Failed to build check results %s", err)
            return []


class SQLThresholdCheckOperator(BaseSQLOperator):
    """
    Performs a value check using sql code against a minimum threshold and a maximum threshold.

    Thresholds can be in the form of a numeric value OR a sql statement that results a numeric.

    :param sql: the sql to be executed. (templated)
    :param conn_id: the connection ID used to connect to the database.
    :param database: name of database which overwrite the defined one in connection
    :param min_threshold: numerical value or min threshold sql to be executed (templated)
    :param max_threshold: numerical value or max threshold sql to be executed (templated)

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:SQLThresholdCheckOperator`
    """

    template_fields: Sequence[str] = (
        "sql",
        "min_threshold",
        "max_threshold",
        *BaseSQLOperator.template_fields,
    )
    template_ext: Sequence[str] = (
        ".hql",
        ".sql",
    )
    template_fields_renderers: ClassVar[dict] = {"sql": "sql"}

    def __init__(
        self,
        *,
        sql: str,
        min_threshold: Any,
        max_threshold: Any,
        conn_id: str | None = None,
        database: str | None = None,
        **kwargs,
    ):
        super().__init__(conn_id=conn_id, database=database, **kwargs)
        self.sql = sql
        self.min_threshold = min_threshold
        self.max_threshold = max_threshold

    def execute(self, context: Context):
        hook = self.get_db_hook()
        result = hook.get_first(self.sql)

        # if the query returns 0 rows result will be None so cannot be indexed into
        # also covers indexing out of bounds on empty list, tuple etc. if returned
        try:
            result = result[0]
        except (TypeError, IndexError):
            self._raise_exception(f"The following query returned zero rows: {self.sql}")

        min_threshold = _convert_to_float_if_possible(self.min_threshold)
        max_threshold = _convert_to_float_if_possible(self.max_threshold)

        if isinstance(min_threshold, float):
            lower_bound = min_threshold
        else:
            lower_bound = hook.get_first(min_threshold)[0]

        if isinstance(max_threshold, float):
            upper_bound = max_threshold
        else:
            upper_bound = hook.get_first(max_threshold)[0]

        meta_data = {
            "result": result,
            "task_id": self.task_id,
            "min_threshold": lower_bound,
            "max_threshold": upper_bound,
            "within_threshold": lower_bound <= result <= upper_bound,
        }

        self.push(meta_data)

        # Save check results before raising exception, to be used by listeners
        self.check_results = self._build_check_results(result, meta_data)

        if not meta_data["within_threshold"]:
            result = (
                round(meta_data.get("result"), 2)  # type: ignore[arg-type]
                if meta_data.get("result") is not None
                else "<None>"
            )
            error_msg = (
                f'Threshold Check: "{meta_data.get("task_id")}" failed.\n'
                f"DAG: {self.dag_id}\nTask_id: {meta_data.get('task_id')}\n"
                f"Check description: {meta_data.get('description')}\n"
                f"SQL: {self.sql}\n"
                f"Result: {result} is not within thresholds "
                f"{meta_data.get('min_threshold')} and {meta_data.get('max_threshold')}"
            )
            self._raise_exception(error_msg)

        self.log.info("Test %s Successful.", self.task_id)

    def _build_check_results(self, result: Any, meta_data: dict[str, Any]) -> list[SQLCheckResult]:
        try:
            return [
                SQLCheckResult(
                    name=self.task_id,
                    check_type="accepted_range",
                    success=meta_data["within_threshold"],
                    expected=f">= {meta_data['min_threshold']}, <= {meta_data['max_threshold']}",
                    actual=str(result),
                    content=self.sql,
                    description="SQL result must fall within the configured bounds",
                    params={
                        "min_threshold": str(self.min_threshold),
                        "max_threshold": str(self.max_threshold),
                    },
                )
            ]
        except Exception as err:
            self.log.debug("Failed to build check results %s", err)
            return []

    def push(self, meta_data):
        """
        Send data check info and metadata to an external database.

        Default functionality will log metadata.
        """
        info = "\n".join(f"""{key}: {item}""" for key, item in meta_data.items())
        self.log.info("Log from %s:\n%s", self.dag_id, info)


class BranchSQLOperator(BaseSQLOperator, SkipMixin):
    """
    Allows a DAG to "branch" or follow a specified path based on the results of a SQL query.

    :param sql: The SQL code to be executed, should return true or false (templated)
       Template reference are recognized by str ending in '.sql'.
       Expected SQL query to return a boolean (True/False), integer (0 = False, Otherwise = 1)
       or string (true/y/yes/1/on/false/n/no/0/off).
    :param follow_task_ids_if_true: task id or task ids to follow if query returns true
    :param follow_task_ids_if_false: task id or task ids to follow if query returns false
    :param conn_id: the connection ID used to connect to the database.
    :param database: name of database which overwrite the defined one in connection
    :param parameters: (optional) the parameters to render the SQL query with.
    """

    template_fields: Sequence[str] = ("sql", *BaseSQLOperator.template_fields)
    template_ext: Sequence[str] = (".sql",)
    template_fields_renderers: ClassVar[dict] = {"sql": "sql"}
    ui_color = "#a22034"
    ui_fgcolor = "#F7F7F7"

    def __init__(
        self,
        *,
        sql: str,
        follow_task_ids_if_true: list[str],
        follow_task_ids_if_false: list[str],
        conn_id: str = "default_conn_id",
        database: str | None = None,
        parameters: Iterable | Mapping[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(conn_id=conn_id, database=database, **kwargs)
        self.sql = sql
        self.parameters = parameters
        self.follow_task_ids_if_true = follow_task_ids_if_true
        self.follow_task_ids_if_false = follow_task_ids_if_false
        # Chosen branch, after evaluating condition, set during execution, to be used by listeners
        self.follow_branch: list[str] | None = None

    def execute(self, context: Context):
        self.log.info(
            "Executing: %s (with parameters %s) with connection: %s",
            self.sql,
            self.parameters,
            self.conn_id,
        )
        record = self.get_db_hook().get_first(self.sql, self.parameters)
        if record is None:
            raise AirflowException(
                "No rows returned from sql query. Operator expected True or False return value."
            )

        if isinstance(record, list):
            if isinstance(record[0], list):
                query_result = record[0][0]
            else:
                query_result = record[0]
        elif isinstance(record, tuple):
            query_result = record[0]
        else:
            query_result = record

        self.log.info("Query returns %s, type '%s'", query_result, type(query_result))

        try:
            if isinstance(query_result, bool):
                if query_result:
                    self.follow_branch = self.follow_task_ids_if_true
            elif isinstance(query_result, str):
                # return result is not Boolean, try to convert from String to Boolean
                if _parse_boolean(query_result):
                    self.follow_branch = self.follow_task_ids_if_true
            elif isinstance(query_result, int):
                if bool(query_result):
                    self.follow_branch = self.follow_task_ids_if_true
            else:
                raise AirflowException(
                    f"Unexpected query return result '{query_result}' type '{type(query_result)}'"
                )

            if self.follow_branch is None:
                self.follow_branch = self.follow_task_ids_if_false
        except ValueError:
            raise AirflowException(
                f"Unexpected query return result '{query_result}' type '{type(query_result)}'"
            )

        # Save check results before raising exception, to be used by listeners
        self.check_results = self._build_check_results(query_result)

        self.skip_all_except(context["ti"], self.follow_branch)

    def _build_check_results(self, query_result: Any) -> list[SQLCheckResult]:
        try:
            return [
                SQLCheckResult(
                    name=self.task_id,
                    check_type="expression_is_true",
                    success=self.follow_branch == self.follow_task_ids_if_true,
                    severity="info",
                    expected="truthy",
                    actual=str(query_result),
                    content=self.sql,
                    description="SQL result is evaluated as boolean to determine the execution branch",
                    params={
                        k: v
                        for k, v in {
                            "follow_task_ids_if_true": self.follow_task_ids_if_true,
                            "follow_task_ids_if_false": self.follow_task_ids_if_false,
                            "follow_branch": self.follow_branch,
                            "parameters": self.parameters,
                        }.items()
                        if v is not None
                    }
                    or None,
                )
            ]
        except Exception as err:
            self.log.debug("Failed to build check results %s", err)
            return []


class SQLInsertRowsOperator(BaseSQLOperator):
    """
    Insert rows (e.g. a collection of tuples) into a database table directly from an XCom or Python data structure.

    :param table: the name of the table in which the rows will be inserted (templated).
    :param conn_id: the connection ID used to connect to the database
    :param schema: (optional) the name of schema in which the table is defined
    :param database: name of database (e.g. schema) which overwrite the defined one in connection
    :param columns: (optional) specify a list of columns being used for the insert when passing a list of
        dictionaries.
    :param ignore_columns: (optional) specify a list of columns being ignored for the insert.  If no columns
        where specified, the columns will be resolved dynamically from the metadata.
    :param rows: the rows to insert into the table. Rows can be a list of tuples or a list of dictionaries.
        When a list of dictionaries is provided, the column names are inferred from the dictionary keys and
        will be matched with the column names, ignored columns will be filtered out.
    :param rows_processor: (optional) A callable applied once per batch of rows before insertion.
        It receives the full list of rows and the task context, and must return a list of rows compatible with
        the underlying hook.
    :param preoperator: sql statement or list of statements to be executed prior to loading the data. (templated)
    :param postoperator: sql statement or list of statements to be executed after loading the data. (templated)
    :param insert_args: (optional) dictionary of additional arguments passed to the underlying hook's
        `insert_rows` method. This allows you to configure options such as `replace`, `executemany`,
        `fast_executemany`, and `autocommit`.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:SQLInsertRowsOperator`
    """

    template_fields: Sequence[str] = (
        "table_name",
        "conn_id",
        "schema",
        "database",
        "_columns",
        "ignored_columns",
        "preoperator",
        "postoperator",
        "insert_args",
    )
    template_ext: Sequence[str] = (".sql",)
    template_fields_renderers = {"preoperator": "sql"}

    def __init__(
        self,
        *,
        table_name: str,
        conn_id: str | None = None,
        schema: str | None = None,
        database: str | None = None,
        columns: Iterable[str] | None = None,
        ignored_columns: Iterable[str] | None = None,
        rows: list[Any] | Iterable[Any] | XComArg | None = None,
        rows_processor: Callable[..., list[Any]] | None = None,
        # rows_processor is called as rows_processor(rows, **context);
        # context keys vary, so Callable[..., list[Any]] is intentional.
        preoperator: str | list[str] | None = None,
        postoperator: str | list[str] | None = None,
        hook_params: dict | None = None,
        insert_args: dict | None = None,
        **kwargs,
    ):
        super().__init__(
            conn_id=conn_id,
            database=database,
            hook_params=hook_params,
            **kwargs,
        )
        self.table_name = table_name
        self.schema = schema
        self._columns: list | None = list(columns) if columns else None
        self.ignored_columns = set(ignored_columns or {})
        self.rows = rows or []
        self._rows_processor = rows_processor
        self.preoperator = preoperator
        self.postoperator = postoperator
        self.insert_args = insert_args or {}
        self.do_xcom_push = False

    @property
    def table_name_with_schema(self) -> str:
        if self.schema is not None:
            return f"{self.schema}.{self.table_name}"
        return self.table_name

    @cached_property
    def columns(self):
        if self._columns is None:
            self._columns = self.get_db_hook().dialect.get_column_names(self.table_name_with_schema)
        return self._columns

    @property
    def column_names(self) -> list[str]:
        if self.ignored_columns:
            return [column for column in self.columns if column not in self.ignored_columns]
        return self.columns

    def _insert_rows(self, rows: Any | Iterable[Any], context: Context):
        if self._rows_processor:
            rows = self._rows_processor(rows, **context)

        self.get_db_hook().insert_rows(
            table=self.table_name_with_schema,
            rows=rows,
            target_fields=self.column_names,
            **self.insert_args,
        )

    def execute(self, context: Context) -> Any:
        rows = self.rows.resolve(context=context) if isinstance(self.rows, XComArg) else self.rows

        if not rows:
            raise AirflowSkipException(f"Skipping task {self.task_id} because no rows.")

        self.log.debug("Table: %s", self.table_name_with_schema)
        if self.preoperator:
            self.log.debug("Running preoperator")
            self.log.debug(self.preoperator)
            self.get_db_hook().run(self.preoperator)
        # Read after the preoperator, which may create or alter the table.
        self.log.debug("Column names: %s", self.column_names)
        self._insert_rows(rows=rows, context=context)
        if self.postoperator:
            self.log.debug("Running postoperator")
            self.log.debug(self.postoperator)
            self.get_db_hook().run(self.postoperator)


def _initialize_partition_clause(clause: str | None) -> str | None:
    """Ensure the partition_clause contains only valid patterns."""
    if clause is None:
        return None

    if ";" in clause:
        raise ValueError("Invalid partition_clause: semicolons (;) not allowed.")

    return clause


class SQLBulkLoadOperator(BaseSQLOperator):
    """
    Bulk load a tab-delimited file into a database table.

    This operator delegates to the underlying hook's ``bulk_load`` implementation,
    allowing each provider to use its native bulk loading mechanism.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:SQLBulkLoadOperator`

    :param table: Name of the target table (templated).
    :param tmp_file: Path to the tab-delimited file to load (templated).
    :param conn_id: The connection ID used to connect to the database. Defaults to ``None``.
    :param database: Name of the database which overrides the one defined in the connection.
        Defaults to ``None``.
    :param preoperator: SQL statement or list of statements to execute before bulk loading
        (templated). Defaults to ``None``.
    :param postoperator: SQL statement or list of statements to execute after bulk loading
        (templated). Defaults to ``None``.
    """

    template_fields: Sequence[str] = (
        "table",
        "tmp_file",
        "preoperator",
        "postoperator",
        *BaseSQLOperator.template_fields,
    )

    def __init__(
        self,
        *,
        table: str,
        tmp_file: str,
        conn_id: str | None = None,
        database: str | None = None,
        preoperator: str | list[str] | None = None,
        postoperator: str | list[str] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(
            conn_id=conn_id,
            database=database,
            **kwargs,
        )
        self.table = table
        self.tmp_file = tmp_file
        self.preoperator = preoperator
        self.postoperator = postoperator

    def execute(self, context: Context) -> None:
        hook = self.get_db_hook()

        if self.preoperator:
            self.log.info("Executing preoperator.")
            hook.run(self.preoperator)

        self.log.info(
            "Bulk loading '%s' into table '%s'.",
            self.tmp_file,
            self.table,
        )

        hook.bulk_load(
            table=self.table,
            tmp_file=self.tmp_file,
        )

        if self.postoperator:
            self.log.info("Executing postoperator.")
            hook.run(self.postoperator)

        self.log.info("Bulk load completed.")
