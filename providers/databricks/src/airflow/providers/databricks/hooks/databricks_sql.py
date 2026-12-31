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
from collections import namedtuple
from collections.abc import Callable, Iterable, Mapping, Sequence
from contextlib import closing
from copy import copy
from datetime import timedelta
from time import monotonic, sleep
from typing import (
    TYPE_CHECKING,
    Any,
    TypeVar,
    cast,
    overload,
)

from databricks import sql
from databricks.sql.types import Row

from airflow.providers.common.compat.sdk import AirflowException, AirflowOptionalProviderFeatureException
from airflow.providers.common.sql.hooks.handlers import get_row_count, return_single_query_results
from airflow.providers.common.sql.hooks.lineage import send_sql_hook_lineage
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.databricks.exceptions import DatabricksSqlExecutionError, DatabricksSqlExecutionTimeout
from airflow.providers.databricks.hooks.databricks import LIST_SQL_ENDPOINTS_ENDPOINT
from airflow.providers.databricks.hooks.databricks_base import BaseDatabricksHook

if TYPE_CHECKING:
    from databricks.sql.client import Connection
    from sqlalchemy.engine import URL

    from airflow.models.connection import Connection as AirflowConnection
    from airflow.providers.openlineage.extractors import OperatorLineage
    from airflow.providers.openlineage.sqlparser import DatabaseInfo


T = TypeVar("T")

log = logging.getLogger(__name__)


def _format_query_tag_value(value: str) -> str:
    """
    Escape special characters and truncate a single query tag value.

    Databricks ``QUERY_TAGS`` uses ``key:value`` pairs delimited by commas, so
    backslash, comma and colon inside *values* must be escaped.  Values are also
    capped at 128 characters before escaping to keep the overall tag string
    within reasonable bounds.
    """
    raw = str(value)
    if len(raw) > 128:
        log.warning(
            "Query tag value truncated to 128 characters (original length %d): %r", len(raw), raw[:128]
        )
    value = raw[:128]
    return value.replace("\\", "\\\\").replace(",", "\\,").replace(":", "\\:")


def _format_query_tags(tags: dict[str, str | None]) -> str:
    """
    Serialize a query-tags dict to the ``key:value,key:value`` string expected by ``QUERY_TAGS``.

    Entries whose value is ``None`` are omitted.
    """
    return ",".join(
        f"{key}:{_format_query_tag_value(value)}" for key, value in tags.items() if value is not None
    )


class DatabricksSqlHook(BaseDatabricksHook, DbApiHook):
    """
    Hook to interact with Databricks SQL.

    :param databricks_conn_id: Reference to the
        :ref:`Databricks connection <howto/connection:databricks>`.
    :param http_path: Optional string specifying HTTP path of Databricks SQL Endpoint or cluster.
        If not specified, it should be either specified in the Databricks connection's extra parameters,
        or ``sql_endpoint_name`` must be specified.
    :param sql_endpoint_name: Optional name of Databricks SQL Endpoint. If not specified, ``http_path``
        must be provided as described above.
    :param session_configuration: An optional dictionary of Spark session parameters. Defaults to None.
        If not specified, it could be specified in the Databricks connection's extra parameters.
    :param http_headers: An optional list of (k, v) pairs that will be set as HTTP headers
        on every request
    :param catalog: An optional initial catalog to use. Requires DBR version 9.0+
    :param schema: An optional initial schema to use. Requires DBR version 9.0+
    :param query_tags: An optional dict of query tags to attach to every SQL statement executed by
        this hook.  Tags are injected via the ``QUERY_TAGS`` Databricks session parameter so they
        appear in ``system.query.history``.  Any existing ``QUERY_TAGS`` already present in
        *session_configuration* are preserved and the new tags are appended.
    :param kwargs: Additional parameters internal to Databricks SQL Connector parameters
    """

    hook_name = "Databricks SQL"
    _test_connection_sql = "select 42"

    def __init__(
        self,
        databricks_conn_id: str = BaseDatabricksHook.default_conn_name,
        http_path: str | None = None,
        sql_endpoint_name: str | None = None,
        session_configuration: dict[str, str] | None = None,
        http_headers: list[tuple[str, str]] | None = None,
        catalog: str | None = None,
        schema: str | None = None,
        caller: str = "DatabricksSqlHook",
        query_tags: dict[str, str | None] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(databricks_conn_id, caller=caller)
        self._sql_conn: Connection | None = None
        self._token: str | None = None
        self._http_path = http_path
        self._sql_endpoint_name = sql_endpoint_name
        self.supports_autocommit = True
        self.session_config = session_configuration
        self.http_headers = http_headers
        self.catalog = catalog
        self.schema = schema
        self.additional_params = kwargs
        self.query_ids: list[str] = []
        self.query_tags = query_tags

    def _get_extra_config(self) -> dict[str, Any | None]:
        extra_params = copy(self.databricks_conn.extra_dejson)
        for arg in ["http_path", "session_configuration", *self.extra_parameters]:
            if arg in extra_params:
                del extra_params[arg]

        return extra_params

    def _get_sql_endpoint_by_name(self, endpoint_name) -> dict[str, Any]:
        result = self._do_api_call(LIST_SQL_ENDPOINTS_ENDPOINT)
        # The API response key depends on which endpoint path is used:
        # - "warehouses" for the current /api/2.0/sql/warehouses path
        # - "endpoints" for the legacy /api/2.0/sql/endpoints path
        warehouses = result.get("warehouses") or result.get("endpoints")
        if not warehouses:
            raise RuntimeError(
                "Can't list Databricks SQL warehouses. The API response contained neither "
                "'warehouses' nor 'endpoints' key. Check that the connection has sufficient "
                "permissions to list SQL warehouses."
            )
        try:
            endpoint = next(ep for ep in warehouses if ep["name"] == endpoint_name)
        except StopIteration:
            raise ValueError(f"Can't find Databricks SQL warehouse with name '{endpoint_name}'")
        else:
            return endpoint

    def _resolve_http_path(self, allow_endpoint_lookup: bool = True) -> str | None:
        """
        Resolve http_path from explicit arg, endpoint name, or connection extra.

        :param allow_endpoint_lookup: If True, may call API to resolve sql_endpoint_name.
            Set False for offline-safe paths like sqlalchemy_url.
        :return: resolved http_path or None if not found.

        When allow_endpoint_lookup=False (used by sqlalchemy_url etc.),
        sql_endpoint_name is ignored and we fall back to http_path from the
        connection extra. This keeps the property fully offline. If both
        sql_endpoint_name and an extra http_path are set, sqlalchemy_url may
        therefore point at a different warehouse than the one get_conn() will
        actually connect to. This asymmetry is intentional.
        """
        if self._http_path:
            return self._http_path
        if allow_endpoint_lookup and self._sql_endpoint_name:
            endpoint = self._get_sql_endpoint_by_name(self._sql_endpoint_name)
            return endpoint["odbc_params"]["path"]
        return self.databricks_conn.extra_dejson.get("http_path")

    def get_conn(self) -> AirflowConnection:
        """Return a Databricks SQL connection object."""
        if not self._http_path:
            self._http_path = self._resolve_http_path(allow_endpoint_lookup=True)
        if not self._http_path:
            raise AirflowException(
                "http_path should be provided either explicitly, "
                "or in extra parameter of Databricks connection, "
                "or sql_endpoint_name should be specified"
            )

        prev_token = self._token
        new_token = self._get_token(raise_error=True)
        if not self._token or new_token != self._token:
            self._token = new_token

        if not self.session_config:
            self.session_config = self.databricks_conn.extra_dejson.get("session_configuration")

        # get_df() and insert_rows() close the connection they get from here.
        if self._sql_conn and not self._sql_conn.open:
            self._sql_conn = None

        # session_configuration (including QUERY_TAGS) is applied only when opening a new
        # connection; changing query_tags after the first get_conn() call has no effect.
        if not self._sql_conn or prev_token != new_token:
            if self._sql_conn:  # close already existing connection
                self._sql_conn.close()
            session_config: dict[str, str] = dict(self.session_config) if self.session_config else {}
            if self.query_tags:
                tags_str = _format_query_tags(self.query_tags)
                existing = session_config.get("QUERY_TAGS", "")
                session_config["QUERY_TAGS"] = f"{existing},{tags_str}" if existing else tags_str

            connect_kwargs = {
                "schema": self.schema,
                "catalog": self.catalog,
                "session_configuration": session_config or None,
                "http_headers": self.http_headers,
                "user_agent_entry": self.user_agent_value,
                **self._get_extra_config(),
                **self.additional_params,
            }

            self._sql_conn = sql.connect(
                self.host,
                self._http_path,
                self._token,
                **connect_kwargs,
            )

        if self._sql_conn is None:
            raise AirflowException("SQL connection is not initialized")
        return cast("AirflowConnection", self._sql_conn)

    @property
    def sqlalchemy_url(self) -> URL:
        """
        Return a Sqlalchemy.engine.URL object from the connection.

        :return: the extracted sqlalchemy.engine.URL object.
        """
        try:
            from sqlalchemy.engine import URL
        except ImportError:
            raise AirflowOptionalProviderFeatureException(
                "sqlalchemy is required to generate the connection URL. "
                "Install it with: pip install 'apache-airflow-providers-databricks[sqlalchemy]'"
            )

        http_path = self._resolve_http_path(allow_endpoint_lookup=False)

        url_query = {
            "http_path": http_path,
            "catalog": self.catalog,
            "schema": self.schema,
        }
        url_query_formatted: dict[str, str] = {k: v for k, v in url_query.items() if v is not None}
        return URL.create(
            drivername="databricks",
            username="token",
            password=self._get_token(raise_error=True),
            host=self.host,
            query=url_query_formatted,
        )

    def get_uri(self) -> str:
        """
        Extract the URI from the connection.

        :return: the extracted uri.
        """
        return self.sqlalchemy_url.render_as_string(hide_password=False)

    @overload
    def run(
        self,
        sql: str | Iterable[str],
        autocommit: bool = ...,
        parameters: Iterable | Mapping[str, Any] | None = ...,
        handler: None = ...,
        split_statements: bool = ...,
        return_last: bool = ...,
        execution_timeout: timedelta | None = None,
    ) -> None: ...

    @overload
    def run(
        self,
        sql: str | Iterable[str],
        autocommit: bool = ...,
        parameters: Iterable | Mapping[str, Any] | None = ...,
        handler: Callable[[Any], T] = ...,
        split_statements: bool = ...,
        return_last: bool = ...,
        execution_timeout: timedelta | None = None,
    ) -> tuple | list[tuple] | list[list[tuple] | tuple | None] | None: ...

    def run(
        self,
        sql: str | Iterable[str],
        autocommit: bool = False,
        parameters: Iterable | Mapping[str, Any] | None = None,
        handler: Callable[[Any], T] | None = None,
        split_statements: bool = True,
        return_last: bool = True,
        execution_timeout: timedelta | None = None,
    ) -> tuple | list[tuple] | list[list[tuple] | tuple | None] | None:
        """
        Run a command or a list of commands.

        Pass a list of SQL statements to the SQL parameter to get them to
        execute sequentially.

        :param sql: the sql statement to be executed (str) or a list of
            sql statements to execute
        :param autocommit: What to set the connection's autocommit setting to
            before executing the query. Note that currently there is no commit functionality
            in Databricks SQL so this flag has no effect.

        :param parameters: The parameters to render the SQL query with.
        :param handler: The result handler which is called with the result of each statement.
        :param split_statements: Whether to split a single SQL string into statements and run separately
        :param return_last: Whether to return result for only last statement or for all after split
        :return: return only result of the LAST SQL expression if handler was provided unless return_last
            is set to False.
        :param execution_timeout: Time budget per statement, including connection setup.
            At the deadline, the hook checks the statement status before requesting cancellation.
            This check can delay cancellation. If the connection opens at or after the deadline,
            the hook raises ``DatabricksSqlExecutionTimeout`` without running the statement.
            Fetching results with ``handler`` is not covered.
        """
        self.descriptions = []
        self.query_ids = []

        if isinstance(sql, str):
            if split_statements:
                sql_list = [self.strip_sql_string(s) for s in self.split_sql_string(sql)]
            else:
                sql_list = [self.strip_sql_string(sql)]
        else:
            sql_list = [self.strip_sql_string(s) for s in sql]

        if sql_list:
            self.log.debug("Executing following statements against Databricks DB: %s", sql_list)
        else:
            raise ValueError("List of SQL statements is empty")

        conn = None
        results = []
        try:
            for sql_statement in sql_list:
                self.log.info("Running statement: %s, parameters: %s", sql_statement, parameters)
                started = monotonic()
                # when using AAD tokens, it could expire if previous query run longer than token lifetime
                conn = self.get_conn()
                self.set_autocommit(conn, autocommit)

                with closing(conn.cursor()) as cur:
                    try:
                        if execution_timeout:
                            self._run_command_before_deadline(
                                cur, sql_statement, parameters, started + execution_timeout.total_seconds()
                            )
                        else:
                            self._run_command(cur, sql_statement, parameters)

                    except DatabricksSqlExecutionTimeout:
                        raise

                    except Exception as e:
                        raise DatabricksSqlExecutionError(
                            f"Error running SQL statement: {sql_statement}. {str(e)}"
                        ) from e

                    if query_id := cur.query_id:
                        self.log.info("Databricks query id: %s", query_id)
                        self.query_ids.append(query_id)

                    if handler is not None:
                        raw_result = handler(cur)
                        result = self._make_common_data_structure(raw_result)

                        if return_single_query_results(sql, return_last, split_statements):
                            results = [result]
                            self.descriptions = [cur.description]
                        else:
                            results.append(result)
                            self.descriptions.append(cur.description)
        finally:
            if conn:
                conn.close()
                self._sql_conn = None

        if handler is None:
            return None
        if return_single_query_results(sql, return_last, split_statements):
            return results[-1]
        return results

    def _run_command_before_deadline(self, cur, sql_statement: str, parameters, deadline: float) -> None:
        """Run a statement and cancel it if it is still running at the ``monotonic()`` deadline."""
        if monotonic() >= deadline:
            raise DatabricksSqlExecutionTimeout("Timed out opening the Databricks SQL connection.")

        # A blocking execute() has no statement ID to cancel until the server responds, which takes seconds.
        cur.execute_async(sql_statement, parameters or None)
        # The statement may have finished during submission or the last sleep.
        while cur.is_query_pending():
            if monotonic() >= deadline:
                cur.cancel()
                raise DatabricksSqlExecutionTimeout(
                    f"Timeout threshold exceeded for SQL statement: {sql_statement} was cancelled."
                )
            sleep(max(0.0, min(deadline - monotonic(), 1)))
        cur.get_async_execution_result()

        send_sql_hook_lineage(context=self, sql=sql_statement, sql_parameters=parameters, cur=cur)
        if (row_count := get_row_count(cur)) is not None:
            self.log.info("Rows affected: %s", row_count)

    def _make_common_data_structure(
        self, result: T | Sequence[T] | None
    ) -> tuple[Any, ...] | list[tuple[Any, ...]] | None:
        """Transform the databricks Row objects into namedtuple."""
        # Below ignored lines respect namedtuple docstring, but mypy do not support dynamically
        # instantiated namedtuple, and will never do: https://github.com/python/mypy/issues/848
        if result is None:
            return None
        if isinstance(result, list):
            rows: Sequence[Row] = result
            if not rows:
                return []
            rows_fields = tuple(rows[0].__fields__)
            rows_object = namedtuple("Row", rows_fields, rename=True)  # type: ignore
            return cast("list[tuple[Any, ...]]", [rows_object(*row) for row in rows])
        if isinstance(result, Row):
            row_fields = tuple(result.__fields__)
            row_object = namedtuple("Row", row_fields, rename=True)  # type: ignore
            return cast("tuple[Any, ...]", row_object(*result))
        raise TypeError(f"Expected Sequence[Row] or Row, but got {type(result)}")

    def bulk_dump(self, table, tmp_file):
        raise NotImplementedError()

    def bulk_load(self, table, tmp_file):
        raise NotImplementedError()

    def get_openlineage_database_info(self, connection) -> DatabaseInfo:
        from airflow.providers.openlineage.sqlparser import DatabaseInfo

        return DatabaseInfo(
            scheme=self.get_openlineage_database_dialect(connection),
            authority=self.host,
            database=self.catalog,
            information_schema_columns=[
                "table_schema",
                "table_name",
                "column_name",
                "ordinal_position",
                "data_type",
                "table_catalog",
            ],
            is_information_schema_cross_db=True,
        )

    def get_openlineage_database_dialect(self, _) -> str:
        return "databricks"

    def get_openlineage_default_schema(self) -> str | None:
        return self.schema or "default"

    def get_openlineage_database_specific_lineage(self, task_instance) -> OperatorLineage | None:
        """
        Emit separate OpenLineage events for each Databricks query, based on executed query IDs.

        If a single query ID is present, also add an `ExternalQueryRunFacet` to the returned lineage metadata.

        Note that `get_openlineage_database_specific_lineage` is usually called after task's execution,
        so if multiple query IDs are present, both START and COMPLETE event for each query will be emitted
        after task's execution. If we are able to query Databricks for query execution metadata,
        query event times will correspond to actual query's start and finish times.

        Args:
            task_instance: The Airflow TaskInstance object for which lineage is being collected.

        Returns:
            An `OperatorLineage` object if a single query ID is found; otherwise `None`.
        """
        from airflow.providers.common.compat.openlineage.facet import ExternalQueryRunFacet
        from airflow.providers.databricks.utils.openlineage import (
            emit_openlineage_events_for_databricks_queries,
        )
        from airflow.providers.openlineage.extractors import OperatorLineage
        from airflow.providers.openlineage.sqlparser import SQLParser

        if not self.query_ids:
            self.log.info("OpenLineage could not find databricks query ids.")
            return None

        self.log.debug("openlineage: getting connection to get database info")
        connection = self.get_connection(self.get_conn_id())
        database_info = self.get_openlineage_database_info(connection)
        namespace = SQLParser.create_namespace(database_info)

        self.log.info("Separate OpenLineage events will be emitted for each Databricks query_id.")
        emit_openlineage_events_for_databricks_queries(
            task_instance=task_instance,
            hook=self,
            query_ids=self.query_ids,
            query_for_extra_metadata=True,
            query_source_namespace=namespace,
            default_database=database_info.database,
            default_schema=self.get_openlineage_default_schema(),
        )

        if len(self.query_ids) == 1:
            self.log.debug("Attaching ExternalQueryRunFacet with single query_id to OpenLineage event.")
            return OperatorLineage(
                run_facets={
                    "externalQuery": ExternalQueryRunFacet(
                        externalQueryId=self.query_ids[0], source=namespace
                    )
                }
            )

        return None
