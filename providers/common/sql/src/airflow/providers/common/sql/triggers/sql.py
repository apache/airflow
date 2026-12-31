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

import asyncio
import json
from typing import TYPE_CHECKING, cast

from asgiref.sync import sync_to_async

from airflow.providers.common.compat.hook import get_async_hook
from airflow.providers.common.compat.sdk import AirflowException, BaseHook
from airflow.providers.common.compat.version_compat import AIRFLOW_V_3_2_PLUS
from airflow.providers.common.sql.hooks.handlers import fetch_all_handler
from airflow.providers.common.sql.hooks.sql import DbApiHook, apply_database_override
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from collections.abc import AsyncIterator, Callable
    from typing import Any

from collections.abc import (
    Iterable,
    Mapping,
    Sequence,
)

DEFAULT_MAX_RESULT_BYTES = 1024 * 1024
NO_ROWS_MESSAGE = "No rows returned, raising as per fail_on_empty flag"


def check_read_only_support(hook: DbApiHook) -> None:
    """
    Raise if ``hook`` cannot run a deferred query in a read-only transaction.

    :raises NotImplementedError: if the hook lacks a native async driver or read-only support.
    """
    if not (hook.supports_async_execution and hook.supports_readonly_execution):
        raise NotImplementedError(
            f"{hook.__class__.__name__} does not support read-only execution, so it cannot run a"
            " deferred query safely (a triggerer restart could re-run it). Set"
            " enforce_read_only=False to run without the read-only guard if the query is"
            " idempotent, or deferrable=False to run it on the worker."
        )


class SQLExecuteQueryTrigger(BaseTrigger):
    """
    A SQL trigger that executes SQL code in async mode.

    The query runs in the triggerer, but no user code does: when ``fetch_results`` is set the rows are
    fetched with the built-in :func:`fetch_all_handler` and returned, together with the cursor
    descriptions, in the ``TriggerEvent``. Any user-provided ``handler`` is applied on the worker in
    ``SQLExecuteQueryOperator.execute_complete`` -- keeping user code out of the triggerer's event loop
    and out of its (bundle-less) import path.

    :param sql: the sql statement to be executed (str) or a list of sql statements to execute
    :param conn_id: the connection ID used to connect to the database
    :param fetch_results: whether the query results should be fetched and returned to the worker. Defaults
        to true, as the trigger always returned rows before this parameter existed.
    :param hook_params: hook parameters
    :param database: database (``schema`` for non-Postgres hooks) to use instead of the connection's default
    :param max_result_bytes: maximum size, in bytes of JSON, of the fetched results. The ``TriggerEvent``
        is stored in the metadata database, so larger results fail the task instead of being written
        there. ``None`` disables the limit.
    """

    def __init__(
        self,
        *,
        sql: str | Iterable[str],
        conn_id: str,
        autocommit: bool = False,
        split_statements: bool = False,
        return_last: bool = True,
        parameters: Iterable[Any] | Mapping[str, Any] | None = None,
        fetch_results: bool = True,
        read_only: bool = False,
        hook_params: dict | None = None,
        database: str | None = None,
        max_result_bytes: int | None = DEFAULT_MAX_RESULT_BYTES,
    ):
        super().__init__()
        self.sql = sql
        self.conn_id = conn_id
        self.autocommit = autocommit
        self.parameters = parameters
        self.fetch_results = fetch_results
        self.split_statements = split_statements
        self.return_last = return_last
        self.read_only = read_only
        self.hook_params = hook_params
        self.database = database
        self.max_result_bytes = max_result_bytes

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the SQLExecuteQueryTrigger arguments and classpath."""
        return (
            f"{self.__class__.__module__}.{self.__class__.__name__}",
            {
                "sql": self.sql,
                "conn_id": self.conn_id,
                "autocommit": self.autocommit,
                "parameters": self.parameters,
                "fetch_results": self.fetch_results,
                "split_statements": self.split_statements,
                "return_last": self.return_last,
                "read_only": self.read_only,
                "hook_params": self.hook_params,
                "database": self.database,
                "max_result_bytes": self.max_result_bytes,
            },
        )

    @staticmethod
    def _jsonsafe_descriptions(
        descriptions: list[Sequence[Sequence] | None],
    ) -> list[list[list[Any]] | None]:
        """
        Normalise cursor descriptions into a JSON-serializable form for the ``TriggerEvent``.

        ``cursor.description`` is a sequence of column 7-tuples whose ``type_code`` can be a
        driver-specific object that is not JSON-serializable; such values are stringified while
        JSON-native fields (column names, sizes, precision, ...) are preserved.
        """
        safe: list[list[list[Any]] | None] = []
        for description in descriptions:
            if description is None:
                safe.append(None)
                continue
            safe.append(
                [
                    [
                        field if isinstance(field, (str, int, float, bool, type(None))) else str(field)
                        for field in column
                    ]
                    for column in description
                ]
            )
        return safe

    def check_result_size(self, results: Any) -> None:
        """
        Raise ``ValueError`` if ``results`` exceed ``max_result_bytes`` once serialized to JSON.

        The size is measured on plain JSON; Airflow serialization adds metadata for some types
        (such as datetimes), so the stored event can be somewhat larger than the size checked here.
        """
        if self.max_result_bytes is None:
            return
        size = len(json.dumps(results, default=str).encode())
        if size > self.max_result_bytes:
            self.log.error(
                "The query returned %d bytes of results, which exceeds max_result_bytes=%d. Results are"
                " passed from the triggerer to the worker through the metadata database. Reduce the size"
                " of the result, raise max_result_bytes, or set deferrable=False to run the query on the"
                " worker.",
                size,
                self.max_result_bytes,
            )
            raise ValueError(
                f"Query results ({size} bytes) exceed max_result_bytes ({self.max_result_bytes}). "
                "See the triggerer log for details."
            )

    @classmethod
    def has_binary_value(cls, value: Any) -> bool:
        """Return whether ``value`` or any row value nested in it is binary data."""
        if isinstance(value, (bytes, bytearray, memoryview)):
            return True
        if isinstance(value, Mapping):
            value = list(value.values())
        if isinstance(value, (list, tuple)):
            return any(cls.has_binary_value(item) for item in value)
        return False

    async def aget_hook(self) -> DbApiHook:
        """
        Return DbApiHook.

        :return: DbApiHook for this connection
        """
        hook = await get_async_hook(self.conn_id, hook_params=self.hook_params)
        if not isinstance(hook, DbApiHook):
            raise TypeError(
                f"You are trying to use the SqlExecuteQueryOperator in deferrable mode with {hook.__class__.__name__},"
                " but its provider does not support this. Please set deferrable=False"
                f" Got {hook.__class__.__name__} with class hierarchy: {hook.__class__.mro()}"
            )
        apply_database_override(hook, self.database)
        if self.read_only:
            check_read_only_support(hook)
        return hook

    async def _run_query(self, hook: DbApiHook, fetch_results: bool):
        """
        Run the query against ``hook``, using its native async driver if available.

        Hooks without a real async driver (:attr:`DbApiHook.supports_async_execution`) fall back to
        running the synchronous :meth:`DbApiHook.run` in a worker thread, matching the compatibility the
        `GenericTransfer` operator has always relied on for arbitrary DB-specific hooks.
        """
        if hook.supports_async_execution:
            if fetch_results:
                return await hook.arun(
                    sql=self.sql,
                    autocommit=self.autocommit,
                    parameters=self.parameters,
                    handler=fetch_all_handler,
                    split_statements=self.split_statements,
                    return_last=self.return_last,
                    read_only=self.read_only,
                )
            return await hook.arun(
                sql=self.sql,
                autocommit=self.autocommit,
                parameters=self.parameters,
                handler=None,
                split_statements=self.split_statements,
                return_last=self.return_last,
                read_only=self.read_only,
            )
        if AIRFLOW_V_3_2_PLUS:
            # This is only supported from Airflow 3.2 or higher due to added async support in CommsDecoder
            # `sync_to_async` erases `run`'s overloads, so it is cast to a plain callable first.
            arun_in_thread = sync_to_async(cast("Callable[..., Any]", hook.run))
            if fetch_results:
                return await arun_in_thread(
                    sql=self.sql,
                    autocommit=self.autocommit,
                    parameters=self.parameters,
                    handler=fetch_all_handler,
                    split_statements=self.split_statements,
                    return_last=self.return_last,
                )
            return await arun_in_thread(
                sql=self.sql,
                autocommit=self.autocommit,
                parameters=self.parameters,
                handler=None,
                split_statements=self.split_statements,
                return_last=self.return_last,
            )
        if fetch_results:
            return hook.run(
                sql=self.sql,
                autocommit=self.autocommit,
                parameters=self.parameters,
                handler=fetch_all_handler,
                split_statements=self.split_statements,
                return_last=self.return_last,
            )
        return hook.run(
            sql=self.sql,
            autocommit=self.autocommit,
            parameters=self.parameters,
            handler=None,
            split_statements=self.split_statements,
            return_last=self.return_last,
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        try:
            hook = await self.aget_hook()

            self.log.info("Extracting data from %s", self.conn_id)
            self.log.info("Executing: \n %s", self.sql)

            if self.fetch_results:
                # Fetch the raw rows with the built-in handler and return them with the cursor
                # descriptions; the operator applies any user handler on the worker.
                results = await self._run_query(hook, fetch_results=True)

                # Remove if serde supports ``bytes`` in the future.
                if self.has_binary_value(results):
                    raise TypeError(
                        "The query returned binary data (e.g. a bytea column), which cannot be passed"
                        " from the triggerer to the worker. Set deferrable=False to run the query on"
                        " the worker."
                    )

                self.check_result_size(results)

                self.log.info("Executing query from %s done!", self.conn_id)
                self.log.debug("results: %s", results)
                yield TriggerEvent(
                    {
                        "status": "success",
                        "results": results,
                        "descriptions": self._jsonsafe_descriptions(hook.descriptions),
                    }
                )

            else:
                await self._run_query(hook, fetch_results=False)

                self.log.info("Executing query from %s done!", self.conn_id)
                yield TriggerEvent({"status": "success"})

        except Exception as e:
            self.log.error("status: error, message: %s", str(e))
            yield TriggerEvent({"status": "failure", "message": str(e)})


class SqlSensorTrigger(SQLExecuteQueryTrigger):
    """
    Poll a SQL query until the first cell of the first row is truthy.

    This is the default ``SqlSensor`` condition. The trigger waits ``poke_interval``
    seconds before each query, because the sensor checks once on the worker before
    deferring. Each poll, connection lookup included, runs in a thread so a slow query
    does not block other triggers. The triggerer only serves connection lookups from
    threads safely on Airflow 2 and on 3.2.2 or later, so ``SqlSensor`` only defers there.

    An error during a poll ends the wait with a failure event, so the task fails and
    retries as it would if the same error happened in poke mode.

    :param sql: The SQL query to poll.
    :param conn_id: The connection ID used to connect to the database.
    :param poke_interval: Seconds to wait before each query.
    :param parameters: The parameters to render the SQL query with (optional).
    :param hook_params: Extra config params to be passed to the underlying hook.
    :param fail_on_empty: Yield a failure event when the query returns no rows.
    """

    def __init__(
        self,
        *,
        sql: str,
        conn_id: str,
        poke_interval: float,
        parameters: Iterable | Mapping[str, Any] | None = None,
        hook_params: dict | None = None,
        fail_on_empty: bool = False,
        **kwargs,
    ):
        kwargs.setdefault("fetch_results", False)
        super().__init__(sql=sql, conn_id=conn_id, hook_params=hook_params, parameters=parameters, **kwargs)
        self.poke_interval = poke_interval
        self.fail_on_empty = fail_on_empty

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize the SqlSensorTrigger arguments and classpath."""
        classpath, kwargs = super().serialize()
        return classpath, {**kwargs, "poke_interval": self.poke_interval, "fail_on_empty": self.fail_on_empty}

    def get_hook(self) -> DbApiHook:
        """
        Return DbApiHook.

        :return: DbApiHook for this connection
        """
        connection = BaseHook.get_connection(self.conn_id)
        hook = connection.get_hook(hook_params=self.hook_params)
        if not isinstance(hook, DbApiHook):
            raise AirflowException(
                f"You are trying to use `common-sql` with {hook.__class__.__name__},"
                " but its provider does not support it. Please upgrade the provider to a version that"
                " supports `common-sql`. The hook class should be a subclass of"
                f" `{hook.__class__.__module__}.{hook.__class__.__name__}`."
                f" Got {hook.__class__.__name__} hook with class hierarchy: {hook.__class__.mro()}"
            )
        return hook

    def _fetch_records(self, hook: DbApiHook) -> Any:
        sql = cast("str", self.sql)
        if self.parameters is None:
            return hook.get_records(sql)
        return hook.get_records(sql, self.parameters)

    def _poll(self) -> Any:
        return self._fetch_records(self.get_hook())

    async def run(self) -> AsyncIterator[TriggerEvent]:
        try:
            while True:
                await asyncio.sleep(self.poke_interval)
                self.log.info("Poking: %s (with parameters %s)", self.sql, self.parameters)
                records = await sync_to_async(self._poll, thread_sensitive=False)()
                if not records:
                    if self.fail_on_empty:
                        yield TriggerEvent({"status": "failure", "message": NO_ROWS_MESSAGE})
                        return
                elif records[0][0]:
                    yield TriggerEvent({"status": "success"})
                    return
                self.log.info("Criteria not met; checking again in %s seconds.", self.poke_interval)
        except Exception as e:
            self.log.exception("An error occurred: %s", e)
            yield TriggerEvent({"status": "failure", "message": str(e)})
