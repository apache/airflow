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
from collections.abc import AsyncIterator
from typing import TYPE_CHECKING, Any

from asgiref.sync import sync_to_async

from airflow.providers.snowflake.hooks.sql_api import SnowflakeSqlApiHook
from airflow.triggers.base import BaseTrigger, TriggerEvent

if TYPE_CHECKING:
    from datetime import timedelta


class SnowflakeSqlApiTrigger(BaseTrigger):
    """
    Fetch the status for the query ids passed.

    :param poll_interval:  polling period in seconds to check for the status
    :param query_ids: List of Query ids to run and poll for the status
    :param snowflake_conn_id: Reference to Snowflake connection id
    :param token_life_time: lifetime of the JWT Token in timedelta
    :param token_renewal_delta: Renewal time of the JWT Token in timedelta
    :param cancel_on_kill: If True (default), cancel the running Snowflake queries when the user
        kills the deferred task (mark failed, clear, or mark success). Requires a version of
        ``apache-airflow`` with ``BaseTrigger.on_kill()`` support; on older versions it is inert.
    :param hook_params: Extra keyword arguments for ``SnowflakeSqlApiHook``, such as ``authenticator``
        or ``role``, so the triggerer connects the same way the operator did.
    """

    def __init__(
        self,
        poll_interval: float,
        query_ids: list[str],
        snowflake_conn_id: str,
        token_life_time: timedelta,
        token_renewal_delta: timedelta,
        cancel_on_kill: bool = True,
        hook_params: dict[str, Any] | None = None,
    ):
        super().__init__()
        self.poll_interval = poll_interval
        self.query_ids = query_ids
        self.snowflake_conn_id = snowflake_conn_id
        self.token_life_time = token_life_time
        self.token_renewal_delta = token_renewal_delta
        self.cancel_on_kill = cancel_on_kill
        self.hook_params = hook_params or {}

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Serialize SnowflakeSqlApiTrigger arguments and classpath."""
        return (
            "airflow.providers.snowflake.triggers.snowflake_trigger.SnowflakeSqlApiTrigger",
            {
                "poll_interval": self.poll_interval,
                "query_ids": self.query_ids,
                "snowflake_conn_id": self.snowflake_conn_id,
                "token_life_time": self.token_life_time,
                "token_renewal_delta": self.token_renewal_delta,
                "cancel_on_kill": self.cancel_on_kill,
                "hook_params": self.hook_params,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Wait for the Snowflake queries to complete."""
        hook = SnowflakeSqlApiHook(
            self.snowflake_conn_id,
            self.token_life_time,
            self.token_renewal_delta,
            **self.hook_params,
        )

        try:
            for query_id in self.query_ids:
                while True:
                    statement_status = await self.get_query_status(query_id, hook)
                    status = statement_status["status"]

                    if status == "running":
                        await asyncio.sleep(self.poll_interval)
                    elif status == "success":
                        break
                    elif status == "error":
                        yield TriggerEvent(statement_status)
                        return
                    else:
                        raise RuntimeError(
                            f"Unexpected Snowflake SQL API status for query {query_id}: {status!r}"
                        )

            yield TriggerEvent(
                {
                    "status": "success",
                    "statement_query_ids": self.query_ids,
                }
            )
        except Exception as e:
            yield TriggerEvent({"status": "error", "message": str(e)})

    async def on_kill(self) -> None:
        """
        Best-effort cancel of the running Snowflake queries when the user kills the deferred task.

        Cancellation issues one blocking request per query id, so a task with many statements
        against a slow warehouse can exceed the triggerer's ``[triggerer] on_kill_timeout``
        (default 30s); statements not cancelled within that budget may keep running.
        """
        if not self.cancel_on_kill or not self.query_ids:
            return
        self.log.info("Cancelling Snowflake query ids %s", self.query_ids)
        try:
            await sync_to_async(self._cancel_queries)()
        except Exception:
            self.log.exception(
                "Failed to cancel Snowflake query ids %s. They may still be running.", self.query_ids
            )

    def _cancel_queries(self) -> None:
        hook = SnowflakeSqlApiHook(
            self.snowflake_conn_id,
            self.token_life_time,
            self.token_renewal_delta,
            **self.hook_params,
        )
        for query_id in self.query_ids:
            try:
                hook.cancel_queries([query_id])
                self.log.info("Snowflake query id %s cancelled.", query_id)
            except Exception:
                self.log.exception(
                    "Failed to cancel Snowflake query id %s; continuing with the rest.", query_id
                )

    async def get_query_status(
        self, query_id: str, hook: SnowflakeSqlApiHook | None = None
    ) -> dict[str, Any]:
        """Return True if the SQL query is still running otherwise return False."""
        if not hook:
            hook = SnowflakeSqlApiHook(
                self.snowflake_conn_id,
                self.token_life_time,
                self.token_renewal_delta,
                **self.hook_params,
            )

        return await hook.get_sql_api_query_status_async(query_id)
