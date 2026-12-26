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
#
# This is automatically generated stub for the `common.sql` provider
#
# This file is generated automatically by the `update-common-sql-api stubs` prek hook
# and the .pyi file represents part of the "public" API that the
# `common.sql` provider exposes to other providers.
#
# Any, potentially breaking change in the stubs will require deliberate manual action from the contributor
# making a change to the `common.sql` provider. Those stubs are also used by MyPy automatically when checking
# if only public API of the common.sql provider is used by all the other providers.
#
# You can read more in the README_API.md file
#
"""Definition of the public interface for airflow.providers.common.sql.triggers.sql."""

from collections.abc import AsyncIterator, Iterable, Mapping
from typing import Any

from airflow.providers.common.sql.hooks.sql import DbApiHook as DbApiHook
from airflow.triggers.base import BaseTrigger as BaseTrigger, TriggerEvent as TriggerEvent

NO_ROWS_MESSAGE: str

class SQLExecuteQueryTrigger(BaseTrigger):
    def __init__(
        self,
        *,
        sql: str | Iterable[str],
        conn_id: str,
        autocommit: bool = False,
        split_statements: bool = False,
        return_last: bool = True,
        parameters: Iterable[Any] | Mapping[str, Any] | None = None,
        fetch_results: bool = False,
        read_only: bool = False,
        hook_params: dict | None = None,
        database: str | None = None,
        max_result_bytes: int | None = ...,
    ) -> None: ...
    def serialize(self) -> tuple[str, dict[str, Any]]: ...
    async def aget_hook(self) -> DbApiHook: ...
    async def run(self) -> AsyncIterator[TriggerEvent]: ...  # type: ignore

class SqlSensorTrigger(SQLExecuteQueryTrigger):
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
    ) -> None: ...
    def serialize(self) -> tuple[str, dict[str, Any]]: ...
    def get_hook(self) -> DbApiHook: ...
    async def run(self) -> AsyncIterator[TriggerEvent]: ...  # type: ignore
