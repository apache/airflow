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

from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from airflow.providers.apache.iotdb.hooks.iotdb import IoTDBHook
from airflow.providers.common.compat.sdk import BaseOperator

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class IoTDBOperator(BaseOperator):
    """
    Execute SQL statements against Apache IoTDB.

    :param sql: SQL statement or a list of SQL statements to execute.
    :param iotdb_conn_id: Reference to the :ref:`Apache IoTDB connection <howto/connection:iotdb>`.
    :param sql_dialect: Optional SQL dialect override (``table`` or ``tree``).
    :param hook_params: Additional keyword arguments passed to :class:`IoTDBHook`.
    """

    template_fields: Sequence[str] = ("sql", "iotdb_conn_id")

    def __init__(
        self,
        *,
        sql: str | Sequence[str],
        iotdb_conn_id: str = "iotdb_default",
        sql_dialect: str | None = None,
        hook_params: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.sql = sql
        self.iotdb_conn_id = iotdb_conn_id
        self.sql_dialect = sql_dialect
        self.hook_params = hook_params or {}

    def execute(self, context: Context) -> list[tuple[Any, ...]] | None:
        hook_kwargs = {**self.hook_params, "iotdb_conn_id": self.iotdb_conn_id}
        if self.sql_dialect is not None:
            hook_kwargs["sql_dialect"] = self.sql_dialect
        hook = IoTDBHook(**hook_kwargs)
        try:
            return hook.run(self.sql)
        finally:
            hook.close()
