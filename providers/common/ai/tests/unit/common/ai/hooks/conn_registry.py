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
"""In-memory connections for tests of the Pydantic AI hooks."""

from __future__ import annotations

import json

from airflow.models.connection import Connection
from airflow.providers.common.ai.get_provider_info import get_provider_info
from airflow.providers.common.ai.hooks.pydantic_ai import PydanticAIHook
from airflow.providers.common.compat.sdk import AirflowNotFoundException
from airflow.providers_manager import HookInfo


class ConnRegistry:
    """
    In-memory stand-in for connection and hook lookup.

    ``_resolve_fallback_models`` calls ``PydanticAIHook.get_connection`` and then
    ``Connection.get_hook`` on the result, both of which need the metadata DB and
    provider discovery; this resolves both from a dict instead.
    """

    def __init__(self) -> None:
        self.conns: dict[str, Connection] = {}
        self.hook_classes: dict[str, type[PydanticAIHook]] = {}
        # Stands in for the providers manager's connection-type registry, seeded with what
        # this provider really registers; other providers' types are added per test.
        self.hooks: dict[str, HookInfo] = {}
        for connection_type in get_provider_info()["connection-types"]:
            self.register_hook(connection_type["connection-type"], connection_type["hook-class-name"])

    def register_hook(self, conn_type: str, hook_class_name: str | None) -> None:
        self.hooks[conn_type] = HookInfo(
            # ``HookInfo`` types this as ``str``, but the providers manager registers ``None`` for
            # types like ``generic``.
            hook_class_name=hook_class_name,  # type: ignore[arg-type]
            connection_id_attribute_name="llm_conn_id",
            package_name="apache-airflow-providers-test",
            hook_name=conn_type,
            connection_type=conn_type,
            connection_testable=False,
        )

    def add(
        self,
        conn_id: str,
        *,
        conn_type: str = "pydanticai",
        hook_class: type[PydanticAIHook] = PydanticAIHook,
        password: str | None = None,
        host: str | None = None,
        extra: dict | None = None,
    ) -> None:
        self.conns[conn_id] = Connection(
            conn_id=conn_id,
            conn_type=conn_type,
            password=password,
            host=host,
            extra=json.dumps(extra) if extra else None,
        )
        self.hook_classes[conn_id] = hook_class

    def get_connection(self, conn_id: str) -> Connection:
        try:
            return self.conns[conn_id]
        except KeyError:
            raise AirflowNotFoundException(f"The conn_id `{conn_id}` isn't defined") from None

    def get_hook(self, conn: Connection, *, hook_params: dict | None = None):
        """Side effect for the patched ``Connection.get_hook`` -- ``conn`` is bound as ``self``
        (via ``autospec=True`` on the patch), so the connection to dispatch from is this
        argument's ``conn_id``, not a value the caller passes in.
        """
        if conn.conn_id not in self.conns:
            raise AirflowNotFoundException(f"The conn_id `{conn.conn_id}` isn't defined")
        hook_class = self.hook_classes[conn.conn_id]
        return hook_class(llm_conn_id=conn.conn_id, **(hook_params or {}))
