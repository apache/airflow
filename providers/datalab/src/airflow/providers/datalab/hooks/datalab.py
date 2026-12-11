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
"""Hook that resolves a ``datalab`` connection to an authenticated Datalab SDK client."""

from __future__ import annotations

from dataclasses import dataclass, field
from functools import cached_property
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from datalab_sdk import AsyncDatalabClient, DatalabClient

from airflow.providers.common.compat.connection import get_async_connection, get_async_extra_dejson
from airflow.providers.common.compat.sdk import BaseHook
from airflow.providers.datalab import __version__
from airflow.providers.datalab.exceptions import DatalabConnectionError

if TYPE_CHECKING:
    from airflow.sdk import Connection

DEFAULT_BASE_URL = "https://www.datalab.to"
"""Datalab API host used when the connection does not set one."""

DEFAULT_TIMEOUT = 300
"""Per-request timeout in seconds, the Datalab SDK's own default."""

USER_AGENT_SUFFIX = f"apache-airflow-providers-datalab/{__version__}"
"""Appended to the SDK's User-Agent, so Datalab can tell requests sent through Airflow."""


@dataclass(frozen=True)
class DatalabClientSettings:
    """
    The settings a Datalab SDK client is built from, resolved from a connection.

    :param api_key: Datalab API key.
    :param base_url: Datalab API host, with scheme and without a trailing slash.
    :param timeout: Timeout in seconds for each request, including the download of a result.
    :param direct_upload: Upload ``file_path`` inputs to Datalab storage before submitting them,
        as teams with a data residency region need.
    """

    api_key: str = field(repr=False)
    base_url: str
    timeout: int
    direct_upload: bool = False


class DatalabHook(BaseHook):
    """
    Hook for `Datalab <https://www.datalab.to/>`__.

    Turns an Airflow connection of type ``datalab`` into a client of the
    `Datalab Python SDK <https://github.com/datalab-to/sdk>`__.

    Connection fields:

    - **Password**: Datalab API key. Required.
    - **Host** (optional): Datalab API host, for example ``https://www.datalab.to``. A host
      without a scheme gets ``https://``. Leave out the ``/api/v1`` path, which the SDK adds.
      Defaults to ``https://www.datalab.to``.
    - **Extra** ``timeout`` (optional): timeout in seconds for each request. Defaults to 300.
    - **Extra** ``direct_upload`` (optional): upload ``file_path`` inputs to Datalab storage
      first, then submit the stored file. Teams with a data residency region need it, because the
      API refuses their documents sent with the request. Defaults to ``false``.

    The hook always passes the API key and the host to the SDK explicitly. The SDK on its own
    would fall back to the ``DATALAB_API_KEY`` and ``DATALAB_HOST`` environment variables, or
    to a key that ``datalab login`` saved on the machine, so a task could run under whatever
    credentials the worker happens to have. A connection without an API key is an error.

    :param datalab_conn_id: :ref:`Datalab connection id <howto/connection:datalab>`.
    :param timeout: Timeout in seconds for each request. Overrides the connection's
        ``timeout`` extra.
    """

    conn_name_attr = "datalab_conn_id"
    default_conn_name = "datalab_default"
    conn_type = "datalab"
    hook_name = "Datalab"

    def __init__(
        self,
        datalab_conn_id: str = default_conn_name,
        timeout: int | None = None,
        *args: Any,
        **kwargs: Any,
    ) -> None:
        super().__init__(*args, **kwargs)
        if timeout is not None and (isinstance(timeout, bool) or not isinstance(timeout, int) or timeout < 1):
            # The SDK hands the timeout to aiohttp, which treats 0 or less as "no timeout".
            raise ValueError(f"timeout must be a whole number of seconds, 1 or more; got {timeout!r}")
        self.datalab_conn_id = datalab_conn_id
        self.timeout = timeout

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """
        Return custom field behaviour for Airflow 3.0 and 3.1.

        Airflow 3.2+ reads ``ui-field-behaviour`` from provider.yaml instead and does not call
        this method. Keep the two in sync.
        """
        return {
            "hidden_fields": ["schema", "port", "login"],
            "relabeling": {"host": "Base URL", "password": "API Key"},
            "placeholders": {
                "host": "https://www.datalab.to",
                "password": "Your Datalab API key",
                "extra": '{"timeout": 300, "direct_upload": false}',
            },
        }

    @classmethod
    def get_connection_form_widgets(cls) -> dict[str, Any]:
        """
        Return connection form widgets for Airflow 3.0 and 3.1.

        Airflow 3.2+ reads ``conn-fields`` from provider.yaml instead and does not call this
        method. Keep the two in sync.
        """
        from flask_appbuilder.fieldwidgets import BS3TextFieldWidget
        from flask_babel import lazy_gettext
        from wtforms import BooleanField, IntegerField
        from wtforms.validators import NumberRange, Optional

        return {
            "timeout": IntegerField(
                lazy_gettext("Timeout"),
                validators=[Optional(), NumberRange(min=1)],
                widget=BS3TextFieldWidget(),
                description="Timeout in seconds for each request to the Datalab API, including the "
                "download of a result. Leave empty to use the default of 300 seconds.",
            ),
            "direct_upload": BooleanField(
                lazy_gettext("Direct upload"),
                description="Upload local and object storage files to Datalab storage before "
                "submitting them. Turn it on if your Datalab team has a data residency region.",
            ),
        }

    @cached_property
    def settings(self) -> DatalabClientSettings:
        """Client settings resolved from the connection."""
        conn = self.get_connection(self.datalab_conn_id)
        return self._resolve_settings(conn, conn.extra_dejson)

    def _resolve_settings(self, conn: Connection, extra: dict[str, Any]) -> DatalabClientSettings:
        """
        Read and validate the client settings a connection carries.

        The extra is passed in so that async callers can read it without blocking the event
        loop: ``Connection.extra_dejson`` masks secrets with a synchronous supervisor call.
        Only the ``timeout`` and ``direct_upload`` keys of the extra are read.
        """
        api_key = (conn.password or "").strip()
        if not api_key:
            raise DatalabConnectionError(
                f"Connection {self.datalab_conn_id!r} has no Datalab API key. Set it in the "
                "connection's API Key (password) field."
            )
        return DatalabClientSettings(
            api_key=api_key,
            base_url=self._resolve_base_url(conn.host),
            timeout=self.timeout if self.timeout is not None else self._resolve_timeout(extra.get("timeout")),
            direct_upload=self._resolve_direct_upload(extra.get("direct_upload")),
        )

    def _resolve_base_url(self, host: str | None) -> str:
        host = (host or "").strip().rstrip("/")
        if not host:
            return DEFAULT_BASE_URL
        if "://" not in host:
            host = f"https://{host}"
        # The SDK appends /api/v1/... itself, so an API path in the host would be doubled.
        if urlsplit(host).path.rstrip("/").endswith("/api/v1"):
            raise DatalabConnectionError(
                f"Connection {self.datalab_conn_id!r} has the API path in its Base URL ({host}). "
                "Set the host only, for example https://www.datalab.to."
            )
        return host

    def _resolve_timeout(self, value: Any) -> int:
        if value is None or value == "":
            return DEFAULT_TIMEOUT
        # A URI-form connection carries extras as strings, so "300" is accepted as well as 300.
        if isinstance(value, bool):
            timeout = None
        else:
            try:
                timeout = int(value)
            except (TypeError, ValueError):
                timeout = None
        if timeout is None or timeout < 1 or str(timeout) != str(value).strip():
            raise DatalabConnectionError(
                f"Connection {self.datalab_conn_id!r} has an invalid timeout {value!r} in its "
                "extra. Set a whole number of seconds, 1 or more, or remove it."
            )
        return timeout

    def _resolve_direct_upload(self, value: Any) -> bool:
        if value is None or value == "":
            return False
        if isinstance(value, bool):
            return value
        # A URI-form connection carries extras as strings.
        text = str(value).strip().lower() if isinstance(value, (str, int)) else None
        if text in ("true", "1", "yes", "on"):
            return True
        if text in ("false", "0", "no", "off"):
            return False
        raise DatalabConnectionError(
            f"Connection {self.datalab_conn_id!r} has an invalid direct_upload {value!r} in its "
            "extra. Set true or false, or remove it."
        )

    @cached_property
    def client(self) -> DatalabClient:
        """The synchronous Datalab SDK client, built once per hook instance."""
        settings = self.settings
        return DatalabClient(
            api_key=settings.api_key,
            base_url=settings.base_url,
            timeout=settings.timeout,
            user_agent_suffix=USER_AGENT_SUFFIX,
        )

    def get_conn(self) -> DatalabClient:
        """Return the synchronous Datalab SDK client (same cached object as :attr:`client`)."""
        return self.client

    async def get_async_conn(self) -> AsyncDatalabClient:
        """
        Return a new asynchronous Datalab SDK client, for async callers such as a trigger.

        The connection is looked up without blocking the event loop. The client opens an HTTP
        session on first use, so close it when done, preferably with ``async with``:

        .. code-block:: python

            async with await hook.get_async_conn() as client:
                result = await client.get_result(check_url)
        """
        conn = await get_async_connection(self.datalab_conn_id, hook=self)
        settings = self._resolve_settings(conn, await get_async_extra_dejson(conn))
        return AsyncDatalabClient(
            api_key=settings.api_key,
            base_url=settings.base_url,
            timeout=settings.timeout,
            user_agent_suffix=USER_AGENT_SUFFIX,
        )

    def test_connection(self) -> tuple[bool, str]:
        """Check the API key with one small authenticated request (listing at most one stored file)."""
        try:
            self.get_conn().list_files(limit=1)
        except Exception as e:
            return False, str(e)
        return True, "Connection successfully tested"
