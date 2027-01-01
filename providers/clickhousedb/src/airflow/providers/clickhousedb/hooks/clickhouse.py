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

import contextlib
import json
import uuid
from functools import cache
from typing import TYPE_CHECKING, Any
from urllib.parse import quote_plus

from airflow.providers.common.sql.hooks.sql import DbApiHook

if TYPE_CHECKING:
    from collections.abc import Callable

    import clickhouse_connect.driver.client
    from clickhouse_connect.dbapi.cursor import Cursor as ClickHouseDbApiCursor

# Optional scalar parameters forwarded verbatim to clickhouse_connect.get_client()
# Note: client_name is handled separately by _build_client_name() so Airflow version
# info is always embedded in the HTTP User-Agent / system.query_log entry.
_OPTIONAL_CLIENT_KWARGS = (
    "connect_timeout",
    "send_receive_timeout",
    "compress",
)

# kwargs that the hook always manages itself.  User-supplied client_kwargs that
# overlap with these keys are dropped and logged at DEBUG so the hook's own values always win.
_HOOK_MANAGED_KWARGS: frozenset[str] = frozenset(
    {
        "host",
        "port",
        "username",
        "password",
        "database",
        "secure",
        "verify",
        "client_name",
        "settings",
    }
)


def _build_client_name(custom: str | None = None) -> str:
    """
    Return the ``client_name`` string passed to ``clickhouse_connect.get_client()``.

    The value is prepended to the HTTP ``User-Agent`` header that ClickHouse records
    in ``system.query_log``, so every query is traceable back to its Airflow source.

    Format (no custom label)::

        apache-airflow/<airflow_version> apache-airflow-providers-clickhousedb/<provider_version>

    Format (with the ``client_name`` extra field set to ``"my-pipeline"``)::

        apache-airflow/<airflow_version> apache-airflow-providers-clickhousedb/<provider_version> (my-pipeline)

    The ``clickhouse_connect`` library appends its own token and OS information, so
    the full ``User-Agent`` looks like::

        apache-airflow/X.Y.Z apache-airflow-providers-clickhousedb/X.Y.Z
        clickhouse-connect/X.Y.Z (lv:py/X.Y.Z; mode:sync; os:linux)
    """
    import airflow
    from airflow.providers.clickhousedb import __version__ as provider_version

    name = f"apache-airflow/{airflow.__version__} apache-airflow-providers-clickhousedb/{provider_version}"
    if custom:
        name = f"{name} ({custom.strip()})"
    return name


def _to_bool(value: Any) -> bool:
    """Read a boolean extra, which arrives as a string when the connection is defined as a URI."""
    if isinstance(value, str) and value.strip().lower() in ("false", "0"):
        return False
    return bool(value)


def _uses_session_per_connection(client_kwargs: dict[str, Any]) -> bool:
    """
    Return whether :meth:`ClickHouseHook.get_conn` should open a session per connection.

    False if ``autogenerate_session_id`` or ``session_id`` is set, or sessions are off globally.
    """
    if "autogenerate_session_id" in client_kwargs or client_kwargs.get("session_id"):
        return False
    if "session_id" in (client_kwargs.get("settings") or {}):
        return False
    from clickhouse_connect import common

    return bool(common.get_setting("autogenerate_session_id"))


@cache
def _session_cursor_class() -> Callable[
    [clickhouse_connect.driver.client.Client, str], ClickHouseDbApiCursor
]:
    """Build the session-aware cursor class on first use, so ``clickhouse_connect`` is imported lazily."""
    from clickhouse_connect.dbapi.cursor import Cursor

    class _SessionCursor(Cursor):
        """
        DB-API cursor that runs every statement in one ClickHouse session.

        ``session_id`` is added to the ``settings`` of ``execute()`` and ``executemany()``, so the
        shared client itself is never modified. Settings passed by the caller take precedence.
        """

        def __init__(self, client: clickhouse_connect.driver.client.Client, session_id: str) -> None:
            super().__init__(client)
            self._session_id = session_id

        def _with_session(self, settings: dict[str, Any] | None) -> dict[str, Any]:
            return {"session_id": self._session_id, **(settings or {})}

        def execute(self, operation, parameters=None, settings=None, *args, **kwargs) -> None:
            super().execute(operation, parameters, self._with_session(settings), *args, **kwargs)

        def executemany(self, operation, parameters, settings=None, *args, **kwargs) -> None:
            super().executemany(operation, parameters, self._with_session(settings), *args, **kwargs)

    return _SessionCursor


class ClickHouseConnection:
    """
    Minimal DB-API 2.0 connection adapter wrapping a ``clickhouse_connect`` Client.

    SQL execution is delegated to ``clickhouse_connect.dbapi.cursor.Cursor``, which
    routes each statement to ``client.query()`` or ``client.command()`` automatically
    by inspecting the SQL keyword after stripping comments — the same logic used by
    the ``clickhouse-connect`` SQLAlchemy dialect.

    ClickHouse has no multi-statement transactions.  Every statement is effectively
    auto-committed, so ``commit()`` and ``rollback()`` are intentional no-ops and
    the ``autocommit`` attribute is always ``True``.  ``DbApiHook.run()`` checks
    ``conn.autocommit`` via :meth:`ClickHouseHook.get_autocommit` and skips the
    ``conn.commit()`` call when it is truthy.

    With ``session_id``, all statements on this connection share that ClickHouse session.
    """

    # Signals to DbApiHook.get_autocommit() that no explicit commit is needed.
    autocommit: bool = True

    def __init__(
        self,
        client: clickhouse_connect.driver.client.Client,
        session_id: str | None = None,
    ) -> None:
        self._client = client
        self._session_id = session_id

    def cursor(self) -> ClickHouseDbApiCursor:
        from clickhouse_connect.dbapi.cursor import Cursor

        if self._session_id is None:
            return Cursor(self._client)
        return _session_cursor_class()(self._client, self._session_id)

    def close(self) -> None:
        """No-op: the wrapped client is owned/reused by ClickHouseHook; use ClickHouseHook.close()."""

    def commit(self) -> None:
        pass  # ClickHouse has no multi-statement transactions

    def rollback(self) -> None:
        pass  # ClickHouse has no multi-statement transactions


class ClickHouseHook(DbApiHook):
    """
    Interact with ClickHouse via the HTTP interface (``clickhouse-connect``).

    This hook wraps ``clickhouse_connect.get_client()`` behind a thin DB-API 2.0
    adapter (:class:`ClickHouseConnection`), so all standard
    :class:`~airflow.providers.common.sql.operators.sql.SQLExecuteQueryOperator`
    features work out of the box (templating, ``handler``, ``split_statements``,
    etc.).

    The client is created lazily on first use and reused for the lifetime of the
    hook instance (see :meth:`get_client`). Call :meth:`close` when done, or use the
    hook as a context manager (``with ClickHouseHook(...) as hook:``).

    Each :meth:`get_conn` connection runs in its own ClickHouse session, so temporary tables
    and ``SET`` statements carry over between the statements of one ``run()``. The shared
    client from :meth:`get_client` has no session. Set ``autogenerate_session_id`` in
    ``client_kwargs`` to change this: ``True`` uses one session for every call (not
    thread-safe), ``False`` turns sessions off.

    :param database: Optional database name.  Overrides the ``schema`` field of the
        Airflow connection.  Useful when one connection points to a ClickHouse cluster
        and individual tasks need to target different databases.
    :param session_settings: Optional dict of ClickHouse session-level settings
        (e.g. ``{"max_execution_time": 60, "max_threads": 4}``).  Values supplied
        here are **merged on top of** any ``session_settings`` dict already present
        in the connection's ``extra`` JSON field, with the constructor argument
        taking precedence. For a full list of available session settings visit https://clickhouse.com/docs/operations/settings/settings
    :param client_kwargs: Optional dict of additional keyword arguments forwarded
        verbatim to ``clickhouse_connect.get_client()``.  Use this to pass any
        parameter not otherwise exposed by the hook (e.g. ``http_proxy``,
        ``pool_mgr_params``).  Values supplied here are **merged on top of** any
        ``client_kwargs`` dict already present in the connection's ``extra`` JSON
        field, with the constructor argument taking precedence on conflicting keys.
        Keys that the hook manages itself (``host``, ``port``, ``username``,
        ``password``, ``database``, ``secure``, ``verify``, ``client_name``,
        ``settings``) are silently ignored so that hook-managed values always
        take precedence.

    .. seealso::
        - `clickhouse-connect documentation <https://clickhouse.com/docs/en/integrations/python>`_
        - `clickhouse session settings documentation <https://clickhouse.com/docs/operations/settings/settings>`_
        - :ref:`howto/connection:clickhouse`

    """

    conn_name_attr = "clickhouse_conn_id"
    default_conn_name = "clickhouse_default"
    conn_type = "clickhouse"
    hook_name = "ClickHouse"

    # ClickHouse has no multi-statement transactions; every statement is auto-committed.
    supports_autocommit = True
    _test_connection_sql = "SELECT 1"

    def set_autocommit(self, conn: ClickHouseConnection, autocommit: bool) -> None:
        """No-op: ClickHouse has no transaction support."""

    def get_autocommit(self, conn: ClickHouseConnection) -> bool:
        """Return ``True``: ClickHouse auto-commits every statement."""
        return True

    def __init__(
        self,
        *args,
        database: str | None = None,
        session_settings: dict[str, Any] | None = None,
        client_kwargs: dict[str, Any] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        self.database = database
        self.session_settings: dict[str, Any] = session_settings or {}
        self.client_kwargs: dict[str, Any] = client_kwargs or {}
        self._client: clickhouse_connect.driver.client.Client | None = None
        # Whether get_conn() opens a session per connection; None until computed from the client kwargs.
        self._session_per_connection: bool | None = None

    def _get_client_kwargs(self) -> dict[str, Any]:
        """
        Build the keyword-argument dict passed to ``clickhouse_connect.get_client()``.

        Construction order (last write wins):

        1. ``client_kwargs`` from the connection ``extra`` JSON — connection-level
           passthrough kwargs.
        2. ``client_kwargs`` constructor argument — task-level overrides merged on top.
        3. Hook-managed keys (``host``, ``port``, ``username``, ``password``,
           ``database``, ``secure``, ``verify``, ``client_name``, ``settings``) —
           always override anything in ``client_kwargs``.

        Optional tuning parameters (``connect_timeout``, ``send_receive_timeout``,
        ``compress``) are forwarded only when explicitly set in the ``extra`` JSON
        field so that the driver's own defaults apply otherwise.

        ``client_name`` is always set to a string that identifies the Airflow
        installation (see :func:`_build_client_name`).  Any ``client_name`` value in
        ``extra`` is treated as a human-readable label and appended as a comment so
        it appears alongside the Airflow version info in ``system.query_log``.

        ``session_settings`` from ``extra`` and from the constructor ``session_settings``
        argument are **merged**, with the constructor argument taking precedence on
        conflicting keys.

        This method has no side effects; the ``autogenerate_session_id`` default is applied in
        :meth:`get_client`.
        """
        conn = self.get_connection(self.get_conn_id())
        extra: dict[str, Any] = conn.extra_dejson

        # Merge client_kwargs: extra values are the base, constructor values override.
        raw_client_kwargs = extra.get("client_kwargs")
        if isinstance(raw_client_kwargs, str):
            try:
                raw_client_kwargs = json.loads(raw_client_kwargs)
            except json.JSONDecodeError as e:
                raise ValueError(f"Invalid JSON in extra.client_kwargs: {e}") from e
        merged_client_kwargs: dict[str, Any] = {**(raw_client_kwargs or {}), **self.client_kwargs}

        # Strip hook-managed keys so they cannot overwrite connection credentials
        # or versioning info.  Log dropped keys at DEBUG to aid troubleshooting.
        dropped = _HOOK_MANAGED_KWARGS.intersection(merged_client_kwargs)
        if dropped:
            self.log.debug(
                "Ignoring hook-managed keys in client_kwargs: %s",
                sorted(dropped),
            )
        kwargs: dict[str, Any] = {
            k: v for k, v in merged_client_kwargs.items() if k not in _HOOK_MANAGED_KWARGS
        }

        # Hook-managed connection parameters always take precedence.
        kwargs.update(
            {
                "host": conn.host or "localhost",
                "port": int(conn.port) if conn.port else 8123,
                "username": conn.login or "default",
                "password": conn.password or "",
                "database": self.database or conn.schema or "default",
                "secure": _to_bool(extra.get("secure", False)),
                # A null or empty ``verify`` (untouched connection form field) keeps the default of True.
                "verify": extra.get("verify") in (None, "") or _to_bool(extra["verify"]),
            }
        )

        for key in _OPTIONAL_CLIENT_KWARGS:
            if key in extra and extra[key] is not None:
                kwargs[key] = extra[key]

        # Always embed Airflow + provider version; user's 'client_name' extra is appended to the User-Agent header.
        kwargs["client_name"] = _build_client_name(extra.get("client_name"))

        # Merge session_settings: extra values are the base, constructor values override.
        raw = extra.get("session_settings")
        if isinstance(raw, str):
            try:
                raw = json.loads(raw)
            except json.JSONDecodeError as e:
                raise ValueError(f"Invalid JSON in extra.session_settings: {e}") from e
        merged: dict[str, Any] = {**(raw or {}), **self.session_settings}
        if merged:
            kwargs["settings"] = merged

        return kwargs

    def get_conn(self) -> ClickHouseConnection:
        """Return a DB-API 2.0 connection on the shared client, in a new ClickHouse session by default."""
        client = self.get_client()
        if self._session_per_connection is None:
            # The client did not come from get_client() (e.g. a subclass or test set it directly).
            self._session_per_connection = _uses_session_per_connection(self._get_client_kwargs())
        session_id = str(uuid.uuid4()) if self._session_per_connection else None
        return ClickHouseConnection(client, session_id=session_id)

    def get_client(self) -> clickhouse_connect.driver.client.Client:
        """
        Return the shared ``clickhouse_connect`` Client, creating it lazily on first use.

        The client is owned by the hook: do not close it yourself (earlier versions told callers to),
        call :meth:`close` or use the hook as a context manager instead.

        The shared client has no ClickHouse session, because one session cannot serve concurrent
        queries. Statements run through :meth:`get_conn` get a session per connection, but calls made
        directly on this client, including :meth:`bulk_insert_rows`, run without one.
        Sessions only work when all statements reach the same server, so they are unreliable behind a
        load balancer and on ClickHouse Cloud; see "Multi-statement SQL and sessions" in the operator docs.
        """
        if self._client is None:
            import clickhouse_connect

            kwargs = self._get_client_kwargs()
            # One session cannot run concurrent queries, so the shared client gets none unless the
            # caller opts in; get_conn() opens a session per connection instead.
            self._session_per_connection = _uses_session_per_connection(kwargs)
            kwargs.setdefault("autogenerate_session_id", False)
            self._client = clickhouse_connect.get_client(**kwargs)
        return self._client

    def close(self) -> None:
        """Close the shared ``clickhouse_connect`` client, if one was created, and release its pool."""
        if self._client is not None:
            self._client.close()
            self._client = None
        self._session_per_connection = None

    def __del__(self) -> None:
        # Safety net for callers that never call close(); the client's pool would otherwise stay open.
        with contextlib.suppress(Exception):
            self.close()

    def test_connection(self):
        """Test the connection, then release the client so repeated tests do not leak connection pools."""
        try:
            return super().test_connection()
        finally:
            self.close()

    def __enter__(self) -> ClickHouseHook:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()

    def bulk_insert_rows(
        self,
        table: str,
        rows: list[tuple],
        column_names: list[str],
        batch_size: int | None = None,
    ) -> None:
        """
        Insert rows into a ClickHouse table using the native columnar insert.

        Uses ``clickhouse_connect``'s optimized insert path, which is
        significantly faster than row-by-row cursor inserts for large datasets.

        By default (``batch_size=None``) all rows are sent in a single call.
        Set ``batch_size`` to bound peak memory usage on very large inputs; an
        insert context is created once and reused across chunks to avoid a
        repeated ``DESCRIBE TABLE`` round-trip per batch.

        Uses the hook's shared client (see :meth:`get_client`); not closed here. That client has no
        ClickHouse session, so the insert does not share a session with :meth:`get_conn` statements.
        Sessions are also unreliable behind a load balancer and on ClickHouse Cloud; see
        "Multi-statement SQL and sessions" in the operator docs.

        :param table: Target table name.
        :param rows: List of row tuples to insert.
        :param column_names: Column names matching each position in the row tuples.
        :param batch_size: Number of rows per insert chunk.  ``None`` (default)
            sends all rows in one request.
        """
        if not rows:
            self.log.warning(
                "bulk_insert_rows called with an empty rows list — nothing was inserted into %s.", table
            )
            return

        client = self.get_client()
        if batch_size is None:
            client.insert(table, rows, column_names=column_names)
        else:
            ctx = client.create_insert_context(table, column_names=column_names)
            for i in range(0, len(rows), batch_size):
                client.insert(data=rows[i : i + batch_size], context=ctx)
        self.log.info("Inserted %d rows into %s", len(rows), table)

    def get_uri(self) -> str:
        """
        Return a SQLAlchemy-compatible URI for ``get_sqlalchemy_engine()``.

        Always uses the ``clickhousedb://`` scheme registered by ``clickhouse-connect``.
        TLS and tuning parameters are forwarded as query-string arguments so that
        SQLAlchemy-path users get the same settings as DB-API-path users:

        * ``secure`` — enables HTTPS/TLS (``?secure=true``)
        * ``verify`` — TLS certificate verification (``?verify=false`` to disable)
        * ``connect_timeout``, ``send_receive_timeout``, ``compress`` — forwarded when
          explicitly set in the connection's ``extra`` JSON
        """
        conn = self.get_connection(self.get_conn_id())
        extra: dict[str, Any] = conn.extra_dejson
        username = conn.login or "default"
        password = quote_plus(conn.password) if conn.password else ""
        host = conn.host or "localhost"
        port = int(conn.port) if conn.port else 8123
        database = self.database or conn.schema or "default"

        params: dict[str, str] = {}
        if _to_bool(extra.get("secure", False)):
            params["secure"] = "true"
        if extra.get("verify") not in (None, "") and not _to_bool(extra["verify"]):
            params["verify"] = "false"
        for key in _OPTIONAL_CLIENT_KWARGS:
            if extra.get(key) is not None:
                value = extra[key]
                params[key] = str(value).lower() if isinstance(value, bool) else str(value)

        base = (
            f"clickhousedb://{username}:{password}@{host}:{port}/{database}"
            if password
            else f"clickhousedb://{username}@{host}:{port}/{database}"
        )
        if params:
            query_string = "&".join(f"{k}={v}" for k, v in params.items())
            return f"{base}?{query_string}"
        return base
