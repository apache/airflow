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
import re
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any

from airflow.providers.common.compat.sdk import BaseHook

if TYPE_CHECKING:
    from iotdb.Session import Session
    from iotdb.table_session import TableSession
    from iotdb.utils.SessionDataSet import SessionDataSet

    from airflow.providers.common.compat.sdk import Connection

_SUPPORTED_SQL_DIALECTS = ("table", "tree")
_QUERY_STATEMENT_PATTERN = re.compile(r"^(SELECT|SHOW|DESCRIBE|DESC|EXPLAIN|WITH)\b", re.IGNORECASE)
_DEFAULT_PORT = 6667
_DEFAULT_USER = "root"
_DEFAULT_PASSWORD = "root"
_TEST_CONNECTION_SQL = "SHOW DATABASES"


def _strip_leading_sql_comments(sql: str) -> str:
    sql = sql.lstrip()
    while sql:
        if sql.startswith("--"):
            newline_index = sql.find("\n")
            if newline_index == -1:
                return ""
            sql = sql[newline_index + 1 :].lstrip()
        elif sql.startswith("/*"):
            comment_end = sql.find("*/", 2)
            if comment_end == -1:
                return ""
            sql = sql[comment_end + 2 :].lstrip()
        else:
            break
    return sql


def _is_query(sql: str) -> bool:
    return bool(_QUERY_STATEMENT_PATTERN.match(_strip_leading_sql_comments(sql)))


def _to_bool(value: Any, default: bool) -> bool:
    if value is None:
        return default
    if isinstance(value, bool):
        return value
    if isinstance(value, str):
        return value.strip().lower() in ("true", "1", "yes", "y")
    return bool(value)


def _to_optional_positive_int(value: Any, name: str) -> int | None:
    if value is None or value == "":
        return None
    try:
        parsed_value = int(value)
    except (TypeError, ValueError) as exc:
        raise ValueError(f"{name} must be a positive integer, got {value!r}") from exc
    if parsed_value <= 0:
        raise ValueError(f"{name} must be a positive integer, got {parsed_value}")
    return parsed_value


def _resolve_node_urls(host: str, port: int, node_urls: Any) -> list[str]:
    if node_urls is not None:
        if not isinstance(node_urls, (list, tuple)) or not node_urls:
            raise ValueError("node_urls must be a non-empty list of 'host:port' strings")
        if any(not isinstance(url, str) or not url.strip() for url in node_urls):
            raise ValueError("node_urls must be a non-empty list of 'host:port' strings")
        return list(node_urls)

    url_host = f"[{host}]" if ":" in host and not host.startswith("[") else host
    return [f"{url_host}:{port}"]


class IoTDBHook(BaseHook):
    """
    Interact with Apache IoTDB through the official Python native client.

    The hook supports the IoTDB table model (using ``TableSession``) and the tree model
    (using ``Session``). The table model is the default.

    :param iotdb_conn_id: Reference to the :ref:`Apache IoTDB connection <howto/connection:iotdb>`.
    :param sql_dialect: Optional SQL dialect override (``table`` or ``tree``).
    :param fetch_size: Optional number of rows fetched per round trip.
    :param time_zone: Optional IANA time zone used by the client.
    :param use_ssl: Optional TLS switch.
    :param ca_certs: Optional CA certificate file path. This is a file path, so it is a
        hook argument rather than a Connection field.
    :param client_cert: Optional client certificate file path.
    :param client_key: Optional client private key file path.
    :param enable_compression: Optional RPC compression switch.
    :param enable_redirection: Optional redirection switch.
    :param connection_timeout_in_ms: Optional connection timeout in milliseconds.
    :param node_urls: Optional list of IoTDB DataNode endpoints in ``host:port`` form.
    """

    conn_name_attr = "iotdb_conn_id"
    default_conn_name = "iotdb_default"
    conn_type = "iotdb"
    hook_name = "Apache IoTDB"

    def __init__(
        self,
        iotdb_conn_id: str = default_conn_name,
        *args,
        sql_dialect: str | None = None,
        fetch_size: int | None = None,
        time_zone: str | None = None,
        use_ssl: bool | None = None,
        ca_certs: str | None = None,
        client_cert: str | None = None,
        client_key: str | None = None,
        enable_compression: bool | None = None,
        enable_redirection: bool | None = None,
        connection_timeout_in_ms: int | None = None,
        node_urls: Sequence[str] | None = None,
        **kwargs,
    ) -> None:
        super().__init__(*args, **kwargs)
        if (client_cert is None) != (client_key is None):
            raise ValueError("client_cert and client_key must be provided together")
        self.iotdb_conn_id = iotdb_conn_id
        self.sql_dialect = sql_dialect
        self.fetch_size = fetch_size
        self.time_zone = time_zone
        self.use_ssl = use_ssl
        self.ca_certs = ca_certs
        self.client_cert = client_cert
        self.client_key = client_key
        self.enable_compression = enable_compression
        self.enable_redirection = enable_redirection
        self.connection_timeout_in_ms = connection_timeout_in_ms
        self.node_urls = node_urls
        self._session: TableSession | Session | None = None

    @classmethod
    def get_ui_field_behaviour(cls) -> dict[str, Any]:
        """Return connection form customizations."""
        return {
            "hidden_fields": [],
            "relabeling": {"schema": "Database"},
            "placeholders": {
                "host": "localhost",
                "port": "6667",
                "login": "root",
                "password": "root",
                "schema": "my_database",
                "extra": '{"sql_dialect": "table", "fetch_size": 5000}',
            },
        }

    def _get_connection_options(self) -> tuple[Connection, dict[str, Any]]:
        conn = self.get_connection(self.iotdb_conn_id)
        extra = conn.extra_dejson

        sql_dialect = self.sql_dialect if self.sql_dialect is not None else extra.get("sql_dialect", "table")
        if not isinstance(sql_dialect, str) or sql_dialect.lower() not in _SUPPORTED_SQL_DIALECTS:
            raise ValueError(
                f"Unsupported sql_dialect {sql_dialect!r}. "
                f"Supported values are: {', '.join(_SUPPORTED_SQL_DIALECTS)}."
            )

        fetch_size = self.fetch_size if self.fetch_size is not None else extra.get("fetch_size")
        time_zone = self.time_zone if self.time_zone is not None else extra.get("time_zone")
        use_ssl = self.use_ssl if self.use_ssl is not None else extra.get("use_ssl")
        enable_compression = (
            self.enable_compression
            if self.enable_compression is not None
            else extra.get("enable_compression")
        )
        enable_redirection = (
            self.enable_redirection
            if self.enable_redirection is not None
            else extra.get("enable_redirection")
        )
        connection_timeout_in_ms = (
            self.connection_timeout_in_ms
            if self.connection_timeout_in_ms is not None
            else extra.get("connection_timeout_in_ms")
        )
        node_urls = self.node_urls if self.node_urls is not None else extra.get("node_urls")

        host = conn.host or "localhost"
        port = int(conn.port) if conn.port else _DEFAULT_PORT
        options = {
            "username": conn.login if conn.login is not None else _DEFAULT_USER,
            "password": conn.password if conn.password is not None else _DEFAULT_PASSWORD,
            "database": conn.schema or None,
            "node_urls": _resolve_node_urls(host, port, node_urls),
            "fetch_size": _to_optional_positive_int(fetch_size, "fetch_size"),
            "time_zone": time_zone,
            "use_ssl": _to_bool(use_ssl, False) if use_ssl is not None else None,
            "enable_compression": (
                _to_bool(enable_compression, False) if enable_compression is not None else None
            ),
            "enable_redirection": (
                _to_bool(enable_redirection, True) if enable_redirection is not None else None
            ),
            "connection_timeout_in_ms": _to_optional_positive_int(
                connection_timeout_in_ms, "connection_timeout_in_ms"
            ),
            "ca_certs": self.ca_certs,
            "client_cert": self.client_cert,
            "client_key": self.client_key,
        }
        return conn, {"sql_dialect": sql_dialect.lower(), **options}

    def get_conn(self) -> TableSession | Session:
        """Return an open IoTDB session."""
        if self._session is not None:
            return self._session

        _, options = self._get_connection_options()
        sql_dialect = options.pop("sql_dialect")

        if sql_dialect == "table":
            from iotdb.table_session import TableSession, TableSessionConfig

            table_options = {key: value for key, value in options.items() if value is not None}
            session = TableSession(TableSessionConfig(**table_options))
        else:
            from iotdb.Session import Session

            database = options.pop("database", None)
            node_urls = options.pop("node_urls")
            username = options.pop("username")
            password = options.pop("password")
            enable_compression = options.pop("enable_compression", None)
            tree_options = {key: value for key, value in options.items() if value is not None}
            if "time_zone" in tree_options:
                tree_options["zone_id"] = tree_options.pop("time_zone")
            session = Session.init_from_node_urls(
                node_urls,
                user=username,
                password=password,
                **tree_options,
            )
            session.database = database
            session.open(enable_rpc_compression=bool(enable_compression))

        self._session = session
        return session

    @staticmethod
    def _read_rows(data_set: SessionDataSet) -> list[tuple[Any, ...]]:
        try:
            frame = data_set.todf()
            if frame is None:
                return []
            return [tuple(row) for row in frame.values.tolist()]
        finally:
            data_set.close_operation_handle()

    def _fetch_all(self, session: TableSession | Session, sql: str) -> list[tuple[Any, ...]]:
        return self._read_rows(session.execute_query_statement(sql))

    def query(self, sql: str) -> list[tuple[Any, ...]]:
        """Execute a query statement and return its rows."""
        return self._fetch_all(self.get_conn(), sql)

    def run(self, sql: str | Sequence[str]) -> list[tuple[Any, ...]] | None:
        """
        Execute one or more SQL statements.

        Query statements return their rows. When multiple statements are supplied, the rows from the
        last query statement are returned.
        """
        if isinstance(sql, str):
            statements = [sql]
        elif isinstance(sql, Sequence):
            statements = list(sql)
        else:
            raise TypeError("sql must be a string or a sequence of strings")

        if not statements:
            raise ValueError("At least one SQL statement is required")

        session = self.get_conn()
        last_result: list[tuple[Any, ...]] | None = None
        for statement in statements:
            if not isinstance(statement, str):
                raise TypeError("Each SQL statement must be a string")
            if not statement.strip():
                raise ValueError("SQL statements must not be empty")
            if _is_query(statement):
                last_result = self._fetch_all(session, statement)
            else:
                session.execute_non_query_statement(statement)
        return last_result

    def close(self) -> None:
        """Close the IoTDB session, if one was opened."""
        session = self._session
        self._session = None
        if session is not None:
            session.close()

    def test_connection(self) -> tuple[bool, str]:
        """Test the connection by opening a session and executing a metadata query."""
        try:
            self.run(_TEST_CONNECTION_SQL)
        except Exception as exc:
            return False, str(exc)
        finally:
            with contextlib.suppress(Exception):
                self.close()
        return True, "Connection successfully tested"
