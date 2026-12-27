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

from collections import deque
from collections.abc import Iterable, Mapping
from copy import deepcopy
from functools import cached_property
from typing import TYPE_CHECKING, Any, cast
from urllib import parse

from elasticsearch import Elasticsearch

from airflow.providers.common.compat.sdk import BaseHook, mask_secret
from airflow.providers.common.sql.hooks.sql import DbApiHook
from airflow.providers.elasticsearch._compat import apply_compat_with
from airflow.providers.elasticsearch.utils.sql import read_sql_to_polars, read_sql_to_polars_by_chunks

if TYPE_CHECKING:
    from elastic_transport import ObjectApiResponse

    from airflow.models.connection import Connection as AirflowConnection


def connect(
    host: str = "localhost",
    port: int = 9200,
    user: str | None = None,
    password: str | None = None,
    scheme: str = "http",
    **kwargs: Any,
) -> ESConnection:
    return ESConnection(host, port, user, password, scheme, **kwargs)


class ElasticsearchSQLCursor:
    """A PEP 249-like Cursor class for Elasticsearch SQL API."""

    def __init__(self, es: Elasticsearch, **kwargs):
        self.es = es
        self.body = {
            "fetch_size": kwargs.get("fetch_size", 1000),
            "field_multi_value_leniency": kwargs.get("field_multi_value_leniency", False),
        }
        self._response: ObjectApiResponse | None = None

        # Internal mutable row buffer used to progressively consume
        # paginated Elasticsearch SQL cursor results.
        self._rows: deque[list[Any]] = deque()

    @property
    def response(self) -> ObjectApiResponse:
        return self._response or {}  # type: ignore

    @response.setter
    def response(self, value):
        self._response = value

    @property
    def cursor(self):
        return self.response.get("cursor")

    @property
    def rows(self):
        return self._rows

    @property
    def rowcount(self) -> int:
        return len(self.response.get("rows", []))

    @property
    def description(self) -> list[tuple]:
        return [(column["name"], column["type"]) for column in self.response.get("columns", [])]

    def execute(
        self, statement: str, params: Iterable | Mapping[str, Any] | None = None
    ) -> ObjectApiResponse:

        if self.body.get("cursor"):
            self.response = self.es.sql.query(cursor=self.body["cursor"])
        else:
            self.body["query"] = statement

            if params:
                self.body["params"] = params

            self.response = self.es.sql.query(**self.body)

        self._rows = deque(self.response.get("rows", []))

        if self.cursor:
            self.body["cursor"] = self.cursor
        else:
            self.body.pop("cursor", None)

        return self.response

    def fetchone(self):
        while True:
            if self._rows:
                return self._rows.popleft()

            if not self.cursor:
                return None

            self.execute(statement=self.body["query"])

    def fetchmany(self, size: int | None = None):
        size = size or self.body["fetch_size"]

        results: list[list[Any]] = []

        while len(results) < size:
            while self._rows and len(results) < size:
                results.append(self._rows.popleft())

            if len(results) >= size:
                break

            if not self.cursor:
                break

            self.execute(statement=self.body["query"])

        return results

    def fetchall(self):
        results = list(self.rows)
        while self.cursor:
            self.execute(statement=self.body["query"])
            results.extend(self.rows)
        return results

    def close(self):
        self._response = None


class ESConnection:
    """wrapper class for elasticsearch.Elasticsearch."""

    def __init__(
        self,
        host: str = "localhost",
        port: int = 9200,
        user: str | None = None,
        password: str | None = None,
        scheme: str = "http",
        **kwargs: Any,
    ):
        self.host = host
        self.port = port
        self.user = user
        self.password = password
        self.scheme = scheme
        self.kwargs = deepcopy(kwargs)
        kwargs.pop("fetch_size", None)
        kwargs.pop("field_multi_value_leniency", None)
        netloc = f"{host}:{port}"
        self.url = parse.urlunparse((scheme, netloc, "/", None, None, None))
        if user and password:
            self.es = apply_compat_with(Elasticsearch(self.url, basic_auth=(user, password), **kwargs))
        else:
            self.es = apply_compat_with(Elasticsearch(self.url, **kwargs))

    def cursor(self) -> ElasticsearchSQLCursor:
        return ElasticsearchSQLCursor(self.es, **self.kwargs)

    def close(self):
        self.es.close()

    def commit(self):
        pass

    def execute_sql(
        self, query: str, params: Iterable | Mapping[str, Any] | None = None
    ) -> ObjectApiResponse:
        return self.cursor().execute(query, params)


class ElasticsearchSQLHook(DbApiHook):
    """
    Interact with Elasticsearch through the elasticsearch-dbapi.

    This hook uses the Elasticsearch conn_id.

    :param elasticsearch_conn_id: The :ref:`ElasticSearch connection id <howto/connection:elasticsearch>`
        used for Elasticsearch credentials.
    """

    conn_name_attr = "elasticsearch_conn_id"
    default_conn_name = "elasticsearch_default"
    connector = ESConnection  # type: ignore[assignment]
    conn_type = "elasticsearch"
    hook_name = "Elasticsearch"

    def __init__(self, schema: str = "http", connection: AirflowConnection | None = None, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.schema = schema

    def get_conn(self) -> ESConnection:
        """Return an elasticsearch connection object."""
        conn = self.connection

        conn_args = {
            "host": cast("str", conn.host),
            "port": cast("int", conn.port),
            "user": conn.login or None,
            "password": conn.password or None,
            "scheme": conn.schema or "http",
        }

        conn_args.update(conn.extra_dejson)

        if conn_args.get("http_compress", False):
            conn_args["http_compress"] = bool(conn_args["http_compress"])

        return connect(**conn_args)  # type: ignore[arg-type]

    def get_uri(self) -> str:
        conn = self.connection

        login = ""
        if conn.login:
            login = parse.quote(conn.login, safe="")
            if conn.password:
                password = parse.quote(conn.password, safe="")
                mask_secret(password)
                login += f":{password}"
            login += "@"
        host = conn.host or ""
        if conn.port is not None:
            host += f":{conn.port}"
        uri = f"{conn.conn_type}+{conn.schema}://{login}{host}/"

        extras_length = len(conn.extra_dejson)
        if not extras_length:
            return uri

        uri += "?"

        for arg_key, arg_value in conn.extra_dejson.items():
            extras_length -= 1
            uri += f"{arg_key}={arg_value}"

            if extras_length:
                uri += "&"

        return uri

    def _get_polars_df(
        self,
        sql,
        parameters: list | tuple | Mapping[str, Any] | None = None,
        **kwargs,
    ):
        """
        Execute an Elasticsearch SQL query and return the results as a Polars DataFrame.

        This method uses Elasticsearch SQL cursor-based pagination instead of DB-API,
        as Elasticsearch is not fully compatible with polars.read_database.

        :param sql: SQL query string
        :param parameters: Optional query parameters
        :param kwargs: Additional arguments passed to the underlying reader
        :return: polars.DataFrame
        """
        client = self.get_conn().es

        return read_sql_to_polars(
            client=client,
            query=sql,
            params=parameters,
            **kwargs,
        )

    def _get_polars_df_by_chunks(
        self,
        sql,
        parameters=None,
        *,
        chunksize: int,
        **kwargs,
    ):
        """
        Execute an Elasticsearch SQL query and return the results as chunked Polars DataFrames.

        This method uses Elasticsearch SQL cursor-based pagination instead of DB-API,
        as Elasticsearch is not fully compatible with polars.read_database.

        :param sql: SQL query string
        :param parameters: Optional query parameters
        :param chunksize: Number of rows per yielded DataFrame
        :param kwargs: Additional arguments passed to the underlying reader
        :return: Generator of polars.DataFrame objects
        """
        client = self.get_conn().es

        yield from read_sql_to_polars_by_chunks(
            client=client,
            query=sql,
            params=parameters,
            chunksize=chunksize,
            **kwargs,
        )


class ElasticsearchPythonHook(BaseHook):
    """
    Interacts with Elasticsearch. This hook uses the official Elasticsearch Python Client.

    :param hosts: list: A list of a single or many Elasticsearch instances. Example: ["http://localhost:9200"]
    :param es_conn_args: dict: Additional arguments you might need to enter to connect to Elasticsearch.
                                Example: {"ca_cert":"/path/to/cert", "basic_auth": "(user, pass)"}
    """

    def __init__(self, hosts: list[Any], es_conn_args: dict | None = None):
        super().__init__()
        self.hosts = hosts
        self.es_conn_args = es_conn_args or {}

    def _get_elastic_connection(self):
        """Return the Elasticsearch client."""
        client = apply_compat_with(Elasticsearch(self.hosts, **self.es_conn_args))

        return client

    @cached_property
    def get_conn(self):
        """Return the Elasticsearch client (cached)."""
        return self._get_elastic_connection()

    def search(self, query: dict[Any, Any], index: str = "_all") -> dict:
        """
        Return results matching a query using Elasticsearch DSL.

        :param index: str: The index you want to query
        :param query: dict: The query you want to run

        :returns: dict: The response 'hits' object from Elasticsearch
        """
        es_client = self.get_conn
        result = es_client.search(index=index, **query)
        return result["hits"]
