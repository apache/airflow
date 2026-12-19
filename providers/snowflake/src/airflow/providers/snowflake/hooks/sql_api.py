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
import time
import uuid
import warnings
from datetime import timedelta
from io import StringIO
from typing import Any
from urllib.parse import quote

import aiohttp
import requests
from aiohttp import ClientConnectionError, ClientResponseError
from requests.exceptions import ConnectionError, HTTPError, Timeout
from snowflake.connector import util_text
from tenacity import (
    AsyncRetrying,
    Retrying,
    before_sleep_log,
    retry_if_exception,
    stop_after_attempt,
    wait_exponential,
)

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.sql.hooks.lineage import send_sql_hook_lineage
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.providers.snowflake.utils._rest_auth import SnowflakeRestTokenProvider


class SnowflakeSqlApiHook(SnowflakeHook):
    """
    A client to interact with Snowflake using SQL API and submit multiple SQL statements in a single request.

    In combination with aiohttp, make post request to submit SQL statements for execution,
    poll to check the status of the execution of a statement. Fetch query results asynchronously.

    This hook requires the snowflake_conn_id connection. This hook mainly uses account, schema, database,
    warehouse, and an authentication mechanism from one of the following:

    1. JWT Token generated from ``private_key_file`` or ``private_key_content``. Other inputs can be
       defined in the connection or hook instantiation.
    2. OAuth access token, fetched the same way as in ``SnowflakeHook``. The ``refresh_token`` and
       ``client_credentials`` grants use the connection ``login`` and ``password`` as the OAuth client
       ID and client secret. With ``azure_conn_id``, the token comes from that Azure connection instead.
    3. PAT (Programmatic Access Token): set ``authenticator`` to ``programmatic_access_token`` in the
       connection extras and put the PAT value in the connection ``password`` field.
    4. Workload Identity Federation (WIF): when no private key is configured, set ``authenticator`` to
       ``workload_identity`` and ``workload_identity_provider`` to ``AWS``, ``AZURE``, ``GCP`` or
       ``OIDC``. A configured private key takes precedence.

    :param snowflake_conn_id: Reference to
        :ref:`Snowflake connection id<howto/connection:snowflake>`
    :param account: snowflake account name
    :param authenticator: authenticator for Snowflake.
        'snowflake' (default) to use the internal Snowflake authenticator
        'oauth' to authenticate with an OAuth token fetched using the
        connection's grant type or ``azure_conn_id``
        'programmatic_access_token' to authenticate with a Programmatic Access Token
        'workload_identity' to authenticate with Workload Identity Federation;
        the connection extra must also set ``workload_identity_provider``
        'externalbrowser' to authenticate using your web browser and
        Okta, ADFS or any other SAML 2.0-compliant identify provider
        (IdP) that has been defined for your account
        'https://<your_okta_account_name>.okta.com' to authenticate
        through native Okta.
    :param warehouse: name of snowflake warehouse
    :param database: name of snowflake database
    :param region: name of snowflake region
    :param role: name of snowflake role
    :param schema: name of snowflake schema
    :param session_parameters: You can set session-level parameters at
        the time you connect to Snowflake
    :param token_life_time: lifetime of the JWT Token in timedelta
    :param token_renewal_delta: Renewal time of the JWT Token in timedelta
    :param deferrable: Run operator in the deferrable mode.
    :param api_retry_args: An optional dictionary with arguments passed to ``tenacity.Retrying`` & ``tenacity.AsyncRetrying`` classes.
    :param http_request_kwargs: Optional keyword arguments forwarded to ``requests.Session.request`` for synchronous HTTP calls.
        Request-defining fields (e.g. ``method``, ``url``, ``headers``, ``params``, ``json``)
        are owned by the hook and must not be provided here.

    :param aiohttp_session_kwargs: Optional keyword arguments forwarded to
        ``aiohttp.ClientSession`` for asynchronous HTTP calls.
        Session-owned fields like ``headers`` are managed by the hook
        and must not be overridden here.

    :param aiohttp_request_kwargs: Optional keyword arguments forwarded to
        ``aiohttp.ClientSession.request`` for asynchronous HTTP calls.
        Request identity fields (e.g. ``method``, ``url``, ``headers``,
        ``params``) are owned by the hook and must not be overridden here.
    """

    LIFETIME = timedelta(minutes=59)  # The tokens will have a 59 minute lifetime
    RENEWAL_DELTA = timedelta(minutes=54)  # Tokens will be renewed after 54 minutes
    ERROR_SQL_MAX_LENGTH = 500
    HTTP_REQUEST_KWARGS_GUARD_KEYS: set[str] = {"method", "url", "headers", "params", "json"}
    AIOHTTP_SESSION_KWARGS_GUARD_KEYS: set[str] = {"headers"}
    AIOHTTP_REQUEST_KWARGS_GUARD_KEYS: set[str] = {"method", "url", "params", "headers"}

    def __init__(
        self,
        snowflake_conn_id: str,
        token_life_time: timedelta = LIFETIME,
        token_renewal_delta: timedelta = RENEWAL_DELTA,
        api_retry_args: dict[Any, Any] | None = None,  # Optional retry arguments passed to tenacity.retry
        http_request_kwargs: dict[str, Any] | None = None,
        aiohttp_session_kwargs: dict[str, Any] | None = None,
        aiohttp_request_kwargs: dict[str, Any] | None = None,
        *args: Any,
        **kwargs: Any,
    ):
        self.snowflake_conn_id = snowflake_conn_id
        self.token_life_time = token_life_time
        self.token_renewal_delta = token_renewal_delta

        super().__init__(snowflake_conn_id, *args, **kwargs)
        self.private_key: Any = None
        self._rest_token_provider: SnowflakeRestTokenProvider | None = None

        self.retry_config = {
            "retry": retry_if_exception(self._should_retry_on_error),
            "wait": wait_exponential(multiplier=1, min=1, max=60),
            "stop": stop_after_attempt(5),
            "before_sleep": before_sleep_log(self.log, log_level=20),  # type: ignore[arg-type]
            "reraise": True,
        }
        if api_retry_args:
            self.retry_config.update(api_retry_args)

        self.http_request_kwargs = http_request_kwargs or {}
        self.aiohttp_session_kwargs = aiohttp_session_kwargs or {}
        self.aiohttp_request_kwargs = aiohttp_request_kwargs or {}

    def execute_query(
        self,
        sql: str,
        statement_count: int,
        query_tag: str = "",
        bindings: dict[str, Any] | None = None,
        timeout: int | None = None,
    ) -> list[str]:
        """
        Run the query in Snowflake using SnowflakeSQL API by making API request.

        :param sql: the sql string to be executed with possibly multiple statements
        :param statement_count: set the MULTI_STATEMENT_COUNT field to the number of SQL statements
            in the request. Set to 0 to submit a variable number of SQL statements without specifying
            the exact count.
        :param query_tag: (Optional) Query tag that you want to associate with the SQL statement.
            For details, see https://docs.snowflake.com/en/sql-reference/parameters.html#label-query-tag
            parameter.
        :param bindings: (Optional) Values of bind variables in the SQL statement.
            When executing the statement, Snowflake replaces placeholders (? and :name) in
            the statement with these specified values.
        :param timeout: (Optional) Timeout in seconds for statement execution.
            If not set, the timeout specified by STATEMENT_TIMEOUT_IN_SECONDS is used.
            To set the timeout to the maximum value (604800 seconds), set timeout to 0.
        """
        self.query_ids = []
        conn_config = self._get_conn_params()

        req_id = uuid.uuid4()
        url = f"{self.account_identifier}.snowflakecomputing.com/api/v2/statements"
        params: dict[str, Any] | None = {"requestId": str(req_id), "async": True, "pageSize": 10}
        headers = self.get_headers()
        sql_is_multi_stmt = ";" in sql.strip()
        if not isinstance(bindings, dict) and bindings is not None:
            raise TypeError("Bindings should be a dictionary or None.")
        if bindings and sql_is_multi_stmt:
            self.log.warning(
                "Bindings are not supported for multi-statement queries. Bindings will be ignored."
            )
        bindings = bindings or {}
        data = {
            "statement": sql,
            "resultSetMetaData": {"format": "json"},
            # If database, schema, warehouse, role parameters have been provided set them accordingly
            # If either of them has been not (Parent class initializes them to None in that case)
            # set them to what in the Airflow connection configuration
            "database": self.database or conn_config["database"],
            "schema": self.schema or conn_config["schema"],
            "warehouse": self.warehouse or conn_config["warehouse"],
            "role": self.role or conn_config["role"],
            "bindings": bindings,
            "parameters": {
                "MULTI_STATEMENT_COUNT": statement_count,
                "query_tag": query_tag,
            },
        }

        if timeout is not None:
            data["timeout"] = timeout

        _, json_response = self._make_api_call_with_retries("POST", url, headers, params, data)
        self.log.info("Snowflake SQL POST API response: %s", json_response)
        if "statementHandles" in json_response:
            self.query_ids = json_response["statementHandles"]
        elif "statementHandle" in json_response:
            self.query_ids.append(json_response["statementHandle"])
        else:
            error_message = json_response.get(
                "message", "No statementHandle/statementHandles present in response"
            )
            raise RuntimeError(f"{error_message}{self._format_response_error_details(json_response)}")

        # Send Hook Level Lineage
        len_query_ids = len(self.query_ids)
        if len_query_ids == 1:
            send_sql_hook_lineage(
                context=self,
                sql=sql,
                job_id=self.query_ids[0],
            )
        else:
            sql_statements = sql.split(";")
            if len(sql_statements) == len_query_ids:
                for single_sql, single_query_id in zip(sql_statements, self.query_ids):
                    send_sql_hook_lineage(
                        context=self,
                        sql=single_sql,
                        job_id=single_query_id,
                    )
            else:  # SQL/query ID count mismatch; can't correlate sql with id - send SQL only.
                send_sql_hook_lineage(
                    context=self,
                    sql=sql,
                )
        return self.query_ids

    def get_headers(self) -> dict[str, Any]:
        """Form auth headers from an OAuth token, PAT, private-key JWT, or workload identity token."""
        if self._rest_token_provider is None:
            self._rest_token_provider = SnowflakeRestTokenProvider(
                self,
                token_life_time=self.token_life_time,
                token_renewal_delta=self.token_renewal_delta,
                private_key_loader=self._load_private_key,
            )
        return {
            "Content-Type": "application/json",
            "Accept": "application/json",
            "User-Agent": "snowflakeSQLAPI/1.0",
            **self._rest_token_provider.build_auth_headers(),
        }

    def _load_private_key(self) -> Any:
        """Load ``self.private_key`` on first use, preserving its existing public attribute semantics."""
        if not self.private_key:
            self.private_key = self.get_private_key()
        return self.private_key

    def get_oauth_token(
        self,
        conn_config: dict[str, Any] | None = None,
        token_endpoint: str | None = None,
        grant_type: str = "refresh_token",
    ) -> str:
        """Generate temporary OAuth access token using refresh token in connection details."""
        warnings.warn(
            "This method is deprecated. Please use `get_oauth_token` method from `SnowflakeHook` instead. ",
            AirflowProviderDeprecationWarning,
            stacklevel=2,
        )
        return super().get_oauth_token(
            conn_config=conn_config, token_endpoint=token_endpoint, grant_type=grant_type
        )

    def get_request_url_header_params(
        self, query_id: str, url_suffix: str | None = None
    ) -> tuple[dict[str, Any], dict[str, Any], str]:
        """
        Build the request header Url with account name identifier and query id from the connection params.

        :param query_id: statement handles query ids for the individual statements.
        :param url_suffix: Optional path suffix to append to the URL. Must start with '/', e.g. '/cancel' or '/result'.
        """
        # Keep the handle a single path segment below ``statements/``. Percent-encoding leaves
        # dot segments unchanged, and HTTP clients would resolve them, so those are rejected.
        if query_id in ("", ".", ".."):
            raise ValueError(f"Invalid Snowflake statement handle: {query_id!r}")
        req_id = uuid.uuid4()
        header = self.get_headers()
        params = {"requestId": str(req_id)}
        url = f"{self.account_identifier}.snowflakecomputing.com/api/v2/statements/{quote(query_id, safe='')}"
        if url_suffix:
            url += url_suffix
        return header, params, url

    def check_query_output(self, query_ids: list[str]) -> None:
        """
        Make HTTP request to snowflake SQL API based on the provided query ids and log the response.

        :param query_ids: statement handles query id for the individual statements.
        """
        for query_id in query_ids:
            header, params, url = self.get_request_url_header_params(query_id)
            _, response_json = self._make_api_call_with_retries(
                method="GET", url=url, headers=header, params=params
            )
            self.log.info("Snowflake SQL API result for query %s: %s", query_id, response_json)

    @staticmethod
    def _format_response_error_details(resp: dict[str, Any]) -> str:
        details = []
        if code := resp.get("code"):
            details.append(f"Code: {code}")
        if sql_state := resp.get("sqlState"):
            details.append(f"SQL State: {sql_state}")
        if statement_handle := resp.get("statementHandle"):
            details.append(f"Statement Handle: {statement_handle}")
        return f" ({', '.join(details)})" if details else ""

    @staticmethod
    def _get_failed_statement_sql(sql: str, query_id: str | None, statement_handles: list[str] | None) -> str:
        if not query_id or not statement_handles or query_id not in statement_handles:
            return sql
        try:
            statements = [
                statement for statement, _ in util_text.split_statements(StringIO(sql)) if statement.strip()
            ]
        except Exception:
            return sql
        # Only attribute a statement when the split agrees with Snowflake's handles; an unmatched
        # split (e.g. a bare BEGIN...END block or empty ";;") must not point at the wrong statement.
        if len(statements) != len(statement_handles):
            return sql
        return statements[statement_handles.index(query_id)].strip()

    @staticmethod
    def format_statement_error(
        message: str,
        *,
        query_id: str | None = None,
        sql: str | None = None,
        statement_handles: list[str] | None = None,
    ) -> str:
        """Add the Snowflake statement handle, failed statement position, and a SQL preview."""
        description = "Snowflake statement"
        if query_id:
            description += f" {query_id}"
            if statement_handles and query_id in statement_handles and len(statement_handles) > 1:
                position = statement_handles.index(query_id) + 1
                description += f" (statement {position} of {len(statement_handles)})"
        error_message = f"{description} failed: {message}"
        if sql:
            statement_sql = SnowflakeSqlApiHook._get_failed_statement_sql(sql, query_id, statement_handles)
            if len(statement_sql) > SnowflakeSqlApiHook.ERROR_SQL_MAX_LENGTH:
                statement_sql = statement_sql[: SnowflakeSqlApiHook.ERROR_SQL_MAX_LENGTH] + "..."
            error_message += f"\nSQL: {statement_sql}"
        return error_message

    def _process_response(self, status_code, resp):
        self.log.info("Snowflake SQL GET statements status API response: %s", resp)
        if status_code == 202:
            return {"status": "running", "message": "Query statements are still running"}
        if status_code == 422:
            error_message = resp.get("message", "Unknown error occurred")
            return {
                "status": "error",
                "message": f"{error_message}{self._format_response_error_details(resp)}",
            }
        if status_code == 200:
            if resp_statement_handles := resp.get("statementHandles"):
                statement_handles = resp_statement_handles
            elif resp_statement_handle := resp.get("statementHandle"):
                statement_handles = [resp_statement_handle]
            else:
                statement_handles = []
            return {
                "status": "success",
                "message": resp.get("message", ""),
                "statement_handles": statement_handles,
            }
        error_message = resp.get("message", "Unknown error occurred")
        return {
            "status": "error",
            "message": f"{error_message}{self._format_response_error_details(resp)}",
        }

    def get_sql_api_query_status(self, query_id: str) -> dict[str, str | list[str]]:
        """
        Based on the query id async HTTP request is made to snowflake SQL API and return response.

        :param query_id: statement handle id for the individual statements.
        """
        self.log.info("Retrieving status for query id %s", query_id)
        header, params, url = self.get_request_url_header_params(query_id)
        status_code, resp = self._make_api_call_with_retries("GET", url, header, params)
        return self._process_response(status_code, resp)

    def wait_for_query(
        self, query_id: str, raise_error: bool = False, poll_interval: int = 5, timeout: int = 60
    ) -> dict[str, str | list[str]]:
        """
        Wait for query to finish either successfully or with error.

        :param query_id: statement handle id for the individual statement.
        :param raise_error: whether to raise an error if the query failed.
        :param poll_interval: time (in seconds) between checking the query status.
        :param timeout: max time (in seconds) to wait for the query to finish before raising a TimeoutError.

        :raises RuntimeError: If the query status is 'error' and `raise_error` is True.
        :raises TimeoutError: If the query doesn't finish within the specified timeout.
        """
        start_time = time.monotonic()

        while True:
            response = self.get_sql_api_query_status(query_id=query_id)
            self.log.debug("Query status `%s`", response["status"])

            if response["status"] != "running":
                self.log.info("Query status `%s`", response["status"])
                break

            if time.monotonic() - start_time > timeout:
                raise TimeoutError(
                    f"Query `{query_id}` did not finish within the timeout period of {timeout} seconds."
                )

            time.sleep(poll_interval)

        if response["status"] == "error" and raise_error:
            raise RuntimeError(
                self.format_statement_error(
                    str(response.get("message", "Unknown error occurred")), query_id=query_id
                )
            )

        return response

    def get_result_from_successful_sql_api_query(self, query_id: str) -> list[dict[str, Any]]:
        """
        Based on the query id HTTP requests are made to snowflake SQL API and return result data.

        :param query_id: statement handle id for the individual statement.

        :raises RuntimeError: If the query status is not 'success'.
        """
        self.log.info("Retrieving data for query id %s", query_id)
        header, params, url = self.get_request_url_header_params(query_id)
        status_code, response = self._make_api_call_with_retries("GET", url, header, params)

        processed_response = self._process_response(status_code, response)
        if (query_status := processed_response["status"]) != "success":
            msg = f"Query `{query_id}` must have status `success` to retrieve data; got `{query_status}`."
            if error_message := processed_response.get("message"):
                msg = f"{msg} {error_message}"
            raise RuntimeError(msg)

        # Below fields should always be present in response, but added some safety checks
        data = response.get("data", [])
        if not data:
            self.log.warning("No data found in the API response.")
            return []
        metadata = response.get("resultSetMetaData", {})
        col_names = [row["name"] for row in metadata.get("rowType", [])]
        if not col_names:
            self.log.warning("No column metadata found in the API response.")
            return []

        num_partitions = len(metadata.get("partitionInfo", []))
        if num_partitions > 1:
            self.log.debug("Result data is returned as multiple partitions. Will perform additional queries.")
            url += "?partition="
            for partition_no in range(1, num_partitions):  # First partition was already returned
                self.log.debug("Querying for partition no. %s", partition_no)
                _, response = self._make_api_call_with_retries(
                    "GET", url + str(partition_no), self.get_headers(), params
                )
                data.extend(response.get("data", []))

        return [dict(zip(col_names, row)) for row in data]  # Merged column names with data

    async def get_sql_api_query_status_async(self, query_id: str) -> dict[str, str | list[str]]:
        """
        Based on the query id async HTTP request is made to snowflake SQL API and return response.

        :param query_id: statement handle id for the individual statements.
        """
        self.log.info("Retrieving status for query id %s", query_id)
        header, params, url = self.get_request_url_header_params(query_id)
        status_code, resp = await self._make_api_call_with_retries_async("GET", url, header, params)
        return self._process_response(status_code, resp)

    def _cancel_sql_api_query_execution(self, query_id: str) -> dict[str, str | list[str]]:
        self.log.info("Cancelling query id %s", query_id)
        header, params, url = self.get_request_url_header_params(query_id, "/cancel")
        status_code, resp = self._make_api_call_with_retries("POST", url, header, params)
        return self._process_response(status_code, resp)

    def cancel_queries(self, query_ids: list[str]) -> None:
        for query_id in query_ids:
            self._cancel_sql_api_query_execution(query_id)

    @staticmethod
    def _should_retry_on_error(exception) -> bool:
        """
        Determine if the exception should trigger a retry based on error type and status code.

        Retries on HTTP errors 429 (Too Many Requests), 503 (Service Unavailable),
        and 504 (Gateway Timeout) as recommended by Snowflake error handling docs.
        Retries on connection errors and timeouts.

        :param exception: The exception to check
        :return: True if the request should be retried, False otherwise
        """
        if isinstance(exception, HTTPError):
            return exception.response.status_code in [429, 503, 504]
        if isinstance(exception, ClientResponseError):
            return exception.status in [429, 503, 504]
        if isinstance(
            exception,
            ConnectionError | Timeout | ClientConnectionError | asyncio.TimeoutError,
        ):
            return True
        return False

    @staticmethod
    def _should_raise_for_status(status: int) -> bool:
        # _process_response handles HTTP 422 to provide richer error context.
        # The response payload must be passed through even when the status is 422.
        # See https://docs.snowflake.com/en/developer-guide/sql-api/reference
        return status >= 400 and status != 422

    def _make_api_call_with_retries(
        self, method: str, url: str, headers: dict, params: dict | None = None, json: dict | None = None
    ):
        """
        Make an API call to the Snowflake SQL API with retry logic for specific HTTP errors.

        Error handling implemented based on Snowflake error handling docs:
        https://docs.snowflake.com/en/developer-guide/sql-api/handling-errors

        :param method: The HTTP method to use for the API call.
        :param url: The URL for the API endpoint.
        :param headers: The headers to include in the API call.
        :param params: (Optional) The query parameters to include in the API call.
        :param json: (Optional) The data to include in the API call.
        :return: The response object from the API call.
        """
        if method.upper() not in ("GET", "POST"):
            raise ValueError(f"Unsupported HTTP method: {method}")

        user_kwargs: dict[str, Any] = dict(self.http_request_kwargs or {})
        forbidden: set[str] = self.HTTP_REQUEST_KWARGS_GUARD_KEYS & set(user_kwargs)
        if forbidden:
            raise ValueError(
                f"http_request_kwargs must not override request identity fields: {sorted(forbidden)}"
            )

        with requests.Session() as session:
            for attempt in Retrying(**self.retry_config):  # type: ignore
                with attempt:
                    base_request_kwargs: dict[str, Any] = {
                        "method": method.lower(),
                        "url": url,
                        "headers": headers,
                        "params": params,
                        "json": json,
                    }
                    # Order is important
                    # user first, base second => base wins even if guard misses something
                    request_kwargs: dict[str, Any] = {**user_kwargs, **base_request_kwargs}
                    response = session.request(**request_kwargs)
                    if self._should_raise_for_status(response.status_code):
                        response.raise_for_status()
                    return response.status_code, response.json()

    async def _make_api_call_with_retries_async(self, method, url, headers, params=None):
        """
        Make an API call to the Snowflake SQL API asynchronously with retry logic for specific HTTP errors.

        Error handling implemented based on Snowflake error handling docs:
        https://docs.snowflake.com/en/developer-guide/sql-api/handling-errors

        :param method: The HTTP method to use for the API call. Only GET is supported as  is synchronous.
        :param url: The URL for the API endpoint.
        :param headers: The headers to include in the API call.
        :param params: (Optional) The query parameters to include in the API call.
        :return: The response object from the API call.
        """
        if method.upper() != "GET":
            raise ValueError(f"Unsupported HTTP method: {method}")

        user_session_kwargs: dict[str, Any] = dict(self.aiohttp_session_kwargs or {})
        forbidden = self.AIOHTTP_SESSION_KWARGS_GUARD_KEYS & set(user_session_kwargs)
        if forbidden:
            raise ValueError(
                f"aiohttp_session_kwargs must not override session-owned fields: {sorted(forbidden)}"
            )

        user_request_kwargs: dict[str, Any] = dict(self.aiohttp_request_kwargs or {})
        forbidden = self.AIOHTTP_REQUEST_KWARGS_GUARD_KEYS & set(user_request_kwargs)
        if forbidden:
            raise ValueError(
                f"aiohttp_request_kwargs must not override request identity fields: {sorted(forbidden)}"
            )
        base_session_kwargs: dict[str, Any] = {"headers": headers}
        session_kwargs: dict[str, Any] = {**user_session_kwargs, **base_session_kwargs}
        async with aiohttp.ClientSession(**session_kwargs) as session:
            async for attempt in AsyncRetrying(**self.retry_config):
                with attempt:
                    base_request_kwargs: dict[str, Any] = {
                        "method": method.lower(),
                        "url": url,
                        "params": params,
                    }
                    request_kwargs: dict[str, Any] = {**user_request_kwargs, **base_request_kwargs}
                    async with session.request(**request_kwargs) as response:
                        if self._should_raise_for_status(response.status):
                            response.raise_for_status()
                        # Return status and json content for async processing
                        content = await response.json()
                        return response.status, content
