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
"""
This module contains AWS Athena hook.

.. spelling:word-list::

    PageIterator
"""

from __future__ import annotations

from collections.abc import Collection, Iterator
from contextlib import closing, contextmanager
from typing import TYPE_CHECKING, Any

from airflow.providers.amazon.aws.exceptions import AthenaQueryNotSucceededError, WaiterTerminalFailure
from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.utils.waiter_with_logging import wait
from airflow.providers.common.compat.sdk import AirflowException, AirflowOptionalProviderFeatureException
from airflow.providers.common.sql.hooks.lineage import send_sql_hook_lineage

if TYPE_CHECKING:
    import pyarrow as pa
    from botocore.paginate import PageIterator

MULTI_LINE_QUERY_LOG_PREFIX = "\n\t\t"
ARROW_STREAM_CONTENT_TYPE = "application/vnd.apache.arrow.stream"
_ATHENA_MODEL_UPGRADE_GUIDANCE = (
    "Run pip install --upgrade 'boto3>=1.44.17' 'botocore>=1.44.17' in the worker environment "
    "to upgrade to an SDK with a compatible Athena model."
)


def query_params_to_string(params: dict[str, str | Collection[str]]) -> str:
    result = ""
    for key, original_value in params.items():
        value: str | Collection[str]
        if key == "QueryString":
            value = (
                MULTI_LINE_QUERY_LOG_PREFIX
                + str(original_value).replace("\n", MULTI_LINE_QUERY_LOG_PREFIX).rstrip()
            )
        else:
            value = original_value
        result += f"\t{key}: {value}\n"
    return result.rstrip()


class AthenaHook(AwsBaseHook):
    """
    Interact with Amazon Athena.

    Provide thick wrapper around
    :external+boto3:py:class:`boto3.client("athena") <Athena.Client>`.

    :param log_query: Whether to log athena query and other execution params
        when it's executed. Defaults to *True*.

    Additional arguments (such as ``aws_conn_id``) may be specified and
    are passed down to the underlying AwsBaseHook.

    .. seealso::
        - :class:`airflow.providers.amazon.aws.hooks.base_aws.AwsBaseHook`
    """

    INTERMEDIATE_STATES = (
        "QUEUED",
        "RUNNING",
    )
    FAILURE_STATES = (
        "FAILED",
        "CANCELLED",
    )
    SUCCESS_STATES = ("SUCCEEDED",)
    TERMINAL_STATES = (
        "SUCCEEDED",
        "FAILED",
        "CANCELLED",
    )

    SPARK_INTERMEDIATE_STATES = (
        "CREATING",
        "CREATED",
        "QUEUED",
        "RUNNING",
        "CANCELING",
    )
    SPARK_FAILURE_STATES = (
        "FAILED",
        "CANCELED",
    )
    SPARK_SUCCESS_STATES = ("COMPLETED",)
    SPARK_TERMINAL_STATES = SPARK_SUCCESS_STATES + SPARK_FAILURE_STATES

    def __init__(self, *args: Any, log_query: bool = True, **kwargs: Any) -> None:
        super().__init__(client_type="athena", *args, **kwargs)  # type: ignore
        self.log_query = log_query
        self.__query_results: dict[str, Any] = {}

    def run_query(
        self,
        query: str,
        query_context: dict[str, str],
        result_configuration: dict[str, Any] | None = None,
        client_request_token: str | None = None,
        workgroup: str = "primary",
        engine_version: str | None = None,
    ) -> str:
        """
        Run a query on Athena with provided config.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.start_query_execution`

        :param query: Query to run.
        :param query_context: Context in which query need to be run.
        :param result_configuration: Dict with path to store results in and
            config related to encryption. Leave it unset for a workgroup with
            managed query results, which keeps the results in Athena.
        :param client_request_token: Unique token created by user to avoid
            multiple executions of same query.
        :param workgroup: Athena workgroup name, when not specified, will be ``'primary'``.
        :param engine_version: Athena engine version to run this query on, instead of the
            engine version of the workgroup, for example ``DuckDB``. ``AUTO`` is not supported,
            and a workgroup that enforces its configuration rejects any engine version other
            than its own. Leading and trailing whitespace is stripped. Pass ``None`` to use the
            workgroup's engine version. An override requires a loaded Athena model that supports
            ``EngineVersion`` in ``StartQueryExecution``.
        :return: Submitted query execution ID.
        :raises TypeError: If ``engine_version`` is neither a string nor ``None``.
        :raises ValueError: If ``engine_version`` is blank.
        :raises RuntimeError: If the loaded Athena model lacks override support.
        """
        params = {
            "QueryString": query,
            "QueryExecutionContext": query_context,
            "WorkGroup": workgroup,
        }
        if result_configuration:
            params["ResultConfiguration"] = result_configuration
        if client_request_token:
            params["ClientRequestToken"] = client_request_token
        if engine_version is not None:
            if not isinstance(engine_version, str):
                raise TypeError("engine_version must be a string or None for the workgroup default.")
            engine_version = engine_version.strip()
            if not engine_version:
                raise ValueError("engine_version cannot be blank. Use None for the workgroup default.")

        client = self.get_conn()
        if engine_version is not None:
            operation = client.meta.service_model.operation_model("StartQueryExecution")
            if "EngineVersion" not in operation.input_shape.members:
                raise RuntimeError(
                    "The loaded Athena model does not support EngineVersion in StartQueryExecution. "
                    + _ATHENA_MODEL_UPGRADE_GUIDANCE
                )
            params["EngineVersion"] = engine_version
        if self.log_query:
            self.log.info("Running Query with params:\n%s", query_params_to_string(params))
        response = client.start_query_execution(**params)
        query_execution_id = response["QueryExecutionId"]
        self.log.info("Query execution id: %s", query_execution_id)
        send_sql_hook_lineage(
            context=self,
            sql=query,
            job_id=query_execution_id,
        )
        return query_execution_id

    def get_query_info(self, query_execution_id: str, use_cache: bool = False) -> dict:
        """
        Get information about a single execution of a query.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_query_execution`

        :param query_execution_id: Id of submitted athena query
        :param use_cache: If True, use execution information cache
        """
        if use_cache and query_execution_id in self.__query_results:
            return self.__query_results[query_execution_id]
        response = self.get_conn().get_query_execution(QueryExecutionId=query_execution_id)
        if use_cache:
            self.__query_results[query_execution_id] = response
        return response

    def check_query_status(self, query_execution_id: str, use_cache: bool = False) -> str | None:
        """
        Fetch the state of a submitted query.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_query_execution`

        :param query_execution_id: Id of submitted athena query
        :return: One of valid query states, or *None* if the response is
            malformed.
        """
        response = self.get_query_info(query_execution_id=query_execution_id, use_cache=use_cache)
        state = None
        try:
            state = response["QueryExecution"]["Status"]["State"]
        except Exception as e:
            # The error is being absorbed here and is being handled by the caller.
            # The error is being absorbed to implement retries.
            self.log.exception(
                "Exception while getting query state. Query execution id: %s, Exception: %s",
                query_execution_id,
                e,
            )
        return state

    def get_state_change_reason(self, query_execution_id: str, use_cache: bool = False) -> str | None:
        """
        Fetch the reason for a state change (e.g. error message). Returns None or reason string.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_query_execution`

        :param query_execution_id: Id of submitted athena query
        """
        response = self.get_query_info(query_execution_id=query_execution_id, use_cache=use_cache)
        reason = None
        try:
            reason = response["QueryExecution"]["Status"]["StateChangeReason"]
        except Exception as e:
            # The error is being absorbed here and is being handled by the caller.
            # The error is being absorbed to implement retries.
            self.log.exception(
                "Exception while getting query state change reason. Query execution id: %s, Exception: %s",
                query_execution_id,
                e,
            )
        return reason

    def get_query_results(
        self, query_execution_id: str, next_token_id: str | None = None, max_results: int = 1000
    ) -> dict | None:
        """
        Fetch submitted query results.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_query_results`

        :param query_execution_id: Id of submitted athena query
        :param next_token_id:  The token that specifies where to start pagination.
        :param max_results: The maximum number of results (rows) to return in this request.
        :return: *None* if the query is in intermediate, failed, or cancelled
            state. Otherwise a dict of query outputs.
        """
        query_state = self.check_query_status(query_execution_id)
        if query_state is None:
            self.log.error("Invalid Query state. Query execution id: %s", query_execution_id)
            return None
        if query_state in self.INTERMEDIATE_STATES or query_state in self.FAILURE_STATES:
            self.log.error(
                'Query is in "%s" state. Cannot fetch results. Query execution id: %s',
                query_state,
                query_execution_id,
            )
            return None
        result_params = {"QueryExecutionId": query_execution_id, "MaxResults": max_results}
        if next_token_id:
            result_params["NextToken"] = next_token_id
        return self.get_conn().get_query_results(**result_params)

    def get_query_results_paginator(
        self,
        query_execution_id: str,
        max_items: int | None = None,
        page_size: int | None = None,
        starting_token: str | None = None,
    ) -> PageIterator | None:
        """
        Fetch submitted Athena query results.

        .. seealso::
            - :external+boto3:py:class:`Athena.Paginator.GetQueryResults`

        :param query_execution_id: Id of submitted athena query
        :param max_items: The total number of items to return.
        :param page_size: The size of each page.
        :param starting_token: A token to specify where to start paginating.
        :return: *None* if the query is in intermediate, failed, or cancelled
            state. Otherwise a paginator to iterate through pages of results.

        Call :meth`.build_full_result()` on the returned paginator to get all
        results at once.
        """
        query_state = self.check_query_status(query_execution_id)
        if query_state is None:
            self.log.error("Invalid Query state (null). Query execution id: %s", query_execution_id)
            return None
        if query_state in self.INTERMEDIATE_STATES or query_state in self.FAILURE_STATES:
            self.log.error(
                'Query is in "%s" state. Cannot fetch results, Query execution id: %s',
                query_state,
                query_execution_id,
            )
            return None
        result_params = {
            "QueryExecutionId": query_execution_id,
            "PaginationConfig": {
                "MaxItems": max_items,
                "PageSize": page_size,
                "StartingToken": starting_token,
            },
        }
        paginator = self.get_conn().get_paginator("get_query_results")
        return paginator.paginate(**result_params)

    def get_query_results_arrow(self, query_execution_id: str) -> pa.Table:
        """
        Fetch the results of a succeeded query as an Apache Arrow table.

        Reads the whole result into memory. For a result that may not fit, use
        :meth:`get_query_results_arrow_reader`, which reads one record batch at a time.
        Athena returns results as Apache Arrow only for queries that run on DuckDB in a
        workgroup that uses managed query results. Requires ``pyarrow``, which the ``parquet``
        extra of this provider installs, a loaded Athena model that includes
        ``GetQueryResultStream``, and the ``athena:GetQueryExecution`` and ``athena:GetQueryResultStream``
        permissions.

        :param query_execution_id: Id of submitted athena query
        :return: The query results.
        :raises ValueError: If Athena returns the results in another format than an Arrow
            IPC stream. Use :meth:`get_query_results` for those queries.
        :raises botocore.exceptions.ClientError: If Athena rejects the call.
        :raises botocore.exceptions.IncompleteReadError: If botocore detects a short response
            using ``Content-Length``.
        :raises OSError: If PyArrow detects a short record batch body while reading the stream.
        :raises AthenaQueryNotSucceededError: If the query is not in the ``SUCCEEDED`` state. Its
            ``state`` and ``reason`` attributes say why.
        :raises RuntimeError: If the loaded Athena model lacks ``GetQueryResultStream``.
        """
        with self.get_query_results_arrow_reader(query_execution_id) as reader:
            return reader.read_all()

    @contextmanager
    def get_query_results_arrow_reader(self, query_execution_id: str) -> Iterator[pa.RecordBatchReader]:
        """
        Open a context manager for the Apache Arrow record batches of a succeeded query.

        Reads the Arrow IPC stream that ``GetQueryResultStream`` returns one record batch at a
        time, so the whole result does not have to fit in memory. Exiting the context closes the
        response, including when the caller stops reading early. Athena returns results as Apache
        Arrow for queries that run on DuckDB in a workgroup that uses managed query results.
        Requires ``pyarrow``, which the ``parquet`` extra of this provider installs,
        a loaded Athena model that includes ``GetQueryResultStream``, and the
        ``athena:GetQueryExecution`` and ``athena:GetQueryResultStream`` permissions.

        :param query_execution_id: Id of submitted athena query
        :yield: A reader of the query results.
        :raises ValueError: If Athena returns the results in another format than an Arrow
            IPC stream. Use :meth:`get_query_results` for those queries.
        :raises botocore.exceptions.ClientError: If Athena rejects the call.
        :raises botocore.exceptions.IncompleteReadError: While reading batches if botocore
            detects a short response using ``Content-Length``.
        :raises OSError: While reading batches if PyArrow detects a short record batch body.
        :raises AthenaQueryNotSucceededError: If the query is not in the ``SUCCEEDED`` state. Its
            ``state`` and ``reason`` attributes say why.
        :raises RuntimeError: If the loaded Athena model lacks ``GetQueryResultStream``.
        """
        try:
            from pyarrow import ipc
        except ImportError as e:
            raise AirflowOptionalProviderFeatureException(
                "pyarrow is required to read Athena query results as Apache Arrow. "
                "Install it with: pip install 'apache-airflow-providers-amazon[parquet]'"
            ) from e
        client = self.get_conn()
        if "GetQueryResultStream" not in client.meta.service_model.operation_names:
            raise RuntimeError(
                "The loaded Athena model does not support GetQueryResultStream. "
                + _ATHENA_MODEL_UPGRADE_GUIDANCE
            )

        status = self.get_query_info(query_execution_id).get("QueryExecution", {}).get("Status", {})
        query_state = status.get("State")
        if query_state not in self.SUCCESS_STATES:
            reason = status.get("StateChangeReason")
            raise AthenaQueryNotSucceededError(
                f"Cannot read the results of query execution ID {query_execution_id} as Apache Arrow: "
                f"the query is in state {query_state}, not SUCCEEDED."
                + (f" Reason: {reason}" if reason else ""),
                query_execution_id,
                query_state,
                reason,
            )
        response = client.get_query_result_stream(QueryExecutionId=query_execution_id)
        with closing(response["Body"]) as body:
            content_type = response.get("ContentType")
            if content_type != ARROW_STREAM_CONTENT_TYPE:
                raise ValueError(
                    f"Athena returned the results of query execution ID {query_execution_id} with "
                    f"content type {content_type!r}, not as an Arrow IPC stream. "
                    "Read them with get_query_results instead."
                )
            with ipc.open_stream(body) as reader:
                yield reader

    def poll_query_status(
        self, query_execution_id: str, max_polling_attempts: int | None = None, sleep_time: int | None = None
    ) -> str | None:
        """
        Poll the state of a submitted query until it reaches final state.

        :param query_execution_id: ID of submitted athena query
        :param max_polling_attempts: Number of times to poll for query state before function exits
        :param sleep_time: Time (in seconds) to wait between two consecutive query status checks.
        :return: One of the final states
        """
        try:
            wait(
                waiter=self.get_waiter("query_complete"),
                waiter_delay=30 if sleep_time is None else sleep_time,
                waiter_max_attempts=max_polling_attempts or 120,
                args={"QueryExecutionId": query_execution_id},
                failure_message=f"Error while waiting for query {query_execution_id} to complete",
                status_message=f"Query execution id: {query_execution_id}, "
                f"Query is still in non-terminal state",
                status_args=["QueryExecution.Status.State"],
            )
        except AirflowException as error:
            # this function does not raise errors to keep previous behavior.
            self.log.warning(
                "AirflowException while polling query status. Query execution id: %s, Exception: %s",
                query_execution_id,
                error,
            )
        except Exception as e:
            self.log.warning(
                "Unexpected exception while polling query status. Query execution id: %s, Exception: %s",
                query_execution_id,
                e,
            )
        return self.check_query_status(query_execution_id)

    def get_output_location(self, query_execution_id: str) -> str | None:
        """
        Get the output location of the query results in S3 URI format.

        Returns None when the workgroup has managed query results enabled, since Athena
        stores those results itself instead of in S3.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_query_execution`

        :param query_execution_id: Id of submitted athena query
        """
        if not query_execution_id:
            raise ValueError(f"Invalid Query execution id. Query execution id: {query_execution_id}")

        if not (response := self.get_query_info(query_execution_id=query_execution_id, use_cache=True)):
            raise ValueError(f"Unable to get query information for execution id: {query_execution_id}")

        try:
            query_execution = response["QueryExecution"]
            if query_execution.get("ManagedQueryResultsConfiguration", {}).get("Enabled"):
                return None
            return query_execution["ResultConfiguration"]["OutputLocation"]
        except KeyError:
            self.log.error("Error retrieving OutputLocation. Query execution id: %s", query_execution_id)
            raise

    def stop_query(self, query_execution_id: str) -> dict:
        """
        Cancel the submitted query.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.stop_query_execution`

        :param query_execution_id: Id of submitted athena query
        """
        self.log.info("Stopping Query with executionId - %s", query_execution_id)
        return self.get_conn().stop_query_execution(QueryExecutionId=query_execution_id)

    def _get_spark_calculation_status(self, response: dict[str, Any] | None) -> dict[str, Any]:
        return (response or {}).get("Status") or {}

    def start_spark_calculation(
        self,
        *,
        session_id: str,
        code_block: str,
        description: str | None = None,
        client_request_token: str | None = None,
    ) -> str:
        """
        Start an Athena Spark calculation execution.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.start_calculation_execution`

        :param session_id: The Athena session ID.
        :param code_block: Spark code to execute, typically notebook-like code.
        :param description: Optional description of the calculation. Defaults to None.
        :param client_request_token: Optional idempotency token. Defaults to None.
        :return: CalculationExecutionId
        """
        params: dict[str, Any] = {
            "SessionId": session_id,
            "CodeBlock": code_block,
        }
        if description:
            params["Description"] = description

        if client_request_token:
            params["ClientRequestToken"] = client_request_token

        if self.log_query:
            self.log.info("Starting CalculationExecution with params:\n%s", query_params_to_string(params))

        response = self.get_conn().start_calculation_execution(**params)
        calculation_execution_id = response["CalculationExecutionId"]
        self.log.info("Calculation execution id: %s", calculation_execution_id)
        return calculation_execution_id

    def get_spark_calculation_info(
        self,
        calculation_execution_id: str,
        use_cache: bool = False,
    ) -> dict[str, Any]:
        """
        Get information about a single Athena Spark calculation execution.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_calculation_execution`

        :param calculation_execution_id: CalculationExecutionId returned by start_spark_calculation.
        :param use_cache: If True, use execution information cache. Defaults to False.
        :return: Calculation execution response.
        """
        cache_key = f"calculation:{calculation_execution_id}"
        if use_cache and cache_key in self.__query_results:
            return self.__query_results[cache_key]

        response = self.get_conn().get_calculation_execution(
            CalculationExecutionId=calculation_execution_id,
        )

        if use_cache:
            self.__query_results[cache_key] = response
        return response

    def check_spark_calculation_status(
        self,
        calculation_execution_id: str,
        use_cache: bool = False,
    ) -> str | None:
        """
        Fetch the state of a submitted Athena Spark calculation execution.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_calculation_execution`

        :param calculation_execution_id: CalculationExecutionId returned by start_spark_calculation.
        :param use_cache: If True, use execution information cache. Defaults to False.
        :return: One of valid calculation states, or *None* if the response is malformed.
        """
        response = self.get_spark_calculation_info(
            calculation_execution_id=calculation_execution_id,
            use_cache=use_cache,
        )

        status = self._get_spark_calculation_status(response)
        state = status.get("State")

        if state is None:
            self.log.error("Could not parse status for calculation %s", calculation_execution_id)

        return state

    def get_spark_calculation_state_change_reason(
        self,
        calculation_execution_id: str,
        use_cache: bool = False,
    ) -> str | None:
        """
        Fetch the reason for an Athena Spark calculation state change, such as an error message.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.get_calculation_execution`

        :param calculation_execution_id: CalculationExecutionId returned by start_spark_calculation.
        :param use_cache: If True, use execution information cache. Defaults to False.
        :return: State change reason string, or None.
        """
        response = self.get_spark_calculation_info(
            calculation_execution_id=calculation_execution_id,
            use_cache=use_cache,
        )
        return self._get_spark_calculation_status(response).get("StateChangeReason")

    def poll_spark_calculation_status(
        self,
        calculation_execution_id: str,
        waiter_delay: int = 30,
        waiter_max_attempts: int = 120,
    ) -> str | None:
        """
        Poll an Athena Spark calculation until it reaches a terminal state.

        :param calculation_execution_id: ID of the submitted calculation.
        :param waiter_delay: Seconds to wait between status checks. Defaults to 30.
        :param waiter_max_attempts: Maximum number of status checks. Defaults to 120.
        :return: The latest calculation state, or ``None`` if the response is malformed.
        """
        try:
            wait(
                waiter=self.get_waiter("calculation_complete"),
                waiter_delay=waiter_delay,
                waiter_max_attempts=waiter_max_attempts,
                args={"CalculationExecutionId": calculation_execution_id},
                failure_message=(
                    f"Error while waiting for calculation {calculation_execution_id} to complete"
                ),
                status_message=(
                    f"Calculation execution ID {calculation_execution_id} is still in a non-terminal state"
                ),
                status_args=["Status.State"],
            )

        except WaiterTerminalFailure as error:
            return self._get_spark_calculation_status(error.last_response).get("State")

        return self.check_spark_calculation_status(calculation_execution_id)

    def stop_spark_calculation(self, calculation_execution_id: str) -> dict[str, Any]:
        """
        Cancel the submitted Athena Spark calculation execution.

        .. seealso::
            - :external+boto3:py:meth:`Athena.Client.stop_calculation_execution`

        :param calculation_execution_id: CalculationExecutionId returned by start_spark_calculation.
        :return: Response from stop_calculation_execution.
        """
        self.log.info("Stopping CalculationExecution with id - %s", calculation_execution_id)
        return self.get_conn().stop_calculation_execution(
            CalculationExecutionId=calculation_execution_id,
        )
