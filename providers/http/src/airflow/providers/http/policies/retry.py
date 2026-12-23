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
A retry policy that decides from the status of a failed HTTP request.

Requires Airflow 3.3+, where retry policies were added.
"""

from __future__ import annotations

import contextlib
from datetime import timedelta
from http import HTTPStatus
from typing import TYPE_CHECKING

import requests
import tenacity
from aiohttp import ClientResponseError

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.http.exceptions import HttpErrorException
from airflow.providers.http.hooks.http import _parse_retry_after

try:
    from airflow.sdk.definitions.retry_policy import RetryDecision, RetryPolicy
except ImportError:
    raise AirflowOptionalProviderFeatureException(
        "HttpStatusRetryPolicy requires Airflow 3.3+, which added retry policies."
    ) from None

if TYPE_CHECKING:
    from airflow.sdk.definitions.context import Context

# Errors that keep the response they failed on. httpx2 comes with the Task SDK and is not a
# dependency of this provider, so its error is read only where it is installed.
_RESPONSE_ERRORS: tuple[type[Exception], ...] = (requests.HTTPError,)
with contextlib.suppress(ImportError):
    from httpx2 import HTTPStatusError

    _RESPONSE_ERRORS += (HTTPStatusError,)

# A 4xx that can succeed on a retry of the same request. 409 and 423 do so only on some services
# (an operation still in progress, not a resource that already exists), and the status cannot
# tell the two apart, so they are left to the task's retries instead of failing the task.
_TRANSIENT_CLIENT_ERRORS = frozenset(
    {
        HTTPStatus.REQUEST_TIMEOUT,
        HTTPStatus.CONFLICT,
        HTTPStatus.LOCKED,
        HTTPStatus.TOO_EARLY,
        HTTPStatus.TOO_MANY_REQUESTS,
    }
)


def _get_status_and_retry_after(exception: BaseException) -> tuple[int | None, float | None]:
    # HttpHook.run_with_advanced_retry raises this when retry_args has no reraise=True.
    if isinstance(exception, tenacity.RetryError) and exception.last_attempt.failed:
        exception = exception.last_attempt.exception() or exception
    if isinstance(exception, HttpErrorException):
        return exception.http_status_code, exception.retry_after
    if isinstance(exception, ClientResponseError):
        headers = exception.headers
        return exception.status, _parse_retry_after(headers.get("Retry-After") if headers else None)
    if isinstance(exception, _RESPONSE_ERRORS):
        # requests.HTTPError can be raised without a response.
        response = getattr(exception, "response", None)
        if response is not None:
            return response.status_code, _parse_retry_after(response.headers.get("Retry-After"))
    return None, None


class HttpStatusRetryPolicy(RetryPolicy):
    """
    Decide the retry of a failed HTTP request from the status of its response.

    The policy decides in two cases and leaves every other failure alone:

    * An error response with a ``Retry-After`` header, whatever its status: retry after the wait
      the server asked for, cut to ``max_retry_after``.
    * Without that header, a ``4xx`` other than ``408``, ``409``, ``423``, ``425`` and ``429``:
      fail the task, because the same request would be refused again.

    For everything else it makes no decision: a ``5xx`` or one of those five statuses without a
    usable header, and a failure with no response. The task's own ``retries`` and ``retry_delay``
    then apply, or the next policy in a ``ChainRetryPolicy`` is asked.

    A retry still counts against the task's ``retries``.

    The status is read from the :class:`~airflow.providers.http.exceptions.HttpErrorException`
    that the HTTP hooks and ``HttpOperator`` raise, and from ``requests.HTTPError``,
    ``httpx2.HTTPStatusError`` and ``aiohttp.ClientResponseError`` raised from a ``@task``.

    :param max_retry_after: The longest wait a ``Retry-After`` header can ask for. A longer one is
        cut to this, so that retry comes back earlier than the server asked.
    """

    def __init__(self, *, max_retry_after: timedelta = timedelta(hours=1)) -> None:
        self.max_retry_after = max_retry_after

    def evaluate(
        self,
        exception: BaseException,
        try_number: int,
        max_tries: int,
        context: Context | None = None,
    ) -> RetryDecision:
        status, retry_after = _get_status_and_retry_after(exception)
        if status is None or status < HTTPStatus.BAD_REQUEST:
            return RetryDecision.default()
        if retry_after is not None:
            wait = min(retry_after, self.max_retry_after.total_seconds())
            if wait < retry_after:
                reason = (
                    f"HTTP {status}: the server asked for {retry_after:g} seconds, "
                    f"retrying after the max_retry_after of {wait:g}"
                )
            else:
                reason = f"HTTP {status}: retrying after the {wait:g} seconds the server asked for"
            return RetryDecision.retry(delay=timedelta(seconds=wait), reason=reason)
        if status < HTTPStatus.INTERNAL_SERVER_ERROR and status not in _TRANSIENT_CLIENT_ERRORS:
            return RetryDecision.fail(reason=f"HTTP {status}: the same request would be refused again")
        return RetryDecision.default()
