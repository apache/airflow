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

from airflow.providers.common.compat.sdk import AirflowException


class HttpErrorException(AirflowException):
    """
    Exception raised when a request made by an HTTP hook gets an error status.

    A hook raises it with the message ``"<status>:<reason>"`` and the original ``requests`` or
    ``aiohttp`` error as its ``__cause__``, for when the response itself is needed. A deferrable
    ``HttpOperator`` raises it when the task resumes, with a prefixed message and no ``__cause__``.

    :param message: The error message.
    :param http_status_code: Status of the response. ``None`` when the failure had no response.
    :param retry_after: Seconds the server asked the caller to wait in its ``Retry-After`` header.
        ``None`` when the header is missing or unusable.
    """

    def __init__(
        self, message: str = "", *, http_status_code: int | None = None, retry_after: float | None = None
    ) -> None:
        super().__init__(message)
        self.http_status_code = http_status_code
        self.retry_after = retry_after


class HttpMethodException(AirflowException):
    """Exception raised for invalid HTTP methods in Http hook."""


class HttpSrvLookupException(AirflowException):
    """Exception raised when DNS SRV record resolution fails or is misconfigured in Http hook."""


class RemoteAirflowApiUnavailableException(HttpErrorException):
    """Raised when the REST API of a remote Airflow answers 429 or 5xx; task retries may succeed."""


class RemoteExternalTaskFailedError(AirflowException):
    """Raised when the remote DAG run or task instances a RemoteExternalTaskSensor waits for reach failed_states."""


class RemoteDagRunFailedError(AirflowException):
    """Raised when the remote Dag run a RemoteTriggerDagRunOperator waits for fails or is deleted."""
