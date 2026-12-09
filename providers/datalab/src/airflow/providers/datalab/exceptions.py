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
"""Exceptions raised by the Datalab provider."""

from __future__ import annotations

from airflow.providers.common.compat.sdk import AirflowFailException


class DatalabProviderError(Exception):
    """
    Base class for errors raised by the Datalab provider itself.

    Errors from the Datalab API keep the Datalab SDK's own exception types
    (``datalab_sdk.DatalabError`` and its subclasses).
    """


class DatalabConnectionError(DatalabProviderError):
    """A ``datalab`` connection is misconfigured, for example it has no API key."""


class DatalabRequestFailedError(DatalabProviderError, AirflowFailException):
    """Datalab finished the job, but it didn't succeed. The task fails without using its retries."""


class DatalabResultNotFoundError(DatalabProviderError, AirflowFailException):
    """
    Datalab answered 404 while the task waited for a job. The task fails without using its retries.

    The result may have expired or been deleted, or the ID may belong to another team.
    """


class DatalabWaitTimeoutError(DatalabProviderError, TimeoutError):
    """A Datalab job was still running after ``wait_timeout``. The task's retries apply."""
