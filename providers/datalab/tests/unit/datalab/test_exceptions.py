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

import pytest

from airflow.providers.common.compat.sdk import AirflowFailException
from airflow.providers.datalab.exceptions import (
    DatalabConnectionError,
    DatalabProviderError,
    DatalabRequestFailedError,
    DatalabResultNotFoundError,
    DatalabWaitTimeoutError,
)


@pytest.mark.parametrize(
    "exc",
    [DatalabConnectionError, DatalabRequestFailedError, DatalabResultNotFoundError, DatalabWaitTimeoutError],
)
def test_provider_errors_share_a_base(exc):
    assert issubclass(exc, DatalabProviderError)


@pytest.mark.parametrize("exc", [DatalabRequestFailedError, DatalabResultNotFoundError])
def test_errors_a_retry_would_pay_for_fail_the_task_without_retries(exc):
    # A retry would submit the document again and be billed again.
    assert issubclass(exc, AirflowFailException)


@pytest.mark.parametrize("exc", [DatalabProviderError, DatalabConnectionError, DatalabWaitTimeoutError])
def test_other_errors_are_not_airflow_exceptions(exc):
    assert not any(base.__name__ == "AirflowException" for base in exc.__mro__)
