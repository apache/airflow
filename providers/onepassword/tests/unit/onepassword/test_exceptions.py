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

from airflow.providers.onepassword.exceptions import (
    OnePasswordError,
    OnePasswordFallThrough,
    OnePasswordLookupError,
    OnePasswordUnavailableError,
)
from airflow.sdk.exceptions import AirflowSecretsBackendAccessDenied


@pytest.mark.parametrize("exc", [OnePasswordError, OnePasswordLookupError, OnePasswordUnavailableError])
def test_errors_are_the_kind_airflow_does_not_swallow(exc):
    # Airflow re-raises this type from a secrets backend and treats any other exception as
    # "not found here", going on to the next backend.
    assert issubclass(exc, OnePasswordError)
    assert issubclass(exc, AirflowSecretsBackendAccessDenied)


def test_fall_through_is_the_kind_airflow_swallows():
    assert not issubclass(OnePasswordFallThrough, AirflowSecretsBackendAccessDenied)
