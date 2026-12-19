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

from airflowctl.ctl.utils.login import resolve_endpoint
from airflowctl.exceptions import AirflowCtlLoginException


def test_resolve_endpoint():
    assert (
        resolve_endpoint("https://airflow.example.com/prefix", "/prefix/auth/token/cli")
        == "https://airflow.example.com/prefix/auth/token/cli"
    )


@pytest.mark.parametrize(
    "endpoint",
    [
        pytest.param("https://evil.example.com/auth/token/cli", id="other-host"),
        pytest.param("http://airflow.example.com/auth/token/cli", id="other-scheme"),
    ],
)
def test_resolve_endpoint_rejects_other_origin(endpoint):
    with pytest.raises(AirflowCtlLoginException, match="is not an endpoint of") as exc_info:
        resolve_endpoint("https://airflow.example.com", endpoint)

    assert type(exc_info.value) is AirflowCtlLoginException
