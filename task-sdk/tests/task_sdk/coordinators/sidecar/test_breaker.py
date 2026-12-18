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

import pytest

from airflow.sdk.coordinators._sidecar.breaker import CircuitBreaker

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


def _record(breaker: CircuitBreaker, outcomes: str) -> None:
    """Record ``outcomes``, where ``x`` is a failure and ``o`` a success."""
    for outcome in outcomes:
        if outcome == "x":
            breaker.record_failure()
        else:
            breaker.record_success()


@pytest.mark.parametrize(
    ("outcomes", "is_open"),
    [
        pytest.param("", False, id="new"),
        pytest.param("xx", False, id="below-max"),
        pytest.param("xxx", True, id="max-in-a-row"),
        pytest.param("xxoxx", False, id="reset-by-a-success"),
        pytest.param("xxxo", True, id="stays-open-after-a-success"),
    ],
)
def test_opens_after_max_failures_in_a_row(outcomes, is_open):
    breaker = CircuitBreaker(max_failures=3)

    _record(breaker, outcomes)

    assert breaker.is_open is is_open


@pytest.mark.parametrize("max_failures", [0, -1])
def test_needs_at_least_one_failure_to_open(max_failures):
    with pytest.raises(ValueError, match=f"max_failures must be at least 1, not {max_failures}"):
        CircuitBreaker(max_failures=max_failures)
