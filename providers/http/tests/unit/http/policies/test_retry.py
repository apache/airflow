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

from datetime import timedelta

import pytest
import requests
from aiohttp import ClientResponseError, RequestInfo
from multidict import CIMultiDict, CIMultiDictProxy
from yarl import URL

from airflow.models import Connection
from airflow.providers.http.exceptions import HttpErrorException
from airflow.providers.http.operators.http import HttpOperator

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Retry policies need Airflow 3.3+", allow_module_level=True)

# Below the skip: none of these import on an Airflow without retry policies.
import httpx2
import tenacity

from airflow.providers.common.compat.sdk import (
    ChainRetryPolicy,
    ExceptionRetryPolicy,
    RetryAction,
    RetryDecision,
    RetryRule,
)
from airflow.providers.http.policies.retry import HttpStatusRetryPolicy

URL_ = "http://test:8080/v1/test"


def _evaluate(policy: HttpStatusRetryPolicy, exception: BaseException) -> RetryDecision:
    return policy.evaluate(exception, try_number=1, max_tries=4)


def _build_hook_error(status: int, retry_after: float | None = None) -> HttpErrorException:
    return HttpErrorException(f"{status}:reason", http_status_code=status, retry_after=retry_after)


def _build_requests_error(status: int, headers: dict[str, str] | None = None) -> requests.HTTPError:
    response = requests.Response()
    response.status_code = status
    response.headers.update(headers or {})
    return requests.HTTPError(f"{status} error", response=response)


def _build_httpx2_error(status: int, headers: dict[str, str] | None = None) -> httpx2.HTTPStatusError:
    request = httpx2.Request("GET", URL_)
    return httpx2.HTTPStatusError(
        f"{status} error", request=request, response=httpx2.Response(status, headers=headers, request=request)
    )


def _build_aiohttp_error(status: int, headers: dict[str, str] | None = None) -> ClientResponseError:
    return ClientResponseError(
        request_info=RequestInfo(url=URL(URL_), method="GET", headers=CIMultiDictProxy(CIMultiDict())),
        history=(),
        status=status,
        headers=CIMultiDictProxy(CIMultiDict(headers)) if headers is not None else None,
    )


class TestHttpStatusRetryPolicy:
    @pytest.mark.parametrize(
        ("status", "expected"),
        [
            pytest.param(400, RetryAction.FAIL, id="bad-request"),
            pytest.param(401, RetryAction.FAIL, id="unauthorized"),
            pytest.param(404, RetryAction.FAIL, id="not-found"),
            pytest.param(403, RetryAction.FAIL, id="forbidden"),
            pytest.param(408, RetryAction.DEFAULT, id="request-timeout"),
            pytest.param(409, RetryAction.DEFAULT, id="conflict"),
            pytest.param(423, RetryAction.DEFAULT, id="locked"),
            pytest.param(425, RetryAction.DEFAULT, id="too-early"),
            pytest.param(429, RetryAction.DEFAULT, id="too-many-requests-without-retry-after"),
            pytest.param(500, RetryAction.DEFAULT, id="server-error"),
            pytest.param(503, RetryAction.DEFAULT, id="unavailable"),
            pytest.param(302, RetryAction.DEFAULT, id="redirect"),
        ],
    )
    def test_action_follows_the_status(self, status, expected):
        decision = _evaluate(HttpStatusRetryPolicy(), _build_hook_error(status))

        assert decision.action is expected

    @pytest.mark.parametrize(
        ("retry_after", "expected_delay", "expected_reason"),
        [
            pytest.param(
                120.0,
                timedelta(seconds=120),
                "HTTP 429: retrying after the 120 seconds the server asked for",
                id="server-wait",
            ),
            pytest.param(
                0.0,
                timedelta(0),
                "HTTP 429: retrying after the 0 seconds the server asked for",
                id="no-wait",
            ),
            pytest.param(
                1800.0,
                timedelta(minutes=30),
                "HTTP 429: retrying after the 1800 seconds the server asked for",
                id="equal-to-max-retry-after",
            ),
            pytest.param(
                7200.0,
                timedelta(minutes=30),
                "HTTP 429: the server asked for 7200 seconds, retrying after the max_retry_after of 1800",
                id="cut-to-max-retry-after",
            ),
        ],
    )
    def test_rate_limit_waits_as_long_as_the_server_asked(self, retry_after, expected_delay, expected_reason):
        policy = HttpStatusRetryPolicy(max_retry_after=timedelta(minutes=30))

        decision = _evaluate(policy, _build_hook_error(429, retry_after))

        assert decision.action is RetryAction.RETRY
        assert decision.retry_delay == expected_delay
        assert decision.reason == expected_reason

    @pytest.mark.parametrize("status", [403, 413, 503])
    def test_retry_after_is_followed_on_any_error_status(self, status):
        decision = _evaluate(HttpStatusRetryPolicy(), _build_hook_error(status, 60.0))

        assert decision.action is RetryAction.RETRY
        assert decision.retry_delay == timedelta(seconds=60)

    def test_redirect_with_retry_after_gets_no_decision(self):
        assert _evaluate(HttpStatusRetryPolicy(), _build_hook_error(302, 60.0)) == RetryDecision.default()

    @pytest.mark.parametrize(
        "make_error",
        [
            pytest.param(_build_requests_error, id="requests"),
            pytest.param(_build_httpx2_error, id="httpx2"),
            pytest.param(_build_aiohttp_error, id="aiohttp"),
        ],
    )
    def test_status_and_retry_after_are_read_from_client_library_errors(self, make_error):
        policy = HttpStatusRetryPolicy()

        assert _evaluate(policy, make_error(404)).action is RetryAction.FAIL
        assert _evaluate(policy, make_error(429, {"Retry-After": "120"})).retry_delay == timedelta(
            seconds=120
        )

    @pytest.mark.parametrize(
        "exception",
        [
            pytest.param(ValueError("boom"), id="unrelated"),
            pytest.param(requests.ConnectionError("refused"), id="no-response"),
            pytest.param(requests.HTTPError("no response"), id="http-error-without-a-response"),
            pytest.param(HttpErrorException("boom"), id="hook-error-without-a-status"),
        ],
    )
    def test_failure_without_a_status_is_left_to_the_next_policy(self, exception):
        assert _evaluate(HttpStatusRetryPolicy(), exception) == RetryDecision.default()

    def test_chain_asks_the_next_policy_about_a_failure_it_leaves_alone(self):
        chain = ChainRetryPolicy(
            [
                HttpStatusRetryPolicy(),
                ExceptionRetryPolicy(
                    rules=[RetryRule(exception=requests.Timeout, retry_delay=timedelta(seconds=10))]
                ),
            ]
        )

        decision = chain.evaluate(requests.Timeout("timed out"), try_number=1, max_tries=4)

        assert (decision.action, decision.retry_delay) == (RetryAction.RETRY, timedelta(seconds=10))

    @pytest.mark.parametrize(
        ("retry_args", "expected_error"),
        [
            pytest.param(None, HttpErrorException, id="plain"),
            pytest.param(
                {"stop": tenacity.stop_after_attempt(2), "wait": tenacity.wait_none()},
                tenacity.RetryError,
                id="retry-args-without-reraise",
            ),
        ],
    )
    def test_decides_on_the_error_http_operator_raises(
        self, requests_mock, create_connection_without_db, retry_args, expected_error
    ):
        create_connection_without_db(Connection(conn_id="http_default", conn_type="http", host="test:8080/"))
        requests_mock.get(URL_, status_code=429, reason="Too Many Requests", headers={"Retry-After": "7"})
        operator = HttpOperator(task_id="get", method="GET", endpoint="v1/test", retry_args=retry_args)

        with pytest.raises(expected_error) as exc_info:
            operator.execute(context={})

        assert _evaluate(HttpStatusRetryPolicy(), exc_info.value).retry_delay == timedelta(seconds=7)
