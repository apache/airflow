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

import json
import ssl
from dataclasses import dataclass
from datetime import UTC, datetime
from http import HTTPStatus
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest
from aiohttp import (
    ClientConnectionError,
    ClientConnectorCertificateError,
    ClientConnectorError,
    ClientConnectorSSLError,
    ClientResponseError,
    ConnectionTimeoutError,
    RequestInfo,
    ServerDisconnectedError,
    ServerFingerprintMismatch,
    SocketTimeoutError,
)
from aiohttp.client_reqrep import ConnectionKey
from fastapi import Request

from airflow.providers.common.compat.sdk import TaskInstanceKey
from airflow.providers.edge3.cli.api_client import (
    _make_generic_request,
    get_client_timeout,
    is_recoverable_error,
    jobs_fetch,
    jobs_hand_back,
    jobs_set_state,
    jwt_generator,
    logs_logfile_path,
    logs_push,
    worker_register,
    worker_set_state,
)
from airflow.providers.edge3.models.edge_worker import EdgeWorkerState
from airflow.providers.edge3.worker_api import auth
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.aiohttp import MockAiohttpClientResponse
from tests_common.test_utils.config import conf_vars

pytestmark = [pytest.mark.asyncio]

MOCK_ENDPOINT = "https://mock-api-test-endpoint"
MOCK_OK_PAYLOAD = {"test": "ok"}
MOCK_KEY = TaskInstanceKey("dag", "task", "run", 1, -1)
MOCK_CONNECTION_KEY = ConnectionKey("localhost", 443, True, True, None, None, None)


def _build_http_error(status):
    return ClientResponseError(
        request_info=Mock(spec=RequestInfo, real_url="url"), history=(), status=status, headers={}
    )


@pytest.fixture(autouse=True)
def _reset_client_timeout():
    get_client_timeout.cache_clear()
    yield
    get_client_timeout.cache_clear()


@pytest.mark.parametrize(
    ("error", "recoverable"),
    [
        (ClientConnectionError("connection lost"), True),
        (TimeoutError(), True),
        (ConnectionTimeoutError(), True),
        (ClientConnectorCertificateError(MOCK_CONNECTION_KEY, ssl.CertificateError()), False),
        (ClientConnectorSSLError(MOCK_CONNECTION_KEY, ssl.SSLError()), False),
        (ServerFingerprintMismatch(b"expected", b"received", "localhost", 443), False),
        (ValueError("invalid payload"), False),
        (RuntimeError("unexpected error"), False),
    ],
)
async def test_is_recoverable_error(error, recoverable):
    assert is_recoverable_error(error) is recoverable


@pytest.mark.parametrize(
    ("status", "recoverable"),
    [
        (400, False),
        (401, False),
        (403, False),
        (404, False),
        (409, False),
        (429, True),
        (500, True),
        (503, True),
    ],
)
async def test_is_recoverable_http_error(status, recoverable):
    error = ClientResponseError(request_info=None, history=(), status=status)
    assert is_recoverable_error(error) is recoverable


@dataclass
class _ResponseSpec:
    status: int
    payload: dict | None = None


class _MockRequestContext:
    def __init__(self, *, response: MockAiohttpClientResponse | None = None, exc: Exception | None = None):
        self._response = response
        self._exc = exc

    async def __aenter__(self) -> MockAiohttpClientResponse:
        if self._exc:
            raise self._exc
        return self._response  # type: ignore[return-value]

    async def __aexit__(self, exc_type, exc, tb) -> bool:
        return False


def _build_request_side_effect(
    sequence: list[_ResponseSpec | Exception],
    calls: list[tuple[str, str, str | None]],
):
    iterator = iter(sequence)

    def _request(method: str, *, url: str, data: str | None = None, headers=None, timeout=None):
        calls.append((method, url, data))
        current = next(iterator)
        if isinstance(current, Exception):
            return _MockRequestContext(exc=current)
        return _MockRequestContext(
            response=MockAiohttpClientResponse(
                status=current.status,
                payload=current.payload,
                method=method,
                url=url,
                reason=f"HTTP {current.status}",
            )
        )

    return _request


@pytest.mark.parametrize("uuid_capability", [None, False, True])
async def test_jobs_fetch_sends_worker_capability(mocker, uuid_capability):
    request = mocker.patch(
        "airflow.providers.edge3.cli.api_client._make_unrepeatable_request", autospec=True, return_value=None
    )
    kwargs = {} if uuid_capability is None else {"supports_task_instance_uuid": uuid_capability}

    assert await jobs_fetch("worker", ["queue"], 2, **kwargs) is None

    request.assert_awaited_once()
    assert request.call_args.args[:2] == ("POST", "jobs/fetch/worker")
    assert json.loads(request.call_args.args[2]) == {
        "queues": ["queue"],
        "free_concurrency": 2,
        "team_name": None,
        "supports_task_instance_uuid": bool(uuid_capability),
    }


class TestApiClient:
    @pytest.mark.parametrize(
        "error",
        [
            ClientConnectorCertificateError(MOCK_CONNECTION_KEY, ssl.SSLError()),
            ClientConnectorSSLError(MOCK_CONNECTION_KEY, ssl.SSLError()),
            ServerFingerprintMismatch(b"expected", b"received", "localhost", 443),
        ],
    )
    async def test_make_generic_request_does_not_retry_tls_errors(self, error, mocker):
        request = mocker.patch(
            "airflow.providers.edge3.cli.api_client.request",
            autospec=True,
            return_value=_MockRequestContext(exc=error),
        )
        with conf_vars({("edge", "api_url"): MOCK_ENDPOINT}):
            with pytest.raises(type(error)):
                await _make_generic_request("PATCH", "worker/test")
        request.assert_called_once()

    @pytest.mark.parametrize(
        ("send", "expected_total", "expected_connect"),
        [
            pytest.param(
                lambda: worker_set_state("worker", EdgeWorkerState.IDLE, 0, None, {}),
                12,
                None,
                id="heartbeat",
            ),
            pytest.param(lambda: jobs_set_state(MOCK_KEY, TaskInstanceState.SUCCESS), 12, None, id="state"),
            pytest.param(lambda: jobs_hand_back("worker", MOCK_KEY), 12, None, id="hand-back"),
            pytest.param(lambda: logs_logfile_path(MOCK_KEY), 12, None, id="logfile-path"),
            pytest.param(lambda: jobs_fetch("worker", None, 1), 300, 12, id="fetch"),
            pytest.param(lambda: logs_push(MOCK_KEY, datetime.now(UTC), "log"), 300, 12, id="logs"),
            pytest.param(
                lambda: worker_register("worker", EdgeWorkerState.STARTING, None, {}), 300, 12, id="register"
            ),
        ],
    )
    async def test_response_time_is_limited_only_for_repeatable_requests(
        self, mocker, send, expected_total, expected_connect
    ):
        request = mocker.patch(
            "airflow.providers.edge3.cli.api_client.request",
            autospec=True,
            side_effect=ClientResponseError(request_info=None, history=(), status=HTTPStatus.FORBIDDEN),
        )
        with conf_vars({("edge", "api_url"): MOCK_ENDPOINT, ("edge", "api_request_timeout"): "12"}):
            with pytest.raises(ClientResponseError):
                await send()
        timeout = request.call_args.kwargs["timeout"]
        assert (timeout.total, timeout.sock_connect) == (expected_total, expected_connect)

    async def test_request_timeout_is_read_once(self, mocker):
        request = mocker.patch(
            "airflow.providers.edge3.cli.api_client.request",
            autospec=True,
            side_effect=lambda *args, **kwargs: _MockRequestContext(
                response=MockAiohttpClientResponse(status=HTTPStatus.NO_CONTENT)
            ),
        )
        for seconds in ("12", "13"):
            with conf_vars({("edge", "api_url"): MOCK_ENDPOINT, ("edge", "api_request_timeout"): seconds}):
                await jobs_set_state(MOCK_KEY, TaskInstanceState.SUCCESS)
        first, second = (args.kwargs["timeout"] for args in request.call_args_list)
        assert first is second

    @pytest.mark.parametrize(
        ("error", "attempts"),
        [
            pytest.param(ClientConnectorError(MOCK_CONNECTION_KEY, OSError("refused")), 2, id="refused"),
            pytest.param(ConnectionTimeoutError(), 2, id="connect-timeout"),
            pytest.param(_build_http_error(429), 2, id="rate-limited"),
            pytest.param(SocketTimeoutError(), 1, id="read-timeout"),
            pytest.param(TimeoutError(), 1, id="total-timeout"),
            pytest.param(ServerDisconnectedError(), 1, id="disconnected"),
            pytest.param(_build_http_error(503), 1, id="server-error"),
            pytest.param(ClientConnectorSSLError(MOCK_CONNECTION_KEY, ssl.SSLError()), 1, id="tls"),
        ],
    )
    @patch("asyncio.sleep", autospec=True)
    async def test_fetch_is_retried_only_if_it_cannot_have_claimed_a_job(
        self, mock_sleep, mocker, error, attempts
    ):
        request = mocker.patch(
            "airflow.providers.edge3.cli.api_client.request",
            autospec=True,
            side_effect=[
                _MockRequestContext(exc=error),
                _MockRequestContext(response=MockAiohttpClientResponse(status=HTTPStatus.NO_CONTENT)),
            ],
        )
        with conf_vars({("edge", "api_url"): MOCK_ENDPOINT}):
            if attempts == 1:
                with pytest.raises(type(error)):
                    await jobs_fetch("worker", None, 1)
            else:
                assert await jobs_fetch("worker", None, 1) is None
        assert request.call_count == attempts

    @pytest.mark.parametrize("timeout", ["0", "-1", "nan", "inf"])
    async def test_make_generic_request_rejects_invalid_timeout(self, timeout):
        with conf_vars({("edge", "api_url"): MOCK_ENDPOINT, ("edge", "api_request_timeout"): timeout}):
            with pytest.raises(ValueError, match="api_request_timeout"):
                await _make_generic_request("PATCH", "worker/test")

    @patch.dict("os.environ", {"AIRFLOW__EDGE__API_RETRIES": "10"}, clear=False)
    async def test_make_generic_request_success(self):
        calls: list[tuple[str, str, str | None]] = []
        request_side_effect = _build_request_side_effect(
            [
                _ResponseSpec(status=HTTPStatus.OK, payload=MOCK_OK_PAYLOAD),
                _ResponseSpec(status=HTTPStatus.NO_CONTENT),
            ],
            calls,
        )

        with (
            conf_vars({("edge", "api_url"): MOCK_ENDPOINT}),
            patch(
                "airflow.providers.edge3.cli.api_client.request",
                side_effect=request_side_effect,
                autospec=True,
            ),
        ):
            result1 = await _make_generic_request("GET", f"{MOCK_ENDPOINT}/mock_service")
            result2 = await _make_generic_request("POST", f"{MOCK_ENDPOINT}/service_no_content", "test")

        assert result1 == MOCK_OK_PAYLOAD
        assert result2 is None
        assert len(calls) == 2

    @patch("asyncio.sleep", return_value=None, autospec=True)
    async def test_make_generic_request_retry(self, mock_sleep):
        flaky_service = f"{MOCK_ENDPOINT}/flaky_service"
        calls: list[tuple[str, str, str | None]] = []
        request_side_effect = _build_request_side_effect(
            [
                _ResponseSpec(status=HTTPStatus.SERVICE_UNAVAILABLE),
                _ResponseSpec(status=HTTPStatus.SERVICE_UNAVAILABLE),
                _ResponseSpec(status=HTTPStatus.SERVICE_UNAVAILABLE),
                ConnectionTimeoutError(),
                _ResponseSpec(status=HTTPStatus.OK, payload=MOCK_OK_PAYLOAD),
            ],
            calls,
        )
        with (
            conf_vars({("edge", "api_url"): MOCK_ENDPOINT}),
            patch(
                "airflow.providers.edge3.cli.api_client.request",
                side_effect=request_side_effect,
                autospec=True,
            ),
        ):
            result = await _make_generic_request("GET", flaky_service)

        assert result == MOCK_OK_PAYLOAD
        assert len(calls) == 5
        assert all(call[0] == "GET" and call[1] == flaky_service for call in calls)

    @patch("asyncio.sleep", return_value=None, autospec=True)
    async def test_make_generic_request_unrecoverable_error(self, mock_sleep):
        unreliable_service = f"{MOCK_ENDPOINT}/bad_service"
        calls: list[tuple[str, str, str | None]] = []
        request_side_effect = _build_request_side_effect(
            [_ResponseSpec(status=HTTPStatus.INTERNAL_SERVER_ERROR) for _ in range(10)],
            calls,
        )

        with (
            conf_vars({("edge", "api_url"): MOCK_ENDPOINT}),
            patch(
                "airflow.providers.edge3.cli.api_client.request",
                side_effect=request_side_effect,
                autospec=True,
            ),
        ):
            with pytest.raises(ClientResponseError) as err:
                await _make_generic_request("POST", unreliable_service, "test")

        mock_sleep.assert_called()
        assert err.value.status == HTTPStatus.INTERNAL_SERVER_ERROR
        assert len(calls) == 10
        assert all(call[0] == "POST" and call[1] == unreliable_service for call in calls)


@pytest.mark.parametrize("uuid_job", [False, True])
async def test_job_state_identity_preserves_signed_request_path(uuid_job):
    task_id = uuid4() if uuid_job else None
    captured = {}
    key = TaskInstanceKey("dag", "task", "run", 1, -1)

    def send_request(method, *, url, data, headers, timeout):
        captured.update(url=url, data=data, headers=headers)
        return _MockRequestContext(
            response=MockAiohttpClientResponse(
                status=HTTPStatus.NO_CONTENT, method=method, url=url, reason="No Content"
            )
        )

    with (
        conf_vars(
            {
                ("edge", "api_url"): "https://worker/edge_worker/v1/",
                ("api_auth", "jwt_secret"): "uuid-test-secret",
            }
        ),
        patch("airflow.providers.edge3.cli.api_client.request", autospec=True, side_effect=send_request),
    ):
        jwt_generator.cache_clear()
        auth.jwt_validator.cache_clear()
        try:
            await jobs_set_state(key, TaskInstanceState.SUCCESS, task_instance_id=task_id)
            request = Request(
                {
                    "type": "http",
                    "path": "/edge_worker/v1/jobs/state/dag/task/run/1/-1/success",
                    "headers": [],
                }
            )
            await auth.jwt_token_authorization_rest(request, captured["headers"]["Authorization"])
        finally:
            jwt_generator.cache_clear()
            auth.jwt_validator.cache_clear()
    assert captured["url"] == "https://worker/edge_worker/v1/jobs/state/dag/task/run/1/-1/success"
    assert captured["data"] == (json.dumps({"task_instance_id": str(task_id)}) if task_id else None)


@pytest.mark.parametrize("uuid_job", [False, True])
@patch("airflow.providers.edge3.cli.api_client._make_generic_request", autospec=True)
async def test_hand_back_identifies_the_worker_and_the_task_instance(mock_request, uuid_job):
    task_id = uuid4() if uuid_job else None
    await jobs_hand_back("worker", MOCK_KEY, task_instance_id=task_id)
    method, path, data = mock_request.await_args.args
    assert (method, path) == ("PATCH", "jobs/state/dag/task/run/1/-1/queued")
    assert json.loads(data) == {
        "worker_name": "worker",
        **({"task_instance_id": str(task_id)} if task_id else {}),
    }


@pytest.mark.parametrize("uuid_job", [False, True])
async def test_log_requests_identify_the_task_instance_without_changing_the_signed_path(uuid_job):
    task_id = uuid4() if uuid_job else None
    captured = []
    key = TaskInstanceKey("dag", "task", "run", 1, -1)

    def send_request(method, *, url, data, headers, timeout):
        captured.append({"url": url, "data": data, "headers": headers})
        return _MockRequestContext(
            response=MockAiohttpClientResponse(
                status=HTTPStatus.OK, method=method, url=url, reason="OK", payload='"log/path"'
            )
        )

    with (
        conf_vars(
            {
                ("edge", "api_url"): "https://worker/edge_worker/v1/",
                ("api_auth", "jwt_secret"): "uuid-test-secret",
            }
        ),
        patch("airflow.providers.edge3.cli.api_client.request", autospec=True, side_effect=send_request),
    ):
        jwt_generator.cache_clear()
        auth.jwt_validator.cache_clear()
        try:
            await logs_logfile_path(key, task_instance_id=task_id)
            await logs_push(key, datetime(2026, 1, 1, tzinfo=UTC), "chunk", task_instance_id=task_id)
            for sent, path in zip(
                captured,
                [
                    "/edge_worker/v1/logs/logfile_path/dag/task/run/1/-1",
                    "/edge_worker/v1/logs/push/dag/task/run/1/-1",
                ],
            ):
                request = Request({"type": "http", "path": path, "headers": []})
                await auth.jwt_token_authorization_rest(request, sent["headers"]["Authorization"])
        finally:
            jwt_generator.cache_clear()
            auth.jwt_validator.cache_clear()

    path_url, push_url = (sent["url"] for sent in captured)
    assert path_url == "https://worker/edge_worker/v1/logs/logfile_path/dag/task/run/1/-1" + (
        f"?task_instance_id={task_id}" if task_id else ""
    )
    assert push_url == "https://worker/edge_worker/v1/logs/push/dag/task/run/1/-1"
    assert json.loads(captured[1]["data"]).get("task_instance_id") == (str(task_id) if task_id else None)
