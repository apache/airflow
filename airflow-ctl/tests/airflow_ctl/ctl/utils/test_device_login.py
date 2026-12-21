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

from unittest import mock

import httpx
import pytest

from airflowctl.api.datamodels.device_authorization import DeviceAuthorization
from airflowctl.ctl.utils.device_login import (
    _find_oauth_error,
    _show_device_code,
    wait_for_device_token,
)
from airflowctl.exceptions import AirflowCtlDeviceCodeLoginException

AUTHORIZATION = DeviceAuthorization(
    device_code="device-code",
    user_code="WDJB-MJHT",
    verification_uri="https://idp.example.com/device",
    verification_uri_complete="https://idp.example.com/device?user_code=WDJB-MJHT",
    expires_in=600,
    interval=5,
)


class _UnreadStream(httpx.SyncByteStream):
    def __iter__(self):
        yield b"<html>Bad Request</html>"


def _status_error(status_code: int, **kwargs) -> httpx.HTTPStatusError:
    request = httpx.Request("POST", "http://server/auth/token/cli")
    response = httpx.Response(status_code, request=request, **kwargs)
    return httpx.HTTPStatusError("error", request=request, response=response)


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.oversleep = 0.0
        self.tick = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        self.now += self.tick
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds + self.oversleep


@pytest.fixture
def clock():
    fake = FakeClock()
    with mock.patch("airflowctl.ctl.utils.device_login.time", autospec=True) as mock_time:
        mock_time.monotonic.side_effect = fake.monotonic
        mock_time.sleep.side_effect = fake.sleep
        yield fake


def _request_token(timeout: float) -> str:
    raise NotImplementedError


def _make_request_token(*outcomes: str | httpx.HTTPError) -> mock.Mock:
    def request_token(timeout: float) -> str:
        outcome = remaining.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    remaining = list(outcomes)
    return mock.create_autospec(_request_token, side_effect=request_token)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(
            _status_error(400, json={"detail": "authorization_pending"}), "authorization_pending", id="detail"
        ),
        pytest.param(
            _status_error(400, json={"detail": {"error": "slow_down"}}), "slow_down", id="detail-object"
        ),
        pytest.param(_status_error(400, json={"error": "access_denied"}), "access_denied", id="rfc-6749"),
        pytest.param(_status_error(400, json={"detail": [{"msg": "invalid"}]}), None, id="validation"),
        pytest.param(_status_error(400, json=["authorization_pending"]), None, id="not-an-object"),
        pytest.param(_status_error(400, text="authorization_pending"), None, id="not-json"),
        pytest.param(
            _status_error(400, headers={"content-type": "text/html"}, stream=_UnreadStream()),
            None,
            id="not-json-not-read",
        ),
        pytest.param(_status_error(403, json={"detail": "authorization_pending"}), None, id="not-400"),
    ],
)
def test_find_oauth_error(error, expected):
    assert _find_oauth_error(error) == expected


def test_show_device_code(capsys):
    _show_device_code(AUTHORIZATION.model_copy(update={"user_code": "[bold]X"}))

    captured = capsys.readouterr()
    assert captured.out == ""
    assert "https://idp.example.com/device and enter the code: [bold]X" in captured.err
    assert "https://idp.example.com/device?user_code=WDJB-MJHT" in captured.err


@pytest.mark.parametrize(
    "slow_down",
    [
        pytest.param(_status_error(400, json={"detail": "slow_down"}), id="slow-down"),
        pytest.param(_status_error(429, text="Too Many Requests"), id="rate-limited"),
    ],
)
def test_wait_for_device_token(clock, slow_down, capsys):
    request_token = _make_request_token(
        _status_error(400, json={"detail": "authorization_pending"}),
        slow_down,
        _status_error(400, json={"detail": "authorization_pending"}),
        "TOKEN",
    )

    token = wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)

    assert token == "TOKEN"
    assert clock.sleeps == [5, 5, 10, 10]
    assert "enter the code: WDJB-MJHT" in capsys.readouterr().err


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(httpx.ReadTimeout("timed out"), id="timeout"),
        pytest.param(httpx.ConnectError("connection refused"), id="connection-error"),
        pytest.param(_status_error(502, text="Bad Gateway"), id="proxy-bad-gateway"),
        pytest.param(_status_error(503, json={"detail": "Keycloak is unavailable"}), id="outage"),
        pytest.param(_status_error(504, text="Gateway Timeout"), id="proxy-gateway-timeout"),
    ],
)
def test_wait_for_device_token_polls_less_often_after_transient_error(clock, error):
    request_token = _make_request_token(
        error,
        error,
        _status_error(400, json={"detail": "authorization_pending"}),
        "TOKEN",
    )

    token = wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)

    assert token == "TOKEN"
    assert clock.sleeps == [5, 10, 20, 5]


@pytest.mark.parametrize(
    ("interval", "failures", "expected_sleeps"),
    [
        pytest.param(5, 6, [5, 10, 20, 40, 60, 60, 60], id="capped"),
        pytest.param(90, 1, [90, 90], id="interval-above-cap"),
    ],
)
def test_wait_for_device_token_backoff_is_capped(clock, interval, failures, expected_sleeps):
    request_token = _make_request_token(*[httpx.ConnectError("connection refused")] * failures, "TOKEN")

    token = wait_for_device_token(
        authorization=AUTHORIZATION.model_copy(update={"interval": interval}),
        request_token=request_token,
        timeout=600,
    )

    assert token == "TOKEN"
    assert clock.sleeps == expected_sleeps


@pytest.mark.parametrize(
    ("error", "message"),
    [
        pytest.param("access_denied", "Login refused.", id="access-denied"),
        pytest.param("expired_token", "The code expired", id="expired-token"),
    ],
)
def test_wait_for_device_token_stops_on_final_error(clock, error, message):
    request_token = _make_request_token(_status_error(400, json={"detail": error}))

    with pytest.raises(AirflowCtlDeviceCodeLoginException, match=message):
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)


@pytest.mark.parametrize(
    "failures",
    [
        pytest.param([httpx.ReadTimeout("timed out")], id="timeout"),
        pytest.param([_status_error(504, text="Gateway Timeout")], id="proxy-gateway-timeout"),
        pytest.param(
            [httpx.ReadTimeout("timed out"), _status_error(429, text="Too Many Requests")],
            id="timeout-then-rate-limited",
        ),
    ],
)
def test_wait_for_device_token_code_used_after_failed_poll(clock, failures):
    request_token = _make_request_token(*failures, _status_error(403, json={"detail": "Invalid device code"}))

    with pytest.raises(AirflowCtlDeviceCodeLoginException, match="Run the login again"):
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(httpx.ConnectError("connection refused"), id="connection-error"),
        pytest.param(httpx.ConnectTimeout("timed out"), id="connect-timeout"),
        pytest.param(httpx.PoolTimeout("timed out"), id="pool-timeout"),
    ],
)
def test_wait_for_device_token_code_rejected_after_unsent_poll(clock, failure):
    rejection = _status_error(403, json={"detail": "Invalid device code"})
    request_token = _make_request_token(failure, rejection)

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)

    assert exc_info.value is rejection
    assert clock.sleeps == [5, 10]


@pytest.mark.parametrize(
    "answer",
    [
        pytest.param(
            _status_error(400, json={"detail": "authorization_pending"}), id="authorization-pending"
        ),
        pytest.param(_status_error(400, json={"detail": "slow_down"}), id="slow-down"),
    ],
)
def test_wait_for_device_token_code_rejected_after_poll_recovered(clock, answer):
    rejection = _status_error(403, json={"detail": "Invalid device code"})
    request_token = _make_request_token(_status_error(503, text="Service Unavailable"), answer, rejection)

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)

    assert exc_info.value is rejection


@pytest.mark.parametrize(
    "error",
    [
        pytest.param(_status_error(403, json={"detail": "Invalid device code"}), id="invalid-device-code"),
        pytest.param(_status_error(400, json={"detail": "invalid_grant"}), id="other-oauth-error"),
        pytest.param(_status_error(500, json={"detail": "Keycloak refused the request"}), id="server-error"),
    ],
)
def test_wait_for_device_token_raises_other_errors(clock, error):
    request_token = _make_request_token(error)

    with pytest.raises(httpx.HTTPStatusError) as exc_info:
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)

    assert exc_info.value is error


@pytest.mark.parametrize(
    ("timeout", "expires_in", "expected_request_timeouts", "message"),
    [
        pytest.param(20, 600, [15, 10, 5], "No login completed within 20 seconds", id="timeout"),
        pytest.param(
            300,
            20,
            [15, 10, 5],
            "The device code expired after 20 seconds before a login completed",
            id="code-lifetime",
        ),
        pytest.param(
            12, 600, [7], "No login completed within 12 seconds", id="no-poll-without-time-to-complete"
        ),
    ],
)
def test_wait_for_device_token_times_out(clock, timeout, expires_in, expected_request_timeouts, message):
    request_token = mock.create_autospec(
        _request_token, side_effect=_status_error(400, json={"detail": "authorization_pending"})
    )

    with pytest.raises(AirflowCtlDeviceCodeLoginException, match=message):
        wait_for_device_token(
            authorization=AUTHORIZATION.model_copy(update={"expires_in": expires_in}),
            request_token=request_token,
            timeout=timeout,
        )

    assert request_token.call_args_list == [mock.call(t) for t in expected_request_timeouts]
    assert clock.now <= min(timeout, expires_in)


def test_wait_for_device_token_does_not_poll_after_late_sleep(clock):
    clock.oversleep = 8
    request_token = mock.create_autospec(_request_token)

    with pytest.raises(AirflowCtlDeviceCodeLoginException, match="No login completed"):
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=12)

    request_token.assert_not_called()


def test_wait_for_device_token_polls_when_timeout_just_fits_one_poll(clock):
    clock.tick = 0.001
    request_token = _make_request_token("TOKEN")

    token = wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=10)

    assert token == "TOKEN"
    request_token.assert_called_once()


def test_wait_for_device_token_polls_once_more_before_deadline_after_backoff(clock):
    polls: list[tuple[float, float]] = []

    def answer(timeout: float) -> str:
        polls.append((clock.now, timeout))
        if clock.now < 180:
            raise _status_error(400, json={"detail": "authorization_pending"})
        if clock.now < 290:
            raise _status_error(503, json={"detail": "Keycloak is unavailable"})
        return "TOKEN"

    request_token = mock.create_autospec(_request_token, side_effect=answer)

    token = wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=300)

    assert token == "TOKEN"
    assert polls[-5:] == [(180, 120), (190, 110), (210, 90), (250, 50), (295, 5)]


def test_wait_for_device_token_reports_rate_limiting(clock, capsys):
    request_token = mock.create_autospec(
        _request_token, side_effect=_status_error(429, text="Too Many Requests")
    )

    with pytest.raises(AirflowCtlDeviceCodeLoginException) as exc_info:
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=30)

    assert str(exc_info.value) == (
        "No login completed within 30 seconds. The last poll failed: 429 Too Many Requests."
    )
    assert clock.sleeps == [5, 10]
    warnings = [line for line in capsys.readouterr().err.splitlines() if line.startswith("Polling failed")]
    assert warnings == ["Polling failed (429 Too Many Requests), still waiting..."]


def test_wait_for_device_token_reports_failed_polls(clock, capsys):
    request_token = _make_request_token(
        httpx.ConnectError("connection refused"),
        httpx.ConnectError("connection refused"),
        _status_error(400, json={"detail": "authorization_pending"}),
        _status_error(503, json={"detail": "Keycloak is unavailable"}),
        _status_error(503, json={"detail": "Keycloak is unavailable"}),
        _status_error(503, json={"detail": "Keycloak is unavailable"}),
    )

    with pytest.raises(AirflowCtlDeviceCodeLoginException) as exc_info:
        wait_for_device_token(authorization=AUTHORIZATION, request_token=request_token, timeout=60)

    assert str(exc_info.value) == (
        "No login completed within 60 seconds. The last poll failed: 503 Service Unavailable."
    )
    assert clock.sleeps == [5, 10, 20, 5, 10, 5]
    warnings = [line for line in capsys.readouterr().err.splitlines() if line.startswith("Polling failed")]
    assert warnings == [
        "Polling failed (connection refused), still waiting...",
        "Polling failed (503 Service Unavailable), still waiting...",
    ]


@pytest.mark.parametrize(
    ("timeout", "interval", "message"),
    [
        pytest.param(
            3, 5, "poll every 5 seconds, which leaves no time to poll within the 3 second", id="short-timeout"
        ),
        pytest.param(
            900,
            900,
            "poll every 900 seconds, which leaves no time to poll before the device code expires in 600 seconds",
            id="code-lifetime",
        ),
        pytest.param(
            9,
            5,
            "poll every 5 seconds, which leaves no time to poll within the 9 second",
            id="no-time-to-complete",
        ),
        pytest.param(
            300,
            900,
            "poll every 900 seconds, which leaves no time to poll within the 300 second",
            id="long-interval",
        ),
    ],
)
def test_wait_for_device_token_interval_longer_than_timeout(clock, timeout, interval, message, capsys):
    request_token = mock.create_autospec(_request_token)

    with pytest.raises(AirflowCtlDeviceCodeLoginException, match=message):
        wait_for_device_token(
            authorization=AUTHORIZATION.model_copy(update={"interval": interval}),
            request_token=request_token,
            timeout=timeout,
        )

    request_token.assert_not_called()
    assert clock.sleeps == []
    assert capsys.readouterr().err == ""
