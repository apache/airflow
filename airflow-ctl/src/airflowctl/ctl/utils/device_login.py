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
"""Device code login (RFC 8628) through the CLI login endpoints of the API server."""

from __future__ import annotations

import time
from collections.abc import Callable
from typing import TYPE_CHECKING

import httpx
from rich.console import Console
from rich.markup import escape

from airflowctl.exceptions import AirflowCtlDeviceCodeLoginException

if TYPE_CHECKING:
    from airflowctl.api.datamodels.device_authorization import DeviceAuthorization

_SLOW_DOWN_INCREMENT = 5
_MAX_BACKOFF_INTERVAL = 60
# A poll cut short by the deadline can still use an approved code on the server, so each poll gets this long.
_MIN_POLL_TIME = 5.0
# A proxy, the API server or its identity provider answers these while it restarts or is overloaded.
_TRANSIENT_STATUS_CODES = frozenset({502, 503, 504})


def _find_oauth_error(error: httpx.HTTPStatusError) -> str | None:
    """Return the ``error`` or ``detail`` string of a ``400`` from the token endpoint, or ``None``."""
    if error.response.status_code != 400:
        return None
    try:
        body = error.response.json()
    except (ValueError, httpx.ResponseNotRead):
        # The client raises before reading the body of an error response that is not JSON.
        return None
    if not isinstance(body, dict):
        return None
    # A FastAPI HTTPException puts it in ``detail``, as a string or as an RFC 6749 error object.
    code = body.get("error") or body.get("detail")
    if isinstance(code, dict):
        code = code.get("error")
    return code if isinstance(code, str) else None


def _compute_backoff_interval(interval: int) -> int:
    """Double the poll interval after a failed poll, as RFC 8628 section 3.5 recommends, up to a minute."""
    return max(interval, min(interval * 2, _MAX_BACKOFF_INTERVAL))


def _describe_failure(error: httpx.HTTPError) -> str:
    if isinstance(error, httpx.HTTPStatusError):
        return f"{error.response.status_code} {error.response.reason_phrase}".strip()
    return str(error) or type(error).__name__


def _build_timeout_message(timeout: float, expires_in: int, last_failure: str | None) -> str:
    if expires_in < timeout:
        message = f"The device code expired after {expires_in} seconds before a login completed."
    else:
        message = f"No login completed within {timeout:g} seconds."
    if last_failure:
        message += f" The last poll failed: {last_failure}."
    return message


def _report_failed_poll(failure: httpx.HTTPError, last_failure: str | None) -> str:
    """Warn on stderr when polls start failing and return the description of ``failure``."""
    description = _describe_failure(failure)
    if last_failure is None:
        Console(stderr=True, soft_wrap=True).print(
            f"[yellow]Polling failed ({escape(description)}), still waiting...[/yellow]"
        )
    return description


def _show_device_code(authorization: DeviceAuthorization) -> None:
    """Tell the user where to approve the login, on stderr because ``auth token`` prints the token on stdout."""
    console = Console(stderr=True, soft_wrap=True)
    console.print(
        f"[blue]On any device, open[/blue] {escape(authorization.verification_uri)} "
        f"[blue]and enter the code:[/blue] [bold]{escape(authorization.user_code)}[/bold]"
    )
    if authorization.verification_uri_complete:
        console.print(f"[blue]Or open:[/blue] {escape(authorization.verification_uri_complete)}")
    console.print("[blue]Waiting for the login to be approved...[/blue]")


def wait_for_device_token(
    *, authorization: DeviceAuthorization, request_token: Callable[[float], str], timeout: float
) -> str:
    """
    Show the code to the user, poll the token endpoint until they approve the login and return the CLI token.

    :param authorization: response of the ``device_authorization_endpoint``
    :param request_token: send the ``device_code`` grant to the token endpoint, waiting at most the given
        seconds, and return the access token
    :param timeout: seconds to wait, capped by the lifetime of the device code
    """
    wait = min(timeout, authorization.expires_in)
    # Times are seconds since ``start``, so a ``wait`` that just fits one poll compares exactly in the
    # scheduling below and is not lost to float rounding or to the time spent showing the code.
    start = time.monotonic()
    poll_end = 0.0
    # The server's interval, raised by ``slow_down`` and rate limiting. Failed polls back off from it
    # until a poll reaches the token endpoint again.
    base_interval = interval = authorization.interval
    if interval + _MIN_POLL_TIME > wait:
        if authorization.expires_in < timeout:
            limit = f"before the device code expires in {authorization.expires_in} seconds"
        else:
            limit = f"within the {timeout:g} second timeout"
        raise AirflowCtlDeviceCodeLoginException(
            f"The server asks to poll every {interval} seconds, which leaves no time to poll {limit}."
        )
    _show_device_code(authorization)
    poll_failed = False
    last_failure: str | None = None
    last_poll_start = wait - _MIN_POLL_TIME
    while True:
        next_poll = poll_end + interval
        if next_poll > last_poll_start:
            # A backed-off interval is shortened for a last poll, but never below the server's interval.
            next_poll = last_poll_start
            if next_poll < poll_end + base_interval:
                raise AirflowCtlDeviceCodeLoginException(
                    _build_timeout_message(timeout, authorization.expires_in, last_failure)
                )
        time.sleep(max(0.0, next_poll - (time.monotonic() - start)))
        remaining = wait - (time.monotonic() - start)
        if remaining <= 0:
            raise AirflowCtlDeviceCodeLoginException(
                _build_timeout_message(timeout, authorization.expires_in, last_failure)
            )
        failure: httpx.HTTPError
        try:
            return request_token(remaining)
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout) as e:
            # The request was never sent, so it cannot have used the code.
            failure = e
        except httpx.TransportError as e:
            poll_failed = True
            failure = e
        except httpx.HTTPStatusError as e:
            error = _find_oauth_error(e)
            if error in ("authorization_pending", "slow_down"):
                poll_failed = False
                last_failure = None
                if error == "slow_down":
                    base_interval += _SLOW_DOWN_INCREMENT
                interval = base_interval
                continue
            # A gateway rate limiting the polls answers 429 before the request reaches the token endpoint.
            if e.response.status_code == 429:
                base_interval += _SLOW_DOWN_INCREMENT
                interval = max(interval, base_interval)
                last_failure = _report_failed_poll(e, last_failure)
                continue
            if error == "access_denied":
                raise AirflowCtlDeviceCodeLoginException("Login refused.") from e
            if error == "expired_token":
                raise AirflowCtlDeviceCodeLoginException(
                    "The code expired before the login was approved."
                ) from e
            if poll_failed and e.response.status_code == 403:
                # A device code works once, and the failed poll may have used it.
                raise AirflowCtlDeviceCodeLoginException(
                    "The code can no longer be used, probably because an earlier poll failed. "
                    "Run the login again."
                ) from e
            if e.response.status_code not in _TRANSIENT_STATUS_CODES:
                raise
            poll_failed = True
            failure = e
        finally:
            poll_end = time.monotonic() - start
        last_failure = _report_failed_poll(failure, last_failure)
        interval = _compute_backoff_interval(interval)
