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
# ``time.sleep`` can return after the deadline, and httpx fails at once on a timeout that is not positive.
_MIN_REQUEST_TIMEOUT = 1.0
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
    deadline = time.monotonic() + wait
    interval = authorization.interval
    if interval >= wait:
        raise AirflowCtlDeviceCodeLoginException(
            f"The server asks to poll every {interval} seconds, "
            f"which leaves no time to poll within the {wait:g} second timeout."
        )
    _show_device_code(authorization)
    poll_failed = False
    while True:
        if time.monotonic() + interval >= deadline:
            raise AirflowCtlDeviceCodeLoginException(f"No login completed within {wait:g} seconds.")
        time.sleep(interval)
        try:
            return request_token(max(deadline - time.monotonic(), _MIN_REQUEST_TIMEOUT))
        except (httpx.ConnectError, httpx.ConnectTimeout, httpx.PoolTimeout):
            # The request was never sent, so it cannot have used the code.
            interval = _compute_backoff_interval(interval)
            continue
        except httpx.TransportError:
            poll_failed = True
            interval = _compute_backoff_interval(interval)
            continue
        except httpx.HTTPStatusError as e:
            if e.response.status_code in _TRANSIENT_STATUS_CODES:
                poll_failed = True
                interval = _compute_backoff_interval(interval)
                continue
            error = _find_oauth_error(e)
            if error == "authorization_pending":
                poll_failed = False
                continue
            if error == "slow_down":
                poll_failed = False
                interval += _SLOW_DOWN_INCREMENT
                continue
            # A gateway rate limiting the polls answers 429 before the request reaches the token endpoint.
            if e.response.status_code == 429:
                interval += _SLOW_DOWN_INCREMENT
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
            raise
