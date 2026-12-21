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
"""What the operators and sensors that talk to the REST API of another Airflow instance share."""

from __future__ import annotations

from collections.abc import Collection
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import urljoin

from requests.adapters import HTTPAdapter
from requests.auth import AuthBase
from urllib3.util.retry import Retry

from airflow.providers.common.compat.sdk import AirflowFailException
from airflow.providers.http.exceptions import RemoteAirflowApiUnavailableException
from airflow.providers.http.hooks.http import HttpHook, _parse_retry_after, _redirect_leaves_origin

if TYPE_CHECKING:
    from requests import PreparedRequest, Response

SUPPORTED_API_VERSIONS = ("v1", "v2")
# 429 Too Many Requests can be a temporary problem of the remote Airflow, like any 5xx answer (checked
# separately): let the task retries handle them.
RETRYABLE_STATUS_CODES = frozenset({429})
# Used when the connection extra has no "timeout"; without one a stalled remote would hang the poke.
DEFAULT_REQUEST_TIMEOUT_SECONDS = 60


def _build_retrying_adapter() -> HTTPAdapter:
    """
    Build an adapter that retries on connection errors, read timeouts, 429 and 5xx before giving up.

    A task can poll across a network for hours, so one blip should not fail the try.
    ``allowed_methods=None`` retries every method, also POST, which urllib3 does not retry by default: use
    this adapter only for requests that are safe to send twice. ``Retry-After`` is not honoured here: a
    server asking for an hour would hold the worker slot inside one request for each retry, even in
    reschedule mode. It is kept on the error raised after the retries instead, for an
    ``HttpStatusRetryPolicy``.
    """
    return HTTPAdapter(
        max_retries=Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=None,
            raise_on_status=False,
            respect_retry_after_header=False,
        )
    )


def _request_timeout(value: Any) -> float | tuple[float, float]:
    """
    Return the ``timeout`` of the connection extra as requests takes it: seconds, or a (connect, read) pair.

    JSON has no tuples, so a pair arrives as a list, and a number typed in a form can arrive as a string;
    requests takes neither.
    """
    if isinstance(value, (list, tuple)):
        connect, read = value
        return float(connect), float(read)
    return float(value)


def _validate_api_version(api_version: str) -> None:
    if api_version not in SUPPORTED_API_VERSIONS:
        raise ValueError(
            f"api_version must be one of {SUPPORTED_API_VERSIONS}: "
            "'v1' for a remote Airflow 2, 'v2' for a remote Airflow 3."
        )


def _redirect_error(response: Response) -> AirflowFailException:
    return AirflowFailException(
        f"{response.request.method} {response.url} returned {response.status_code}, a redirect to "
        f"{response.headers.get('Location')}. Set the final address of the remote Airflow in the connection."
    )


def _check_post_redirect(response: Response, **kwargs: Any) -> None:
    """
    Let a POST follow a redirect only within its origin, as ``HttpHook`` sends headers of the connection.

    The body of a POST holds the login and password, or the run to trigger. 307 and 308 send it again to
    the new address, which is safe only within the origin (``http`` to ``https`` on default ports included).
    301, 302 and 303 turn the request into a GET without its body, for which any page answers 200.
    """
    if not response.is_redirect:
        return
    target = urljoin(response.url, response.headers["Location"])
    if response.status_code in (307, 308) and not _redirect_leaves_origin(response.url, target):
        return
    raise _redirect_error(response)


class _BearerTokenAuth(AuthBase):
    """Send an Airflow 3 API access token in the ``Authorization`` header."""

    def __init__(self, token: str) -> None:
        self.token = token

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        request.headers["Authorization"] = f"Bearer {self.token}"
        return request


class RemoteAirflowApiMixin:
    """
    Requests to the REST API of another Airflow instance, for an operator or a sensor.

    The class that uses it sets ``http_conn_id`` and ``api_version`` in ``__init__`` and calls
    ``_connect_to_remote`` before other requests.
    """

    http_conn_id: str
    api_version: Literal["v1", "v2"]
    _access_token: str | None = None
    _request_timeout: float | tuple[float, float] = DEFAULT_REQUEST_TIMEOUT_SECONDS

    def _connect_to_remote(self) -> None:
        """Read the request timeout from the connection and, for a remote Airflow 3, get an access token."""
        extra = HttpHook.get_connection(self.http_conn_id).extra_dejson
        self._request_timeout = _request_timeout(extra.get("timeout", DEFAULT_REQUEST_TIMEOUT_SECONDS))
        if self.api_version == "v2":
            self._access_token = self._fetch_access_token()

    def _get_remote_api_hook(self, method: str, *, authenticated: bool = True) -> HttpHook:
        """HttpHook for the remote Airflow, authenticated for the configured API version, with retries."""
        hook_kwargs: dict[str, Any] = {}
        if authenticated and self.api_version == "v2" and self._access_token:
            token = self._access_token
            hook_kwargs["auth_type"] = lambda *_: _BearerTokenAuth(token)
        # Otherwise HttpHook sends the login with basic authentication (v1), or no authentication at all.
        return HttpHook(
            method=method,
            http_conn_id=self.http_conn_id,
            adapter=_build_retrying_adapter(),
            **hook_kwargs,
        )

    def _send(
        self,
        method: str,
        endpoint: str,
        *,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        authenticated: bool = True,
        not_found_message: str | None = None,
        expected_errors: Collection[int] = (),
    ) -> Response:
        """
        Send one request to the remote Airflow and fail the task on an error answer.

        An answer with a status in ``expected_errors`` is returned instead, for the caller to handle.
        """

        def send() -> Response:
            return self._get_remote_api_hook(method, authenticated=authenticated).run(
                endpoint,
                data=params,
                json=json,
                extra_options={"check_response": False, "timeout": self._request_timeout},
                hooks={"response": [_check_post_redirect]} if method == "POST" else {},
            )

        response = send()
        if response.status_code == 401 and authenticated and self._access_token:
            # The token expired while the task was waiting: the remote did not act on the request.
            self._access_token = self._fetch_access_token()
            response = send()
        if response.status_code in expected_errors:
            return response
        if not_found_message and response.status_code == 404:
            raise AirflowFailException(f"{not_found_message}: {response.url}")
        self._raise_for_remote_error(response)
        return response

    def _fetch_access_token(self) -> str | None:
        """Exchange the connection login and password for an Airflow 3 API access token."""
        conn = HttpHook.get_connection(self.http_conn_id)
        if not conn.login:
            return None
        response = self._send(
            "POST",
            "auth/token",
            json={"username": conn.login, "password": conn.password or ""},
            authenticated=False,
        )
        return response.json()["access_token"]

    def _build_remote_api_endpoint(self, path: str) -> str:
        return f"api/{self.api_version}/{path.lstrip('/')}"

    @staticmethod
    def _raise_for_remote_error(response: Response) -> None:
        if response.status_code < 300:
            return
        if response.status_code < 400:
            raise _redirect_error(response)
        message = (
            f"{response.request.method} {response.url} returned {response.status_code}: {response.text[:500]}"
        )
        if response.status_code >= 500 or response.status_code in RETRYABLE_STATUS_CODES:
            # Still failing after the retries of the adapter: fail this try, keep the task retries. The
            # status and Retry-After let an HttpStatusRetryPolicy on the sensor decide on the retry.
            raise RemoteAirflowApiUnavailableException(
                message,
                http_status_code=response.status_code,
                retry_after=_parse_retry_after(response.headers.get("Retry-After")),
            )
        # A wrong URL, filter or credentials give the same error on the next try: fail without retries.
        raise AirflowFailException(message)
