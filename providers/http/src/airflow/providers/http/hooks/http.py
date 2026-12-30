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

import copy
import math
import random
from collections.abc import AsyncGenerator, Awaitable, Callable, Iterable
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import urlparse

import aiohttp
import tenacity
from aiohttp import ClientResponseError
from pydantic import BaseModel, Field
from requests import PreparedRequest, Request, Response, Session
from requests.auth import HTTPBasicAuth
from requests.exceptions import ConnectionError, HTTPError
from requests.models import DEFAULT_REDIRECT_LIMIT
from requests_toolbelt.adapters.socket_options import TCPKeepAliveAdapter
from tenacity import retry_if_exception
from urllib3.exceptions import ConnectTimeoutError

from airflow.providers.common.compat.sdk import BaseHook
from airflow.providers.http.exceptions import HttpErrorException, HttpMethodException, HttpSrvLookupException
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.strings import to_boolean

if TYPE_CHECKING:
    from aiohttp.client_middlewares import ClientHandlerType, ClientMiddlewareType
    from aiohttp.client_reqrep import ClientRequest, ClientResponse
    from dns.rdtypes.IN.SRV import SRV
    from requests.adapters import HTTPAdapter

    from airflow.models import Connection

# requests-only extra options with no aiohttp equivalent; aiohttp's request methods raise
# TypeError on unexpected kwargs, so HttpAsyncHook must strip these before the request call.
_AIOHTTP_UNSUPPORTED_EXTRA_OPTIONS = {"stream", "cert", "trust_env"}


def _url_from_endpoint(base_url: str | None, endpoint: str | None) -> str:
    """Combine base url with endpoint."""
    if base_url and not base_url.endswith("/") and endpoint and not endpoint.startswith("/"):
        return f"{base_url}/{endpoint}"
    return (base_url or "") + (endpoint or "")


def _order_srv_targets(answers: Iterable[SRV]) -> list[tuple[str, int]]:
    """
    Order resolved DNS SRV records into the sequence of ``(host, port)`` targets to try.

    Follows RFC 2782: lower priorities first, and within a priority a weighted random order.
    """
    records_by_priority: dict[int, list[SRV]] = {}
    for record in answers:
        records_by_priority.setdefault(record.priority, []).append(record)

    targets: list[tuple[str, int]] = []
    for priority in sorted(records_by_priority):
        remaining = records_by_priority[priority]
        random.shuffle(remaining)
        # RFC 2782 places zero-weight records first so they keep a small chance of being picked first.
        remaining.sort(key=lambda record: record.weight > 0)
        while remaining:
            threshold = random.randint(0, sum(record.weight for record in remaining))
            running_weight = 0
            for index, record in enumerate(remaining):
                running_weight += record.weight
                if running_weight >= threshold:
                    chosen = remaining.pop(index)
                    break
            targets.append((str(chosen.target).rstrip("."), chosen.port))
    return targets


def _is_connect_failure(exception: ConnectionError) -> bool:
    """
    Whether ``requests`` failed before a connection was established.

    Only then is it safe to fail over to another SRV target: the request was never sent, so
    non-idempotent methods cannot be replayed.
    """
    reason = getattr(exception.args[0], "reason", None) if exception.args else None
    return isinstance(reason, ConnectTimeoutError)


def _process_extra_options_from_connection(
    conn, extra_options: dict[str, Any]
) -> tuple[dict[str, Any], dict[str, Any]]:
    """
    Return the updated extra options from the connection, as well as those passed.

    :param conn: The HTTP Connection object passed to the Hook
    :param extra_options: Use-defined extra options
    :return: (tuple)
    """
    # Copy, to prevent changing conn.extra_dejson and extra_options
    conn_extra_options: dict = copy.copy(conn.extra_dejson)
    passed_extra_options: dict = copy.copy(extra_options)

    stream = conn_extra_options.pop("stream", None)
    cert = conn_extra_options.pop("cert", None)
    proxies = conn_extra_options.pop("proxies", conn_extra_options.pop("proxy", None))
    timeout = conn_extra_options.pop("timeout", None)
    verify_ssl = conn_extra_options.pop("verify", conn_extra_options.pop("verify_ssl", None))
    allow_redirects = conn_extra_options.pop("allow_redirects", None)
    max_redirects = conn_extra_options.pop("max_redirects", None)
    trust_env = conn_extra_options.pop("trust_env", None)
    check_response = conn_extra_options.pop("check_response", None)

    conn_extra_options.pop("srv_lookup", None)

    if stream is not None and "stream" not in passed_extra_options:
        passed_extra_options["stream"] = stream
    if cert is not None and "cert" not in passed_extra_options:
        passed_extra_options["cert"] = cert
    if proxies is not None and "proxy" not in passed_extra_options:
        passed_extra_options["proxy"] = proxies
    if timeout is not None and "timeout" not in passed_extra_options:
        passed_extra_options["timeout"] = timeout
    if verify_ssl is not None and "verify_ssl" not in passed_extra_options:
        passed_extra_options["verify_ssl"] = verify_ssl
    if allow_redirects is not None and "allow_redirects" not in passed_extra_options:
        passed_extra_options["allow_redirects"] = allow_redirects
    if max_redirects is not None and "max_redirects" not in passed_extra_options:
        passed_extra_options["max_redirects"] = max_redirects
    if trust_env is not None and "trust_env" not in passed_extra_options:
        passed_extra_options["trust_env"] = trust_env
    if check_response is not None and "check_response" not in passed_extra_options:
        passed_extra_options["check_response"] = check_response

    return conn_extra_options, passed_extra_options


def _redirect_leaves_origin(old_url: str, new_url: str) -> bool:
    # Same origin rule as HttpHook / requests, so the two cannot drift.
    with Session() as session:
        return session.should_strip_auth(old_url, new_url)


def _build_connection_header_middleware(names: set[str]) -> ClientMiddlewareType:
    """Pop Connection Extra headers on hops that leave the first-request origin."""
    origin_url: str | None = None

    async def middleware(req: ClientRequest, handler: ClientHandlerType) -> ClientResponse:
        nonlocal origin_url
        request_url = str(req.url)
        if origin_url is None:
            origin_url = request_url
        elif _redirect_leaves_origin(origin_url, request_url):
            for name in names:
                req.headers.pop(name, None)
        return await handler(req)

    return middleware


class _ResponseTracker:
    """
    Client middleware that records whether a server answered during the current attempt.

    aiohttp calls it once per hop. If a server answered with a redirect and the redirect target cannot
    be reached, the error looks like the request was never sent, but the first server already handled it.
    """

    def __init__(self) -> None:
        self.answered = False

    async def __call__(self, req: ClientRequest, handler: ClientHandlerType) -> ClientResponse:
        response = await handler(req)
        self.answered = True
        return response


def _parse_retry_after(value: str | None) -> float | None:
    """
    Return the wait a ``Retry-After`` header asks for, in seconds.

    The header holds either a number of seconds or an HTTP date. A date in the past is a wait of 0.
    """
    if value is None:
        return None
    value = value.strip()
    if value.isdecimal():
        seconds = float(value)
        return seconds if math.isfinite(seconds) else None
    try:
        retry_at = parsedate_to_datetime(value)
    except (ValueError, OverflowError):
        return None
    if retry_at.tzinfo is None:
        retry_at = retry_at.replace(tzinfo=UTC)
    return max((retry_at - datetime.now(UTC)).total_seconds(), 0.0)


# Errors raised when a connection to a host cannot be opened, so the request was never sent. For SRV
# lookups, these fail over to the next target instead of being retried on the same one.
_CONNECT_ERRORS = (aiohttp.ClientConnectorError, aiohttp.ConnectionTimeoutError)

# Methods that RFC 9110 defines as idempotent: sending one twice has the same effect as sending it once.
_IDEMPOTENT_METHODS = frozenset({"GET", "HEAD", "OPTIONS", "TRACE", "PUT", "DELETE"})


def _retryable_error_async(exception: BaseException, *, method: str) -> bool:
    """
    Determine whether an exception may succeed on a subsequent attempt.

    It considers the following to be retryable:
    - errors raised while opening the connection (e.g. connection refused), except certificate errors
    - other connection errors and timeouts (e.g. server disconnected), for idempotent methods only:
      the server may already have received the request, so retrying a POST could send it twice
    - responses with a status code >= 500
    """
    if isinstance(exception, aiohttp.ClientConnectorCertificateError):
        return False
    if isinstance(exception, _CONNECT_ERRORS):
        return True
    if isinstance(exception, (aiohttp.ClientConnectionError, TimeoutError)):
        return method.upper() in _IDEMPOTENT_METHODS
    if not isinstance(exception, ClientResponseError):
        return False
    if exception.status == 429:
        # don't retry for too Many Requests
        return False
    if exception.status == 413:
        # don't retry for payload Too Large
        return False
    return exception.status >= 500


class HttpHook(BaseHook):
    """
    Interact with HTTP servers.

    :param method: the API method to be called
    :param http_conn_id: :ref:`http connection<howto/connection:http>` that has the base
        API url i.e https://www.google.com/ and optional authentication credentials. Default
        headers can also be specified in the Extra field in json format.
    :param auth_type: The auth type for the service
    :param adapter: An optional instance of `requests.adapters.HTTPAdapter` to mount for the session.
    :param tcp_keep_alive: Enable TCP Keep Alive for the connection.
    :param tcp_keep_alive_idle: The TCP Keep Alive Idle parameter (corresponds to ``socket.TCP_KEEPIDLE``).
    :param tcp_keep_alive_count: The TCP Keep Alive count parameter (corresponds to ``socket.TCP_KEEPCNT``)
    :param tcp_keep_alive_interval: The TCP Keep Alive interval parameter (corresponds to
        ``socket.TCP_KEEPINTVL``)

    Extra also supports resolving ``host`` via a DNS SRV record:

    * ``srv_lookup`` (bool): treat ``host`` as an SRV record name, e.g. ``_http._tcp.example.com``.
    """

    conn_name_attr = "http_conn_id"
    default_conn_name = "http_default"
    conn_type = "http"
    hook_name = "HTTP"
    default_host = ""
    default_headers: dict[str, str] = {}

    def __init__(
        self,
        method: str = "POST",
        http_conn_id: str = default_conn_name,
        auth_type: Any = None,
        tcp_keep_alive: bool = True,
        tcp_keep_alive_idle: int = 120,
        tcp_keep_alive_count: int = 20,
        tcp_keep_alive_interval: int = 30,
        adapter: HTTPAdapter | None = None,
    ) -> None:
        super().__init__()
        self.http_conn_id = http_conn_id
        self.method = method.upper()
        self.base_url: str = ""
        self._base_url_initialized: bool = False
        self._retry_obj: Callable[..., Any]
        self._auth_type: Any = auth_type
        self._srv_lookup_enabled: bool = False
        self._srv_name: str | None = None
        self._srv_scheme: str = "http"

        # If no adapter is provided, use TCPKeepAliveAdapter (default behavior)
        self.adapter = adapter
        if tcp_keep_alive and adapter is None:
            self.keep_alive_adapter = TCPKeepAliveAdapter(
                idle=tcp_keep_alive_idle,
                count=tcp_keep_alive_count,
                interval=tcp_keep_alive_interval,
            )
        else:
            self.keep_alive_adapter = None

        self.merged_extra: dict = {}

    @property
    def auth_type(self):
        return self._auth_type or HTTPBasicAuth

    @auth_type.setter
    def auth_type(self, v):
        self._auth_type = v

    # headers may be passed through directly or in the "extra" field in the connection
    # definition
    def get_conn(
        self, headers: dict[Any, Any] | None = None, extra_options: dict[str, Any] | None = None
    ) -> Session:
        """
        Create a Requests HTTP session.

        :param headers: Additional headers to be passed through as a dictionary.
        :param extra_options: additional options to be used when executing the request
        :return: A configured requests.Session object.
        """
        session = Session()
        connection = self.get_connection(self.http_conn_id)
        self._set_base_url(connection)
        session = self._configure_session_from_auth(session, connection)  # type: ignore[arg-type]

        # Since get_conn can be called outside of run, we'll check this again
        extra_options = extra_options or {}

        if connection.extra or extra_options:
            # These are being passed from to _configure_session_from_extra, no manipulation has been done yet
            session = self._configure_session_from_extra(session, connection, extra_options)

        session = self._configure_session_from_mount_adapters(session)
        if self.default_headers:
            session.headers.update(self.default_headers)
        if headers:
            session.headers.update(headers)
        return session

    def _set_base_url(self, connection) -> None:
        host = connection.host or self.default_host
        schema = connection.schema or "http"
        extra = connection.extra_dejson
        self._srv_lookup_enabled = to_boolean(str(extra.get("srv_lookup", False)))
        # RFC 3986 (https://www.rfc-editor.org/rfc/rfc3986.html#page-16)
        if "://" in host:
            self.base_url = host
        else:
            self.base_url = f"{schema}://{host}" if host else f"{schema}://"
        if connection.port:
            self.base_url = f"{self.base_url}:{connection.port}"
        parsed = urlparse(self.base_url)
        if not parsed.scheme:
            raise ValueError(f"Invalid base URL: Missing scheme in {self.base_url}")
        if self._srv_lookup_enabled:
            # When SRV lookup is enabled, ``host`` is the SRV record name (e.g.
            # ``_http._tcp.example.com``), not a directly connectable hostname.
            self._srv_name = parsed.hostname
            self._srv_scheme = parsed.scheme
        self._base_url_initialized = True

    def _get_srv_base_urls(self) -> list[str]:
        """Resolve the SRV record into base URLs, in the order they should be tried."""
        return [
            f"{self._srv_scheme}://{target_host}:{target_port}"
            for target_host, target_port in self._resolve_srv_targets(cast("str", self._srv_name))
        ]

    def _resolve_srv_targets(self, host: str) -> list[tuple[str, int]]:
        """
        Resolve a DNS SRV record to ``(host, port)`` targets, in the order they should be tried.

        Requires the optional ``dnspython`` dependency.
        """
        try:
            import dns.exception
            import dns.resolver
        except ImportError as e:
            raise HttpSrvLookupException(
                "To use SRV DNS resolution in HttpHook, the 'dnspython' library must be installed. "
                "Install it via the 'srv' extra: pip install apache-airflow-providers-http[srv]"
            ) from e

        try:
            answers = dns.resolver.resolve(host, "SRV")
        except dns.exception.DNSException as e:
            self.log.error("Failed to resolve SRV record for %s: %s", host, e)
            raise HttpSrvLookupException(f"Failed to resolve SRV record for {host}: {e}") from e
        return _order_srv_targets(answers)

    def _configure_session_from_auth(self, session: Session, connection: Connection) -> Session:
        session.auth = self._extract_auth(connection)
        return session

    def _extract_auth(self, connection: Connection) -> Any | None:
        if connection.login:
            return self.auth_type(connection.login, connection.password)
        if self._auth_type:
            return self.auth_type()
        return None

    def _configure_session_from_extra(
        self, session: Session, connection, extra_options: dict[str, Any]
    ) -> Session:
        """
        Configure the session using both the extra field from the Connection and passed in extra_options.

        :param session: (Session)
        :param connection: HTTP Connection passed into Hook
        :param extra_options: (dict)
        :return: (Session)
        """
        # This is going to update self.merged_extra, which will be used below
        conn_extra_options, self.merged_extra = _process_extra_options_from_connection(
            connection, extra_options
        )

        session.proxies = self.merged_extra.get("proxies", self.merged_extra.get("proxy", {}))
        session.stream = self.merged_extra.get("stream", False)
        session.verify = self.merged_extra.get("verify", self.merged_extra.get("verify_ssl", True))
        session.cert = self.merged_extra.get("cert", None)
        session.max_redirects = cast("int", self.merged_extra.get("max_redirects", DEFAULT_REDIRECT_LIMIT))
        session.trust_env = self.merged_extra.get("trust_env", True)

        try:
            session.headers.update(conn_extra_options)
        except TypeError:
            self.log.warning("Connection to %s has invalid extra field.", connection.host)

        return session

    def _configure_session_from_mount_adapters(self, session: Session) -> Session:
        scheme = urlparse(self.base_url).scheme
        if not scheme:
            raise ValueError(
                f"Cannot mount adapters: {self.base_url} does not include a valid scheme (http or https)."
            )
        if self.adapter:
            session.mount(f"{scheme}://", self.adapter)
        elif self.keep_alive_adapter:
            session.mount("http://", self.keep_alive_adapter)
            session.mount("https://", self.keep_alive_adapter)
        return session

    def run(
        self,
        endpoint: str | None = None,
        data: dict[str, Any] | str | None = None,
        headers: dict[str, Any] | None = None,
        extra_options: dict[str, Any] | None = None,
        **request_kwargs: Any,
    ) -> Any:
        r"""
        Perform the request.

        :param endpoint: the endpoint to be called i.e. resource/v1/query?
        :param data: payload to be uploaded or request parameters
        :param headers: additional headers to be passed through as a dictionary
        :param extra_options: additional options to be used when executing the request
            i.e. {'check_response': False} to avoid checking raising exceptions on non
            2XX or 3XX status codes
        :param request_kwargs: Additional kwargs to pass when creating a request.
            For example, ``run(json=obj)`` is passed as ``requests.Request(json=obj)``
        """
        extra_options = extra_options or {}
        session = self.get_conn(headers, extra_options)  # This sets self.merged_extra, which is used later
        if self._srv_lookup_enabled:
            urls = [_url_from_endpoint(base_url, endpoint) for base_url in self._get_srv_base_urls()]
        else:
            urls = [self.url_from_endpoint(endpoint)]

        if self.method == "GET":
            # GET uses params
            req = Request(self.method, urls[0], params=data, headers=headers, **request_kwargs)
        elif self.method == "HEAD":
            # HEAD doesn't use params
            req = Request(self.method, urls[0], headers=headers, **request_kwargs)
        else:
            # Others use data
            req = Request(self.method, urls[0], data=data, headers=headers, **request_kwargs)

        for target_number, url in enumerate(urls, start=1):
            req.url = url
            prepped_request = session.prepare_request(req)
            self.log.debug("Sending '%s' to url: %s", self.method, url)

            try:
                # This is referencing self.merged_extra, which is update by _process ...
                return self.run_and_check(session, prepped_request, self.merged_extra)
            except ConnectionError as ex:
                if target_number == len(urls) or not _is_connect_failure(ex):
                    raise
                self.log.warning("Could not connect to %s, failing over to the next SRV target", url)

    def check_response(self, response: Response) -> None:
        """
        Check the status code and raise on failure.

        :param response: A requests response object.
        :raise HttpErrorException: If the response contains a status code not
            in the 2xx and 3xx range. It is an ``AirflowException`` that carries the
            status as ``http_status_code`` and the ``Retry-After`` wait as ``retry_after``.
        """
        try:
            response.raise_for_status()
        except HTTPError as e:
            self.log.error("HTTP error: %s", response.reason)
            self.log.error(response.text)
            raise HttpErrorException(
                f"{response.status_code}:{response.reason}",
                http_status_code=response.status_code,
                retry_after=_parse_retry_after(response.headers.get("Retry-After")),
            ) from e

    def run_and_check(
        self,
        session: Session,
        prepped_request: PreparedRequest,
        extra_options: dict[Any, Any],
    ) -> Any:
        """
        Grab extra options, actually run the request, and check the result.

        :param session: the session to be used to execute the request
        :param prepped_request: the prepared request generated in run()
        :param extra_options: additional options to be used when executing the request
            i.e. ``{'check_response': False}`` to avoid checking raising exceptions on non 2XX
            or 3XX status codes
        """
        settings = session.merge_environment_settings(
            prepped_request.url,
            proxies=session.proxies,
            stream=session.stream,
            verify=session.verify,
            cert=session.cert,
        )

        # Send the request.
        send_kwargs: dict[str, Any] = {
            "timeout": extra_options.get("timeout"),
            "allow_redirects": extra_options.get("allow_redirects", True),
        }
        send_kwargs.update(settings)

        try:
            response = session.send(prepped_request, **send_kwargs)

            if extra_options.get("check_response", True):
                self.check_response(response)
            return response

        except ConnectionError as ex:
            self.log.warning("%s Tenacity will retry to execute the operation", ex)
            raise ex

    def run_with_advanced_retry(self, _retry_args: dict[Any, Any], *args: Any, **kwargs: Any) -> Any:
        """
        Run the hook with retry.

        This is useful for connectors which might be disturbed by intermittent
        issues and should not instantly fail.

        :param _retry_args: Arguments which define the retry behaviour.
            See Tenacity documentation at https://github.com/jd/tenacity


        .. code-block:: python

            hook = HttpHook(http_conn_id="my_conn", method="GET")
            retry_args = dict(
                wait=tenacity.wait_exponential(),
                stop=tenacity.stop_after_attempt(10),
                retry=tenacity.retry_if_exception_type(Exception),
            )
            hook.run_with_advanced_retry(endpoint="v1/test", _retry_args=retry_args)

        """
        self._retry_obj = tenacity.Retrying(**_retry_args)

        return self._retry_obj(self.run, *args, **kwargs)

    def url_from_endpoint(self, endpoint: str | None) -> str:
        """
        Combine base url with endpoint.

        If SRV lookup is enabled on the connection, the SRV record is re-resolved and the
        first target is combined with the endpoint.
        """
        # Ensure base_url is set by initializing it if it hasn't been initialized yet
        if not self._base_url_initialized and not self.base_url:
            connection = self.get_connection(self.http_conn_id)
            self._set_base_url(connection)
        base_url = self._get_srv_base_urls()[0] if self._srv_lookup_enabled else self.base_url
        return _url_from_endpoint(base_url=base_url, endpoint=endpoint)

    def test_connection(self):
        """Test HTTP Connection."""
        try:
            self.run()
            return True, "Connection successfully tested"
        except Exception as e:
            return False, str(e)


class SessionConfig(BaseModel):
    """Configuration container for an asynchronous HTTP session."""

    base_url: str
    headers: dict[str, Any] | None = None
    auth: aiohttp.BasicAuth | None = None
    extra_options: dict[str, Any] | None = None
    connection_headers: set[str] = Field(default_factory=set)


class AsyncHttpSession(LoggingMixin):
    """
    Wrapper around an ``aiohttp.ClientSession`` providing a session bound ``HttpAsyncHook``.

    This class binds an asynchronous HTTP client session to an ``HttpAsyncHook`` and applies connection
    configuration, authentication, headers, and retry logic consistently across requests. A single
    ``AsyncHttpSession`` instance is intended to be used for multiple HTTP calls within the same logical session.

    :param hook: The ``HttpAsyncHook`` instance that owns this session and provides connection-level behavior
        such as retries and logging.
    :param request: A callable used to perform the underlying HTTP request. This is typically a bound
        ``aiohttp.ClientSession`` request method.
    :param config: Resolved session configuration containing base URL, headers, and authentication settings.
    """

    def __init__(
        self,
        hook: HttpAsyncHook,
        request: Callable[..., Awaitable[ClientResponse]],
        config: SessionConfig,
        method: str | None = None,
        session: aiohttp.ClientSession | None = None,
    ) -> None:
        super().__init__()
        self.method = method or hook.method
        self._hook = hook
        self._request = request
        self._session = session
        self.config = config

    @property
    def http_conn_id(self) -> str:
        return self._hook.http_conn_id

    @property
    def base_url(self) -> str:
        return self.config.base_url

    @property
    def retry_limit(self) -> int:
        return self._hook.retry_limit

    @property
    def retry_delay(self) -> float:
        return self._hook.retry_delay

    @property
    def headers(self) -> dict[str, Any] | None:
        return self.config.headers

    @property
    def extra_options(self) -> dict[str, Any] | None:
        return self.config.extra_options

    @property
    def auth(self) -> aiohttp.BasicAuth | None:
        return self.config.auth

    async def run(
        self,
        endpoint: str | None = None,
        data: dict[str, Any] | str | None = None,
        json: dict[str, Any] | str | None = None,
        headers: dict[str, Any] | None = None,
        extra_options: dict[str, Any] | None = None,
    ) -> ClientResponse:
        """
        Perform an asynchronous HTTP request call.

        :param endpoint: Endpoint to be called, i.e. ``resource/v1/query?``.
        :param data: Payload to be uploaded or request parameters.
        :param json: Payload to be uploaded as JSON.
        :param headers: Additional headers to be passed through as a dict.
        :param extra_options: Additional kwargs to pass when creating a request.
            For example, ``run(json=obj)`` is passed as
            ``aiohttp.ClientSession().get(json=obj)``.
        """
        caller_names = {str(name).lower() for name in headers or {}}
        merged_headers = {
            **{k: v for k, v in (self.headers or {}).items() if str(k).lower() not in caller_names},
            **(headers or {}),
        }
        connection_header_names = {
            name for name in self.config.connection_headers if name.lower() not in caller_names
        }
        extra_options = {**(self.extra_options or {}), **(extra_options or {})}
        if self._hook._srv_lookup_enabled:
            base_urls = await self._hook._get_srv_base_urls_async()
        else:
            base_urls = [self.base_url]
        # Sending an idempotent request again is safe, so only the other methods need tracking.
        tracker = None if self.method.upper() in _IDEMPOTENT_METHODS else _ResponseTracker()

        for target_number, base_url in enumerate(base_urls, start=1):
            url = _url_from_endpoint(base_url, endpoint)
            try:
                return await self._run_with_retries(
                    url,
                    data,
                    json,
                    merged_headers,
                    extra_options,
                    connection_header_names=connection_header_names,
                    can_fail_over=target_number < len(base_urls),
                    tracker=tracker,
                )
            except _CONNECT_ERRORS:
                if target_number == len(base_urls) or (tracker and tracker.answered):
                    raise
                self.log.warning("Could not connect to %s, failing over to the next SRV target", url)

        raise NotImplementedError  # should not reach this, but makes mypy happy

    async def _run_with_retries(
        self,
        url: str,
        data: dict[str, Any] | str | None,
        json: dict[str, Any] | str | None,
        merged_headers: dict[str, Any],
        extra_options: dict[str, Any],
        *,
        connection_header_names: set[str],
        can_fail_over: bool = False,
        tracker: _ResponseTracker | None = None,
    ) -> ClientResponse:
        """
        Send the request, retrying errors that may succeed on a later attempt.

        :param can_fail_over: Whether another SRV target is left to try. If so, errors raised while
            opening the connection are not retried here, so the caller can fail over at once.
        :param tracker: Set for non-idempotent methods. Once a server has answered an attempt, a later
            connection error in it (an unreachable redirect target) is not retried.
        """
        from tenacity import AsyncRetrying, stop_after_attempt, wait_fixed

        def should_retry(exception: BaseException) -> bool:
            if isinstance(exception, _CONNECT_ERRORS) and (can_fail_over or (tracker and tracker.answered)):
                return False
            return _retryable_error_async(exception, method=self.method)

        check_response = extra_options.pop("check_response", True)
        unsupported_options = _AIOHTTP_UNSUPPORTED_EXTRA_OPTIONS & extra_options.keys()
        if unsupported_options:
            self.log.warning(
                "Ignoring connection extra option(s) %s: not supported by HttpAsyncHook.",
                ", ".join(sorted(unsupported_options)),
            )
            for option in unsupported_options:
                extra_options.pop(option)

        async def request_func() -> ClientResponse:
            if tracker:
                tracker.answered = False
            response = await self._send(
                url,
                data=data,
                json=json,
                headers=merged_headers,
                extra_options=extra_options,
                connection_header_names=connection_header_names,
                tracker=tracker,
            )
            if check_response:
                response.raise_for_status()
            return response

        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(self.retry_limit),
            wait=wait_fixed(self.retry_delay),
            retry=retry_if_exception(should_retry),
            reraise=True,
        ):
            with attempt:
                try:
                    return await request_func()
                except ClientResponseError as e:
                    self.log.warning(
                        "[Try %d of %d] Request to %s failed.",
                        attempt.retry_state.attempt_number,
                        self.retry_limit,
                        url,
                    )
                    raise e
                except (aiohttp.ClientConnectionError, TimeoutError) as e:
                    self.log.warning(
                        "[Try %d of %d] Request to %s failed: %r",
                        attempt.retry_state.attempt_number,
                        self.retry_limit,
                        url,
                        e,
                    )
                    raise

        raise NotImplementedError  # should not reach this, but makes mypy happy

    async def _send(
        self,
        url: str,
        *,
        data: dict[str, Any] | str | None,
        json: dict[str, Any] | str | None,
        headers: dict[str, Any],
        extra_options: dict[str, Any],
        connection_header_names: set[str],
        tracker: _ResponseTracker | None = None,
    ) -> ClientResponse:
        extra_options = dict(extra_options)
        if connection_header_names or tracker:
            # A per-request middlewares= replaces the session's (except None), middlewares=() included; keep that.
            request_middlewares = extra_options.get("middlewares")
            if request_middlewares is None:
                other_middlewares = tuple(self._session._middlewares) if self._session is not None else ()
            else:
                other_middlewares = tuple(request_middlewares)
            header_middlewares = (
                (_build_connection_header_middleware(connection_header_names),)
                if connection_header_names
                else ()
            )
            # The tracker goes last, closest to the network, so it sees every response.
            extra_options["middlewares"] = (
                *header_middlewares,
                *other_middlewares,
                *((tracker,) if tracker else ()),
            )
        return await self._request(
            url,
            params=data if self.method == "GET" else None,
            data=data if self.method in {"POST", "PUT", "PATCH", "DELETE"} else None,
            json=json,
            headers=headers,
            auth=self.auth,
            **extra_options,
        )


class HttpAsyncHook(BaseHook):
    """
    Interact with HTTP servers asynchronously.

    :param method: the API method to be called
    :param http_conn_id: http connection id that has the base
        API url i.e https://www.google.com/ and optional authentication credentials. Default
        headers can also be specified in the Extra field in json format.
    :param auth_type: The auth type for the service
    :param retry_limit: Maximum number of times to retry this job if it fails  (default is 3).
        Connection errors and timeouts that can happen after the request was sent, such as a server
        disconnect, are retried only for idempotent methods (``GET``, ``HEAD``, ``OPTIONS``, ``TRACE``,
        ``PUT``, ``DELETE``), so a ``POST`` is not sent twice. The same applies when a server answers with
        a redirect and the redirect target cannot be reached.
    :param retry_delay: Delay between retry attempts (default is 1.0)

    Extra also supports resolving ``host`` via a DNS SRV record:

    * ``srv_lookup`` (bool): treat ``host`` as an SRV record name, e.g. ``_http._tcp.example.com``.
    """

    conn_name_attr = "http_conn_id"
    default_conn_name = "http_default"
    conn_type = "http"
    hook_name = "HTTP"

    def __init__(
        self,
        method: str = "POST",
        http_conn_id: str = default_conn_name,
        auth_type: Any = aiohttp.BasicAuth,
        retry_limit: int = 3,
        retry_delay: float = 1.0,
    ) -> None:
        self.http_conn_id = http_conn_id
        self.method = method.upper()
        self.base_url: str = ""
        self._retry_obj: Callable[..., Any]
        self.auth_type: Any = auth_type
        if retry_limit < 1:
            raise ValueError("Retry limit must be greater or equal to 1")
        self.retry_limit = retry_limit
        self.retry_delay = retry_delay
        self._config: SessionConfig | None = None
        self._srv_lookup_enabled: bool = False
        self._srv_name: str | None = None
        self._srv_scheme: str = "http"

    def _get_request_func(
        self, session: aiohttp.ClientSession, method: str | None = None
    ) -> Callable[..., Any]:
        http_method = method or self.method
        if http_method == "GET":
            return session.get
        if http_method == "POST":
            return session.post
        if http_method == "PATCH":
            return session.patch
        if http_method == "HEAD":
            return session.head
        if http_method == "PUT":
            return session.put
        if http_method == "DELETE":
            return session.delete
        if http_method == "OPTIONS":
            return session.options
        raise HttpMethodException(f"Unexpected HTTP Method: {http_method}")

    async def config(self) -> SessionConfig:
        if not self._config:
            from airflow.providers.common.compat.connection import get_async_connection

            base_url: str = self.base_url
            auth: aiohttp.BasicAuth | None = None
            headers: dict[str, Any] = {}
            extra_options: dict[str, Any] = {}
            connection_headers: set[str] = set()

            if self.http_conn_id:
                conn = await get_async_connection(conn_id=self.http_conn_id, hook=self)

                if conn.host and "://" in conn.host:
                    base_url = conn.host
                else:
                    schema = conn.schema or "http"
                    base_url = f"{schema}://{conn.host or ''}"

                if conn.port:
                    base_url += f":{conn.port}"

                if conn.login:
                    auth = self.auth_type(conn.login, conn.password)

                if conn.extra:
                    conn_extra_options, extra_options = _process_extra_options_from_connection(
                        conn=conn, extra_options={}
                    )
                    headers.update(conn_extra_options)
                    connection_headers = set(conn_extra_options)

                extra = conn.extra_dejson
                self._srv_lookup_enabled = to_boolean(str(extra.get("srv_lookup", False)))
                if self._srv_lookup_enabled:
                    # When SRV lookup is enabled, ``host`` is the SRV record name (e.g.
                    # ``_http._tcp.example.com``), not a directly connectable hostname.
                    parsed = urlparse(base_url)
                    self._srv_name = parsed.hostname
                    self._srv_scheme = parsed.scheme

            self._config = SessionConfig(
                base_url=base_url,
                headers=headers,
                auth=auth,
                extra_options=extra_options,
                connection_headers=connection_headers,
            )
        return self._config

    async def _get_srv_base_urls_async(self) -> list[str]:
        """Resolve the SRV record into base URLs, in the order they should be tried."""
        return [
            f"{self._srv_scheme}://{target_host}:{target_port}"
            for target_host, target_port in await self._resolve_srv_targets_async(cast("str", self._srv_name))
        ]

    async def _resolve_srv_targets_async(self, host: str) -> list[tuple[str, int]]:
        """
        Resolve a DNS SRV record to ordered ``(host, port)`` targets without blocking the event loop.

        Requires the optional ``dnspython`` dependency.
        """
        try:
            import dns.asyncresolver
            import dns.exception
        except ImportError as e:
            raise HttpSrvLookupException(
                "To use SRV DNS resolution in HttpAsyncHook, the 'dnspython' library must be installed. "
                "Install it via the 'srv' extra: pip install apache-airflow-providers-http[srv]"
            ) from e

        try:
            answers = await dns.asyncresolver.resolve(host, "SRV")
        except dns.exception.DNSException as e:
            self.log.error("Failed to resolve SRV record for %s: %s", host, e)
            raise HttpSrvLookupException(f"Failed to resolve SRV record for {host}: {e}") from e
        return _order_srv_targets(answers)

    @asynccontextmanager
    async def session(self, method: str | None = None) -> AsyncGenerator[AsyncHttpSession, None]:
        """
        Create an ``AsyncHttpSession`` bound to a single ``aiohttp.ClientSession``.

        Airflow connection resolution happens exactly once here.

        :param method: Optional HTTP method to be used for requests made by the returned session.
            If provided, this value overrides the hook's configured default method.
        """
        async with aiohttp.ClientSession() as session:
            request = self._get_request_func(session=session, method=method)
            config = await self.config()
            yield AsyncHttpSession(hook=self, request=request, config=config, method=method, session=session)

    async def run(
        self,
        session: aiohttp.ClientSession | None = None,
        endpoint: str | None = None,
        data: dict[str, Any] | str | None = None,
        json: dict[str, Any] | str | None = None,
        headers: dict[str, Any] | None = None,
        extra_options: dict[str, Any] | None = None,
    ) -> ClientResponse:
        """
        Perform an asynchronous HTTP request call.

        :param session: ``aiohttp.ClientSession``
        :param endpoint: Endpoint to be called, i.e. ``resource/v1/query?``.
        :param data: Payload to be uploaded or request parameters.
        :param json: Payload to be uploaded as JSON.
        :param headers: Additional headers to be passed through as a dict.
        :param extra_options: Additional kwargs to pass when creating a request.
            For example, ``run(json=obj)`` is passed as
            ``aiohttp.ClientSession().get(json=obj)``.
        """
        try:
            if session is not None:
                request = self._get_request_func(session=session)
                config = await self.config()
                return await AsyncHttpSession(hook=self, request=request, config=config, session=session).run(
                    endpoint=endpoint, data=data, json=json, headers=headers, extra_options=extra_options
                )

            async with self.session() as http:
                return await http.run(
                    endpoint=endpoint, data=data, json=json, headers=headers, extra_options=extra_options
                )
        except ClientResponseError as e:
            raise HttpErrorException(
                f"{e.status}:{e.message}",
                http_status_code=e.status,
                retry_after=_parse_retry_after(e.headers.get("Retry-After") if e.headers else None),
            ) from e
