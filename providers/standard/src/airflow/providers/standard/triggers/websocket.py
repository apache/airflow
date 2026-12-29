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

import asyncio
import inspect
import logging
import re
from collections.abc import AsyncIterator, Callable
from copy import copy
from functools import partial
from types import CoroutineType
from typing import Any
from urllib.parse import urlsplit

from packaging.version import Version

from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.triggers.base import BaseTrigger, TriggerEvent

try:
    import websockets

    if Version(websockets.__version__) < Version("17.4"):
        raise AirflowOptionalProviderFeatureException(
            "WebSocketTrigger requires websockets>=17.4. Install apache-airflow-providers-standard[websocket]."
        )

    from websockets.asyncio.client import ClientConnection, connect
    from websockets.datastructures import Headers
    from websockets.exceptions import (
        ConnectionClosed,
        InvalidHeaderValue,
        InvalidProxyStatus,
        InvalidStatus,
        InvalidURI,
        WebSocketException,
    )
    from websockets.uri import WebSocketURI, parse_uri
except ModuleNotFoundError as exc:
    if exc.name not in {"websockets", "websockets.asyncio"}:
        raise
    raise AirflowOptionalProviderFeatureException(
        "WebSocketTrigger requires the apache-airflow-providers-standard[websocket] extra."
    ) from exc


# HTTP field names are tokens (RFC 9110, sections 5.1 and 5.6.2).
_HEADER_NAME = re.compile(r"[!#$%&'*+.^_`|~0-9A-Za-z-]+")
_URL_UNSAFE = re.compile(r"[\s\x00-\x1f\x7f]")
_RESERVED_HEADERS = {
    "connection",
    "content-length",
    "host",
    "proxy-authorization",
    "proxy-connection",
    "transfer-encoding",
    "upgrade",
}


class _ClientLogger(logging.LoggerAdapter[logging.Logger]):
    """Suppress wire logs even when the shared WebSocket logger is set to DEBUG."""

    def isEnabledFor(self, level: int) -> bool:
        return level >= logging.WARNING and super().isEnabledFor(level)


_CLIENT_LOGGER = _ClientLogger(logging.getLogger("websockets.client"), {})


def _validate_url(url: str) -> WebSocketURI:
    try:
        # URL parsers can strip whitespace and treat port zero as the default port.
        if _URL_UNSAFE.search(url) or urlsplit(url).port == 0:
            raise ValueError
        return parse_uri(url)
    except (InvalidURI, ValueError):
        raise ValueError("Invalid WebSocket URL. Provide a ws:// or wss:// endpoint.") from None


class _SameOriginConnect(connect):
    """Check every redirect before websockets opens the next connection."""

    def process_redirect(self, exc: Exception) -> Exception | str:
        if isinstance(exc, InvalidStatus):
            locations = exc.response.headers.get_all("Location")
            if len(locations) != 1 or _URL_UNSAFE.search(locations[0]):
                return exc
        try:
            target = super().process_redirect(exc)
            if isinstance(target, Exception):
                return target
            new = _validate_url(target)
        except (InvalidURI, ValueError):
            # Report only the HTTP status, never the peer-provided Location.
            return exc
        old = self.ws_uri
        if (new.secure, new.host, new.port, new.user_info) != (old.secure, old.host, old.port, old.user_info):
            return exc
        return target


def _is_async_or_generator(func: object) -> bool:
    return (
        inspect.iscoroutinefunction(func)
        or inspect.isasyncgenfunction(func)
        or inspect.isgeneratorfunction(func)
    )


def _check_filter_wrapper(wrapper: object, *, args: tuple[object, ...]) -> bool:
    """Stop unwrapping at an async or generator wrapper, even if it wraps a sync function."""
    if inspect.isfunction(wrapper):
        inspect.signature(wrapper, follow_wrapped=False).bind(*args)
    return _is_async_or_generator(wrapper)


def _load_message_filter(path: str) -> Callable[[str], object]:
    """Check the filter before a request can start remote work."""
    try:
        callback = import_string(path)
    except (Exception, asyncio.CancelledError) as exc:
        raise ImportError(f"Cannot import message_filter ({type(exc).__name__})") from None
    if not callable(callback):
        raise TypeError("message_filter must be callable")

    try:
        inspect.signature(callback).bind("")
        try:
            actual = inspect.signature(callback, follow_wrapped=False)
        except ValueError as exc:
            # Native wrappers may expose only the public signature. An invalid partial
            # also raises ValueError, but chains the argument binding error.
            if isinstance(exc.__cause__, TypeError):
                raise
        else:
            actual.bind("")

        # unwrap() exposes the inner functions of a bound method without their receiver.
        args = (callback.__self__, "") if inspect.ismethod(callback) else ("",)
        target = inspect.unwrap(callback, stop=partial(_check_filter_wrapper, args=args))
        if isinstance(target, partial):
            target = inspect.unwrap(target.func, stop=_is_async_or_generator)
        if not inspect.isroutine(target):
            target = inspect.unwrap(type(target).__call__, stop=_is_async_or_generator)
        asynchronous_or_generator = _is_async_or_generator(target)
    except (Exception, asyncio.CancelledError):
        raise TypeError(
            "message_filter must have an inspectable signature accepting one positional text argument"
        ) from None
    if asynchronous_or_generator:
        raise TypeError("message_filter must be synchronous and cannot be a generator")
    return callback


def _apply_message_filter(callback: Callable[[str], object], reply: str) -> bool:
    """Keep filter errors, including StopIteration, from crossing the thread boundary."""
    try:
        result = callback(reply)
    except (Exception, asyncio.CancelledError) as exc:
        # Only the callback can raise CancelledError here. Airflow cancels the awaiting task.
        raise RuntimeError(f"WebSocket message_filter failed ({type(exc).__name__})") from None
    if type(result) is CoroutineType and inspect.getcoroutinestate(result) == inspect.CORO_CREATED:
        result.close()
    if type(result) is not bool:
        raise TypeError("message_filter must return a bool synchronously")
    return result


async def _receive_reply(socket: ClientConnection, message_filter: Callable[[str], object] | None) -> str:
    while True:
        reply = await socket.recv()
        if not isinstance(reply, str):
            raise TypeError("WebSocketTrigger requires a text reply")
        # Airflow stores the event in next_kwargs (JSONB on PostgreSQL).
        if "\x00" in reply:
            raise ValueError("WebSocket reply contains a NUL character")
        if message_filter is None or await asyncio.to_thread(_apply_message_filter, message_filter, reply):
            return reply


class WebSocketTrigger(BaseTrigger):
    """
    Open a WebSocket, optionally send a text request, and fire on the first matching text reply.

    The event payload is the unmodified reply. The resuming operator decides what it means.
    A triggerer failover can also send the request concurrently, so the server must
    handle duplicate requests safely. Redirects must preserve the origin and credentials.

    :param url: WebSocket endpoint using ``ws://`` or ``wss://``.
    :param message_to_send: Text to send after connecting. Omit to wait without sending.
    :param headers: Additional HTTP headers for the opening handshake.
    :param message_filter: Dotted path to a synchronous callable installed on each triggerer.
        It receives one positional text reply and must return a bool. False keeps listening.
        Omit to accept the first text reply. Exceptions fail the trigger. Keep the filter quick
        and free of side effects because its worker thread can finish after cancellation.
    """

    def __init__(
        self,
        *,
        url: str,
        message_to_send: str | None = None,
        headers: dict[str, str] | None = None,
        message_filter: str | None = None,
    ) -> None:
        super().__init__()
        self.url = url
        self.message_to_send = message_to_send
        self.headers = copy(headers)
        self.message_filter = message_filter
        self._validate_arguments()

    def _validate_arguments(self) -> None:
        if not isinstance(self.url, str):
            raise TypeError("WebSocket URL must be a string")
        if self.message_to_send is not None and not isinstance(self.message_to_send, str):
            raise TypeError("message_to_send must be text")
        if self.message_filter is not None and not isinstance(self.message_filter, str):
            raise TypeError("message_filter must be a dotted import path")
        if self.headers is not None and (
            not isinstance(self.headers, dict)
            or any(not isinstance(k, str) or not isinstance(v, str) for k, v in self.headers.items())
        ):
            raise TypeError("headers must be a dictionary of strings")
        # These keys are interpreted as metadata by Airflow's serializers before run().
        if self.headers and self.headers.keys() & {"__classname__", "__id__", "__type", "__var"}:
            raise ValueError("Header name is reserved for Airflow serialization")

    def _validate_request(self) -> None:
        # start_from_trigger can render these attributes in place after construction.
        self._validate_arguments()
        uri = _validate_url(self.url)

        if self.message_to_send is not None:
            try:
                self.message_to_send.encode("utf-8")
            except UnicodeEncodeError:
                raise ValueError("message_to_send must be valid UTF-8 text") from None

        headers = Headers()
        for name, value in (self.headers or {}).items():
            if not _HEADER_NAME.fullmatch(name):
                raise ValueError("Invalid HTTP header name")
            key = name.lower()
            if key in _RESERVED_HEADERS or key.startswith("sec-websocket-"):
                raise ValueError("This HTTP header is reserved")
            if key == "authorization" and uri.user_info is not None:
                raise ValueError("Provide either URL credentials or an Authorization header")
            if name in headers:
                raise ValueError("Found duplicate HTTP header names")
            try:
                headers[name] = value
            except InvalidHeaderValue:
                raise ValueError("Invalid HTTP header value") from None

    def __repr__(self) -> str:
        # BaseTrigger includes all serialized arguments, which may contain credentials.
        return f"<{type(self).__name__}>"

    def serialize(self) -> tuple[str, dict[str, Any]]:
        """Return the class path and arguments needed to reopen the connection."""
        return (
            "airflow.providers.standard.triggers.websocket.WebSocketTrigger",
            {
                "url": self.url,
                "message_to_send": self.message_to_send,
                "headers": copy(self.headers),
                "message_filter": self.message_filter,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        """Wait for one reply, releasing the connection before handing control back to Airflow."""
        self._validate_request()
        message_filter = None
        if self.message_filter is not None:
            message_filter = await asyncio.to_thread(_load_message_filter, self.message_filter)

        socket = None
        stage = "connect"
        try:
            async with _SameOriginConnect(
                self.url, additional_headers=self.headers, close_timeout=1, logger=_CLIENT_LOGGER
            ) as socket:
                if self.message_to_send is not None:
                    stage = "send"
                    await socket.send(self.message_to_send)
                stage = "receive"
                reply = await _receive_reply(socket, message_filter)
                stage = "close"
        except asyncio.CancelledError:
            # Interrupted close handshakes lose their timeout. close() resumes the same deadline.
            if socket is not None:
                await socket.close()
            raise
        except TimeoutError:
            raise TimeoutError(f"WebSocket {stage} timed out") from None
        except (WebSocketException, OSError) as exc:
            # The peer can include sensitive data in handshake errors and close reasons.
            detail = type(exc).__name__
            if isinstance(exc, InvalidStatus):
                detail = f"HTTP {exc.response.status_code}"
            elif isinstance(exc, InvalidProxyStatus):
                detail = f"proxy HTTP {exc.response.status_code}"
            elif isinstance(exc, ConnectionClosed):
                if exc.rcvd is not None:
                    detail += f", received {exc.rcvd.code}"
                if exc.sent is not None:
                    detail += f", sent {exc.sent.code}"
            raise ConnectionError(f"WebSocket {stage} failed ({detail})") from None

        yield TriggerEvent(reply)
