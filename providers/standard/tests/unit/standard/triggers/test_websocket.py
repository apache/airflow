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
import importlib
import inspect
import logging
import socket as socket_module
import ssl
import sys
import threading
import traceback
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from functools import lru_cache, partial, wraps
from http import HTTPStatus
from types import SimpleNamespace
from unittest import mock

import pytest
import websockets
from websockets.asyncio.client import ClientConnection
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, InvalidProxyStatus, InvalidStatus, WebSocketException
from websockets.frames import Close
from websockets.http11 import Response

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.standard.triggers.websocket import WebSocketTrigger
from airflow.triggers.base import StartTriggerArgs, TriggerEvent

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS


@pytest.fixture(autouse=True)
def bypass_loopback_proxy(monkeypatch):
    monkeypatch.setenv("no_proxy", "127.0.0.1,localhost")
    monkeypatch.setenv("NO_PROXY", "127.0.0.1,localhost")


@asynccontextmanager
async def websocket_server(handler, **kwargs) -> AsyncIterator[str]:
    async with asyncio.timeout(10), serve(handler, "127.0.0.1", 0, **kwargs) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


@asynccontextmanager
async def stalled_close_server() -> AsyncIterator[str]:
    release = asyncio.Event()

    async def handle(socket):
        socket.transport.pause_reading()
        try:
            await socket.send("done")
            await release.wait()
        finally:
            socket.transport.resume_reading()

    async with websocket_server(handle) as url:
        try:
            yield url
        finally:
            release.set()


def _is_result(message: str) -> bool:
    return message not in {"ack", "progress"}


class _SyncFilter:
    def __call__(self, message: str) -> bool:
        return message == "done"


def _matches(expected: str, message: str) -> bool:
    return message == expected


@wraps(_matches)
def _missing_argument(message):
    return True


class _InvalidCallable:
    @wraps(_SyncFilter.__call__)
    def __call__(self):
        return True


def _decorate_method(method):
    @wraps(method)
    def wrapper(self, message):
        return method(self, message)

    return wrapper


class _MethodFilter:
    @_decorate_method
    @wraps(_SyncFilter.__call__)
    def missing_argument(self, message, extra):
        return True

    @_decorate_method
    @_decorate_method
    def matches(self, message):
        return message == "done"


class _OpaqueFilter(_SyncFilter):
    @property
    def __signature__(self):
        raise ValueError("private")


class _CancelledSignature(_SyncFilter):
    @property
    def __signature__(self):
        raise asyncio.CancelledError("private")


class _AsyncFilter:
    async def __call__(self, message: str) -> bool:
        return message == "done"


def _generator_filter(message):
    yield message


async def _async_generator_filter(message):
    yield message


def _wrapped(callback):
    @wraps(callback)
    def wrapper(*args, **kwargs):
        return callback(*args, **kwargs)

    return wrapper


class _WrappedAsyncFilter:
    __call__ = _wrapped(_AsyncFilter.__call__)


class TestWebSocketTrigger:
    def test_filter_must_be_an_import_path(self):
        with pytest.raises(TypeError, match="message_filter must be a dotted import path"):
            WebSocketTrigger(url="ws://example.org", message_filter=_is_result)

    def test_serialization(self):
        kwargs = {
            "url": "wss://example.org/jobs?key=private",
            "headers": {"X-Request-ID": "request-7"},
            "message_to_send": "watch job 7",
            "message_filter": f"{__name__}._is_result",
        }
        trigger = WebSocketTrigger(**kwargs)
        path, serialized = trigger.serialize()
        assert path == "airflow.providers.standard.triggers.websocket.WebSocketTrigger"
        assert serialized == kwargs
        assert "private" not in repr(trigger)
        assert "request-7" not in repr(trigger)
        assert "watch job 7" not in repr(trigger)

    @pytest.mark.skipif(not AIRFLOW_V_3_3_PLUS, reason="Requires the Task SDK serializer")
    def test_sdk_serialization_round_trip(self):
        from airflow.sdk.serde import deserialize, serialize

        original = WebSocketTrigger(
            url="wss://example.org",
            headers={"X-Request-ID": "R7"},
            message_to_send="",
            message_filter=f"{__name__}._is_result",
        )
        path, kwargs = original.serialize()
        restored = WebSocketTrigger(**deserialize(serialize(kwargs)))
        assert restored.serialize() == (path, kwargs)

    @pytest.mark.parametrize("name", ["__classname__", "__id__", "__type", "__var"])
    def test_serializer_keys_rejected_before_deferral(self, name):
        with pytest.raises(ValueError, match="reserved for Airflow serialization"):
            WebSocketTrigger(url="wss://example.org", headers={name: "secret"})

    def test_headers_are_copied_on_input_and_serialization(self):
        headers = {"X-ID": "original"}
        trigger = WebSocketTrigger(url="wss://example.org", headers=headers)
        headers["X-ID"] = "changed"
        _, kwargs = trigger.serialize()
        assert kwargs["headers"] == {"X-ID": "original"}
        kwargs["headers"]["X-ID"] = "changed again"
        assert trigger.headers == {"X-ID": "original"}

    @pytest.mark.parametrize("missing", ["websockets", "websockets.asyncio"])
    def test_missing_websockets_extra(self, monkeypatch, missing):
        monkeypatch.delitem(sys.modules, "websockets.asyncio.client")
        monkeypatch.delitem(sys.modules, "websockets.asyncio")
        if missing == "websockets":
            monkeypatch.setitem(sys.modules, "websockets", None)
        else:
            # Older versions installed the package without an asyncio subpackage.
            monkeypatch.setattr(sys.modules["websockets"], "__path__", [])
        monkeypatch.delitem(sys.modules, WebSocketTrigger.__module__)
        with pytest.raises(AirflowOptionalProviderFeatureException, match=r"standard\[websocket\]"):
            importlib.import_module(WebSocketTrigger.__module__)

    @pytest.mark.parametrize("version", ["15.0.1", "17.3", "17.4rc1"])
    def test_unsupported_websockets_version(self, monkeypatch, version):
        monkeypatch.setattr(websockets, "__version__", version)
        monkeypatch.delitem(sys.modules, WebSocketTrigger.__module__)
        with pytest.raises(AirflowOptionalProviderFeatureException, match=r"websockets>=17\.4"):
            importlib.import_module(WebSocketTrigger.__module__)

    @pytest.mark.parametrize("missing", ["websockets.asyncio.client", "websockets.uri"])
    def test_broken_installation_is_not_hidden(self, monkeypatch, missing):
        monkeypatch.setitem(sys.modules, missing, None)
        monkeypatch.delitem(sys.modules, WebSocketTrigger.__module__)
        with pytest.raises(ModuleNotFoundError) as exc:
            importlib.import_module(WebSocketTrigger.__module__)
        assert exc.value.name == missing

    @pytest.mark.parametrize(
        "kwargs",
        [
            {"url": 42},
            {"message_to_send": b"start"},
            {"headers": {42: "value"}},
            {"headers": {"X-ID": 42}},
            {"headers": ["foo"]},
        ],
    )
    def test_invalid_request_arguments(self, kwargs):
        with pytest.raises(TypeError):
            WebSocketTrigger(**{"url": "ws://example.org", **kwargs})

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("kwargs", "error"),
        [
            ({"url": "https://example.org"}, "URL"),
            ({"url": "ws://"}, "URL"),
            ({"url": "wss://example.org:invalid"}, "URL"),
            ({"url": "ws://example.org:0"}, "URL"),
            ({"url": "wss://[::1]:0/jobs"}, "URL"),
            ({"url": "ws://example.org/a b"}, "URL"),
            ({"url": "ws://example.org\n"}, "URL"),
            ({"url": "ws://example.org/\x00"}, "URL"),
            ({"headers": {"": "empty"}}, "header name"),
            ({"headers": {"X ID": "space"}}, "header name"),
            ({"headers": {"X-ID\r\n": "invalid"}}, "header name"),
            ({"headers": {"X-ID": "private\n"}}, "header value"),
            ({"headers": {"X-ID": "\u20ac"}}, "header value"),
            ({"headers": {"X-ID": "one", "x-id": "two"}}, "duplicate"),
            (
                {"url": "wss://user:private@example.org", "headers": {"authorization": "private"}},
                "Authorization",
            ),
            ({"message_to_send": "private\ud800"}, "UTF-8"),
        ],
    )
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_invalid_exchange_fails_before_connecting(self, connect, kwargs, error):
        trigger = WebSocketTrigger(**{"url": "wss://example.org", **kwargs})
        with pytest.raises(ValueError, match=error) as exc:
            await anext(trigger.run())
        assert "private" not in str(exc.value)
        connect.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "name",
        [
            "HoSt",
            "Connection",
            "Upgrade",
            "Sec-WebSocket-Key",
            "sec-websocket-protocol",
            "Proxy-Authorization",
            "proxy-connection",
            "Content-Length",
            "TRANSFER-encoding",
        ],
    )
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_reserved_handshake_headers(self, connect, name):
        trigger = WebSocketTrigger(url="wss://example.org", headers={name: "override"})
        with pytest.raises(ValueError, match="reserved"):
            await anext(trigger.run())
        connect.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="The triggerer renders templated fields from Airflow 3.3"
    )
    async def test_rendered_request(self):
        from airflow.sdk import BaseOperator

        class WatchOperator(BaseOperator):
            start_from_trigger = True
            template_fields = ("url", "headers", "message_to_send")
            start_trigger_args = StartTriggerArgs(
                trigger_cls="airflow.providers.standard.triggers.websocket.WebSocketTrigger",
                trigger_kwargs={
                    "url": "{{ endpoint }}",
                    "headers": {"X-ID": "{{ job }}"},
                    "message_to_send": "{{ action }}",
                },
                next_method="execute_complete",
            )

        task = WatchOperator(task_id="watch")
        requests = []

        async def handle(socket):
            requests.append((socket.request.path, socket.request.headers["X-ID"], await socket.recv()))
            await socket.send("done")

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(**task.start_trigger_args.trigger_kwargs)
            trigger.task_instance = SimpleNamespace(task=task, task_id=task.task_id)
            trigger.render_template_fields(
                context={"endpoint": url + "/a%20b", "job": "R7", "action": "watch"}
            )
            assert [event.payload async for event in trigger.run()] == ["done"]
        assert requests == [("/a%20b", "R7", "watch")]

    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="The triggerer renders templated fields from Airflow 3.3"
    )
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_invalid_rendered_header(self, connect):
        trigger = WebSocketTrigger(url="wss://example.org", headers={"X-ID": "{{ job }}"})
        trigger.template_fields = ("headers",)
        trigger.render_template_fields(context={"job": "invalid\nvalue"})
        with pytest.raises(ValueError, match="header value"):
            await anext(trigger.run())
        connect.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_message_type_checked_after_construction(self, connect):
        trigger = WebSocketTrigger(url="wss://example.org", message_to_send="valid")
        trigger.message_to_send = b"invalid"
        with pytest.raises(TypeError, match="message_to_send"):
            await anext(trigger.run())
        connect.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("request_text", "reply"), [(None, ""), ("", "ack"), ("watch", '{"status":"failed"}')]
    )
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_single_exchange(self, connect, request_text, reply):
        socket = mock.create_autospec(ClientConnection, instance=True)
        connect.return_value.__aenter__.return_value = socket
        socket.recv.return_value = reply
        headers = {"X-Request-ID": "request-7", "Authorization": "Bearer example"}
        trigger = WebSocketTrigger(url="wss://example.org", headers=headers, message_to_send=request_text)

        events = trigger.run()
        assert await anext(events) == TriggerEvent(reply)
        connect.assert_called_once_with(
            "wss://example.org", additional_headers=headers, close_timeout=1, logger=mock.ANY
        )
        if request_text is None:
            socket.send.assert_not_awaited()
        else:
            socket.send.assert_awaited_once_with(request_text)
        socket.recv.assert_awaited_once_with()
        connect.return_value.__aexit__.assert_awaited_once()
        with pytest.raises(StopAsyncIteration):
            await anext(events)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reply", ["", '  {"status": "failed"} ', "done"])
    async def test_filter_waits_for_first_match_on_same_connection(self, reply):
        requests = []

        async def handle(socket):
            requests.append(await socket.recv())
            for message in ("ack", "progress", reply, "later"):
                await socket.send(message)

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(
                url=url, message_to_send="watch", message_filter=f"{__name__}._is_result"
            )
            _, kwargs = trigger.serialize()
            restored = WebSocketTrigger(**kwargs)
            assert [event.payload async for event in restored.run()] == [reply]
        assert requests == ["watch"]

    @pytest.mark.asyncio
    async def test_close_before_match_fails(self):
        async def handle(socket):
            await socket.send("ack")

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(url=url, message_filter=f"{__name__}._is_result")
            with pytest.raises(ConnectionError, match="receive.*received 1000"):
                await anext(trigger.run())

    @pytest.mark.asyncio
    @pytest.mark.parametrize("path", ["missing_filter", "missing_module.filter", "asyncio.missing_filter"])
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_missing_filter_fails_before_connecting(self, connect, path):
        trigger = WebSocketTrigger(url="wss://example.org", message_to_send="start", message_filter=path)
        with pytest.raises(ImportError, match="message_filter") as exc:
            await anext(trigger.run())
        assert path not in str(exc.value)
        connect.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    @mock.patch("airflow.providers.standard.triggers.websocket.import_string", autospec=True)
    async def test_filter_import_cancellation_is_a_configuration_error(self, load, connect):
        load.side_effect = asyncio.CancelledError("private")
        trigger = WebSocketTrigger(
            url="wss://example.org", message_to_send="start", message_filter="module.check"
        )
        with pytest.raises(ImportError, match="message_filter") as exc:
            await anext(trigger.run())
        assert "private" not in "".join(traceback.format_exception(exc.value))
        connect.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "callback",
        [
            None,
            lambda: True,
            lambda message, expected_id: True,
            lambda message, *, expected_id: True,
            asyncio.sleep,
            _AsyncFilter(),
            _generator_filter,
            _async_generator_filter,
            _wrapped(asyncio.sleep),
            _wrapped(_AsyncFilter()),
            _WrappedAsyncFilter(),
            partial(_wrapped(asyncio.sleep), 0),
            _wrapped(wraps(_is_result)(lambda: True)),
            _CancelledSignature(),
            _wrapped(lambda message, expected_id: True),
            wraps(_is_result)(lambda: True),
            partial(_AsyncFilter()),
            partial(_missing_argument, "done"),
            _InvalidCallable(),
            _MethodFilter().missing_argument,
            partial(wraps(_matches)(lambda: True), "done"),  # type: ignore[call-arg]  # Deliberately overbound.
            _OpaqueFilter(),
        ],
        ids=[
            "non-callable",
            "no-args",
            "two-args",
            "keyword-only",
            "async",
            "async-call",
            "generator",
            "async-generator",
            "wrapped-async",
            "wrapped-async-call",
            "decorated-call-method",
            "partial-wrapped-async",
            "incompatible-inner-wrapper",
            "cancelled-signature",
            "wrapped-two-args",
            "incompatible-wrapper",
            "partial-async-call",
            "decorated-partial",
            "decorated-callable",
            "incompatible-inner-method",
            "overbound-partial",
            "opaque",
        ],
    )
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_invalid_filter_fails_before_connecting(self, connect, callback, monkeypatch):
        monkeypatch.setattr(sys.modules[__name__], "_is_result", callback)
        trigger = WebSocketTrigger(
            url="wss://example.org", message_to_send="start", message_filter=f"{__name__}._is_result"
        )
        with pytest.raises(TypeError, match="message_filter") as exc:
            await anext(trigger.run())
        assert "private" not in "".join(traceback.format_exception(exc.value))
        connect.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "callback",
        [
            lambda message, expected="done": message == expected,
            lambda *args: args == ("done",),
            _SyncFilter(),
            _wrapped(_is_result),
            lru_cache(maxsize=16)(_is_result),
            partial(_matches, "done"),
            _MethodFilter().matches,
        ],
        ids=["optional", "variadic", "callable", "wrapped", "cached", "partial", "decorated-bound-method"],
    )
    async def test_compatible_filter_signatures(self, callback, monkeypatch):
        monkeypatch.setattr(sys.modules[__name__], "_is_result", callback)

        async def handle(socket):
            await socket.send("ack")
            await socket.send("done")

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(url=url, message_filter=f"{__name__}._is_result")
            assert [event.payload async for event in trigger.run()] == ["done"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "error",
        [StopIteration, ValueError, TimeoutError, OSError, WebSocketException, asyncio.CancelledError],
    )
    async def test_filter_exception_is_sanitized_and_closes_socket(self, error, monkeypatch):
        def fail(message):
            raise error(message)

        monkeypatch.setattr(sys.modules[__name__], "_is_result", fail)
        closed = asyncio.Event()

        async def handle(socket):
            await socket.send("private")
            await socket.wait_closed()
            closed.set()

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(url=url, message_filter=f"{__name__}._is_result")
            task = asyncio.create_task(anext(trigger.run()))
            with pytest.raises(RuntimeError) as exc:
                await task
            assert not task.cancelled()
            await closed.wait()
        assert str(exc.value) == f"WebSocket message_filter failed ({error.__name__})"
        assert "private" not in "".join(traceback.format_exception(exc.value))

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("reply", "error", "diagnostic"),
        [
            ('"private"', TypeError, "message_filter must return a bool"),
            ("0", TypeError, "message_filter must return a bool"),
            (b"private", TypeError, "text reply"),
            ("private\x00", ValueError, "NUL"),
        ],
    )
    async def test_filter_failure_does_not_emit_or_expose_reply(self, reply, error, diagnostic):
        async def handle(socket):
            await socket.send(reply)

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(url=url, message_filter="json.loads")
            with pytest.raises(error, match=diagnostic) as exc:
                await anext(trigger.run())
        assert "private" not in str(exc.value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("kind", ["coroutine", "awaitable", "generator", "async-generator", "bool-proxy"])
    async def test_invalid_filter_result_is_never_awaited(self, kind, monkeypatch, recwarn):
        class Awaitable:
            def __await__(self):
                raise AssertionError("unexpected await")

        result = {
            "coroutine": lambda: asyncio.sleep(0),
            "awaitable": Awaitable,
            "bool-proxy": lambda: mock.create_autospec(bool, instance=True),
            "generator": lambda: _generator_filter("private"),
            "async-generator": lambda: _async_generator_filter("private"),
        }[kind]()
        monkeypatch.setattr(sys.modules[__name__], "_is_result", lambda message: result)

        async def handle(socket):
            await socket.send("private")

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(url=url, message_filter=f"{__name__}._is_result")
            with pytest.raises(TypeError, match="message_filter must return a bool"):
                await anext(trigger.run())
        if kind == "coroutine":
            assert inspect.getcoroutinestate(result) == inspect.CORO_CLOSED
        assert not [w for w in recwarn if issubclass(w.category, RuntimeWarning)]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("block", [False, True], ids=["rejected", "running"])
    async def test_cancellation_while_filtering(self, block, monkeypatch):
        loop = asyncio.get_running_loop()
        loop_thread = threading.get_ident()
        started, finished, closed = asyncio.Event(), asyncio.Event(), asyncio.Event()
        release = threading.Event()
        requests = []

        def check(message):
            assert threading.get_ident() != loop_thread
            if message == "ready":
                return True
            if message == "progress":
                loop.call_soon_threadsafe(started.set)
                if block:
                    release.wait(timeout=15)
                loop.call_soon_threadsafe(finished.set)
                return block
            return False

        monkeypatch.setattr(sys.modules[__name__], "_is_result", check)

        async def handle(socket):
            request = await socket.recv()
            requests.append(request)
            if request == "wait":
                await socket.send("ack")
                await socket.send("progress")
                await socket.wait_closed()
                closed.set()
            else:
                await socket.send("ready")

        async with websocket_server(handle) as url, asyncio.TaskGroup() as group:
            path = f"{__name__}._is_result"
            first = WebSocketTrigger(url=url, message_to_send="wait", message_filter=path)
            second = WebSocketTrigger(url=url, message_to_send="check", message_filter=path)
            pending = group.create_task(anext(first.run()))
            try:
                await (started if block else finished).wait()
                assert [event.payload async for event in second.run()] == ["ready"]
                pending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending
                await closed.wait()
                assert finished.is_set() is not block
            finally:
                release.set()
            await finished.wait()
            assert pending.cancelled()
        assert requests == ["wait", "check"]

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stage", ["connect", "send", "recv"])
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_transport_failure_does_not_retry(self, connect, stage):
        socket = mock.create_autospec(ClientConnection, instance=True)
        connect.return_value.__aenter__.return_value = socket
        operation = connect.return_value.__aenter__ if stage == "connect" else getattr(socket, stage)
        operation.side_effect = TimeoutError("private")
        trigger = WebSocketTrigger(url="ws://example.org", message_to_send="start")

        expected = "receive" if stage == "recv" else stage
        with pytest.raises(TimeoutError, match=f"^WebSocket {expected} timed out$"):
            await anext(trigger.run())
        connect.assert_called_once()
        assert socket.send.await_count == (0 if stage == "connect" else 1)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("stage", "failure", "diagnostic"),
        [
            ("connect", InvalidStatus(Response(403, "private", Headers(), b"private")), "connect.*HTTP 403"),
            (
                "connect",
                InvalidProxyStatus(Response(503, "private", Headers({"X-ID": "private"}), b"private")),
                r"^WebSocket connect failed \(proxy HTTP 503\)$",
            ),
            ("send", ConnectionClosedError(None, None), "send.*ConnectionClosedError"),
            ("recv", ConnectionClosedError(None, Close(1009, "private")), "receive.*sent 1009"),
            ("recv", WebSocketException("private"), "receive.*WebSocketException"),
            ("connect", ConnectionRefusedError("private"), "connect.*ConnectionRefusedError"),
            ("connect", socket_module.gaierror("private"), "connect.*gaierror"),
            ("connect", ssl.SSLCertVerificationError("private"), "connect.*SSLCertVerificationError"),
            ("send", BrokenPipeError("private"), "send.*BrokenPipeError"),
            ("recv", OSError("private"), "receive.*OSError"),
        ],
    )
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_websocket_error_reports_only_safe_details(self, connect, stage, failure, diagnostic):
        socket = mock.create_autospec(ClientConnection, instance=True)
        connect.return_value.__aenter__.return_value = socket
        operation = connect.return_value.__aenter__ if stage == "connect" else getattr(socket, stage)
        operation.side_effect = failure
        trigger = WebSocketTrigger(url="wss://example.org/?token=private", message_to_send="private")
        with pytest.raises(ConnectionError, match=diagnostic) as exc:
            await anext(trigger.run())
        assert "private" not in str(exc.value)
        assert exc.value.__suppress_context__

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stage", ["connect", "send"])
    @mock.patch("airflow.providers.standard.triggers.websocket._SameOriginConnect", autospec=True)
    async def test_cancellation_during_request(self, connect, stage):
        started = asyncio.Event()

        async def block(*args):
            started.set()
            await asyncio.Event().wait()

        socket = mock.create_autospec(ClientConnection, instance=True)
        context = connect.return_value
        context.__aenter__.return_value = socket
        operation = context.__aenter__ if stage == "connect" else socket.send
        operation.side_effect = block
        trigger = WebSocketTrigger(url="ws://example.org", message_to_send="start")
        async with asyncio.timeout(10), asyncio.TaskGroup() as group:
            pending = group.create_task(anext(trigger.run()))
            await started.wait()
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
        socket.recv.assert_not_awaited()
        if stage == "send":
            context.__aexit__.assert_awaited_once()
        else:
            socket.send.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_reconstructed_trigger_resends_original_request(self):
        requests = []

        async def handle(socket):
            requests.append((socket.request.headers["X-Request-ID"], await socket.recv()))
            if len(requests) == 1:
                await socket.close(reason="private detail")
            else:
                await socket.send("done")

        async with websocket_server(handle) as url:
            original = WebSocketTrigger(url=url, headers={"X-Request-ID": "R7"}, message_to_send="start")
            _, kwargs = original.serialize()
            with pytest.raises(ConnectionError, match="receive.*received 1000") as exc:
                await anext(original.run())
            assert "private detail" not in str(exc.value)
            assert requests == [("R7", "start")]

            resumed = WebSocketTrigger(**kwargs)
            assert [event.payload async for event in resumed.run()] == ["done"]
            assert requests == [("R7", "start"), ("R7", "start")]

    @pytest.mark.asyncio
    async def test_concurrent_reconstruction_preserves_request_id(self):
        requests = []
        both_connected = asyncio.Barrier(2)

        async def handle(socket):
            requests.append((socket.request.headers["X-Request-ID"], await socket.recv()))
            async with asyncio.timeout(5):
                await both_connected.wait()
            await socket.send("done")

        async with websocket_server(handle) as url:
            original = WebSocketTrigger(url=url, headers={"X-Request-ID": "R7"}, message_to_send="start")
            _, kwargs = original.serialize()
            results = await asyncio.gather(*(anext(WebSocketTrigger(**kwargs).run()) for _ in range(2)))
        assert [event.payload for event in results] == ["done", "done"]
        assert requests == [("R7", "start"), ("R7", "start")]

    @pytest.mark.asyncio
    async def test_redirect_checked_on_every_hop(self):
        paths = []
        other_requests = []

        async def other(socket):
            other_requests.append(socket.request)
            await socket.send("unexpected")

        async with websocket_server(other) as destination:

            def redirect(socket, request):
                paths.append(request.path)
                response = socket.respond(HTTPStatus.FOUND, "redirect")
                response.headers["Location"] = "/next" if request.path == "/" else destination
                return response

            async with websocket_server(other, process_request=redirect) as url:
                trigger = WebSocketTrigger(
                    url=url, headers={"X-API-Key": "private"}, message_to_send="private"
                )
                with pytest.raises(ConnectionError, match="HTTP 302"):
                    await anext(trigger.run())
        assert paths == ["/", "/next"]
        assert other_requests == []

    @pytest.mark.asyncio
    async def test_same_origin_redirect_preserves_exchange(self):
        requests = []

        def redirect(socket, request):
            if request.path == "/":
                response = socket.respond(HTTPStatus.TEMPORARY_REDIRECT, "redirect")
                response.headers["Location"] = "/jobs"
                return response
            return None

        async def handle(socket):
            requests.append((socket.request.path, socket.request.headers["X-ID"], await socket.recv()))
            await socket.send("done")

        async with websocket_server(handle, process_request=redirect) as url:
            trigger = WebSocketTrigger(url=url, headers={"X-ID": "R7"}, message_to_send="watch")
            assert (await anext(trigger.run())).payload == "done"
        assert requests == [("/jobs", "R7", "watch")]

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "location", ["/bad path", "ws://127.0.0.1:0/", "ws://127.0.0.1:private/", "credentials"]
    )
    async def test_reject_invalid_redirect(self, location):
        def redirect(socket, request):
            response = socket.respond(HTTPStatus.FOUND, "redirect")
            response.headers["Location"] = (
                url.replace("ws://", "ws://user:private@") if location == "credentials" else location
            )
            return response

        async def handle(socket):
            pytest.fail("The redirect must be rejected before sending a request")

        async with websocket_server(handle, process_request=redirect) as url:
            with pytest.raises(ConnectionError, match="HTTP 302") as exc:
                await anext(WebSocketTrigger(url=url).run())
        assert "private" not in str(exc.value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("disconnect", [True, False])
    async def test_failed_handshake_does_not_redirect(self, disconnect):
        requests = []

        def reject(socket, request):
            requests.append(request.path)
            if disconnect:
                socket.transport.abort()
                return None
            response = socket.respond(HTTPStatus.FORBIDDEN, "private")
            response.headers["Location"] = "/other"
            return response

        async def handle(socket):
            await socket.send("unexpected")

        async with websocket_server(handle, process_request=reject) as url:
            diagnostic = "InvalidMessage" if disconnect else "HTTP 403"
            with pytest.raises(ConnectionError, match=f"connect.*{diagnostic}"):
                await anext(WebSocketTrigger(url=url).run())
        assert requests == ["/"]

    @pytest.mark.asyncio
    @mock.patch.object(logging.getLogger("websockets.client"), "handle", autospec=True)
    async def test_debug_logging_does_not_expose_request(self, handle_record):
        async def handle(socket):
            await socket.recv()
            await socket.send("done")

        logger = logging.getLogger("websockets.client")
        old_level = logger.level
        logger.setLevel(logging.DEBUG)
        try:
            async with websocket_server(handle) as url:
                trigger = WebSocketTrigger(
                    url=url + "/?token=private",
                    headers={"Authorization": "Bearer private", "X-API-Key": "private", "Cookie": "private"},
                    message_to_send="private",
                )
                assert (await anext(trigger.run())).payload == "done"
            assert logger.level == logging.DEBUG
            logger.debug("visible outside the trigger")
            handle_record.assert_called()
            assert all("private" not in call.args[0].getMessage() for call in handle_record.call_args_list)
        finally:
            logger.setLevel(old_level)

    @pytest.mark.asyncio
    async def test_slow_close_does_not_lose_reply(self):
        async with stalled_close_server() as url, asyncio.timeout(5):
            assert (await anext(WebSocketTrigger(url=url).run())).payload == "done"

    @pytest.mark.asyncio
    async def test_cancellation_during_close_finishes_cleanup(self, monkeypatch):
        closing = asyncio.get_running_loop().create_future()
        close = ClientConnection.close

        async def observe_close(client, *args, **kwargs):
            if not closing.done():
                closing.set_result(client)
            await close(client, *args, **kwargs)

        monkeypatch.setattr(ClientConnection, "close", observe_close)
        async with stalled_close_server() as url, asyncio.TaskGroup() as group:
            pending = group.create_task(anext(WebSocketTrigger(url=url).run()))
            client = await closing
            pending.cancel()
            with pytest.raises(asyncio.CancelledError):
                await pending
            assert client.close_code is not None

    @pytest.mark.asyncio
    async def test_nul_in_reply_is_rejected_before_event(self):
        async def handle(socket):
            await socket.send("private\x00text")

        async with websocket_server(handle) as url:
            with pytest.raises(ValueError, match="NUL") as exc:
                await anext(WebSocketTrigger(url=url).run())
        assert "private" not in str(exc.value)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("code", [1007, 1009])
    async def test_invalid_utf8_or_oversized_reply(self, code):
        async def handle(socket):
            if code == 1007:
                await socket.send(b"\xff", text=True)
            else:
                await socket.send("x" * (2**20 + 1))
            await socket.wait_closed()

        async with websocket_server(handle) as url:
            with pytest.raises(ConnectionError, match=f"receive.*sent {code}"):
                await anext(WebSocketTrigger(url=url).run())

    @pytest.mark.asyncio
    @pytest.mark.parametrize("reply", [b"done", b"\xff"])
    async def test_binary_reply(self, reply):
        async def handle(socket):
            await socket.send(reply)

        async with websocket_server(handle) as url:
            with pytest.raises(TypeError, match="text"):
                await anext(WebSocketTrigger(url=url).run())

    @pytest.mark.asyncio
    async def test_wait_is_concurrent_and_closes_on_cancellation(self):
        waiting = asyncio.Event()
        closed = asyncio.Event()

        async def handle(socket):
            if await socket.recv() == "wait":
                waiting.set()
                await socket.wait_closed()
                closed.set()
            else:
                await socket.send("ready")

        async with websocket_server(handle) as url:
            first = WebSocketTrigger(url=url, message_to_send="wait")
            second = WebSocketTrigger(url=url, message_to_send="check")
            async with asyncio.TaskGroup() as group:
                pending = group.create_task(anext(first.run()))
                await waiting.wait()
                assert [event.payload async for event in second.run()] == ["ready"]
                pending.cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending
                await closed.wait()
