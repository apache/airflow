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
import sys
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from unittest import mock

import pytest
from websockets.asyncio.client import ClientConnection
from websockets.asyncio.server import serve
from websockets.datastructures import Headers
from websockets.exceptions import ConnectionClosedError, InvalidStatus, WebSocketException
from websockets.frames import Close
from websockets.http11 import Response

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException
from airflow.providers.standard.triggers.websocket import WebSocketTrigger
from airflow.triggers.base import TriggerEvent

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS


@asynccontextmanager
async def websocket_server(handler) -> AsyncIterator[str]:
    async with asyncio.timeout(10), serve(handler, "127.0.0.1", 0) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"


class TestWebSocketTrigger:
    def test_serialization(self):
        kwargs = {
            "url": "wss://example.org/jobs?key=private",
            "headers": {"X-Request-ID": "request-7"},
            "message_to_send": "watch job 7",
        }
        trigger = WebSocketTrigger(**kwargs)
        path, serialized = trigger.serialize()
        assert path == "airflow.providers.standard.triggers.websocket.WebSocketTrigger"
        assert serialized == kwargs
        assert "private" not in repr(trigger)
        assert "request-7" not in repr(trigger)
        assert "watch job 7" not in repr(trigger)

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
    @mock.patch("airflow.providers.standard.triggers.websocket.connect", autospec=True)
    async def test_invalid_exchange_fails_before_connecting(self, connect, kwargs, error):
        trigger = WebSocketTrigger(**{"url": "wss://example.org", **kwargs})
        with pytest.raises(ValueError, match=error) as exc:
            await anext(trigger.run())
        assert "private" not in str(exc.value)
        connect.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "name", ["HoSt", "Connection", "Upgrade", "Sec-WebSocket-Key", "sec-websocket-protocol"]
    )
    @mock.patch("airflow.providers.standard.triggers.websocket.connect", autospec=True)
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
        requests = []

        async def handle(socket):
            requests.append((socket.request.path, socket.request.headers["X-ID"], await socket.recv()))
            await socket.send("done")

        async with websocket_server(handle) as url:
            trigger = WebSocketTrigger(
                url="{{ endpoint }}", headers={"X-ID": "{{ job }}"}, message_to_send="{{ action }}"
            )
            trigger.template_fields = ("url", "headers", "message_to_send")
            trigger.render_template_fields(
                context={"endpoint": url + "/a%20b", "job": "R7", "action": "watch"}
            )
            assert [event.payload async for event in trigger.run()] == ["done"]
        assert requests == [("/a%20b", "R7", "watch")]

    @pytest.mark.asyncio
    @pytest.mark.skipif(
        not AIRFLOW_V_3_3_PLUS, reason="The triggerer renders templated fields from Airflow 3.3"
    )
    @mock.patch("airflow.providers.standard.triggers.websocket.connect", autospec=True)
    async def test_invalid_rendered_header(self, connect):
        trigger = WebSocketTrigger(url="wss://example.org", headers={"X-ID": "{{ job }}"})
        trigger.template_fields = ("headers",)
        trigger.render_template_fields(context={"job": "invalid\nvalue"})
        with pytest.raises(ValueError, match="header value"):
            await anext(trigger.run())
        connect.assert_not_called()

    @pytest.mark.asyncio
    @mock.patch("airflow.providers.standard.triggers.websocket.connect", autospec=True)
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
    @mock.patch("airflow.providers.standard.triggers.websocket.connect", autospec=True)
    async def test_single_exchange(self, connect, request_text, reply):
        socket = mock.create_autospec(ClientConnection, instance=True)
        connect.return_value.__aenter__.return_value = socket
        socket.recv.return_value = reply
        headers = {"X-Request-ID": "request-7", "Authorization": "Bearer example"}
        trigger = WebSocketTrigger(url="wss://example.org", headers=headers, message_to_send=request_text)

        events = trigger.run()
        assert await anext(events) == TriggerEvent(reply)
        connect.assert_called_once_with("wss://example.org", additional_headers=headers)
        if request_text is None:
            socket.send.assert_not_awaited()
        else:
            socket.send.assert_awaited_once_with(request_text)
        socket.recv.assert_awaited_once_with()
        connect.return_value.__aexit__.assert_awaited_once()
        with pytest.raises(StopAsyncIteration):
            await anext(events)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("stage", ["connect", "send", "recv"])
    @mock.patch("airflow.providers.standard.triggers.websocket.connect", autospec=True)
    async def test_transport_failure_does_not_retry(self, connect, stage):
        socket = mock.create_autospec(ClientConnection, instance=True)
        connect.return_value.__aenter__.return_value = socket
        operation = connect.return_value.__aenter__ if stage == "connect" else getattr(socket, stage)
        operation.side_effect = TimeoutError()
        trigger = WebSocketTrigger(url="ws://example.org", message_to_send="start")

        with pytest.raises(TimeoutError):
            await anext(trigger.run())
        connect.assert_called_once()
        assert socket.send.await_count == (0 if stage == "connect" else 1)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("stage", "failure", "diagnostic"),
        [
            ("connect", InvalidStatus(Response(403, "private", Headers(), b"private")), "connect.*HTTP 403"),
            ("send", ConnectionClosedError(None, None), "send.*ConnectionClosedError"),
            ("recv", ConnectionClosedError(None, Close(1009, "private")), "receive.*sent 1009"),
            ("recv", WebSocketException("private"), "receive.*WebSocketException"),
        ],
    )
    @mock.patch("airflow.providers.standard.triggers.websocket.connect", autospec=True)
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
