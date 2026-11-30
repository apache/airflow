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

import os
import selectors
import signal
import socket
import time
from typing import Any, ClassVar, Literal, cast, get_args
from unittest.mock import MagicMock, call, create_autospec, patch

import httpx2
import msgspec
import pytest
import structlog
from pydantic import BaseModel
from task_sdk import make_client
from uuid6 import uuid7

from airflow.sdk import Connection
from airflow.sdk.api.client import Client
from airflow.sdk.bases.xcom import BaseXCom, XComCoordinate
from airflow.sdk.coordinators._sidecar import (
    SIDECAR_HANDLERS,
    AwaitSidecarCall,
    PythonSidecar,
    SidecarExit,
    _FromSidecar,
    _serve_calls,
    _ToSidecar,
    answer_call,
    run_sidecar,
)
from airflow.sdk.coordinators._xcom_backend import XComBackendCall, XComBackendHandler, XComBackendResult
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    ConnectionResult,
    ErrorResponse,
    GetConnection,
    GetVariable,
    MaskSecret,
    VariableResult,
)
from airflow.sdk.execution_time.supervisor import ProcessTracker, WatchedSubprocess

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


class _ConnectionXCom(BaseXCom):
    """Stores the host of a Connection with each value, so a test sees the Connection lookup."""

    @classmethod
    def store_value(cls, coordinate, key, value):
        return {"host": Connection.get("xcom_store").host, "value": value}

    @classmethod
    def load_value(cls, stored):
        return tuple(stored["value"])

    @classmethod
    def purge(cls, xcom, *args):
        raise PermissionError("purge refused")


class _EchoCall(BaseModel):
    value: int
    type: Literal["EchoCall"] = "EchoCall"


class _OtherCall(BaseModel):
    type: Literal["OtherCall"] = "OtherCall"


class _EchoReply(BaseModel):
    value: int | None = None
    error: str | None = None
    type: Literal["EchoReply"] = "EchoReply"


class _EchoHandler:
    calls: ClassVar[tuple[type[BaseModel], ...]] = (_EchoCall,)
    replies: ClassVar[tuple[type[BaseModel], ...]] = (_EchoReply,)
    requests: ClassVar[tuple[type[BaseModel], ...]] = ()

    def handle(self, call: _EchoCall) -> _EchoReply:
        if call.value < 0:
            raise RuntimeError("negative")
        return _EchoReply(value=call.value)

    @classmethod
    def build_failure(cls, call: _EchoCall, error: str) -> _EchoReply:
        return _EchoReply(error=error)


class _OtherHandler:
    calls: ClassVar[tuple[type[BaseModel], ...]] = (_OtherCall,)
    replies: ClassVar[tuple[type[BaseModel], ...]] = (_EchoReply,)
    requests: ClassVar[tuple[type[BaseModel], ...]] = ()

    def handle(self, call: _OtherCall) -> _EchoReply:
        return _EchoReply(value=0)

    @classmethod
    def build_failure(cls, call: _OtherCall, error: str) -> _EchoReply:
        return _EchoReply(error=error)


def _get_union_members(annotated: Any) -> set[type]:
    union, _ = get_args(annotated)
    return set(get_args(union))


def test_decoder_unions_match_the_handlers():
    """A handler that is added without updating the unions would send or receive messages that fail to decode."""
    calls = [call_type for handler in SIDECAR_HANDLERS for call_type in handler.calls]
    replies = {reply for handler in SIDECAR_HANDLERS for reply in handler.replies}
    requests = {request for handler in SIDECAR_HANDLERS for request in handler.requests}
    # What the supervisor answers each request with, besides ErrorResponse. MaskSecret is not answered.
    answers = {GetConnection: {ConnectionResult}, GetVariable: {VariableResult}, MaskSecret: set()}

    assert len(calls) == len(set(calls)), "A call type is taken by more than one handler"
    assert _get_union_members(_ToSidecar) == {
        *calls,
        SidecarExit,
        ErrorResponse,
        *(answer for request in requests for answer in answers[request]),
    }
    assert _get_union_members(_FromSidecar) == {AwaitSidecarCall, *replies, *requests}


@pytest.mark.parametrize(
    ("calls", "expected"),
    [
        pytest.param(
            [_EchoCall(value=2), _OtherCall()],
            [_EchoReply(value=2), _EchoReply(value=0)],
            id="each-call-reaches-its-handler",
        ),
        pytest.param(
            [_EchoCall(value=-1), _EchoCall(value=3)],
            [_EchoReply(error="RuntimeError: negative"), _EchoReply(value=3)],
            id="a-failed-call-is-answered-and-the-next-is-served",
        ),
    ],
)
def test_serve_calls_answers_each_call_until_the_supervisor_sends_exit(calls, expected):
    comms = create_autospec(CommsDecoder, instance=True)
    comms.send.side_effect = [*calls, SidecarExit()]

    _serve_calls(comms, {_EchoCall: _EchoHandler(), _OtherCall: _OtherHandler()})

    assert comms.send.call_args_list == [call(AwaitSidecarCall()), *(call(reply) for reply in expected)]


def test_answer_call_reports_a_raising_handler_with_its_failure_reply():
    reply = answer_call(_EchoHandler(), _EchoCall(value=-1))

    assert reply == _EchoReply(error="RuntimeError: negative")


def test_failed_call_reports_the_error():
    purge = XComBackendCall(hook="purge", key="return_value", value={})

    result = answer_call(XComBackendHandler(_ConnectionXCom), purge)

    assert result == XComBackendResult(error="PermissionError: purge refused")


@pytest.mark.parametrize("uses_exec", [True, False])
@patch.object(WatchedSubprocess, "start", autospec=True)
def test_starts_like_a_task_process(mock_start, uses_exec):
    task_id = uuid7()
    client = create_autospec(Client, instance=True)
    logger = structlog.get_logger(logger_name="task")
    selector = selectors.DefaultSelector()
    with patch(
        "airflow.sdk.coordinators._sidecar.task_process_uses_exec", autospec=True, return_value=uses_exec
    ):
        PythonSidecar.start(id=task_id, client=client, logger=logger, selector=selector)
    selector.close()

    assert mock_start.call_args.kwargs["target"] is run_sidecar
    assert mock_start.call_args.kwargs["use_exec"] is uses_exec
    assert mock_start.call_args.kwargs["id"] == task_id
    assert mock_start.call_args.kwargs["client"] is client
    assert mock_start.call_args.kwargs["selector"] is selector


def _run_call(
    proc: PythonSidecar, results: list[XComBackendResult], call: XComBackendCall, timeout: float = 10.0
) -> XComBackendResult:
    """Send *call* and service the process until it answers, the way the task's request loop does."""
    proc.send_call(call, results.append)
    deadline = time.monotonic() + timeout
    while not results and time.monotonic() < deadline:
        proc._service_subprocess(max_wait_time=0.1)
    assert results, "the Python sidecar did not answer the call"
    return results.pop()


def _decode_sent_call(stdin: socket.socket) -> dict:
    """Decode the body of the frame most recently sent to the Python sidecar's ``stdin`` mock."""
    frame = cast("MagicMock", stdin).sendall.call_args.args[0]
    return msgspec.msgpack.decode(frame[4:])[1]


class TestPythonSidecar:
    @pytest.fixture
    def results(self) -> list[XComBackendResult]:
        return []

    @pytest.fixture
    def backend_process(self, results):
        def handle_request(request: httpx2.Request) -> httpx2.Response:
            if request.url.path == "/connections/xcom_store":
                return httpx2.Response(
                    200,
                    json={
                        "conn_id": "xcom_store",
                        "conn_type": "http",
                        "host": "store.example.com",
                        "schema": None,
                        "login": None,
                        "password": None,
                        "port": None,
                        "extra": None,
                    },
                )
            return httpx2.Response(404, json={"detail": "not found"})

        # Forking lets the child inherit the backend set here.
        client = make_client(transport=httpx2.MockTransport(handle_request))
        with (
            patch("airflow.sdk.execution_time.xcom.XCom", _ConnectionXCom),
            patch(
                "airflow.sdk.coordinators._sidecar.task_process_uses_exec",
                autospec=True,
                return_value=False,
            ),
        ):
            proc = PythonSidecar.start(
                id=uuid7(),
                client=client,
                logger=structlog.get_logger(logger_name="task"),
                selector=selectors.DefaultSelector(),
            )
        yield proc
        proc.stop()
        proc.selector.close()

    def test_runs_the_calls_and_exits(self, backend_process, results):
        coordinate = XComCoordinate("dag", "run", "task", uuid7())

        stored = _run_call(
            backend_process, results, XComBackendCall.store(coordinate, -1, "return_value", [12, 3402.0])
        )
        loaded = _run_call(
            backend_process, results, XComBackendCall(hook="load", key="return_value", value=stored.value)
        )
        backend_process.stop()

        assert stored.value == {"host": "store.example.com", "value": [12, 3402.0]}
        assert loaded.value == {"__classname__": "builtins.tuple", "__version__": 1, "__data__": [12, 3402.0]}
        assert backend_process._exit_code == 0

    def test_reports_the_error_of_a_failed_call(self, backend_process, results):
        result = _run_call(
            backend_process, results, XComBackendCall(hook="purge", key="return_value", value={})
        )

        assert result.error == "PermissionError: purge refused"

    def test_stops_a_process_that_died_while_waiting_for_a_call(self, backend_process):
        deadline = time.monotonic() + 10
        while backend_process._call_request_id is None:
            assert time.monotonic() < deadline, "The Python sidecar did not ask for a call"
            backend_process._service_subprocess(max_wait_time=1)
        os.kill(backend_process.pid, signal.SIGKILL)
        os.waitid(os.P_PID, backend_process.pid, os.WEXITED | os.WNOWAIT)

        backend_process.stop()

        assert backend_process._exit_code == -signal.SIGKILL

    def test_reports_an_error_when_the_process_exits_before_it_answers(self, backend_process, results):
        os.kill(backend_process.pid, signal.SIGKILL)

        result = _run_call(
            backend_process, results, XComBackendCall(hook="purge", key="return_value", value={})
        )

        assert result.error == "The Python sidecar exited before it answered"


class TestPythonSidecarSendCall:
    """Deterministic, non-forking tests for the behaviour of ``send_call`` itself."""

    @pytest.fixture
    def on_result(self) -> MagicMock:
        return MagicMock()

    @pytest.fixture
    def backend(self):
        proc = PythonSidecar(
            id=uuid7(),
            pid=12345,
            process=MagicMock(spec=ProcessTracker),
            process_log=structlog.get_logger(logger_name="task"),
            stdin=MagicMock(spec=socket.socket),
            client=create_autospec(Client, instance=True),
        )
        yield proc
        proc.selector.close()

    @pytest.fixture
    def live_backend(self, backend):
        backend._open_sockets[backend.stdin] = "requests"
        return backend

    def test_a_call_sent_before_the_process_asks_is_held_until_it_does(self, live_backend, on_result):
        backend = live_backend
        call = XComBackendCall(hook="purge", key="return_value", value={})

        backend.send_call(call, on_result)

        assert cast("MagicMock", backend.stdin).sendall.call_count == 0

        backend._handle_await_call(AwaitSidecarCall(), structlog.get_logger(logger_name="task"), req_id=1)

        assert cast("MagicMock", backend.stdin).sendall.call_count == 1
        assert _decode_sent_call(backend.stdin)["hook"] == "purge"

    def test_calls_sent_while_one_runs_are_answered_in_order(self, live_backend, on_result):
        """A runtime can send several XCom requests at once, and each one gets its own result."""
        backend = live_backend
        log = structlog.get_logger(logger_name="task")
        backend._handle_await_call(AwaitSidecarCall(), log, req_id=1)

        backend.send_call(XComBackendCall(hook="load", key="first", value={}), on_result)
        backend.send_call(XComBackendCall(hook="load", key="second", value={}), on_result)

        # Only the first call reaches the process, which runs one call at a time.
        assert cast("MagicMock", backend.stdin).sendall.call_count == 1
        assert _decode_sent_call(backend.stdin)["key"] == "first"

        backend._handle_result(XComBackendResult(value="first value"), log, req_id=2)

        assert cast("MagicMock", backend.stdin).sendall.call_count == 2
        assert _decode_sent_call(backend.stdin)["key"] == "second"
        on_result.assert_called_once_with(XComBackendResult(value="first value"))

        backend._handle_result(XComBackendResult(value="second value"), log, req_id=3)

        assert on_result.call_args_list[-1].args == (XComBackendResult(value="second value"),)

    def test_a_closed_requests_socket_reports_that_the_process_exited(self, backend, on_result):
        backend.send_call(XComBackendCall(hook="purge", key="return_value", value={}), on_result)
        other_socket = MagicMock(spec=socket.socket)

        backend._on_socket_closed(other_socket)

        on_result.assert_not_called()

        backend._on_socket_closed(backend.stdin)

        on_result.assert_called_once_with(
            XComBackendResult(error="The Python sidecar exited before it answered")
        )

    def test_a_closed_requests_socket_fails_every_call_that_waits(self, backend, on_result):
        backend.send_call(XComBackendCall(hook="load", key="first", value={}), on_result)
        backend.send_call(XComBackendCall(hook="load", key="second", value={}), on_result)

        backend._on_socket_closed(backend.stdin)

        exited = XComBackendResult(error="The Python sidecar exited before it answered")
        assert on_result.call_args_list == [call(exited), call(exited)]

    def test_a_stopped_process_fails_the_calls_it_never_answered(self, backend, on_result):
        """A caller is told the call will not be answered rather than waiting for it forever."""
        backend.send_call(XComBackendCall(hook="load", key="first", value={}), on_result)
        backend._exit_code = 0

        backend.stop()

        on_result.assert_called_once_with(XComBackendResult(error="The Python sidecar was stopped"))

    def test_a_stopping_process_is_sent_exit_instead_of_a_queued_call(self, live_backend, on_result):
        """A queued call would run for a task that is already over, so it fails before the wait."""
        backend = live_backend
        log = structlog.get_logger(logger_name="task")
        backend._handle_await_call(AwaitSidecarCall(), log, req_id=1)
        backend.send_call(XComBackendCall(hook="load", key="first", value={}), on_result)
        backend.send_call(XComBackendCall(hook="load", key="second", value={}), on_result)

        def answer_the_running_call(**_):
            backend._handle_result(XComBackendResult(value="first value"), log, req_id=2)
            backend._open_sockets.clear()
            backend._exit_code = 0

        with patch.object(PythonSidecar, "_service_subprocess", side_effect=answer_the_running_call):
            backend.stop()

        sent = [
            msgspec.msgpack.decode(frame.args[0][4:])[1]
            for frame in cast("MagicMock", backend.stdin).sendall.call_args_list
        ]
        assert [body["type"] for body in sent] == ["XComBackendCall", "SidecarExit"]
        assert sent[0]["key"] == "first"
        assert on_result.call_args_list == [
            call(XComBackendResult(error="The Python sidecar was stopped")),
            call(XComBackendResult(value="first value")),
        ]

    def test_a_dead_process_is_reaped_without_servicing_the_shared_selector(self, backend):
        """The selector belongs to the task, so servicing it would dispatch the task's own requests."""
        backend._exit_code = 0

        with patch.object(PythonSidecar, "_service_subprocess") as service:
            backend.stop()

        service.assert_not_called()

    def test_a_live_process_is_serviced_until_its_sockets_close(self, backend):
        backend._open_sockets[backend.stdin] = "requests"
        logs = MagicMock(spec=socket.socket)
        backend._open_sockets[logs] = "logs"
        backend._exit_code = 0

        def close_one_socket(**_):
            backend._open_sockets.pop(next(iter(backend._open_sockets)))

        with patch.object(PythonSidecar, "_service_subprocess", side_effect=close_one_socket) as service:
            backend.stop()

        assert service.call_count == 2

    def test_a_call_that_cannot_be_sent_fails_rather_than_waits(self, live_backend, on_result):
        """The process can die between its stdin closing and that close being handled."""
        backend = live_backend
        cast("MagicMock", backend.stdin).sendall.side_effect = BrokenPipeError("Broken pipe")
        backend._handle_await_call(AwaitSidecarCall(), structlog.get_logger(logger_name="task"), req_id=1)

        backend.send_call(XComBackendCall(hook="load", key="first", value={}), on_result)

        on_result.assert_called_once_with(
            XComBackendResult(error="The Python sidecar exited before it was sent a call")
        )

    def test_a_call_no_handler_takes_is_refused(self, live_backend, on_result):
        backend = live_backend
        backend._handle_await_call(AwaitSidecarCall(), structlog.get_logger(logger_name="task"), req_id=1)

        with pytest.raises(ValueError, match="No Python sidecar handler takes _OtherCall"):
            backend.send_call(_OtherCall(), on_result)

        assert cast("MagicMock", backend.stdin).sendall.call_count == 0
        on_result.assert_not_called()
