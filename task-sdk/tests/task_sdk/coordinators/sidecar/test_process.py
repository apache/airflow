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
import threading
import time
from types import SimpleNamespace
from typing import Any, Literal, cast, get_args
from unittest.mock import MagicMock, call, create_autospec, patch

import httpx2
import msgspec
import psutil
import pytest
import structlog
from pydantic import BaseModel, TypeAdapter
from task_sdk import make_client
from uuid6 import uuid7

from airflow.sdk import Connection
from airflow.sdk.api.client import Client
from airflow.sdk.bases.xcom import BaseXCom, XComCoordinate
from airflow.sdk.coordinators._sidecar.comms import (
    AwaitSidecarCall,
    SidecarCall,
    SidecarCallDone,
    SidecarCallFailed,
    SidecarExit,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import xcom as xcom_job
from airflow.sdk.coordinators._sidecar.jobs.xcom import (
    LoadXCom,
    PurgeXCom,
    StoreXCom,
    XComBackend,
    XComValue,
)
from airflow.sdk.coordinators._sidecar.process import (
    SIDECAR_CALL_TYPES,
    SIDECAR_REQUESTS,
    PythonSidecar,
    _build_call_handlers,
    _FromSidecar,
    _serve_calls,
    _SidecarComms,
    _ToSidecar,
    answer_call,
    read_reply,
    run_sidecar,
)
from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    ConnectionResult,
    ErrorResponse,
    GetConnection,
    GetVariable,
    MaskSecret,
    VariableResult,
    _ResponseFrame,
)
from airflow.sdk.execution_time.supervisor import ProcessTracker, WatchedSubprocess
from airflow.sdk.execution_time.timeout import timeout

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
        if xcom.value == "stuck":
            time.sleep(60)
        raise PermissionError("purge refused")


class _EchoReply(BaseModel):
    value: int


class _EchoCall(SidecarCall[_EchoReply]):
    value: int
    type: Literal["EchoCall"] = "EchoCall"


class _OtherCall(SidecarCall[_EchoReply]):
    type: Literal["OtherCall"] = "OtherCall"


class _TimedCall(SidecarCall[_EchoReply]):
    seconds: float
    type: Literal["TimedCall"] = "TimedCall"

    @property
    def timeout(self) -> float | None:
        return self.seconds


class _Found(BaseModel):
    value: int
    type: Literal["Found"] = "Found"


class _Missing(BaseModel):
    reason: str
    type: Literal["Missing"] = "Missing"


class _LookupCall(SidecarCall[_Found | _Missing]):
    type: Literal["LookupCall"] = "LookupCall"


def _echo(call: _EchoCall) -> _EchoReply:
    if call.value < 0:
        raise RuntimeError("negative")
    return _EchoReply(value=call.value)


def _hang(call: _TimedCall) -> _EchoReply:
    time.sleep(30)
    return _EchoReply(value=1)


@pytest.fixture
def restore_sigalrm():
    """Restore the SIGALRM handler, which a call with a timeout replaces."""
    previous = signal.getsignal(signal.SIGALRM)
    yield
    signal.signal(signal.SIGALRM, previous)


def _get_union_members(annotated: Any) -> set[type]:
    union, _ = get_args(annotated)
    return set(get_args(union))


def test_decoder_unions_match_the_calls_and_requests():
    """A call or request that is added without updating the unions would fail to decode."""
    # What the supervisor answers each request with, besides ErrorResponse. MaskSecret is not answered.
    answers = {GetConnection: {ConnectionResult}, GetVariable: {VariableResult}, MaskSecret: set()}

    assert _get_union_members(_ToSidecar) == {
        *SIDECAR_CALL_TYPES,
        SidecarExit,
        ErrorResponse,
        *(answer for request in SIDECAR_REQUESTS for answer in answers[request]),
    }
    assert _get_union_members(_FromSidecar) == {
        AwaitSidecarCall,
        SidecarCallDone,
        SidecarCallFailed,
        *SIDECAR_REQUESTS,
    }


def test_every_call_type_has_a_handler():
    assert set(_build_call_handlers(SidecarContext(xcom=BaseXCom))) == set(SIDECAR_CALL_TYPES)


def test_a_call_type_taken_by_two_jobs_is_refused(monkeypatch):
    other_job = SimpleNamespace(
        CALL_TYPES=(LoadXCom,), build_handlers=lambda ctx: {LoadXCom: lambda call: XComValue()}
    )
    monkeypatch.setattr("airflow.sdk.coordinators._sidecar.process._JOBS", (xcom_job, other_job))

    with pytest.raises(ValueError, match="Two Python sidecar jobs take LoadXCom"):
        _build_call_handlers(SidecarContext(xcom=BaseXCom))


def test_the_handlers_of_every_job_are_built_from_the_context(monkeypatch):
    ctx = SidecarContext(xcom=BaseXCom)
    echo_job = SimpleNamespace(
        CALL_TYPES=(_EchoCall,), build_handlers=create_autospec(xcom_job.build_handlers)
    )
    echo_job.build_handlers.return_value = {_EchoCall: _echo}
    monkeypatch.setattr("airflow.sdk.coordinators._sidecar.process._JOBS", (xcom_job, echo_job))

    handlers = _build_call_handlers(ctx)

    assert handlers[_EchoCall] is _echo
    assert set(handlers) == {*xcom_job.CALL_TYPES, _EchoCall}
    echo_job.build_handlers.assert_called_once_with(ctx)


@pytest.mark.parametrize(
    ("calls", "expected"),
    [
        pytest.param(
            [_EchoCall(value=2), _EchoCall(value=3)],
            [SidecarCallDone(reply={"value": 2}), SidecarCallDone(reply={"value": 3})],
            id="each-call-is-answered",
        ),
        pytest.param(
            [_EchoCall(value=-1), _EchoCall(value=3)],
            [SidecarCallFailed(error="RuntimeError: negative"), SidecarCallDone(reply={"value": 3})],
            id="a-failed-call-is-answered-and-the-next-is-served",
        ),
        pytest.param(
            [_OtherCall(), _EchoCall(value=3)],
            [
                SidecarCallFailed(error="The Python sidecar takes no _OtherCall"),
                SidecarCallDone(reply={"value": 3}),
            ],
            id="a-call-with-no-handler-fails-and-the-next-is-served",
        ),
    ],
)
def test_serve_calls_answers_each_call_until_the_supervisor_sends_exit(calls, expected):
    comms = create_autospec(CommsDecoder, instance=True)
    comms.send.side_effect = [*calls, SidecarExit()]

    _serve_calls(comms, {_EchoCall: _echo})

    assert comms.send.call_args_list == [call(AwaitSidecarCall()), *(call(reply) for reply in expected)]


def test_serve_calls_exits_on_a_message_that_is_not_a_call():
    """A stale result on the socket means the sidecar is out of step with the supervisor."""
    comms = create_autospec(CommsDecoder, instance=True)
    comms.send.side_effect = [VariableResult(key="token", value="secret")]

    _serve_calls(comms, {_EchoCall: _echo})

    assert comms.send.call_args_list == [call(AwaitSidecarCall())]


def test_failed_call_reports_the_error():
    purge = PurgeXCom(key="return_value", row={})

    outcome = answer_call(XComBackend(_ConnectionXCom).purge, purge)

    assert outcome == SidecarCallFailed(error="PermissionError: purge refused")


@pytest.mark.usefixtures("restore_sigalrm")
class TestCallTimeout:
    def test_a_call_that_runs_past_its_timeout_fails(self):
        started = time.monotonic()

        outcome = answer_call(_hang, _TimedCall(seconds=0.1))

        assert outcome == SidecarCallFailed(error="_TimedCall did not finish within its timeout of 0.1s")
        assert time.monotonic() - started < 10

    def test_a_timeout_is_logged_as_the_call_s_not_the_process_s(self):
        with structlog.testing.capture_logs() as logs:
            answer_call(_hang, _TimedCall(seconds=0.1))

        assert [entry["event"] for entry in logs] == ["Python sidecar call timed out"]

    def test_a_call_that_finishes_within_its_timeout_is_answered(self):
        outcome = answer_call(lambda call: _EchoReply(value=7), _TimedCall(seconds=5))

        assert outcome == SidecarCallDone(reply={"value": 7})

    def test_the_process_serves_the_next_call_after_a_timeout(self):
        comms = create_autospec(CommsDecoder, instance=True)
        comms.send.side_effect = [_TimedCall(seconds=0.1), _EchoCall(value=3), SidecarExit()]

        _serve_calls(comms, {_TimedCall: _hang, _EchoCall: _echo})

        assert comms.send.call_args_list == [
            call(AwaitSidecarCall()),
            call(SidecarCallFailed(error="_TimedCall did not finish within its timeout of 0.1s")),
            call(SidecarCallDone(reply={"value": 3})),
        ]

    def test_a_timeout_raised_by_the_job_of_a_call_with_no_timeout_is_its_error(self):
        def time_out(call: PurgeXCom) -> XComValue:
            raise AirflowTaskTimeout("upload timed out")

        outcome = answer_call(time_out, PurgeXCom(key="return_value", row={}))

        assert outcome == SidecarCallFailed(error="AirflowTaskTimeout: upload timed out")

    def test_a_timeout_raised_by_the_job_of_a_call_with_a_timeout_is_its_error(self):
        """The call's own timeout has not run out, so the job's timeout is reported as the job's error."""

        def time_out(call: _TimedCall) -> _EchoReply:
            raise AirflowTaskTimeout("upload timed out")

        with structlog.testing.capture_logs() as logs:
            outcome = answer_call(time_out, _TimedCall(seconds=5))

        assert outcome == SidecarCallFailed(error="AirflowTaskTimeout: upload timed out")
        assert [entry["event"] for entry in logs] == ["Python sidecar call failed"]

    def test_a_timeout_waits_for_the_response_to_a_request_that_the_call_sent(self):
        """A response left on the socket would be read as the next call."""
        sidecar_end, supervisor_end = socket.socketpair()
        comms = _SidecarComms(socket=sidecar_end, body_decoder=TypeAdapter(_ToSidecar))
        response = _ResponseFrame(id=0, body=VariableResult(key="token", value="v").model_dump())
        answer_late = threading.Timer(0.5, supervisor_end.sendall, [response.as_bytes()])
        answer_late.start()
        try:
            with pytest.raises(AirflowTaskTimeout), timeout(0.1, "timed out"):
                comms.send(GetVariable(key="token"))
        finally:
            answer_late.join()
            sidecar_end.close()
            supervisor_end.close()

        assert not comms.has_pending_requests


@pytest.mark.parametrize(
    "reply",
    [
        pytest.param(_Found(value=2), id="first-member"),
        pytest.param(_Missing(reason="gone"), id="second-member"),
    ],
)
def test_a_reply_can_be_either_member_of_a_union(reply):
    lookup = _LookupCall()

    outcome = answer_call(lambda call: reply, lookup)

    assert outcome == SidecarCallDone(reply=reply.model_dump(mode="json"))
    assert read_reply(lookup, cast("SidecarCallDone", outcome)) == reply


def test_a_union_reply_that_fits_no_member_is_invalid():
    outcome = read_reply(_LookupCall(), SidecarCallDone(reply={"type": "Found", "value": "two"}))

    assert isinstance(outcome, SidecarCallFailed)
    assert outcome.error.startswith("The Python sidecar answered _LookupCall with an invalid reply: ")
    assert "two" not in outcome.error


def test_read_reply_reads_the_reply_as_the_calls_reply_type():
    outcome = read_reply(_EchoCall(value=2), SidecarCallDone(reply={"value": 2}))

    assert outcome == _EchoReply(value=2)


def test_read_reply_fails_an_invalid_reply_without_its_value():
    outcome = read_reply(_EchoCall(value=2), SidecarCallDone(reply={"value": "two"}))

    assert isinstance(outcome, SidecarCallFailed)
    assert outcome.error.startswith("The Python sidecar answered _EchoCall with an invalid reply: ")
    assert "two" not in outcome.error


@pytest.mark.parametrize("uses_exec", [True, False])
@patch.object(WatchedSubprocess, "start", autospec=True)
def test_starts_like_a_task_process(mock_start, uses_exec):
    task_id = uuid7()
    client = create_autospec(Client, instance=True)
    logger = structlog.get_logger(logger_name="task")
    selector = selectors.DefaultSelector()
    with patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec",
        autospec=True,
        return_value=uses_exec,
    ):
        PythonSidecar.start(id=task_id, client=client, logger=logger, selector=selector)
    selector.close()

    assert mock_start.call_args.kwargs["target"] is run_sidecar
    assert mock_start.call_args.kwargs["use_exec"] is uses_exec
    assert mock_start.call_args.kwargs["id"] == task_id
    assert mock_start.call_args.kwargs["client"] is client
    assert mock_start.call_args.kwargs["selector"] is selector


def _run_call(proc: PythonSidecar, results: list[Any], call: SidecarCall[Any], timeout: float = 10.0) -> Any:
    """Send *call* and service the process until it answers, the way the task's request loop does."""
    proc.send_call(call, results.append)
    deadline = time.monotonic() + timeout
    while not results and time.monotonic() < deadline:
        proc._service_subprocess(max_wait_time=0.1)
    assert results, "the Python sidecar did not answer the call"
    return results.pop()


def _send_until_running(proc: PythonSidecar, results: list[Any], call: SidecarCall[Any]) -> None:
    """Send *call* and service the process until the call is sent to it."""
    proc.send_call(call, results.append)
    deadline = time.monotonic() + 10
    while proc.running_call is None:
        assert time.monotonic() < deadline, "The Python sidecar was not sent the call"
        proc._service_subprocess(max_wait_time=0.1)


def _decode_sent_call(stdin: socket.socket) -> dict:
    """Decode the body of the frame most recently sent to the Python sidecar's ``stdin`` mock."""
    frame = cast("MagicMock", stdin).sendall.call_args.args[0]
    return msgspec.msgpack.decode(frame[4:])[1]


class TestPythonSidecar:
    @pytest.fixture
    def results(self) -> list[Any]:
        return []

    @pytest.fixture
    def sidecar_process(self, results):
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
                "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec",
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

    def test_runs_the_calls_and_exits(self, sidecar_process, results):
        coordinate = XComCoordinate("dag", "run", "task", uuid7())

        stored = _run_call(
            sidecar_process, results, StoreXCom.build(coordinate, -1, "return_value", [12, 3402.0])
        )
        loaded = _run_call(sidecar_process, results, LoadXCom(key="return_value", row=stored.value))
        sidecar_process.stop()

        assert stored.value == {"host": "store.example.com", "value": [12, 3402.0]}
        assert loaded.value == {"__classname__": "builtins.tuple", "__version__": 1, "__data__": [12, 3402.0]}
        assert sidecar_process._exit_code == 0

    def test_reports_the_error_of_a_failed_call(self, sidecar_process, results):
        result = _run_call(sidecar_process, results, PurgeXCom(key="return_value", row={}))

        assert result.error == "PermissionError: purge refused"

    def test_stops_a_process_that_died_while_waiting_for_a_call(self, sidecar_process):
        deadline = time.monotonic() + 10
        while sidecar_process._call_request_id is None:
            assert time.monotonic() < deadline, "The Python sidecar did not ask for a call"
            sidecar_process._service_subprocess(max_wait_time=1)
        os.kill(sidecar_process.pid, signal.SIGKILL)
        os.waitid(os.P_PID, sidecar_process.pid, os.WEXITED | os.WNOWAIT)

        sidecar_process.stop()

        assert sidecar_process._exit_code == -signal.SIGKILL

    def test_kills_a_process_that_is_stuck_in_a_call(self, sidecar_process, results):
        stuck = PurgeXCom(key="return_value", row="stuck")
        _send_until_running(sidecar_process, results, stuck)

        running = sidecar_process.kill_now()

        assert running is not None
        assert running.call == stuck
        assert sidecar_process._exit_code == -signal.SIGKILL
        assert not sidecar_process.can_run_a_call
        assert results == []

    @patch("airflow.sdk.coordinators._sidecar.process._EXIT_TIMEOUT", 0.5)
    def test_a_process_stopped_while_stuck_in_a_call_fails_the_call_with_the_given_error(
        self, sidecar_process, results
    ):
        """The process is killed once it does not exit in time, which does not make the call a crash."""
        _send_until_running(sidecar_process, results, PurgeXCom(key="return_value", row="stuck"))

        sidecar_process.stop("The Python sidecar did not answer in time")

        assert results == [SidecarCallFailed(error="The Python sidecar did not answer in time")]
        assert sidecar_process._exit_code == -signal.SIGTERM

    def test_reports_an_error_when_the_process_exits_before_it_answers(self, sidecar_process, results):
        os.kill(sidecar_process.pid, signal.SIGKILL)

        result = _run_call(sidecar_process, results, PurgeXCom(key="return_value", row={}))

        assert result.error == "The Python sidecar exited before it answered"


class TestPythonSidecarSendCall:
    """Deterministic, non-forking tests for the behaviour of ``send_call`` itself."""

    @pytest.fixture
    def on_result(self) -> MagicMock:
        def finish(outcome: object) -> None: ...

        return create_autospec(finish)

    @pytest.fixture
    def sidecar(self):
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
    def live_sidecar(self, sidecar):
        sidecar._open_sockets[sidecar.stdin] = "requests"
        return sidecar

    def test_a_call_sent_before_the_process_asks_is_held_until_it_does(self, live_sidecar, on_result):
        sidecar = live_sidecar
        call = PurgeXCom(key="return_value", row={})

        sidecar.send_call(call, on_result)

        assert cast("MagicMock", sidecar.stdin).sendall.call_count == 0

        sidecar._handle_await_call(AwaitSidecarCall(), structlog.get_logger(logger_name="task"), req_id=1)

        assert cast("MagicMock", sidecar.stdin).sendall.call_count == 1
        assert _decode_sent_call(sidecar.stdin)["type"] == "PurgeXCom"

    def test_calls_sent_while_one_runs_are_answered_in_order(self, live_sidecar, on_result):
        """A runtime can send several XCom requests at once, and each one gets its own result."""
        sidecar = live_sidecar
        log = structlog.get_logger(logger_name="task")
        sidecar._handle_await_call(AwaitSidecarCall(), log, req_id=1)

        sidecar.send_call(LoadXCom(key="first", row={}), on_result)
        sidecar.send_call(LoadXCom(key="second", row={}), on_result)

        # Only the first call reaches the process, which runs one call at a time.
        assert cast("MagicMock", sidecar.stdin).sendall.call_count == 1
        assert _decode_sent_call(sidecar.stdin)["key"] == "first"

        sidecar._handle_call_done(SidecarCallDone(reply={"value": "first value"}), log, req_id=2)

        assert cast("MagicMock", sidecar.stdin).sendall.call_count == 2
        assert _decode_sent_call(sidecar.stdin)["key"] == "second"
        on_result.assert_called_once_with(XComValue(value="first value"))

        sidecar._handle_call_done(SidecarCallDone(reply={"value": "second value"}), log, req_id=3)

        assert on_result.call_args_list[-1].args == (XComValue(value="second value"),)

    def test_a_closed_requests_socket_reports_that_the_process_exited(self, sidecar, on_result):
        sidecar.send_call(PurgeXCom(key="return_value", row={}), on_result)
        other_socket = MagicMock(spec=socket.socket)

        sidecar._on_socket_closed(other_socket)

        on_result.assert_not_called()

        sidecar._on_socket_closed(sidecar.stdin)

        on_result.assert_called_once_with(
            SidecarCallFailed(error="The Python sidecar exited before it answered")
        )

    def test_a_closed_requests_socket_fails_every_call_that_waits(self, sidecar, on_result):
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)
        sidecar.send_call(LoadXCom(key="second", row={}), on_result)

        sidecar._on_socket_closed(sidecar.stdin)

        exited = SidecarCallFailed(error="The Python sidecar exited before it answered")
        assert on_result.call_args_list == [call(exited), call(exited)]

    def test_the_running_call_is_known_from_when_it_is_sent_until_it_is_answered(
        self, live_sidecar, on_result
    ):
        sidecar = live_sidecar
        log = structlog.get_logger(logger_name="task")
        sidecar._handle_await_call(AwaitSidecarCall(), log, req_id=1)

        assert sidecar.running_call is None
        assert sidecar.running_since is None

        sent = time.monotonic()
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)

        assert sidecar.running_call == LoadXCom(key="first", row={})
        assert sidecar.running_since is not None
        assert sent <= sidecar.running_since <= time.monotonic()

        sidecar._handle_call_done(SidecarCallDone(reply={"value": 1}), log, req_id=2)

        assert sidecar.running_call is None
        assert sidecar.running_since is None

    def test_queued_calls_can_be_taken_without_failing_them(self, live_sidecar, on_result):
        sidecar = live_sidecar
        log = structlog.get_logger(logger_name="task")
        sidecar._handle_await_call(AwaitSidecarCall(), log, req_id=1)
        for key in ("first", "second", "third"):
            sidecar.send_call(LoadXCom(key=key, row={}), on_result)

        queued = sidecar.take_queued_calls()

        assert [pending.call.key for pending in queued] == ["second", "third"]
        assert {pending.finish for pending in queued} == {on_result}
        on_result.assert_not_called()

        sidecar._handle_call_done(SidecarCallDone(reply={"value": 1}), log, req_id=2)

        assert cast("MagicMock", sidecar.stdin).sendall.call_count == 1

    def test_a_killed_process_hands_back_the_call_it_ran_and_fails_those_it_never_sent(
        self, live_sidecar, on_result
    ):
        sidecar = live_sidecar
        process = cast("MagicMock", sidecar._process)
        process.ProcessNotFound = psutil.NoSuchProcess
        process.TimeoutExpired = psutil.TimeoutExpired
        process.wait.return_value = -signal.SIGKILL
        sidecar._handle_await_call(AwaitSidecarCall(), structlog.get_logger(logger_name="task"), req_id=1)
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)
        sidecar.send_call(LoadXCom(key="second", row={}), on_result)
        stdin = cast("MagicMock", sidecar.stdin)

        running = sidecar.kill_now()

        process.send_signal.assert_called_once_with(signal.SIGKILL)
        assert running is not None
        assert running.call == LoadXCom(key="first", row={})
        assert sidecar._exit_code == -signal.SIGKILL
        stdin.close.assert_called_once_with()
        assert sidecar.running_call is None
        assert on_result.call_args_list == [
            call(SidecarCallFailed(error="The Python sidecar exited before it answered"))
        ]

    def test_a_process_that_is_already_gone_is_not_waited_for(self, live_sidecar):
        sidecar = live_sidecar
        process = cast("MagicMock", sidecar._process)
        process.ProcessNotFound = psutil.NoSuchProcess
        process.send_signal.side_effect = psutil.NoSuchProcess(12345)

        assert sidecar.kill_now() is None

        process.wait.assert_not_called()
        assert sidecar._exit_code == -1

    def test_a_stopped_process_fails_its_calls_with_the_given_error(self, sidecar, on_result):
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)
        sidecar._exit_code = 0

        sidecar.stop("The Python sidecar did not answer in time")

        on_result.assert_called_once_with(
            SidecarCallFailed(error="The Python sidecar did not answer in time")
        )

    def test_a_stopped_process_fails_the_calls_it_never_answered(self, sidecar, on_result):
        """A caller is told the call will not be answered rather than waiting for it forever."""
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)
        sidecar._exit_code = 0

        sidecar.stop()

        on_result.assert_called_once_with(SidecarCallFailed(error="The Python sidecar was stopped"))

    def test_a_stopping_process_is_sent_exit_instead_of_a_queued_call(self, live_sidecar, on_result):
        """A queued call would run for a task that is already over, so it fails before the wait."""
        sidecar = live_sidecar
        log = structlog.get_logger(logger_name="task")
        sidecar._handle_await_call(AwaitSidecarCall(), log, req_id=1)
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)
        sidecar.send_call(LoadXCom(key="second", row={}), on_result)

        def answer_the_running_call(*_, **__):
            sidecar._handle_call_done(SidecarCallDone(reply={"value": "first value"}), log, req_id=2)
            sidecar._open_sockets.clear()
            sidecar._exit_code = 0

        with patch.object(
            PythonSidecar, "_service_subprocess", autospec=True, side_effect=answer_the_running_call
        ):
            sidecar.stop()

        sent = [
            msgspec.msgpack.decode(frame.args[0][4:])[1]
            for frame in cast("MagicMock", sidecar.stdin).sendall.call_args_list
        ]
        assert [body["type"] for body in sent] == ["LoadXCom", "SidecarExit"]
        assert sent[0]["key"] == "first"
        assert on_result.call_args_list == [
            call(SidecarCallFailed(error="The Python sidecar was stopped")),
            call(XComValue(value="first value")),
        ]

    def test_a_dead_process_is_reaped_without_servicing_the_shared_selector(self, sidecar):
        """The selector belongs to the task, so servicing it would dispatch the task's own requests."""
        sidecar._exit_code = 0

        with patch.object(PythonSidecar, "_service_subprocess", autospec=True) as service:
            sidecar.stop()

        service.assert_not_called()

    def test_a_live_process_is_serviced_until_its_sockets_close(self, sidecar):
        sidecar._open_sockets[sidecar.stdin] = "requests"
        logs = MagicMock(spec=socket.socket)
        sidecar._open_sockets[logs] = "logs"
        sidecar._exit_code = 0

        def close_one_socket(*_, **__):
            sidecar._open_sockets.pop(next(iter(sidecar._open_sockets)))

        with patch.object(
            PythonSidecar, "_service_subprocess", autospec=True, side_effect=close_one_socket
        ) as service:
            sidecar.stop()

        assert service.call_count == 2

    def test_a_call_that_cannot_be_sent_fails_rather_than_waits(self, live_sidecar, on_result):
        """The process can die between its stdin closing and that close being handled."""
        sidecar = live_sidecar
        cast("MagicMock", sidecar.stdin).sendall.side_effect = BrokenPipeError("Broken pipe")
        sidecar._handle_await_call(AwaitSidecarCall(), structlog.get_logger(logger_name="task"), req_id=1)

        sidecar.send_call(LoadXCom(key="first", row={}), on_result)

        on_result.assert_called_once_with(
            SidecarCallFailed(error="The Python sidecar exited before it was sent a call")
        )

    def test_a_call_no_handler_takes_is_refused(self, live_sidecar, on_result):
        sidecar = live_sidecar
        sidecar._handle_await_call(AwaitSidecarCall(), structlog.get_logger(logger_name="task"), req_id=1)

        with pytest.raises(ValueError, match="The Python sidecar takes no _OtherCall"):
            sidecar.send_call(_OtherCall(), on_result)

        assert cast("MagicMock", sidecar.stdin).sendall.call_count == 0
        on_result.assert_not_called()

    def test_an_invalid_reply_fails_the_call(self, live_sidecar, on_result, monkeypatch):
        sidecar = live_sidecar
        log = structlog.get_logger(logger_name="task")
        monkeypatch.setattr(LoadXCom, "reply_type", _EchoReply)
        sidecar._handle_await_call(AwaitSidecarCall(), log, req_id=1)
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)

        sidecar._handle_call_done(SidecarCallDone(reply={"value": "two"}), log, req_id=2)

        on_result.assert_called_once()
        assert isinstance(outcome := on_result.call_args.args[0], SidecarCallFailed)
        assert "answered LoadXCom with an invalid reply" in outcome.error

    def test_a_failed_call_passes_its_failure_to_the_caller(self, live_sidecar, on_result):
        sidecar = live_sidecar
        log = structlog.get_logger(logger_name="task")
        sidecar._handle_await_call(AwaitSidecarCall(), log, req_id=1)
        sidecar.send_call(LoadXCom(key="first", row={}), on_result)

        sidecar._handle_call_failed(SidecarCallFailed(error="ImportError: no module"), log, req_id=2)

        on_result.assert_called_once_with(SidecarCallFailed(error="ImportError: no module"))
        assert sidecar._call_request_id == 2
