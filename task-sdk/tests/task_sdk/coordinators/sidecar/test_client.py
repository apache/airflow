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

import selectors
import signal
import socket
import time
from typing import Any, Literal, cast
from unittest.mock import ANY, MagicMock, create_autospec, patch

import attrs
import msgspec
import psutil
import pytest
import structlog
from pydantic import BaseModel
from uuid6 import uuid7

from airflow.sdk.api.client import Client
from airflow.sdk.coordinators._sidecar.client import _TIMEOUT_MARGIN, SidecarClient, _get_time_limit
from airflow.sdk.coordinators._sidecar.comms import (
    AwaitSidecarCall,
    SidecarCall,
    SidecarCallDone,
    SidecarCallFailed,
)
from airflow.sdk.coordinators._sidecar.jobs.xcom import LoadXCom
from airflow.sdk.coordinators._sidecar.process import SIDECAR_CALL_TYPES, STOPPED_ERROR, PythonSidecar
from airflow.sdk.execution_time.supervisor import ProcessTracker

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_TIMEOUT = 3.0
_LOG = structlog.get_logger(logger_name="task")


class _EchoReply(BaseModel):
    value: int


class _OtherCall(SidecarCall[_EchoReply]):
    type: Literal["OtherCall"] = "OtherCall"


class _TimedCall(SidecarCall[_EchoReply]):
    seconds: float | None = None
    fallback_value: int | None = None
    type: Literal["TimedCall"] = "TimedCall"

    @property
    def timeout(self) -> float | None:
        return self.seconds

    @property
    def fallback(self) -> _EchoReply | None:
        return None if self.fallback_value is None else _EchoReply(value=self.fallback_value)


def _make_finish() -> MagicMock:
    """Return a mock of the callback that takes a call's outcome."""

    def finish(outcome: object) -> None: ...

    return create_autospec(finish)


@attrs.define
class _Starter:
    """Stands in for ``PythonSidecar.start``, and keeps every sidecar it hands out."""

    sidecars: list[PythonSidecar] = attrs.field(factory=list)
    error: Exception | None = None
    mock_start: MagicMock | None = None

    def start(self, *, id, client, logger, selector) -> PythonSidecar:
        if self.error is not None:
            raise self.error
        process = MagicMock(spec=ProcessTracker)
        process.ProcessNotFound = psutil.NoSuchProcess
        process.TimeoutExpired = psutil.TimeoutExpired
        process.wait.return_value = -signal.SIGKILL
        sidecar = PythonSidecar(
            id=id,
            pid=12345 + len(self.sidecars),
            process=process,
            process_log=logger,
            stdin=MagicMock(spec=socket.socket),
            client=client,
        )
        sidecar._open_sockets[sidecar.stdin] = "requests"
        self.sidecars.append(sidecar)
        return sidecar


@pytest.fixture(autouse=True)
def timed_call_is_taken(monkeypatch):
    monkeypatch.setattr(
        "airflow.sdk.coordinators._sidecar.process.SIDECAR_CALL_TYPES", (*SIDECAR_CALL_TYPES, _TimedCall)
    )


@pytest.fixture
def starter():
    starter = _Starter()
    with patch.object(PythonSidecar, "start", autospec=True, side_effect=starter.start) as mock_start:
        starter.mock_start = mock_start
        yield starter


@pytest.fixture
def client(starter):
    selector = selectors.DefaultSelector()
    yield SidecarClient(
        id=uuid7(),
        api_client=create_autospec(Client, instance=True),
        logger=structlog.get_logger(logger_name="task"),
        selector=selector,
    )
    selector.close()


def _ask_for_a_call(sidecar: PythonSidecar, req_id: int = 1) -> None:
    sidecar._handle_await_call(AwaitSidecarCall(), _LOG, req_id=req_id)


def _sent_keys(sidecar: PythonSidecar) -> list[str]:
    frames = cast("MagicMock", sidecar.stdin).sendall.call_args_list
    return [msgspec.msgpack.decode(frame.args[0][4:])[1].get("key") for frame in frames]


def _run_past_its_deadline(sidecar: PythonSidecar, call: _TimedCall) -> None:
    """Make the running call of ``sidecar`` as old as the client lets a call be."""
    assert call.seconds is not None
    sidecar._running_since = time.monotonic() - call.seconds - _TIMEOUT_MARGIN - 1


class TestSidecarClient:
    def test_starts_one_sidecar_for_the_task(self, client, starter):
        client.call(LoadXCom(key="first", row=1), _make_finish())
        client.call(LoadXCom(key="second", row=1), _make_finish())

        assert len(starter.sidecars) == 1
        assert starter.mock_start.call_args.kwargs == {
            "id": client.id,
            "client": client.api_client,
            "logger": client.logger,
            "selector": client.selector,
        }

    def test_starts_no_sidecar_until_it_has_a_call(self, client, starter):
        client.check_deadlines()
        client.restart()
        client.stop()

        assert starter.sidecars == []

    def test_replaces_a_sidecar_that_cannot_answer(self, client, starter):
        """A call queued on a process that has exited would wait for an answer that never comes."""
        client.call(LoadXCom(key="first", row=1), _make_finish())
        dead = starter.sidecars[0]
        dead._open_sockets.clear()

        client.call(LoadXCom(key="second", row=1), _make_finish())

        assert len(starter.sidecars) == 2
        assert starter.sidecars[1] is not dead

    def test_stops_the_sidecar_with_the_calls_it_did_not_answer(self, client, starter):
        on_result = _make_finish()
        client.call(LoadXCom(key="first", row=1), on_result)
        sidecar = starter.sidecars[0]
        sidecar._exit_code = 0
        sidecar._open_sockets.clear()

        client.stop("It took too long")

        on_result.assert_called_once_with(SidecarCallFailed(error="It took too long"))

        client.call(LoadXCom(key="second", row=1), _make_finish())

        assert len(starter.sidecars) == 2

    def test_a_call_after_close_fails_without_starting_a_sidecar(self, client, starter):
        on_result = _make_finish()
        client.close()

        client.call(LoadXCom(key="late", row=1), on_result)

        on_result.assert_called_once_with(SidecarCallFailed(error=STOPPED_ERROR))
        assert starter.sidecars == []

    def test_a_call_sent_while_closing_fails_without_starting_a_sidecar(self, client, starter):
        """Stopping services the task's selector, so a task that is still alive can send a call meanwhile."""
        client.call(LoadXCom(key="first", row=1), _make_finish())
        on_result = _make_finish()

        def stop(sidecar, error):
            client.call(LoadXCom(key="late", row=1), on_result)

        with patch.object(PythonSidecar, "stop", autospec=True, side_effect=stop):
            client.close()

        on_result.assert_called_once_with(SidecarCallFailed(error=STOPPED_ERROR))
        assert len(starter.sidecars) == 1

    @pytest.mark.parametrize("seconds", [pytest.param(0.0, id="zero"), pytest.param(-1.0, id="negative")])
    def test_a_call_with_a_timeout_that_is_not_positive_is_refused(self, client, starter, seconds):
        on_result = _make_finish()

        with pytest.raises(ValueError, match="a timeout must be positive"):
            client.call(_TimedCall(seconds=seconds), on_result)

        on_result.assert_not_called()
        assert starter.sidecars == []

    @pytest.mark.parametrize("closed", [pytest.param(False, id="open"), pytest.param(True, id="closed")])
    def test_a_call_the_sidecar_does_not_take_is_refused_before_a_sidecar_starts(
        self, client, starter, closed
    ):
        if closed:
            client.close()

        with pytest.raises(ValueError, match="The Python sidecar takes no _OtherCall"):
            client.call(_OtherCall(), _make_finish())

        assert starter.sidecars == []

    @pytest.mark.parametrize(
        ("seconds", "expected"),
        [pytest.param(None, None, id="no-timeout"), pytest.param(2.0, 2.0 + _TIMEOUT_MARGIN, id="timeout")],
    )
    def test_a_call_may_run_for_its_timeout_and_a_margin(self, seconds, expected):
        assert _get_time_limit(_TimedCall(seconds=seconds)) == expected

    def test_moves_its_sidecar_to_another_selector(self, client, starter):
        """The sidecar keeps running, with its state, once the task's selector closes."""
        client.call(LoadXCom(key="first", row=1), _make_finish())
        sidecar = starter.sidecars[0]
        ours, theirs = socket.socketpair()
        handler = (object(), object())
        client.selector.register(ours, selectors.EVENT_READ, handler)
        sidecar._open_sockets[ours] = "logs"
        task_selector, other = client.selector, selectors.DefaultSelector()
        try:
            client.move_to(other)

            assert other.get_key(ours).data == handler
            assert ours not in task_selector.get_map()
            assert client.selector is other
            assert sidecar.selector is other
        finally:
            other.close()
            ours.close()
            theirs.close()

    def test_services_its_sidecar_for_a_caller_with_no_task(self, client, starter):
        client.call(LoadXCom(key="first", row=1), _make_finish())
        sidecar = starter.sidecars[0]

        with (
            patch.object(PythonSidecar, "_service_subprocess", autospec=True) as mock_service,
            patch.object(SidecarClient, "check_deadlines", autospec=True) as mock_check,
        ):
            client.service(0.5)

        mock_service.assert_called_once_with(sidecar, max_wait_time=0.5)
        mock_check.assert_called_once_with(client)


class TestRetired:
    """A process that can run no more calls is replaced at once, and reaped later, outside the event loop."""

    @pytest.fixture
    def dead(self, client, starter) -> PythonSidecar:
        client.call(LoadXCom(key="first", row=1), _make_finish())
        dead = starter.sidecars[0]
        dead._open_sockets.clear()
        dead._process.wait.side_effect = psutil.TimeoutExpired(1)
        return dead

    def test_is_not_stopped_while_it_is_replaced(self, client, starter, dead):
        with patch.object(PythonSidecar, "stop", autospec=True) as mock_stop:
            client.call(LoadXCom(key="second", row=1), _make_finish())

        mock_stop.assert_not_called()
        assert len(starter.sidecars) == 2

    def test_is_reaped_once_it_exits(self, client, dead):
        client.call(LoadXCom(key="second", row=1), _make_finish())
        client.check_deadlines()
        assert [each.sidecar for each in client._retired] == [dead]

        dead._process.wait.side_effect = None
        dead._process.wait.return_value = 0
        client.check_deadlines()

        assert client._retired == []
        dead._process.send_signal.assert_not_called()

    def test_is_killed_if_it_does_not_exit_in_time(self, client, dead):
        client.call(LoadXCom(key="second", row=1), _make_finish())
        client._retired[0].kill_at = time.monotonic() - 1

        client.check_deadlines()
        client.check_deadlines()

        dead._process.send_signal.assert_called_once_with(signal.SIGKILL)

    def test_is_killed_when_the_client_closes(self, client, dead):
        client.call(LoadXCom(key="second", row=1), _make_finish())

        client.close()

        dead._process.send_signal.assert_called_once_with(signal.SIGKILL)
        assert client._retired == []


def _stop(sidecar: PythonSidecar) -> None:
    sidecar._exit_code = 0
    sidecar._open_sockets.clear()
    sidecar.stop()


class TestFallback:
    @pytest.fixture
    def on_result(self) -> MagicMock:
        return _make_finish()

    @pytest.fixture
    def send(self, client, starter, on_result):
        def send(call: SidecarCall[Any]) -> PythonSidecar:
            client.call(call, on_result)
            sidecar = starter.sidecars[0]
            _ask_for_a_call(sidecar)
            return sidecar

        return send

    @pytest.mark.parametrize(
        "fail",
        [
            pytest.param(
                lambda sidecar: sidecar._handle_call_failed(SidecarCallFailed(error="boom"), _LOG, req_id=2),
                id="the-call-raises",
            ),
            pytest.param(
                lambda sidecar: sidecar._handle_call_done(
                    SidecarCallDone(reply={"value": "one"}), _LOG, req_id=2
                ),
                id="the-reply-is-invalid",
            ),
            pytest.param(lambda sidecar: sidecar._on_socket_closed(sidecar.stdin), id="the-process-crashes"),
            pytest.param(_stop, id="the-process-is-stopped"),
        ],
    )
    def test_a_failed_call_with_a_fallback_gets_the_fallback(self, send, on_result, captured_logs, fail):
        sidecar = send(_TimedCall(fallback_value=-1))

        fail(sidecar)

        on_result.assert_called_once_with(_EchoReply(value=-1))
        assert {
            "event": "The Python sidecar call failed; using its fallback",
            "call": "_TimedCall",
            "error": ANY,
            "level": "warning",
            "logger": "task",
            "timestamp": ANY,
            "loc": ANY,
        } in captured_logs

    def test_a_failed_call_without_a_fallback_gets_the_failure(self, send, on_result):
        sidecar = send(_TimedCall())

        sidecar._handle_call_failed(SidecarCallFailed(error="boom"), _LOG, req_id=2)

        on_result.assert_called_once_with(SidecarCallFailed(error="boom"))

    def test_a_reply_is_not_replaced_by_the_fallback(self, send, on_result):
        sidecar = send(_TimedCall(fallback_value=-1))

        sidecar._handle_call_done(SidecarCallDone(reply={"value": 5}), _LOG, req_id=2)

        on_result.assert_called_once_with(_EchoReply(value=5))


class TestDeadlines:
    @pytest.fixture
    def on_result(self) -> MagicMock:
        return _make_finish()

    def test_a_call_past_its_deadline_fails_and_the_process_is_replaced(self, client, starter, on_result):
        stuck = _TimedCall(seconds=_TIMEOUT)
        client.call(stuck, on_result)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        _run_past_its_deadline(old, stuck)

        client.check_deadlines()

        cast("MagicMock", old._process).send_signal.assert_called_once_with(signal.SIGKILL)
        on_result.assert_called_once_with(
            SidecarCallFailed(error="_TimedCall ran 5.0s past its timeout of 3.0s")
        )
        assert len(starter.sidecars) == 1

    def test_the_calls_that_were_not_sent_run_on_the_new_process_in_order(self, client, starter, on_result):
        stuck = _TimedCall(seconds=_TIMEOUT)
        client.call(stuck, on_result)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        on_queued = [_make_finish(), _make_finish()]
        for key, finish in zip(["first", "second"], on_queued):
            client.call(LoadXCom(key=key, row=1), finish)
        _run_past_its_deadline(old, stuck)

        client.check_deadlines()

        assert len(starter.sidecars) == 2
        new = starter.sidecars[1]
        assert _sent_keys(old) == [None]
        assert [finish.call_count for finish in on_queued] == [0, 0]

        _ask_for_a_call(new)

        assert _sent_keys(new) == ["first"]

        new._handle_call_done(SidecarCallDone(reply={"value": 1}), _LOG, req_id=2)

        assert _sent_keys(new) == ["first", "second"]
        assert on_queued[0].call_count == 1
        assert on_queued[1].call_count == 0

    def test_a_call_past_its_deadline_gets_its_fallback(self, client, starter, on_result):
        stuck = _TimedCall(seconds=_TIMEOUT, fallback_value=-1)
        client.call(stuck, on_result)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        _run_past_its_deadline(old, stuck)

        client.check_deadlines()

        on_result.assert_called_once_with(_EchoReply(value=-1))

    def test_a_call_within_its_margin_is_left_to_the_process(self, client, starter, on_result):
        client.call(_TimedCall(seconds=_TIMEOUT), on_result)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        sidecar._running_since = time.monotonic() - _TIMEOUT - _TIMEOUT_MARGIN + 1

        client.check_deadlines()

        cast("MagicMock", sidecar._process).send_signal.assert_not_called()
        on_result.assert_not_called()

    def test_a_call_with_no_timeout_never_expires(self, client, starter, on_result):
        client.call(LoadXCom(key="first", row=1), on_result)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        sidecar._running_since = time.monotonic() - 10**6

        client.check_deadlines()

        cast("MagicMock", sidecar._process).send_signal.assert_not_called()
        on_result.assert_not_called()

    def test_a_process_with_no_running_call_is_left_alone(self, client, starter, on_result):
        client.call(_TimedCall(seconds=_TIMEOUT), on_result)

        client.check_deadlines()

        cast("MagicMock", starter.sidecars[0]._process).send_signal.assert_not_called()

    def test_the_calls_that_cannot_move_fail_when_no_process_starts(self, client, starter, on_result):
        stuck = _TimedCall(seconds=_TIMEOUT)
        client.call(stuck, on_result)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        on_queued = [_make_finish(), _make_finish()]
        for key, finish in zip(["first", "second"], on_queued):
            client.call(LoadXCom(key=key, row=1), finish)
        _run_past_its_deadline(old, stuck)
        starter.error = OSError("fork failed")

        client.check_deadlines()

        on_result.assert_called_once()
        for finish in on_queued:
            finish.assert_called_once_with(
                SidecarCallFailed(error="The Python sidecar could not be restarted: fork failed")
            )

    def test_a_process_that_crashes_fails_its_calls_and_none_move(self, client, starter, on_result):
        client.call(_TimedCall(seconds=_TIMEOUT), on_result)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        on_queued = _make_finish()
        client.call(LoadXCom(key="first", row=1), on_queued)

        old._on_socket_closed(old.stdin)
        old._open_sockets.clear()
        client.check_deadlines()

        exited = SidecarCallFailed(error="The Python sidecar exited before it answered")
        on_result.assert_called_once_with(exited)
        on_queued.assert_called_once_with(exited)
        assert len(starter.sidecars) == 1


class TestRestart:
    def test_fails_the_running_call_and_moves_the_queued_ones(self, client, starter):
        on_running, on_queued = _make_finish(), _make_finish()
        client.call(LoadXCom(key="running", row=1), on_running)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        client.call(LoadXCom(key="queued", row=1), on_queued)

        client.restart("It was restarted")

        on_running.assert_called_once_with(SidecarCallFailed(error="It was restarted"))
        on_queued.assert_not_called()
        _ask_for_a_call(starter.sidecars[1])
        assert _sent_keys(starter.sidecars[1]) == ["queued"]

    def test_starts_no_process_when_no_call_is_queued(self, client, starter):
        client.call(LoadXCom(key="running", row=1), _make_finish())
        _ask_for_a_call(starter.sidecars[0])

        client.restart()

        assert len(starter.sidecars) == 1

        client.call(LoadXCom(key="next", row=1), _make_finish())

        assert len(starter.sidecars) == 2
