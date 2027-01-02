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

import math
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
from airflow.sdk.coordinators._sidecar.app import SidecarApp, SidecarRouter
from airflow.sdk.coordinators._sidecar.client import (
    _MAX_LOST_PROCESSES,
    _STARTUP_TIMEOUT,
    _TIMEOUT_MARGIN,
    SidecarClient,
    _get_time_limit,
)
from airflow.sdk.coordinators._sidecar.comms import (
    AwaitSidecarCall,
    SidecarCall,
    SidecarCallDone,
    SidecarCallFailed,
)
from airflow.sdk.coordinators._sidecar.process import EXITED_ERROR, STOPPED_ERROR, PythonSidecar
from airflow.sdk.execution_time.supervisor import ProcessTracker

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_TIMEOUT = 3.0
_LOG = structlog.get_logger(logger_name="task")


class _EchoReply(BaseModel):
    value: int


class _KeyCall(SidecarCall[_EchoReply]):
    key: str
    type: Literal["KeyCall"] = "KeyCall"


class _OtherCall(SidecarCall[_EchoReply]):
    type: Literal["OtherCall"] = "OtherCall"


class _IntCall(SidecarCall[_EchoReply]):
    value: int
    type: Literal["IntCall"] = "IntCall"


class _TimedCall(SidecarCall[_EchoReply]):
    seconds: float | None = None
    queue_seconds: float | None = None
    with_fallback: bool = False
    type: Literal["TimedCall"] = "TimedCall"

    def get_timeout(self) -> float | None:
        return self.seconds

    def get_queue_timeout(self) -> float | None:
        return self.queue_seconds

    def get_fallback(self, failure: SidecarCallFailed) -> _EchoReply | None:
        return _EchoReply(value=len(failure.error)) if self.with_fallback else None


def _answer(call, ctx):
    return _EchoReply(value=1)


_router = SidecarRouter()
_router.handles(_KeyCall)(_answer)
_router.handles(_IntCall)(_answer)
_router.handles(_TimedCall)(_answer)
_APP = SidecarApp.build(_router)


def _target() -> None: ...


def _make_finish() -> MagicMock:
    """Return a mock of the callback that takes a call's outcome."""

    def finish(outcome: object) -> None: ...

    return create_autospec(finish)


@attrs.define
class _Starter:
    """Stands in for ``PythonSidecar.start``, and keeps every process it hands out, alive until told otherwise."""

    sidecars: list[PythonSidecar] = attrs.field(factory=list)
    error: Exception | None = None

    def start(self, *, id, client, logger, selector, target, on_ready, on_exit) -> PythonSidecar:
        if self.error is not None:
            raise self.error
        process = MagicMock(spec=ProcessTracker)
        process.ProcessNotFound = psutil.NoSuchProcess
        process.TimeoutExpired = psutil.TimeoutExpired
        process.wait.side_effect = psutil.TimeoutExpired(0)
        sidecar = PythonSidecar(
            id=id,
            pid=12345 + len(self.sidecars),
            process=process,
            process_log=logger,
            stdin=MagicMock(spec=socket.socket),
            selector=selector,
            client=client,
            on_ready=on_ready,
            on_exit=on_exit,
        )
        sidecar._open_sockets[sidecar.stdin] = "requests"
        self.sidecars.append(sidecar)
        return sidecar


@pytest.fixture
def starter():
    starter = _Starter()
    with patch.object(PythonSidecar, "start", autospec=True, side_effect=starter.start):
        yield starter


@pytest.fixture
def client(starter):
    selector = selectors.DefaultSelector()
    yield SidecarClient(
        id=uuid7(),
        api_client=create_autospec(Client, instance=True),
        logger=_LOG,
        selector=selector,
        app=_APP,
        target=_target,
    )
    selector.close()


def _ask_for_a_call(sidecar: PythonSidecar, req_id: int = 1) -> None:
    sidecar._handle_await_call(AwaitSidecarCall(), _LOG, req_id=req_id)


def _answer_running_call(sidecar: PythonSidecar, req_id: int, value: int = 1) -> None:
    sidecar._handle_call_done(SidecarCallDone(reply={"value": value}), _LOG, req_id=req_id)


def _get_sent_keys(sidecar: PythonSidecar) -> list[str | None]:
    """Return the ``key`` of each message sent to ``sidecar``, which is None for a message without one."""
    frames = cast("MagicMock", sidecar.stdin).sendall.call_args_list
    return [msgspec.msgpack.decode(frame.args[0][4:])[1].get("key") for frame in frames]


def _crash(sidecar: PythonSidecar) -> None:
    sidecar._on_socket_closed(sidecar.stdin)
    sidecar._open_sockets.clear()


def _exit(sidecar: PythonSidecar) -> None:
    process = cast("MagicMock", sidecar._process)
    process.wait.side_effect = None
    process.wait.return_value = 0
    sidecar._open_sockets.clear()


def _run_past_its_deadline(sidecar: PythonSidecar, call: _TimedCall) -> None:
    """Make the running call of ``sidecar`` as old as the client lets a call be."""
    assert call.seconds is not None
    sidecar._running_since = time.monotonic() - call.seconds - _TIMEOUT_MARGIN - 1


def _signals(sidecar: PythonSidecar) -> MagicMock:
    return cast("MagicMock", sidecar._process).send_signal


class TestCall:
    def test_starts_one_sidecar_for_the_task(self, client, starter):
        client.call(_KeyCall(key="first"), _make_finish())
        client.call(_KeyCall(key="second"), _make_finish())

        assert len(starter.sidecars) == 1
        assert PythonSidecar.start.call_args.kwargs == {  # type: ignore[attr-defined]
            "id": client.id,
            "client": client.api_client,
            "logger": client.logger,
            "selector": client.selector,
            "target": _target,
            "on_ready": client._on_ready,
            "on_exit": client._on_exit,
        }

    def test_starts_no_sidecar_until_it_has_a_call(self, client, starter):
        client.check_deadlines()
        client.close()

        assert starter.sidecars == []

    def test_sends_the_queued_calls_one_at_a_time_in_order(self, client, starter):
        on_first, on_second = _make_finish(), _make_finish()
        client.call(_KeyCall(key="first"), on_first)
        client.call(_KeyCall(key="second"), on_second)
        sidecar = starter.sidecars[0]

        assert _get_sent_keys(sidecar) == []

        _ask_for_a_call(sidecar)

        assert _get_sent_keys(sidecar) == ["first"]

        _answer_running_call(sidecar, req_id=2, value=1)

        assert _get_sent_keys(sidecar) == ["first", "second"]
        on_first.assert_called_once_with(_EchoReply(value=1))
        on_second.assert_not_called()

    @pytest.mark.parametrize(
        "seconds",
        [
            pytest.param(0.0, id="zero"),
            pytest.param(-1.0, id="negative"),
            pytest.param(float("nan"), id="nan"),
            pytest.param(float("inf"), id="inf"),
        ],
    )
    def test_a_call_whose_timeout_is_not_a_positive_number_is_refused(self, client, starter, seconds):
        on_result = _make_finish()

        client.call(_TimedCall(seconds=seconds), on_result)

        on_result.assert_called_once()
        failure = on_result.call_args.args[0]
        assert isinstance(failure, SidecarCallFailed)
        assert "a timeout must be a positive number" in failure.error
        assert starter.sidecars == []

    @pytest.mark.parametrize("closed", [pytest.param(False, id="open"), pytest.param(True, id="closed")])
    def test_a_call_the_app_does_not_take_is_refused_before_a_sidecar_starts(self, client, starter, closed):
        if closed:
            client.close()
        on_result = _make_finish()

        client.call(_OtherCall(), on_result)

        on_result.assert_called_once_with(SidecarCallFailed(error="The Python sidecar takes no _OtherCall"))
        assert starter.sidecars == []

    def test_a_refused_call_gets_its_fallback(self, client, starter):
        on_result = _make_finish()

        client.call(_TimedCall(seconds=0.0, with_fallback=True), on_result)

        on_result.assert_called_once()
        assert isinstance(on_result.call_args.args[0], _EchoReply)

    def test_a_sidecar_that_cannot_start_fails_the_queued_calls(self, client, starter):
        starter.error = OSError("fork failed")
        on_result = _make_finish()

        client.call(_KeyCall(key="first"), on_result)

        on_result.assert_called_once_with(
            SidecarCallFailed(error="The Python sidecar could not be started: fork failed")
        )

    def test_a_call_that_cannot_be_sent_waits_for_the_next_process(self, client, starter):
        """The process can exit between asking for a call and being sent one."""
        on_result = _make_finish()
        client.call(_KeyCall(key="first"), on_result)
        old = starter.sidecars[0]
        cast("MagicMock", old.stdin).sendall.side_effect = BrokenPipeError("Broken pipe")
        _ask_for_a_call(old)

        on_result.assert_not_called()

        _crash(old)
        _ask_for_a_call(starter.sidecars[1])

        assert _get_sent_keys(starter.sidecars[1]) == ["first"]
        on_result.assert_not_called()

    def test_a_call_that_cannot_be_encoded_fails_and_the_next_call_runs(self, client, starter):
        on_first, on_unencodable, on_third = _make_finish(), _make_finish(), _make_finish()
        client.call(_KeyCall(key="first"), on_first)
        # msgpack cannot encode an int this large.
        client.call(_IntCall(value=2**64), on_unencodable)
        client.call(_KeyCall(key="third"), on_third)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)

        _answer_running_call(sidecar, req_id=2)

        on_first.assert_called_once_with(_EchoReply(value=1))
        on_unencodable.assert_called_once()
        failure = on_unencodable.call_args.args[0]
        assert isinstance(failure, SidecarCallFailed)
        assert failure.error.startswith("The call could not be sent to the Python sidecar: OverflowError")
        assert _get_sent_keys(sidecar) == ["first", "third"]
        assert sidecar.running_call == _KeyCall(key="third")
        on_third.assert_not_called()

    @pytest.mark.parametrize(
        ("seconds", "expected"),
        [pytest.param(None, None, id="no-timeout"), pytest.param(2.0, 2.0 + _TIMEOUT_MARGIN, id="timeout")],
    )
    def test_a_call_may_run_for_its_timeout_and_a_margin(self, seconds, expected):
        assert _get_time_limit(_TimedCall(seconds=seconds)) == expected


class TestLostProcess:
    """A lost process fails its running call, and its queued calls go to a new one."""

    @pytest.fixture
    def on_running(self) -> MagicMock:
        return _make_finish()

    @pytest.fixture
    def on_queued(self) -> list[MagicMock]:
        return [_make_finish(), _make_finish()]

    @pytest.fixture
    def old(self, client, starter, on_running, on_queued) -> PythonSidecar:
        client.call(_TimedCall(seconds=_TIMEOUT), on_running)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        for key, finish in zip(["first", "second"], on_queued):
            client.call(_KeyCall(key=key), finish)
        return old

    def _assert_queued_calls_run_on_a_new_process(self, starter, old, on_queued) -> None:
        assert len(starter.sidecars) == 2
        new = starter.sidecars[1]
        assert _get_sent_keys(old) == [None]
        _ask_for_a_call(new)
        assert _get_sent_keys(new) == ["first"]
        _answer_running_call(new, req_id=2)
        assert _get_sent_keys(new) == ["first", "second"]
        assert [finish.call_count for finish in on_queued] == [1, 0]

    def test_a_process_that_crashes(self, client, starter, old, on_running, on_queued):
        _crash(old)

        on_running.assert_called_once_with(SidecarCallFailed(error=EXITED_ERROR))
        self._assert_queued_calls_run_on_a_new_process(starter, old, on_queued)

    def test_a_process_stuck_past_its_deadline(self, client, starter, old, on_running, on_queued):
        _run_past_its_deadline(old, cast("_TimedCall", old.running_call))

        client.check_deadlines()

        _signals(old).assert_called_once_with(signal.SIGKILL)
        on_running.assert_called_once_with(
            SidecarCallFailed(error="_TimedCall ran 5.0s past its timeout of 3.0s", kind="timed_out")
        )
        self._assert_queued_calls_run_on_a_new_process(starter, old, on_queued)

    def test_a_process_that_cannot_be_killed_still_fails_its_call_and_moves_the_queue(
        self, client, starter, old, on_running, on_queued
    ):
        _signals(old).side_effect = PermissionError("not allowed")
        _run_past_its_deadline(old, cast("_TimedCall", old.running_call))

        with pytest.raises(PermissionError):
            client.check_deadlines()

        on_running.assert_called_once()
        self._assert_queued_calls_run_on_a_new_process(starter, old, on_queued)

    def test_no_process_starts_after_too_many_are_lost_in_a_row(self, client, starter, old, on_queued):
        for _ in range(_MAX_LOST_PROCESSES):
            _crash(starter.sidecars[-1])

        assert len(starter.sidecars) == _MAX_LOST_PROCESSES
        stopped = SidecarCallFailed(
            error=f"The Python sidecar was lost {_MAX_LOST_PROCESSES} times in a row, so it is not started again"
        )
        for finish in on_queued:
            finish.assert_called_once_with(stopped)

        on_late = _make_finish()
        client.call(_KeyCall(key="late"), on_late)

        on_late.assert_called_once_with(stopped)
        assert len(starter.sidecars) == _MAX_LOST_PROCESSES

    @pytest.mark.parametrize(
        "answer",
        [
            pytest.param(lambda sidecar: _answer_running_call(sidecar, req_id=2), id="done"),
            pytest.param(
                lambda sidecar: sidecar._handle_call_failed(SidecarCallFailed(error="boom"), _LOG, req_id=2),
                id="failed",
            ),
        ],
    )
    def test_a_process_that_answers_a_call_resets_the_count(self, client, starter, answer):
        for i in range(_MAX_LOST_PROCESSES * 2):
            client.call(_KeyCall(key=str(i)), _make_finish())
            sidecar = starter.sidecars[-1]
            _ask_for_a_call(sidecar)
            answer(sidecar)
            _crash(sidecar)

        client.call(_KeyCall(key="late"), _make_finish())

        assert len(starter.sidecars) == _MAX_LOST_PROCESSES * 2 + 1

    @pytest.mark.parametrize(
        "lose",
        [
            pytest.param(lambda client, sidecar: _crash(sidecar), id="crashed"),
            pytest.param(
                lambda client, sidecar: client.cancel(sidecar.running_call, SidecarCallFailed(error="stuck")),
                id="replaced",
            ),
        ],
    )
    def test_a_process_that_only_starts_does_not_reset_the_count(self, client, starter, lose):
        for i in range(_MAX_LOST_PROCESSES + 1):
            client.call(_KeyCall(key=str(i)), _make_finish())
        for _ in range(_MAX_LOST_PROCESSES):
            sidecar = starter.sidecars[-1]
            _ask_for_a_call(sidecar)
            lose(client, sidecar)

        assert len(starter.sidecars) == _MAX_LOST_PROCESSES
        assert client._breaker.is_open

    def test_a_process_that_cannot_start_counts_as_lost(self, client, starter):
        starter.error = OSError("fork failed")
        for i in range(_MAX_LOST_PROCESSES):
            client.call(_KeyCall(key=str(i)), _make_finish())

        assert client._breaker.is_open


class TestDeadlines:
    def test_a_call_within_its_margin_is_left_to_the_process(self, client, starter):
        on_result = _make_finish()
        client.call(_TimedCall(seconds=_TIMEOUT), on_result)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        sidecar._running_since = time.monotonic() - _TIMEOUT - _TIMEOUT_MARGIN + 1

        client.check_deadlines()

        _signals(sidecar).assert_not_called()
        on_result.assert_not_called()

    def test_a_call_with_no_timeout_never_expires(self, client, starter):
        on_result = _make_finish()
        client.call(_KeyCall(key="first"), on_result)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        sidecar._running_since = time.monotonic() - 10**6

        client.check_deadlines()

        _signals(sidecar).assert_not_called()
        on_result.assert_not_called()

    def test_a_process_that_does_not_start_in_time_is_replaced(self, client, starter):
        """No call is sent before the process asks, so only its start can time it out."""
        on_result = _make_finish()
        client.call(_KeyCall(key="first"), on_result)
        old = starter.sidecars[0]
        old.started_at = time.monotonic() - _STARTUP_TIMEOUT

        client.check_deadlines()

        _signals(old).assert_called_once_with(signal.SIGKILL)
        on_result.assert_not_called()
        _ask_for_a_call(starter.sidecars[1])
        assert _get_sent_keys(starter.sidecars[1]) == ["first"]

    def test_a_process_that_has_started_has_no_startup_deadline(self, client, starter):
        client.call(_KeyCall(key="first"), _make_finish())
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        sidecar.started_at = time.monotonic() - _STARTUP_TIMEOUT

        client.check_deadlines()

        _signals(sidecar).assert_not_called()
        assert len(starter.sidecars) == 1


class TestExiting:
    """A process that can run no more calls is replaced at once, and reaped later, outside the event loop."""

    @pytest.fixture
    def dead(self, client, starter) -> PythonSidecar:
        client.call(_KeyCall(key="first"), _make_finish())
        dead = starter.sidecars[0]
        _crash(dead)
        return dead

    def test_is_replaced_by_the_next_call_without_being_stopped(self, client, starter, dead):
        client.call(_KeyCall(key="second"), _make_finish())

        assert len(starter.sidecars) == 2
        assert client._exiting == [dead]

    def test_is_reaped_once_it_exits(self, client, dead):
        client.check_deadlines()
        assert client._exiting == [dead]

        _exit(dead)
        client.check_deadlines()

        assert client._exiting == []
        _signals(dead).assert_not_called()

    def test_is_killed_if_it_does_not_exit_in_time(self, client, dead):
        dead.kill_at = time.monotonic() - 1

        client.check_deadlines()
        client.check_deadlines()

        _signals(dead).assert_called_once_with(signal.SIGKILL)
        assert client._exiting == [dead]

    @patch("airflow.sdk.coordinators._sidecar.client.EXIT_TIMEOUT", 0.0)
    def test_is_killed_when_the_client_closes(self, client, dead):
        cast("MagicMock", dead._process).wait.side_effect = [psutil.TimeoutExpired(0), -signal.SIGKILL]

        client.close()

        _signals(dead).assert_called_once_with(signal.SIGKILL)
        assert client._exiting == []


class TestHasPending:
    def test_a_call_is_pending_while_it_is_queued_or_running(self, client, starter):
        client.call(_KeyCall(key="first"), _make_finish())
        client.call(_TimedCall(), _make_finish())
        sidecar = starter.sidecars[0]
        assert client.has_pending(_KeyCall)

        _ask_for_a_call(sidecar)
        assert client.has_pending(_KeyCall)
        assert client.has_pending(_TimedCall)

        _answer_running_call(sidecar, req_id=2)
        assert not client.has_pending(_KeyCall)
        assert client.has_pending(_TimedCall)

    def test_a_refused_call_is_never_pending(self, client):
        client.call(_OtherCall(), _make_finish())

        assert not client.has_pending(_OtherCall)


class TestCancel:
    def test_a_queued_call_fails_and_is_never_sent(self, client, starter):
        on_running, on_queued = _make_finish(), _make_finish()
        queued = _KeyCall(key="queued")
        client.call(_KeyCall(key="running"), on_running)
        client.call(queued, on_queued)
        _ask_for_a_call(starter.sidecars[0])

        client.cancel(queued, SidecarCallFailed(error="It took too long", kind="timed_out"))

        on_queued.assert_called_once_with(SidecarCallFailed(error="It took too long", kind="timed_out"))
        _answer_running_call(starter.sidecars[0], req_id=2)
        assert _get_sent_keys(starter.sidecars[0]) == ["running"]

    def test_a_running_call_fails_and_its_process_is_replaced(self, client, starter):
        on_running, on_queued = _make_finish(), _make_finish()
        running = _KeyCall(key="running")
        client.call(running, on_running)
        client.call(_KeyCall(key="queued"), on_queued)
        old = starter.sidecars[0]
        _ask_for_a_call(old)

        client.cancel(running, SidecarCallFailed(error="It took too long", kind="cut_short"))

        on_running.assert_called_once_with(SidecarCallFailed(error="It took too long", kind="cut_short"))
        _signals(old).assert_called_once_with(signal.SIGKILL)
        _ask_for_a_call(starter.sidecars[1])
        assert _get_sent_keys(starter.sidecars[1]) == ["queued"]
        on_queued.assert_not_called()

    def test_an_answered_call_is_left_alone(self, client, starter):
        done = _KeyCall(key="done")
        client.call(done, _make_finish())
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        _answer_running_call(sidecar, req_id=2)

        client.cancel(done, SidecarCallFailed(error="It took too long"))

        _signals(sidecar).assert_not_called()


class TestCancelAll:
    def test_the_calls_of_the_type_fail_and_the_others_run_on_a_new_process(self, client, starter):
        on_running, on_queued, on_other = _make_finish(), _make_finish(), _make_finish()
        client.call(_TimedCall(), on_running)
        client.call(_TimedCall(), on_queued)
        client.call(_KeyCall(key="other"), on_other)
        old = starter.sidecars[0]
        _ask_for_a_call(old)
        failure = SidecarCallFailed(error="No time left", kind="cut_short")

        client.cancel_all(_TimedCall, failure)

        on_running.assert_called_once_with(failure)
        on_queued.assert_called_once_with(failure)
        _signals(old).assert_called_once_with(signal.SIGKILL)
        _ask_for_a_call(starter.sidecars[1])
        assert _get_sent_keys(starter.sidecars[1]) == ["other"]
        on_other.assert_not_called()

    def test_a_running_call_of_another_type_is_left_alone(self, client, starter):
        on_running, on_queued = _make_finish(), _make_finish()
        client.call(_KeyCall(key="running"), on_running)
        client.call(_TimedCall(), on_queued)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        failure = SidecarCallFailed(error="No time left", kind="cut_short")

        client.cancel_all(_TimedCall, failure)

        on_queued.assert_called_once_with(failure)
        on_running.assert_not_called()
        _signals(sidecar).assert_not_called()


class TestQueueTimeout:
    @pytest.mark.parametrize("started", [True, False], ids=["behind-a-running-call", "before-the-start"])
    def test_a_call_that_waits_too_long_fails_and_is_never_sent(self, client, starter, started):
        on_running, on_queued = _make_finish(), _make_finish()
        client.call(_KeyCall(key="running"), on_running)
        client.call(_TimedCall(queue_seconds=30.0), on_queued)
        sidecar = starter.sidecars[0]
        if started:
            _ask_for_a_call(sidecar)
        queued_at = client._queue[-1].queued_at

        with patch("airflow.sdk.coordinators._sidecar.client.time", autospec=True) as clock:
            clock.monotonic.return_value = queued_at + 29.9
            client.check_deadlines()
            on_queued.assert_not_called()

            clock.monotonic.return_value = queued_at + 30.0
            client.check_deadlines()

        on_queued.assert_called_once_with(
            SidecarCallFailed(error="The Python sidecar did not get to the call in time", kind="timed_out")
        )
        on_running.assert_not_called()
        _signals(sidecar).assert_not_called()
        assert not client.has_pending(_TimedCall)

    def test_a_running_call_has_no_queue_timeout(self, client, starter):
        on_result = _make_finish()
        client.call(_TimedCall(queue_seconds=30.0), on_result)
        queued_at = client._queue[-1].queued_at
        _ask_for_a_call(starter.sidecars[0])

        with patch("airflow.sdk.coordinators._sidecar.client.time", autospec=True) as clock:
            clock.monotonic.return_value = queued_at + 100.0
            client.check_deadlines()

        on_result.assert_not_called()


class TestNextDeadline:
    def test_nothing_with_a_limit_has_no_deadline(self, client, starter):
        assert client.next_deadline() == math.inf

        client.call(_KeyCall(key="running"), _make_finish())
        _ask_for_a_call(starter.sidecars[0])

        assert client.next_deadline() == math.inf

    def test_a_process_that_is_starting_has_its_startup_deadline(self, client, starter):
        client.call(_KeyCall(key="first"), _make_finish())

        assert client.next_deadline() == starter.sidecars[0].started_at + _STARTUP_TIMEOUT

    def test_a_running_call_has_its_timeout_and_the_margin(self, client, starter):
        client.call(_TimedCall(seconds=3.0), _make_finish())
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)

        assert sidecar.running_since is not None
        assert client.next_deadline() == sidecar.running_since + 3.0 + _TIMEOUT_MARGIN

    def test_the_earliest_deadline_comes_first(self, client, starter):
        client.call(_TimedCall(seconds=100.0), _make_finish())
        _ask_for_a_call(starter.sidecars[0])
        client.call(_TimedCall(queue_seconds=20.0), _make_finish())
        client.call(_TimedCall(queue_seconds=10.0), _make_finish())

        assert client.next_deadline() == client._queue[-1].queued_at + 10.0


class TestClose:
    def test_fails_the_queued_calls_and_lets_the_running_call_finish(self, client, starter):
        on_running, on_queued = _make_finish(), _make_finish()
        client.call(_KeyCall(key="running"), on_running)
        client.call(_KeyCall(key="queued"), on_queued)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)

        def answer_and_exit(*_, **__):
            _answer_running_call(sidecar, req_id=2, value=7)
            _exit(sidecar)

        with patch.object(PythonSidecar, "service", autospec=True, side_effect=answer_and_exit):
            client.close()

        on_queued.assert_called_once_with(SidecarCallFailed(error=STOPPED_ERROR))
        on_running.assert_called_once_with(_EchoReply(value=7))
        assert [body["type"] for body in _get_sent_bodies(sidecar)] == ["KeyCall", "SidecarExit"]
        _signals(sidecar).assert_not_called()

    @patch("airflow.sdk.coordinators._sidecar.client.EXIT_TIMEOUT", 0.0)
    def test_kills_a_process_whose_running_call_does_not_finish_in_time(self, client, starter):
        on_running = _make_finish()
        client.call(_KeyCall(key="running"), on_running)
        sidecar = starter.sidecars[0]
        _ask_for_a_call(sidecar)
        cast("MagicMock", sidecar._process).wait.side_effect = [psutil.TimeoutExpired(0), -signal.SIGKILL]

        client.close()

        _signals(sidecar).assert_called_once_with(signal.SIGKILL)
        on_running.assert_called_once_with(SidecarCallFailed(error=STOPPED_ERROR))

    def test_a_call_after_close_fails_without_starting_a_sidecar(self, client, starter):
        on_result = _make_finish()
        client.close()

        client.call(_KeyCall(key="late"), on_result)

        on_result.assert_called_once_with(SidecarCallFailed(error=STOPPED_ERROR))
        assert starter.sidecars == []

    def test_a_call_sent_while_closing_fails_without_starting_a_sidecar(self, client, starter):
        """Closing services the task's selector, so a task that is still alive can send a call meanwhile."""
        client.call(_KeyCall(key="first"), _make_finish())
        sidecar = starter.sidecars[0]
        on_result = _make_finish()

        def call_and_exit(*_, **__):
            client.call(_KeyCall(key="late"), on_result)
            _exit(sidecar)

        with patch.object(PythonSidecar, "service", autospec=True, side_effect=call_and_exit):
            client.close()

        on_result.assert_called_once_with(SidecarCallFailed(error=STOPPED_ERROR))
        assert len(starter.sidecars) == 1


def _get_sent_bodies(sidecar: PythonSidecar) -> list[dict[str, Any]]:
    frames = cast("MagicMock", sidecar.stdin).sendall.call_args_list
    return [msgspec.msgpack.decode(frame.args[0][4:])[1] for frame in frames]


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
        ("fail", "error"),
        [
            pytest.param(
                lambda client, sidecar: sidecar._handle_call_failed(
                    SidecarCallFailed(error="boom"), _LOG, req_id=2
                ),
                "boom",
                id="the-call-raises",
            ),
            pytest.param(
                lambda client, sidecar: sidecar._handle_call_done(
                    SidecarCallDone(reply={"value": "one"}), _LOG, req_id=2
                ),
                ANY,
                id="the-reply-is-invalid",
            ),
            pytest.param(lambda client, sidecar: _crash(sidecar), EXITED_ERROR, id="the-process-crashes"),
            pytest.param(
                lambda client, sidecar: client.cancel(
                    sidecar.running_call, SidecarCallFailed(error="cancelled")
                ),
                "cancelled",
                id="the-call-is-cancelled",
            ),
        ],
    )
    def test_a_failed_call_with_a_fallback_gets_the_fallback_for_its_error(
        self, client, send, on_result, captured_logs, fail, error
    ):
        sidecar = send(_TimedCall(with_fallback=True))

        fail(client, sidecar)

        on_result.assert_called_once()
        reply = on_result.call_args.args[0]
        assert isinstance(reply, _EchoReply)
        if error is not ANY:
            assert reply == _EchoReply(value=len(error))
        assert {
            "event": "The Python sidecar call failed; using its fallback",
            "call": "_TimedCall",
            "error": error,
            "level": "warning",
            "logger": "task",
            "timestamp": ANY,
            "loc": ANY,
        } in captured_logs

    def test_a_failed_call_without_a_fallback_gets_the_failure(self, send, on_result):
        sidecar = send(_TimedCall())

        sidecar._handle_call_failed(SidecarCallFailed(error="boom"), _LOG, req_id=2)

        on_result.assert_called_once_with(SidecarCallFailed(error="boom"))

    @patch.object(_TimedCall, "get_fallback", autospec=True, side_effect=RuntimeError("bad config"))
    def test_a_fallback_that_raises_leaves_the_failure(
        self, mock_get_fallback, send, on_result, captured_logs
    ):
        sidecar = send(_TimedCall(with_fallback=True))

        sidecar._handle_call_failed(SidecarCallFailed(error="boom"), _LOG, req_id=2)

        on_result.assert_called_once_with(SidecarCallFailed(error="boom"))
        assert {
            "event": "Failed to get the fallback of a Python sidecar call",
            "call": "_TimedCall",
            "level": "error",
            "logger": "task",
            "timestamp": ANY,
            "loc": ANY,
            "exc_info": ANY,
        } in captured_logs

    def test_a_reply_is_not_replaced_by_the_fallback(self, send, on_result):
        sidecar = send(_TimedCall(with_fallback=True))

        _answer_running_call(sidecar, req_id=2, value=5)

        on_result.assert_called_once_with(_EchoReply(value=5))
