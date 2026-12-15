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
from datetime import UTC, datetime, timedelta
from typing import Any, Literal, cast, get_args
from unittest.mock import ANY, MagicMock, call, create_autospec, patch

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
from airflow.sdk.api.datamodels._generated import DagRunState, TaskInstance
from airflow.sdk.bases.xcom import BaseXCom, XComCoordinate
from airflow.sdk.coordinators._sidecar.app import SidecarApp, SidecarRouter
from airflow.sdk.coordinators._sidecar.comms import (
    AwaitSidecarCall,
    SidecarCall,
    SidecarCallDone,
    SidecarCallFailed,
    SidecarExit,
    is_timeout_failure,
)
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs.retry_policy import SidecarEvaluateRetryPolicy
from airflow.sdk.coordinators._sidecar.jobs.xcom import LoadXCom, PurgeXCom, StoreXCom, XComValue, purge
from airflow.sdk.coordinators._sidecar.process import (
    EXITED_ERROR,
    SIDECAR_REQUESTS,
    PendingCall,
    PythonSidecar,
    _FromSidecar,
    _serve_calls,
    _SidecarComms,
    answer_call,
    build_decoder,
    close_inherited_sockets,
    read_reply,
    serve,
)
from airflow.sdk.coordinators._sidecar.task import run_task_sidecar
from airflow.sdk.definitions.retry_policy import (
    ExceptionRetryPolicy,
    RetryAction,
    RetryDecision,
    RetryPolicy,
    RetryRule,
)
from airflow.sdk.exceptions import AirflowTaskTimeout
from airflow.sdk.execution_time.comms import (
    CommsDecoder,
    DagRunStateResult,
    DRCount,
    GetVariable,
    LangSdkError,
    PreviousDagRunResult,
    PrevSuccessfulDagRunResult,
    PutVariable,
    PythonRetryPolicyRef,
    RetryDecisionResult,
    TICount,
    VariableKeysResult,
    VariableResult,
    XComCountResponse,
    XComResult,
    XComSequenceIndexResult,
    XComSequenceSliceResult,
    _ResponseFrame,
)
from airflow.sdk.execution_time.supervisor import ProcessTracker, WatchedSubprocess
from airflow.sdk.execution_time.timeout import timeout

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)

_LOG = structlog.get_logger(logger_name="task")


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


def lang_sdk_retry_policy() -> RetryPolicy:
    return ExceptionRetryPolicy(
        rules=[
            RetryRule(
                exception="airflow.sdk.exceptions.LangSdkTaskError",
                action=RetryAction.RETRY,
                retry_delay=timedelta(seconds=2),
                reason="slow",
            )
        ]
    )


class _SleepyRetryPolicy(RetryPolicy):
    def evaluate(self, exception, try_number, max_tries, context=None):
        time.sleep(30)
        return RetryDecision.default()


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

    def get_timeout(self) -> float | None:
        return self.seconds


class _Found(BaseModel):
    value: int
    type: Literal["Found"] = "Found"


class _Missing(BaseModel):
    reason: str
    type: Literal["Missing"] = "Missing"


class _LookupCall(SidecarCall[_Found | _Missing]):
    type: Literal["LookupCall"] = "LookupCall"


def _echo(call: _EchoCall, ctx: SidecarContext) -> _EchoReply:
    if call.value < 0:
        raise RuntimeError("negative")
    return _EchoReply(value=call.value)


def _hang(call: _TimedCall, ctx: SidecarContext) -> _EchoReply:
    time.sleep(30)
    return _EchoReply(value=1)


def _build_app(**handlers: Any) -> SidecarApp:
    router = SidecarRouter()
    for call_type, handler in handlers.values():
        router.handles(call_type)(handler)
    return SidecarApp.build(router)


_ECHO_APP = _build_app(echo=(_EchoCall, _echo))
_CTX = SidecarContext(xcom=BaseXCom)


@pytest.fixture
def restore_sigalrm():
    """Restore the SIGALRM handler, which a call with a timeout replaces."""
    previous = signal.getsignal(signal.SIGALRM)
    yield
    signal.signal(signal.SIGALRM, previous)


def _make_callback() -> MagicMock:
    def callback(sidecar: PythonSidecar) -> None: ...

    return create_autospec(callback)


def _make_finish() -> MagicMock:
    def finish(outcome: object) -> None: ...

    return create_autospec(finish)


def _get_union_members(annotated: Any) -> set[type]:
    union, _ = get_args(annotated)
    return set(get_args(union))


class TestDecoders:
    def test_the_sidecar_decodes_the_calls_of_its_app_and_the_answers_to_its_requests(self):
        decoder = build_decoder(_ECHO_APP)

        assert decoder.validate_python({"type": "EchoCall", "value": 2}) == _EchoCall(value=2)
        assert decoder.validate_python({"type": "SidecarExit"}) == SidecarExit()
        assert decoder.validate_python(
            {"type": "VariableResult", "key": "k", "value": "v"}
        ) == VariableResult(key="k", value="v")

    @pytest.mark.parametrize(
        "answer",
        [
            pytest.param(XComResult(key="return_value", value=1), id="xcom"),
            pytest.param(XComCountResponse(len=2), id="xcom-count"),
            pytest.param(XComSequenceIndexResult(root=1), id="xcom-sequence-item"),
            pytest.param(XComSequenceSliceResult(root=[1]), id="xcom-sequence-slice"),
            pytest.param(TICount(count=3), id="task-instance-count"),
            pytest.param(PreviousDagRunResult(), id="previous-dag-run"),
            pytest.param(PrevSuccessfulDagRunResult(), id="previous-successful-dag-run"),
            pytest.param(DagRunStateResult(state=DagRunState.SUCCESS), id="dag-run-state"),
            pytest.param(DRCount(count=2), id="dag-run-count"),
            pytest.param(VariableKeysResult(keys=["k"], total_entries=1), id="variable-keys"),
        ],
    )
    def test_the_sidecar_decodes_the_answers_to_its_read_requests(self, answer):
        assert build_decoder(_ECHO_APP).validate_python(answer.model_dump()) == answer

    def test_the_sidecar_decodes_no_call_its_app_does_not_take(self):
        with pytest.raises(ValueError, match="OtherCall"):
            build_decoder(_ECHO_APP).validate_python({"type": "OtherCall"})

    def test_the_supervisor_decodes_every_request_of_the_sidecar(self):
        """A request that is added without updating the union would fail to decode."""
        assert _get_union_members(_FromSidecar) == {
            AwaitSidecarCall,
            SidecarCallDone,
            SidecarCallFailed,
            *SIDECAR_REQUESTS,
        }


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

    _serve_calls(comms, _ECHO_APP, _CTX)

    assert comms.send.call_args_list == [call(AwaitSidecarCall()), *(call(reply) for reply in expected)]


def test_serve_calls_hands_each_handler_the_context():
    seen: list[SidecarContext] = []

    def remember(call: _EchoCall, ctx: SidecarContext) -> _EchoReply:
        seen.append(ctx)
        return _EchoReply(value=call.value)

    comms = create_autospec(CommsDecoder, instance=True)
    comms.send.side_effect = [_EchoCall(value=1), SidecarExit()]

    _serve_calls(comms, _build_app(echo=(_EchoCall, remember)), _CTX)

    assert seen == [_CTX]


def test_serve_calls_exits_on_a_message_that_is_not_a_call():
    """A stale result on the socket means the sidecar is out of step with the supervisor."""
    comms = create_autospec(CommsDecoder, instance=True)
    comms.send.side_effect = [VariableResult(key="token", value="secret")]

    _serve_calls(comms, _ECHO_APP, _CTX)

    assert comms.send.call_args_list == [call(AwaitSidecarCall())]


@patch.object(_SidecarComms, "__init__", autospec=True, return_value=None)
@patch("airflow.sdk.coordinators._sidecar.process._serve_calls", autospec=True)
def test_serve_sends_requests_through_its_own_comms(mock_serve_calls, mock_comms_init, monkeypatch):
    """The secrets backends of a task process look up Connections and Variables through SUPERVISOR_COMMS."""
    from airflow.sdk.execution_time import task_runner

    monkeypatch.setattr(task_runner, "SUPERVISOR_COMMS", None, raising=False)
    serve(_ECHO_APP, _CTX)

    comms = mock_serve_calls.call_args.args[0]
    assert isinstance(comms, _SidecarComms)
    assert task_runner.SUPERVISOR_COMMS is comms
    mock_serve_calls.assert_called_once_with(comms, _ECHO_APP, _CTX)


def test_a_request_the_supervisor_does_not_take_from_the_sidecar_is_refused():
    sidecar_end, supervisor_end = socket.socketpair()
    # With nobody to answer, a send that got past the check fails at once instead of waiting.
    supervisor_end.close()
    comms = _SidecarComms(socket=sidecar_end, body_decoder=build_decoder(_ECHO_APP))
    try:
        with pytest.raises(RuntimeError, match="so it cannot send PutVariable"):
            comms.send(PutVariable(key="token", value="v", description=None))
    finally:
        sidecar_end.close()


def test_failed_call_reports_the_error():
    outcome = answer_call(purge, PurgeXCom(key="return_value", row={}), SidecarContext(xcom=_ConnectionXCom))

    assert outcome == SidecarCallFailed(error="PermissionError: purge refused")


@pytest.mark.usefixtures("restore_sigalrm")
class TestCallTimeout:
    def test_a_call_that_runs_past_its_timeout_fails(self):
        outcome = answer_call(_hang, _TimedCall(seconds=0.1), _CTX)

        assert outcome == SidecarCallFailed(error="_TimedCall did not finish within its timeout of 0.1s")
        assert is_timeout_failure(outcome.error)

    def test_a_timeout_is_logged_as_the_call_s_not_the_process_s(self):
        with structlog.testing.capture_logs() as logs:
            answer_call(_hang, _TimedCall(seconds=0.1), _CTX)

        assert [entry["event"] for entry in logs] == ["Python sidecar call timed out"]

    def test_a_call_that_finishes_within_its_timeout_is_answered(self):
        outcome = answer_call(lambda call, ctx: _EchoReply(value=7), _TimedCall(seconds=5), _CTX)

        assert outcome == SidecarCallDone(reply={"value": 7})

    def test_the_process_serves_the_next_call_after_a_timeout(self):
        comms = create_autospec(CommsDecoder, instance=True)
        comms.send.side_effect = [_TimedCall(seconds=0.1), _EchoCall(value=3), SidecarExit()]

        _serve_calls(comms, _build_app(timed=(_TimedCall, _hang), echo=(_EchoCall, _echo)), _CTX)

        assert comms.send.call_args_list == [
            call(AwaitSidecarCall()),
            call(SidecarCallFailed(error="_TimedCall did not finish within its timeout of 0.1s")),
            call(SidecarCallDone(reply={"value": 3})),
        ]

    def test_a_timeout_raised_by_the_job_of_a_call_with_no_timeout_is_its_error(self):
        def time_out(call: PurgeXCom, ctx: SidecarContext) -> XComValue:
            raise AirflowTaskTimeout("upload timed out")

        outcome = answer_call(time_out, PurgeXCom(key="return_value", row={}), _CTX)

        assert outcome == SidecarCallFailed(error="AirflowTaskTimeout: upload timed out")

    def test_a_timeout_raised_by_the_job_of_a_call_with_a_timeout_is_its_error(self):
        """The call's own timeout has not run out, so the job's timeout is reported as the job's error."""

        def time_out(call: _TimedCall, ctx: SidecarContext) -> _EchoReply:
            raise AirflowTaskTimeout("upload timed out")

        with structlog.testing.capture_logs() as logs:
            outcome = answer_call(time_out, _TimedCall(seconds=5), _CTX)

        assert outcome == SidecarCallFailed(error="AirflowTaskTimeout: upload timed out")
        assert [entry["event"] for entry in logs] == ["Python sidecar call failed"]

    def test_a_timeout_waits_for_the_response_to_a_request_that_the_call_sent(self):
        """A response left on the socket would be read as the next call."""
        sidecar_end, supervisor_end = socket.socketpair()
        comms = _SidecarComms(socket=sidecar_end, body_decoder=build_decoder(_ECHO_APP))
        response = _ResponseFrame(id=0, body=VariableResult(key="token", value="v").model_dump())
        main_thread = threading.main_thread().ident
        assert main_thread is not None

        def answer_after_the_alarm() -> None:
            # Once the request arrives, the sidecar is waiting for its response.
            supervisor_end.recv(65536)
            signal.pthread_kill(main_thread, signal.SIGALRM)
            supervisor_end.sendall(response.as_bytes())

        supervisor = threading.Thread(target=answer_after_the_alarm, daemon=True)
        supervisor.start()
        try:
            with pytest.raises(AirflowTaskTimeout), timeout(30, "timed out"):
                comms.send(GetVariable(key="token"))
        finally:
            supervisor.join(timeout=10)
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

    outcome = answer_call(lambda call, ctx: reply, lookup, _CTX)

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
    on_ready, on_exit = _make_callback(), _make_callback()
    selector = selectors.DefaultSelector()
    with patch(
        "airflow.sdk.coordinators._sidecar.process.task_process_uses_exec",
        autospec=True,
        return_value=uses_exec,
    ):
        PythonSidecar.start(
            id=task_id,
            client=client,
            logger=_LOG,
            selector=selector,
            target=run_task_sidecar,
            on_ready=on_ready,
            on_exit=on_exit,
        )
    selector.close()

    kwargs = mock_start.call_args.kwargs
    # A fresh interpreter inherits no socket, so only a forked process closes them before its target.
    assert (kwargs["target"] is run_task_sidecar) is uses_exec
    assert kwargs["use_exec"] is uses_exec
    assert kwargs["new_process_group"] is True
    assert kwargs["id"] == task_id
    assert kwargs["client"] is client
    assert kwargs["selector"] is selector
    assert kwargs["on_ready"] is on_ready
    assert kwargs["on_exit"] is on_exit


def test_close_inherited_sockets_closes_what_the_selector_watches_before_the_target_runs():
    watched, peer = socket.socketpair()
    seen: list[int] = []
    with selectors.DefaultSelector() as selector, watched, peer:
        selector.register(watched, selectors.EVENT_READ)

        close_inherited_sockets(selector, lambda: seen.append(watched.fileno()))()

        assert seen == [-1]
        # The epoll set is shared with the supervisor, so nothing is unregistered.
        assert watched in {key.fileobj for key in selector.get_map().values()}


def test_close_inherited_sockets_runs_the_target_for_a_closed_selector():
    selector = selectors.DefaultSelector()
    selector.close()
    ran: list[bool] = []

    close_inherited_sockets(selector, lambda: ran.append(True))()

    assert ran == [True]


def _service_until(proc: PythonSidecar, done: Any, what: str) -> None:
    deadline = time.monotonic() + 10
    while not done():
        assert time.monotonic() < deadline, what
        proc.service(0.1)


def _run_call(proc: PythonSidecar, call: SidecarCall[Any]) -> Any:
    """Send ``call`` once the process asks for one, and service it until it answers."""
    results: list[Any] = []
    _service_until(proc, lambda: proc.is_idle, "The Python sidecar did not ask for a call")
    assert proc.send_call(PendingCall(call, results.append))
    _service_until(proc, lambda: results, "The Python sidecar did not answer the call")
    return results[0]


class TestPythonSidecarProcess:
    """A forked sidecar process that runs the task's sidecar app."""

    @pytest.fixture
    def on_exit(self) -> MagicMock:
        return _make_callback()

    @pytest.fixture
    def selector(self):
        """The selector of the task that the sidecar serves."""
        with selectors.DefaultSelector() as selector:
            yield selector

    @pytest.fixture
    def runtime_channel(self, selector):
        """The supervisor's end and the runtime's end of a channel that the task's selector watches."""
        supervisor_end, runtime_end = socket.socketpair()
        selector.register(supervisor_end, selectors.EVENT_READ, (lambda sock: True, lambda sock: None))
        yield supervisor_end, runtime_end
        supervisor_end.close()
        runtime_end.close()

    @pytest.fixture
    def sidecar_process(self, on_exit, selector):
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
                logger=_LOG,
                selector=selector,
                target=run_task_sidecar,
                on_ready=_make_callback(),
                on_exit=on_exit,
            )
        yield proc
        proc.close_now()

    def test_runs_the_calls_and_exits_when_asked(self, sidecar_process, on_exit):
        coordinate = XComCoordinate("dag", "run", "task", uuid7())

        stored = _run_call(sidecar_process, StoreXCom.build(coordinate, -1, "return_value", [12, 3402.0]))
        loaded = _run_call(sidecar_process, LoadXCom(key="return_value", row=stored.value))
        sidecar_process.request_exit()
        _service_until(sidecar_process, sidecar_process.reap, "The Python sidecar did not exit")

        assert stored.value == {"host": "store.example.com", "value": [12, 3402.0]}
        assert loaded.value == {"__classname__": "builtins.tuple", "__version__": 1, "__data__": [12, 3402.0]}
        assert sidecar_process._exit_code == 0
        on_exit.assert_called_once_with(sidecar_process)

    def test_holds_no_duplicate_of_a_socket_that_the_task_watches(
        self, runtime_channel, sidecar_process, selector
    ):
        supervisor_end, runtime_end = runtime_channel
        _service_until(sidecar_process, lambda: sidecar_process.is_idle, "The Python sidecar did not ask")

        selector.unregister(supervisor_end)
        supervisor_end.close()

        # A copy in the sidecar would keep the kernel from closing the socket, so the runtime would never
        # see the end of its stream.
        runtime_end.settimeout(5)
        assert runtime_end.recv(1) == b""
        assert sidecar_process._exit_code is None

    def test_reports_the_error_of_a_failed_call(self, sidecar_process):
        result = _run_call(sidecar_process, PurgeXCom(key="return_value", row={}))

        assert result.error == "PermissionError: purge refused"

    def test_evaluates_a_retry_policy_and_serves_the_next_call_after_its_timeout(
        self, sidecar_process, make_ti_context
    ):
        def evaluate_call(path: str, timeout_seconds: float) -> SidecarEvaluateRetryPolicy:
            return SidecarEvaluateRetryPolicy(
                error=LangSdkError(
                    language="go", error_types=["*net.OpError"], message="refused", stack=None
                ),
                ref=PythonRetryPolicyRef(path=path),
                max_tries=2,
                ti=TaskInstance(
                    id=uuid7(), task_id="t", dag_id="d", run_id="r", try_number=1, dag_version_id=uuid7()
                ),
                dag_run=make_ti_context(dag_id="d", run_id="r").dag_run,
                start_date=datetime(2024, 12, 1, tzinfo=UTC),
                timeout_seconds=timeout_seconds,
            )

        decided = _run_call(sidecar_process, evaluate_call(f"{__name__}.lang_sdk_retry_policy", 30))
        slow = evaluate_call(f"{__name__}._SleepyRetryPolicy", 0.5)
        timed_out = _run_call(sidecar_process, slow)
        decided_again = _run_call(sidecar_process, evaluate_call(f"{__name__}.lang_sdk_retry_policy", 30))

        expected = RetryDecisionResult(action=RetryAction.RETRY, retry_delay_seconds=2.0, reason="slow")
        assert decided == expected
        assert isinstance(timed_out, SidecarCallFailed)
        assert slow.get_fallback(timed_out.error) == RetryDecisionResult(
            action=RetryAction.DEFAULT, reason="retry policy timed out"
        )
        assert decided_again == expected

    def test_a_killed_process_is_reaped_without_logging_it_as_out_of_memory(
        self, sidecar_process, captured_logs
    ):
        results: list[Any] = []
        _service_until(sidecar_process, lambda: sidecar_process.is_idle, "The Python sidecar did not ask")
        sidecar_process.send_call(PendingCall(PurgeXCom(key="return_value", row="stuck"), results.append))

        sidecar_process.kill_now()
        _service_until(sidecar_process, sidecar_process.reap, "The Python sidecar was not reaped")

        assert sidecar_process._exit_code == -signal.SIGKILL
        assert results == [SidecarCallFailed(error=EXITED_ERROR)]
        assert not [log for log in captured_logs if log["level"] == "critical"]

    def test_reports_an_error_when_the_process_exits_before_it_answers(self, sidecar_process, on_exit):
        _service_until(sidecar_process, lambda: sidecar_process.is_idle, "The Python sidecar did not ask")
        os.kill(sidecar_process.pid, signal.SIGKILL)
        results: list[Any] = []
        # The send fails once the process's end of the socket is gone, which may not be yet.
        sent = sidecar_process.send_call(PendingCall(PurgeXCom(key="return_value", row={}), results.append))

        _service_until(sidecar_process, lambda: on_exit.called, "The Python sidecar exit was not noticed")

        assert results == ([SidecarCallFailed(error=EXITED_ERROR)] if sent else [])


class TestPythonSidecar:
    """Deterministic, non-forking tests of the handle on one process."""

    @pytest.fixture
    def on_ready(self) -> MagicMock:
        return _make_callback()

    @pytest.fixture
    def on_exit(self) -> MagicMock:
        return _make_callback()

    @pytest.fixture
    def on_result(self) -> MagicMock:
        return _make_finish()

    @pytest.fixture
    def sidecar(self, on_ready, on_exit):
        process = MagicMock(spec=ProcessTracker)
        process.ProcessNotFound = psutil.NoSuchProcess
        process.TimeoutExpired = psutil.TimeoutExpired
        process.wait.side_effect = psutil.TimeoutExpired(0)
        proc = PythonSidecar(
            id=uuid7(),
            pid=12345,
            process=process,
            process_log=_LOG,
            stdin=MagicMock(spec=socket.socket),
            client=create_autospec(Client, instance=True),
            on_ready=on_ready,
            on_exit=on_exit,
        )
        proc._open_sockets[proc.stdin] = "requests"
        yield proc
        proc.selector.close()

    @staticmethod
    def _get_sent_bodies(sidecar: PythonSidecar) -> list[dict[str, Any]]:
        frames = cast("MagicMock", sidecar.stdin).sendall.call_args_list
        return [msgspec.msgpack.decode(frame.args[0][4:])[1] for frame in frames]

    @staticmethod
    def _ask(sidecar: PythonSidecar, req_id: int = 1) -> None:
        sidecar._handle_await_call(AwaitSidecarCall(), _LOG, req_id=req_id)

    def test_takes_a_call_only_once_it_asks_for_one(self, sidecar, on_ready, on_result):
        pending = PendingCall(PurgeXCom(key="return_value", row={}), on_result)

        assert not sidecar.is_idle
        assert not sidecar.send_call(pending)
        assert not sidecar.has_started

        self._ask(sidecar)

        assert sidecar.has_started
        on_ready.assert_called_once_with(sidecar)
        assert sidecar.send_call(pending)
        assert [body["type"] for body in self._get_sent_bodies(sidecar)] == ["PurgeXCom"]

    def test_runs_one_call_at_a_time(self, sidecar, on_result):
        self._ask(sidecar)
        sent = time.monotonic()

        assert sidecar.send_call(PendingCall(LoadXCom(key="first", row={}), on_result))
        assert not sidecar.send_call(PendingCall(LoadXCom(key="second", row={}), on_result))

        assert sidecar.running_call == LoadXCom(key="first", row={})
        assert sidecar.running_since is not None
        assert sent <= sidecar.running_since <= time.monotonic()
        assert len(self._get_sent_bodies(sidecar)) == 1

    def test_an_answer_finishes_the_call_and_asks_for_the_next(self, sidecar, on_ready, on_result):
        self._ask(sidecar)
        sidecar.send_call(PendingCall(LoadXCom(key="first", row={}), on_result))

        sidecar._handle_call_done(SidecarCallDone(reply={"value": "first value"}), _LOG, req_id=2)

        on_result.assert_called_once_with(XComValue(value="first value"))
        assert on_ready.call_count == 2
        assert sidecar.is_idle
        assert sidecar.running_call is None
        assert sidecar.running_since is None

    def test_a_failed_call_passes_its_failure_to_the_caller(self, sidecar, on_ready, on_result):
        self._ask(sidecar)
        sidecar.send_call(PendingCall(LoadXCom(key="first", row={}), on_result))

        sidecar._handle_call_failed(SidecarCallFailed(error="ImportError: no module"), _LOG, req_id=2)

        on_result.assert_called_once_with(SidecarCallFailed(error="ImportError: no module"))
        assert on_ready.call_count == 2

    def test_an_invalid_reply_fails_the_call(self, sidecar, on_result, monkeypatch):
        monkeypatch.setattr(LoadXCom, "reply_adapter", TypeAdapter(_EchoReply))
        self._ask(sidecar)
        sidecar.send_call(PendingCall(LoadXCom(key="first", row={}), on_result))

        sidecar._handle_call_done(SidecarCallDone(reply={"value": "two"}), _LOG, req_id=2)

        outcome = on_result.call_args.args[0]
        assert isinstance(outcome, SidecarCallFailed)
        assert "answered LoadXCom with an invalid reply" in outcome.error

    def test_a_call_that_cannot_be_sent_is_left_to_the_caller(self, sidecar, on_result):
        """The process can die between its stdin closing and that close being handled."""
        cast("MagicMock", sidecar.stdin).sendall.side_effect = BrokenPipeError("Broken pipe")
        self._ask(sidecar)

        assert not sidecar.send_call(PendingCall(LoadXCom(key="first", row={}), on_result))

        on_result.assert_not_called()
        assert sidecar.running_call is None

    def test_a_closed_requests_socket_fails_the_running_call_and_reports_the_exit(
        self, sidecar, on_exit, on_result
    ):
        self._ask(sidecar)
        sidecar.send_call(PendingCall(LoadXCom(key="first", row={}), on_result))

        sidecar._on_socket_closed(MagicMock(spec=socket.socket))

        on_result.assert_not_called()
        on_exit.assert_not_called()

        sidecar._on_socket_closed(sidecar.stdin)

        on_result.assert_called_once_with(SidecarCallFailed(error=EXITED_ERROR))
        on_exit.assert_called_once_with(sidecar)
        assert not sidecar.is_idle

    def test_is_told_to_exit_at_once_when_it_waits(self, sidecar, on_ready):
        self._ask(sidecar)

        sidecar.request_exit()

        assert [body["type"] for body in self._get_sent_bodies(sidecar)] == ["SidecarExit"]
        assert not sidecar.is_idle

    def test_is_told_to_exit_once_it_answers_its_running_call(self, sidecar, on_ready, on_result):
        self._ask(sidecar)
        sidecar.send_call(PendingCall(LoadXCom(key="first", row={}), on_result))

        sidecar.request_exit()
        sidecar._handle_call_done(SidecarCallDone(reply={"value": 1}), _LOG, req_id=2)

        assert [body["type"] for body in self._get_sent_bodies(sidecar)] == ["LoadXCom", "SidecarExit"]
        on_result.assert_called_once_with(XComValue(value=1))
        on_ready.assert_called_once_with(sidecar)

    def test_is_killed_without_waiting_for_it(self, sidecar):
        process = cast("MagicMock", sidecar._process)

        sidecar.kill_now()

        process.send_signal.assert_called_once_with(signal.SIGKILL)
        process.wait.assert_not_called()
        assert not sidecar.is_idle

    def test_a_process_that_is_already_gone_is_not_killed(self, sidecar):
        cast("MagicMock", sidecar._process).send_signal.side_effect = psutil.NoSuchProcess(12345)

        sidecar.kill_now()

        assert sidecar._exit_code == -1

    @pytest.mark.parametrize(
        ("exit_code", "open_sockets", "expected"),
        [
            pytest.param(None, True, False, id="running"),
            pytest.param(0, True, False, id="exited-with-logs-to-read"),
            pytest.param(0, False, True, id="gone"),
        ],
    )
    def test_is_reaped_once_it_has_exited_and_its_logs_are_read(
        self, sidecar, exit_code, open_sockets, expected
    ):
        if exit_code is not None:
            process = cast("MagicMock", sidecar._process)
            process.wait.side_effect = None
            process.wait.return_value = exit_code
        if not open_sockets:
            sidecar._open_sockets.clear()

        assert sidecar.reap() is expected

    def test_is_killed_when_it_has_not_exited_by_its_kill_time(self, sidecar, captured_logs):
        sidecar.kill_at = time.monotonic() - 1

        assert not sidecar.reap()
        assert not sidecar.reap()

        cast("MagicMock", sidecar._process).send_signal.assert_called_once_with(signal.SIGKILL)
        assert {
            "event": "The Python sidecar did not exit; killing it",
            "pid": 12345,
            "level": "warning",
            "logger": "task",
            "timestamp": ANY,
            "loc": ANY,
        } in captured_logs

    def test_is_closed_now_by_killing_and_waiting_for_it(self, sidecar):
        process = cast("MagicMock", sidecar._process)
        process.wait.side_effect = None
        process.wait.return_value = -signal.SIGKILL
        stdin = cast("MagicMock", sidecar.stdin)

        sidecar.close_now()

        process.send_signal.assert_called_once_with(signal.SIGKILL)
        assert sidecar._exit_code == -signal.SIGKILL
        stdin.close.assert_called_once_with()

    def test_waits_for_the_process_itself_once_its_sockets_are_closed(self, sidecar):
        """With no socket left to wake the selector, servicing it would block for the whole wait."""
        process = cast("MagicMock", sidecar._process)
        process.wait.side_effect = None
        process.wait.return_value = 0
        sidecar._open_sockets.clear()

        sidecar.service(0.2)

        assert process.wait.call_args_list[0] == call(timeout=0.2)
        assert sidecar._exit_code == 0
