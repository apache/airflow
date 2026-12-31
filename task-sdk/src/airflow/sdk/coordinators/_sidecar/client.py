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
"""
The supervisor's side of the Python sidecar of a task: queuing its calls, and starting and watching it.

A sidecar call can fail because the job raised, because the process crashed, because the job did not return,
or because the call waited longer than its queue timeout. The sidecar itself stops a call that runs past its
timeout. A call that outlives that by ``_TIMEOUT_MARGIN`` is stuck, perhaps in native code, so the client
kills the process. A process that does not ask for its first call within ``_STARTUP_TIMEOUT`` is stuck too.

Whenever a process is lost, its running call fails, and the queued calls go to a new process, since none
of them was sent. After ``_MAX_LOST_PROCESSES`` processes are lost in a row, the client starts no more
for the task, so a sidecar that crashes on start cannot loop. A process that answers a call resets the count.

The client does not wake the supervisor. The task's request loop calls ``check_deadlines`` each time it
services the task, which is at least every ``[workers] min_heartbeat_interval`` seconds (5 by default).
So a stuck process is noticed at most that long after its deadline.
"""

from __future__ import annotations

import math
import time
from collections import deque
from collections.abc import Callable
from typing import TYPE_CHECKING, Any
from uuid import UUID

import attrs

from airflow.sdk.coordinators._sidecar.breaker import CircuitBreaker
from airflow.sdk.coordinators._sidecar.comms import ReplyT, SidecarCall, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.process import EXIT_TIMEOUT, STOPPED_ERROR, PendingCall, PythonSidecar

if TYPE_CHECKING:
    import selectors

    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client
    from airflow.sdk.coordinators._sidecar.app import SidecarApp

_TIMEOUT_MARGIN = 5.0
"""Seconds that the process gets, past the timeout of a call, to stop the call itself."""
_STARTUP_TIMEOUT = 60.0
"""Seconds that a new process gets to ask for its first call."""
_MAX_LOST_PROCESSES = 3
"""Processes lost in a row, with no call answered in between, after which the client starts no more."""


def _get_time_limit(call: SidecarCall[Any]) -> float | None:
    """Return the seconds that the process may spend on ``call`` before it counts as stuck, or None."""
    timeout = call.get_timeout()
    return None if timeout is None else timeout + _TIMEOUT_MARGIN


def _check_timeout(call: SidecarCall[Any]) -> None:
    timeout = call.get_timeout()
    if timeout is not None and not (math.isfinite(timeout) and timeout > 0):
        raise ValueError(
            f"{type(call).__name__} has a timeout of {timeout}s; a timeout must be a positive number"
        )


@attrs.define(kw_only=True)
class SidecarClient:
    """
    Owns the Python sidecar of one task.

    The sidecar starts with the first call, and runs ``target``, which serves the calls of ``app``.
    ``finish`` of a call gets its reply, or a ``SidecarCallFailed`` if the call fails. If the call has a
    fallback for that failure, ``finish`` gets the fallback instead, and the failure is logged as a warning.
    """

    id: UUID
    api_client: Client
    logger: FilteringBoundLogger
    selector: selectors.BaseSelector
    app: SidecarApp
    target: Callable[[], None]
    _queue: deque[PendingCall[Any]] = attrs.field(factory=deque, init=False)
    _current: PythonSidecar | None = attrs.field(default=None, init=False)
    _exiting: list[PythonSidecar] = attrs.field(factory=list, init=False)
    _breaker: CircuitBreaker = attrs.field(factory=lambda: CircuitBreaker(_MAX_LOST_PROCESSES), init=False)
    _closed: bool = attrs.field(default=False, init=False)

    def call(self, call: SidecarCall[ReplyT], finish: Callable[[ReplyT | SidecarCallFailed], None]) -> None:
        """
        Send ``call`` to the sidecar, which answers it by calling ``finish`` exactly once.

        The process runs one call at a time, so a call waits its turn. A call is refused, and fails at once,
        when the sidecar takes no call of its type, or its timeout is not a positive number.
        """
        pending = PendingCall(call, self._finish_with_fallback(call, finish))
        try:
            self.app.check_call_type(call)
            _check_timeout(call)
        except ValueError as e:
            self.logger.error("The Python sidecar refused a call", call=type(call).__name__, error=str(e))
            pending.fail(str(e))
            return
        if self._closed:
            pending.fail(STOPPED_ERROR)
            return
        self._queue.append(pending)
        self._dispatch()

    def has_pending(self, call_type: type[SidecarCall[Any]]) -> bool:
        """Return whether a call of ``call_type`` is queued, or is the running call of the current process."""
        if any(isinstance(pending.call, call_type) for pending in self._queue):
            return True
        return self._current is not None and isinstance(self._current.running_call, call_type)

    def cancel(self, call: SidecarCall[Any], failure: SidecarCallFailed) -> None:
        """
        Fail ``call`` with ``failure`` if it has not been answered.

        A call that the process runs cannot be taken back, so the process is replaced.
        """
        for pending in self._queue:
            if pending.call is call:
                self._queue.remove(pending)
                pending.finish(failure)
                return
        if self._current is not None and self._current.running_call is call:
            self._replace(failure)

    def cancel_all(self, call_type: type[SidecarCall[Any]], failure: SidecarCallFailed) -> None:
        """
        Fail every call of ``call_type`` that has not been answered with ``failure``.

        The process is replaced if it runs one of them. Other calls stay queued or running.
        """
        # The queued calls go first, since replacing the process sends the next queued call to a new one.
        self._fail_matching(lambda pending: isinstance(pending.call, call_type), failure)
        if self._current is not None and isinstance(self._current.running_call, call_type):
            self._replace(failure)

    def next_deadline(self) -> float:
        """
        Return the ``time.monotonic()`` at which ``check_deadlines`` next has a call or process to fail.

        That is infinity when nothing has a limit.
        """
        deadlines = [
            pending.queued_at + limit
            for pending in self._queue
            if (limit := pending.call.get_queue_timeout()) is not None
        ]
        if (sidecar := self._current) is not None:
            if not sidecar.has_started:
                deadlines.append(sidecar.started_at + _STARTUP_TIMEOUT)
            elif (
                (running := sidecar.running_call) is not None
                and (since := sidecar.running_since) is not None
                and (limit := _get_time_limit(running)) is not None
            ):
                deadlines.append(since + limit)
        return min(deadlines, default=math.inf)

    def check_deadlines(self) -> None:
        """
        Fail the calls that waited too long, and replace a process that is stuck or has not started in time.

        Also reaps the processes that are exiting, and kills any still alive after ``EXIT_TIMEOUT``.
        """
        self._reap_exiting()
        self._fail_overdue_queued()
        if (sidecar := self._current) is None:
            self._dispatch()
            return
        elapsed = time.monotonic() - sidecar.started_at
        if not sidecar.has_started:
            if elapsed >= _STARTUP_TIMEOUT:
                error = f"The Python sidecar did not start within {_STARTUP_TIMEOUT}s"
                self.logger.warning("The Python sidecar did not start; replacing it", error=error)
                self._replace(SidecarCallFailed(error=error))
            return
        running, since = sidecar.running_call, sidecar.running_since
        if running is None or since is None or (limit := _get_time_limit(running)) is None:
            return
        if time.monotonic() - since < limit:
            return
        error = (
            f"{type(running).__name__} ran {_TIMEOUT_MARGIN}s past its timeout of {running.get_timeout()}s"
        )
        self.logger.warning("The Python sidecar is stuck in a call; replacing it", error=error)
        self._replace(SidecarCallFailed(error=error, kind="timed_out"))

    def close(self) -> None:
        """
        Stop the sidecar for good, once the task is over, so that a later call fails instead of starting one.

        The running call may finish within ``EXIT_TIMEOUT``. The queued calls fail at once.
        """
        # Set first: stopping services the selector, which can still hand the client a call meanwhile.
        self._closed = True
        self._fail_queued(STOPPED_ERROR)
        if (sidecar := self._current) is not None:
            self._current = None
            self._exiting.append(sidecar)
            sidecar.request_exit()
        deadline = time.monotonic() + EXIT_TIMEOUT
        self._reap_exiting()
        while self._exiting and (now := time.monotonic()) < deadline:
            self._exiting[0].service(deadline - now)
            self._reap_exiting()
        exiting, self._exiting = self._exiting, []
        for sidecar in exiting:
            running = sidecar.take_running_call()
            try:
                sidecar.close_now()
            finally:
                if running is not None:
                    running.fail(STOPPED_ERROR)

    def _dispatch(self) -> None:
        """Send the oldest queued call to the sidecar, starting a process if there is none."""
        while self._queue and not self._closed:
            if self._current is None and not self._start():
                return
            sidecar = self._current
            if sidecar is None or not sidecar.is_idle:
                return
            pending = self._queue.popleft()
            try:
                sent = sidecar.send_call(pending)
            except Exception as e:
                # The process is still idle, so the next queued call goes to it.
                self.logger.exception(
                    "Failed to send a call to the Python sidecar", call=type(pending.call).__name__
                )
                pending.fail(f"The call could not be sent to the Python sidecar: {type(e).__name__}: {e}")
                continue
            if not sent:
                # The process has exited, so ``_on_exit`` sends the call to the next one.
                self._queue.appendleft(pending)
            return

    def _start(self) -> bool:
        if self._breaker.is_open:
            self._fail_queued(
                f"The Python sidecar was lost {_MAX_LOST_PROCESSES} times in a row, so it is not started again"
            )
            return False
        try:
            self._current = PythonSidecar.start(
                id=self.id,
                client=self.api_client,
                logger=self.logger,
                selector=self.selector,
                target=self.target,
                on_ready=self._on_ready,
                on_exit=self._on_exit,
            )
        except Exception as e:
            self.logger.exception("Failed to start the Python sidecar")
            self._breaker.record_failure()
            self._fail_queued(f"The Python sidecar could not be started: {e}")
            return False
        return True

    def _replace(self, failure: SidecarCallFailed) -> None:
        """Kill the process, failing its running call with ``failure``, and send the queued calls to a new one."""
        sidecar, self._current = self._current, None
        if sidecar is None:
            return
        self._breaker.record_failure()
        self._exiting.append(sidecar)
        running = sidecar.take_running_call()
        try:
            sidecar.kill_now()
        finally:
            try:
                if running is not None:
                    running.finish(failure)
            finally:
                self._dispatch()

    def _on_ready(self, sidecar: PythonSidecar) -> None:
        if sidecar is not self._current:
            return
        if sidecar.has_answered:
            self._breaker.record_success()
        self._dispatch()

    def _on_exit(self, sidecar: PythonSidecar) -> None:
        if sidecar is not self._current:
            return
        # Its stdin is closed, but it may still be running.
        sidecar.kill_at = time.monotonic() + EXIT_TIMEOUT
        self._breaker.record_failure()
        self._current = None
        self._exiting.append(sidecar)
        self._dispatch()

    def _reap_exiting(self) -> None:
        # A dead process found inside a request handler is reaped here, since stopping it there would service
        # the selector while it dispatches.
        self._exiting = [sidecar for sidecar in self._exiting if not sidecar.reap()]

    def _fail_overdue_queued(self) -> None:
        now = time.monotonic()

        def is_overdue(pending: PendingCall[Any]) -> bool:
            limit = pending.call.get_queue_timeout()
            return limit is not None and now - pending.queued_at >= limit

        self._fail_matching(
            is_overdue,
            SidecarCallFailed(error="The Python sidecar did not get to the call in time", kind="timed_out"),
        )

    def _fail_matching(self, matches: Callable[[PendingCall[Any]], bool], failure: SidecarCallFailed) -> None:
        """Fail the queued calls that ``matches`` accepts with ``failure``."""
        failed = [pending for pending in self._queue if matches(pending)]
        self._queue = deque(pending for pending in self._queue if not matches(pending))
        for pending in failed:
            pending.finish(failure)

    def _fail_queued(self, error: str) -> None:
        queued = list(self._queue)
        self._queue.clear()
        for pending in queued:
            pending.fail(error)

    def _finish_with_fallback(
        self, call: SidecarCall[ReplyT], finish: Callable[[ReplyT | SidecarCallFailed], None]
    ) -> Callable[[ReplyT | SidecarCallFailed], None]:
        def finish_call(outcome: ReplyT | SidecarCallFailed) -> None:
            if (
                isinstance(outcome, SidecarCallFailed)
                and (fallback := self._get_fallback(call, outcome)) is not None
            ):
                self.logger.warning(
                    "The Python sidecar call failed; using its fallback",
                    call=type(call).__name__,
                    error=outcome.error,
                )
                finish(fallback)
            else:
                finish(outcome)

        return finish_call

    def _get_fallback(self, call: SidecarCall[ReplyT], failure: SidecarCallFailed) -> ReplyT | None:
        # A raising fallback would escape into the selector's dispatch, and stop the task's request loop.
        try:
            return call.get_fallback(failure)
        except Exception:
            self.logger.exception(
                "Failed to get the fallback of a Python sidecar call", call=type(call).__name__
            )
            return None
