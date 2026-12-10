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
The supervisor's side of the Python sidecar of a task: starting it, sending it calls, and watching it.

A sidecar call can fail because the job raised, because the process crashed, or because the job did not
return. The sidecar itself stops a call that runs past its ``timeout``. A call that outlives that by
``_TIMEOUT_MARGIN`` is stuck, perhaps in native code, so the client kills the process and moves the calls
that it never sent to a new one. A process that crashes is not replaced this way: its calls fail, so a
sidecar that crashes on start cannot loop.

The client does not wake the supervisor. The task's request loop calls ``check_deadlines`` each time it
services the task, which is at least every ``[workers] min_heartbeat_interval`` seconds (5 by default).
So a stuck call is noticed at most that long after its deadline.
"""

from __future__ import annotations

import contextlib
import selectors
import signal
import time
from collections.abc import Callable
from typing import TYPE_CHECKING, Any
from uuid import UUID

import attrs

from airflow.sdk.coordinators._sidecar.comms import ReplyT, SidecarCall, SidecarCallFailed
from airflow.sdk.coordinators._sidecar.process import EXIT_TIMEOUT, STOPPED_ERROR, PendingCall, PythonSidecar

if TYPE_CHECKING:
    from structlog.typing import FilteringBoundLogger

    from airflow.sdk.api.client import Client

_TIMEOUT_MARGIN = 5.0
"""Seconds that the process gets, past the ``timeout`` of a call, to stop the call itself."""


def _get_time_limit(call: SidecarCall[Any]) -> float | None:
    """Seconds that the process may spend on ``call`` before it counts as stuck, or None for no limit."""
    return None if call.timeout is None else call.timeout + _TIMEOUT_MARGIN


@attrs.define
class _RetiredSidecar:
    """A process that can run no more calls, left to exit on its own until ``kill_at``."""

    sidecar: PythonSidecar
    kill_at: float


@attrs.define(kw_only=True)
class SidecarClient:
    """
    Owns the Python sidecar of one task.

    The sidecar starts with the first call, and a process that cannot run a call any more is replaced by
    a new one. ``finish`` of a call gets its reply, or a ``SidecarCallFailed`` if the call fails. If the call
    names a ``fallback``, ``finish`` gets that instead, and the failure is logged as a warning.
    """

    id: UUID
    api_client: Client
    logger: FilteringBoundLogger
    selector: selectors.BaseSelector
    _sidecar: PythonSidecar | None = attrs.field(default=None, init=False)
    _closed: bool = attrs.field(default=False, init=False)
    _retired: list[_RetiredSidecar] = attrs.field(factory=list, init=False)

    def call(self, call: SidecarCall[ReplyT], finish: Callable[[ReplyT | SidecarCallFailed], None]) -> None:
        """
        Send ``call`` to the sidecar, which answers it by calling ``finish`` exactly once.

        The process runs one call at a time, so a call waits its turn. A call that fails, or is never
        answered, such as when the process exits while the call waits, fails with ``SidecarCallFailed``.

        :raises ValueError: when the call's ``timeout`` is not positive, or the sidecar takes no call of this type.
        """
        PythonSidecar.check_call_type(call)
        if (seconds := call.timeout) is not None and seconds <= 0:
            raise ValueError(f"{type(call).__name__} has a timeout of {seconds}s; a timeout must be positive")
        self._send(call, self._finish_with_fallback(call, finish))

    def check_deadlines(self) -> None:
        """
        Restart the sidecar if its running call has outlived its ``timeout`` by ``_TIMEOUT_MARGIN``.

        Also reaps the processes that could run no more calls, and kills any still alive after ``EXIT_TIMEOUT``.
        """
        self._reap_retired()
        sidecar = self._sidecar
        if sidecar is None:
            return
        running, since = sidecar.running_call, sidecar.running_since
        if running is None or since is None or (limit := _get_time_limit(running)) is None:
            return
        if time.monotonic() - since < limit:
            return
        error = f"{type(running).__name__} ran {_TIMEOUT_MARGIN}s past its timeout of {running.timeout}s"
        self.logger.warning("The Python sidecar is stuck in a call; restarting it", error=error)
        self.restart(error)

    def restart(self, error: str = "The Python sidecar was restarted") -> None:
        """
        Kill the sidecar now, failing its running call with ``error``, and move its queued calls to a new one.

        The queued calls were never sent to the old process, so none of them runs twice. The new sidecar
        starts with the first of them, and has none of the old one's state.
        """
        sidecar, self._sidecar = self._sidecar, None
        if sidecar is None:
            return
        queued = sidecar.take_queued_calls()
        running = sidecar.kill_now()
        self._resend(queued)
        if running is not None:
            running.fail(error)

    def stop(self, error: str = STOPPED_ERROR) -> None:
        """Stop the sidecar, so that the next call starts one that can answer it, failing its calls with ``error``."""
        if (sidecar := self._sidecar) is not None:
            self._sidecar = None
            sidecar.stop(error)

    def close(self) -> None:
        """Stop the sidecar for good, once the task is over, so that a later call fails instead of starting one."""
        # Set first: stopping services the selector, which can still hand the client a call meanwhile.
        self._closed = True
        self.stop()
        retired, self._retired = self._retired, []
        for each in retired:
            each.sidecar.kill_now()

    def move_to(self, selector: selectors.BaseSelector) -> None:
        """
        Service the sidecar through ``selector`` from now on, as the task's selector is about to close.

        The running sidecar keeps its state, and a sidecar started later uses ``selector`` too.
        """
        old, self.selector = self.selector, selector
        sidecars = [each.sidecar for each in self._retired]
        if self._sidecar is not None:
            sidecars.append(self._sidecar)
        for sidecar in sidecars:
            for sock in list(sidecar._open_sockets):
                with contextlib.suppress(KeyError, ValueError):
                    key = old.unregister(sock)
                    selector.register(sock, key.events, key.data)
            sidecar.selector = selector

    def service(self, max_wait_time: float) -> None:
        """Service the sidecar for up to ``max_wait_time`` seconds, for a caller that has no task to service."""
        if (sidecar := self._sidecar) is not None:
            sidecar._service_subprocess(max_wait_time=max_wait_time)
        else:
            time.sleep(max(0.0, max_wait_time))
        self.check_deadlines()

    def _retire(self, sidecar: PythonSidecar) -> None:
        # Stopping it here would service the selector, which may be in the middle of handing out events.
        self._retired.append(_RetiredSidecar(sidecar, kill_at=time.monotonic() + EXIT_TIMEOUT))

    def _reap_retired(self) -> None:
        alive = []
        for each in self._retired:
            sidecar = each.sidecar
            if sidecar._check_subprocess_exit() is None:
                if time.monotonic() >= each.kill_at:
                    self.logger.warning("The Python sidecar did not exit; killing it", pid=sidecar.pid)
                    with contextlib.suppress(sidecar._process.ProcessNotFound):
                        sidecar._signal_subprocess(signal.SIGKILL)
                    each.kill_at = float("inf")
                alive.append(each)
            elif sidecar._open_sockets:
                # Its last logs are still being read.
                alive.append(each)
        self._retired = alive

    def _send(self, call: SidecarCall[ReplyT], finish: Callable[[ReplyT | SidecarCallFailed], None]) -> None:
        if self._closed:
            finish(SidecarCallFailed(error=STOPPED_ERROR))
            return
        if self._sidecar is not None and not self._sidecar.can_run_a_call:
            self._retire(self._sidecar)
            self._sidecar = None
        if self._sidecar is None:
            self._sidecar = PythonSidecar.start(
                id=self.id, client=self.api_client, logger=self.logger, selector=self.selector
            )
        self._sidecar.send_call(call, finish)

    def _resend(self, calls: list[PendingCall[Any]]) -> None:
        for i, pending in enumerate(calls):
            try:
                self._send(pending.call, pending.finish)
            except Exception as e:
                self.logger.exception("Failed to move a call to a new Python sidecar")
                for rest in calls[i:]:
                    rest.fail(f"The Python sidecar could not be restarted: {e}")
                return

    def _finish_with_fallback(
        self, call: SidecarCall[ReplyT], finish: Callable[[ReplyT | SidecarCallFailed], None]
    ) -> Callable[[ReplyT | SidecarCallFailed], None]:
        def finish_call(outcome: ReplyT | SidecarCallFailed) -> None:
            if isinstance(outcome, SidecarCallFailed) and (fallback := call.fallback) is not None:
                self.logger.warning(
                    "The Python sidecar call failed; using its fallback",
                    call=type(call).__name__,
                    error=outcome.error,
                )
                finish(fallback)
            else:
                finish(outcome)

        return finish_call
