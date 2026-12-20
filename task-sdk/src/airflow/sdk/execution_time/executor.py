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

import contextvars
import inspect
import logging
import os
import time
from asyncio import (
    AbstractEventLoop,
    Future,
    Semaphore,
    TimeoutError as AsyncTimeoutError,
    gather,
    wait_for,
    wrap_future,
)
from collections import deque
from collections.abc import AsyncIterable, Awaitable, Callable, Coroutine, Iterator
from concurrent.futures import Executor, Future as ConcurrentFuture, ThreadPoolExecutor
from contextlib import suppress
from functools import partial
from typing import Any

_log = logging.getLogger(__name__)


class MapInterrupted(Exception):
    """An ``imap_unordered`` ended because its ``until`` completed while calls were still in flight."""

    def __init__(self, in_flight: int) -> None:
        super().__init__(f"{in_flight} call(s) still in flight when the map was interrupted")
        #: How many calls were left in flight.
        self.in_flight = in_flight


def raise_stop_iteration_as_runtime_error(func: Callable[..., Any], /, *args, **kwargs) -> Any:
    """
    Call ``func``, to be run in a worker thread whose result a coroutine awaits.

    Before Python 3.13 asyncio cannot pass a ``StopIteration`` from a thread on to the coroutine:
    storing it fails in a loop callback, and the coroutine waits forever. Raise it as a
    ``RuntimeError``, as a generator does for one raised in its body (PEP 479).
    """
    try:
        return func(*args, **kwargs)
    except StopIteration as stop_iteration:
        raise RuntimeError("a call in a worker thread raised StopIteration") from stop_iteration


class AsyncAwareExecutor(Executor):
    """
    Executes both sync and async functions concurrently.

    Sync functions run in a ThreadPoolExecutor.
    Async coroutines run on an asyncio event loop with a semaphore limit.

    :param loop: Event loop used to schedule async tasks and coordinate mixed execution.
    :param max_workers: Maximum concurrent workers used by both thread pool and async semaphore.
    :param shutdown_timeout: Maximum time to wait, in seconds, for in-flight async tasks and
        thread-pool workers to finish during ``shutdown(wait=True)``. Python threads cannot be
        forcibly stopped, so a worker stuck in blocking user code (slow HTTP call, blocked C
        extension, a deadlocked DB driver, ...) would otherwise hang ``shutdown()`` forever.
    """

    def __init__(
        self, loop: AbstractEventLoop, max_workers: int | None = None, shutdown_timeout: float = 10.0
    ):
        if max_workers is None:
            max_workers = os.cpu_count() or 1
        if max_workers <= 0:
            raise ValueError("max_workers must be greater than 0")

        self._loop = loop
        self._max_workers = max_workers
        self._shutdown_timeout = shutdown_timeout
        self._semaphore = Semaphore(max_workers)
        self._thread_pool = ThreadPoolExecutor(max_workers=max_workers)
        # What the loop hands to a thread itself (``asyncio.to_thread``: reading the next input,
        # rendering, a hook's blocking call) runs on the loop's default executor. Closing the loop
        # joins that executor for minutes, or without any bound before Python 3.12, so a read that
        # blocks would hold a run that has already failed. The loop gets one of ours instead, of
        # asyncio's own size and apart from the workers above, and shutdown() bounds both.
        self._offload_pool = ThreadPoolExecutor(thread_name_prefix="asyncio")
        # The loop's own, when it already had one (a loop this executor shares with other code):
        # given back at shutdown. asyncio has no accessor for it.
        self._loop_default_executor = getattr(loop, "_default_executor", None)
        loop.set_default_executor(self._offload_pool)
        # What submit handed out and is not done yet: the tasks of async callables and the futures
        # wrapping sync ones.
        self._unfinished: set[Future[Any]] = set()
        self._shutdown = False

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc_val, exc_tb):
        if exc_type is not None:
            # On error path, cancel futures but still wait briefly for them to
            # process CancelledError and release what they hold. A task
            # cancelled in the middle of a request is CommsDecoder's concern:
            # asend runs the request in a thread, which drains the response and
            # releases the channel's lock after the await was abandoned.
            self.shutdown(wait=True, cancel_futures=True)
        else:
            self.shutdown(wait=True)

    def shutdown(self, wait: bool = True, *, cancel_futures: bool = False) -> None:
        if self._shutdown:
            return

        self._shutdown = True
        # One deadline for the whole shutdown: waiting for the futures and joining the threads.
        deadline = time.monotonic() + self._shutdown_timeout

        if cancel_futures:
            # Cancelling the future of a sync callable that already runs only stops waiting for
            # it: a thread cannot be interrupted, and is joined below.
            for future in list(self._unfinished):
                future.cancel()

        # Only a loop that is neither closed nor running can be driven from here; with another one
        # the worker threads are still joined below, as they are for a sync call nobody awaits.
        if wait and self._unfinished and not (self._loop.is_closed() or self._loop.is_running()):
            with suppress(TimeoutError, AsyncTimeoutError):
                self._loop.run_until_complete(
                    wait_for(
                        gather(*self._unfinished, return_exceptions=True),
                        timeout=max(deadline - time.monotonic(), 0),
                    )
                )

        # ThreadPoolExecutor.shutdown(wait=True) blocks until every worker thread
        # finishes its current work item, with no way to bound that wait or forcibly
        # stop a thread stuck in blocking user code (slow HTTP call, blocked C
        # extension, a deadlocked DB driver, ...). Ask the pool to stop accepting new
        # work (and cancel anything not yet started) up front, then bound how long we
        # personally wait on the worker threads instead of blocking indefinitely.
        self._thread_pool.shutdown(wait=False, cancel_futures=cancel_futures)
        self._offload_pool.shutdown(wait=False, cancel_futures=cancel_futures)
        if not self._loop.is_closed():
            # Nothing of ours is left for the loop to join when it closes: it gets back the default
            # executor it had, or a new one like asyncio's own, which starts no thread until used.
            self._loop.set_default_executor(
                self._loop_default_executor or ThreadPoolExecutor(thread_name_prefix="asyncio")
            )

        if wait:
            threads = [
                *getattr(self._thread_pool, "_threads", ()),
                *getattr(self._offload_pool, "_threads", ()),
            ]
            for thread in threads:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                thread.join(timeout=remaining)

            stuck = [thread.name for thread in threads if thread.is_alive()]
            if stuck:
                _log.error(
                    "%d worker thread(s) still running %.1fs after shutdown was requested; "
                    "giving up waiting to avoid blocking indefinitely. This may leak resources. "
                    "Affected threads: %s",
                    len(stuck),
                    self._shutdown_timeout,
                    stuck,
                )

    def submit(self, func: Callable[..., Any] | Any, *args, **kwargs) -> Future[Any]:  # type: ignore[override]
        """
        Submit a callable for execution.

        Always returns an asyncio.Future for consistency, whether the callable
        is sync (run in thread pool) or async (run on the event loop).
        """
        if self._shutdown:
            raise RuntimeError("cannot schedule new futures after shutdown")

        if inspect.iscoroutinefunction(func):
            return self._track(self._loop.create_task(self._call_when_free(func, *args, **kwargs)))
        if inspect.iscoroutine(func):
            task = self._loop.create_task(self._await_when_free(func))
            # A task cancelled before its first step, or while it waits for a slot, never awaited
            # ``func``: closing it prevents the "coroutine was never awaited" RuntimeWarning.
            # Closing one that ran to its end does nothing.
            task.add_done_callback(lambda _: func.close())
            return self._track(task)
        # Wrap thread pool future as asyncio.Future for consistent return type
        return self._track(wrap_future(self._submit_to_thread_pool(func, *args, **kwargs), loop=self._loop))

    async def _call_when_free(self, func: Callable[..., Awaitable[Any]], *args, **kwargs) -> Any:
        """
        Call ``func`` once a slot is free, and await it.

        The coroutine is only created then: a task cancelled before its first step, or while it
        waits for the slot, leaves none behind that was never awaited, and costs nothing for it.
        """
        async with self._semaphore:
            return await func(*args, **kwargs)

    async def _await_when_free(self, coro: Coroutine[Any, Any, Any]) -> Any:
        """Await ``coro``, created by the caller, once a slot is free."""
        async with self._semaphore:
            return await coro

    def _track(self, future: Future[Any]) -> Future[Any]:
        """Keep ``future`` until it is done, so that ``shutdown`` can cancel it and wait for it."""
        self._unfinished.add(future)
        future.add_done_callback(self._unfinished.discard)
        return future

    async def run_sync(self, func: Callable[..., Any], *args, **kwargs) -> Any:
        """Run a sync callable in this executor's thread pool and await its result."""
        return await wrap_future(self._submit_to_thread_pool(func, *args, **kwargs), loop=self._loop)

    def _submit_to_thread_pool(self, func: Callable[..., Any], *args, **kwargs) -> ConcurrentFuture[Any]:
        """
        Run ``func`` on a pool thread in a copy of the caller's context, as ``asyncio.to_thread`` does.

        A pool thread keeps its own context from one call to the next: without the copy, a sync
        item would run without the log bindings and the span its caller has, and would see the
        context variables the previous item on that thread set.
        """
        return self._thread_pool.submit(
            contextvars.copy_context().run, raise_stop_iteration_as_runtime_error, func, *args, **kwargs
        )

    def imap_unordered(
        self,
        fn: Callable[..., Any],
        *iterables: AsyncIterable[Any],
        timeout: float | None = None,
        stop: Callable[[], bool] | None = None,
        until: Future[Any] | None = None,
        check: Callable[[], None] | None = None,
    ) -> Iterator[Any]:
        """
        Apply ``fn`` to async iterables, zipped, and stream results in completion order.

        Named after ``multiprocessing.Pool.imap_unordered`` because that is the contract: results
        come back as calls finish, not in submission order. It deliberately does not override
        ``concurrent.futures.Executor.map``, which promises submission order, so code holding a
        plain ``Executor`` keeps that guarantee and this method has to be asked for by name.

        The iterables are async, unlike ``Executor.map``'s: items are pulled and
        calls submitted from a coroutine on the running loop, never from the main thread between
        two ``run_until_complete`` calls. A synchronous SDK call pulling the next item (an XCom
        read behind an iterated task's input) at such a moment would wait for any call parked
        mid-``asend`` and hold up the loop for its round trip; on the running loop an async
        iterable reads through ``asend`` and the loop keeps serving the calls in flight.

        Results are handed to the caller while the loop is paused, which is safe: the caller only
        consumes them.

        ``stop`` is asked before and after every pull; once it answers True nothing more is
        submitted, an item pulled at that moment included, and the calls already submitted are
        drained as usual. A kill sets such a flag,
        so that killing what is in flight is not followed by starting the next items.

        ``until`` bounds a wait the map cannot end itself: once that future of the loop completes,
        :class:`MapInterrupted` is raised with the calls still in flight left to the executor's
        shutdown. A sync call stuck in blocking code cannot be interrupted, and without it the map
        waits for the call as long as it takes. The caller completes the future, from the loop or
        through ``call_soon_threadsafe``; the map sets no timer of its own, as a timer pending on
        the loop costs every iteration of it.

        ``check`` is called each time the loop hands control back, and ends the map by raising. It
        is for what the loop itself cannot deliver: an exception raised inside one of the loop's
        own callbacks is caught there, and the caller that kept it raises it from ``check``.
        """
        if self._shutdown:
            raise RuntimeError("cannot schedule new futures after shutdown")

        yield from _UnorderedMap(
            loop=self._loop,
            submit=partial(self.submit, fn),
            iterables=iterables,
            max_workers=self._max_workers,
            timeout=timeout,
            stop=stop,
            until=until,
            check=check,
        )


class _Completions:
    """
    The calls a map has in flight, handed back in the order they finish.

    Each call is given one callback when it is tracked, which queues it once it is done and wakes
    whoever waits. ``asyncio.wait`` would do the same with a callback on every pending call for
    every round, attached and detached again, and a task to run it in: with many calls in flight
    that is most of what a round costs.
    """

    def __init__(self, loop: AbstractEventLoop) -> None:
        self._loop = loop
        self._finished: deque[Future[Any]] = deque()
        self._waiter: Future[None] | None = None
        #: How many tracked calls were not handed back yet, finished or not.
        self.in_flight = 0

    def track(self, call: Future[Any]) -> None:
        """Count ``call`` as in flight until :meth:`pop` hands it back."""
        self.in_flight += 1
        call.add_done_callback(self._note_finished)

    def _note_finished(self, call: Future[Any]) -> None:
        self._finished.append(call)
        self.wake()

    @property
    def has_finished(self) -> bool:
        """Whether a call finished that :meth:`pop` did not hand back yet."""
        return bool(self._finished)

    def pop(self) -> Future[Any]:
        """Hand back the call that finished first among those not handed back."""
        self.in_flight -= 1
        return self._finished.popleft()

    def start_waiting(self) -> Future[None]:
        """Return a future of the loop that completes once a call finished, or :meth:`wake` is called."""
        self._waiter = self._loop.create_future()
        return self._waiter

    def wake(self) -> None:
        """End the wait in progress, if any; for what ends a wait besides a call finishing."""
        if (waiter := self._waiter) is not None and not waiter.done():
            waiter.set_result(None)

    def retrieve_abandoned(self) -> None:
        """
        Take the exceptions of the calls that finished and were never handed back.

        Nobody will ask for them, and asyncio reports each failed one as "exception was never
        retrieved" once it is collected, next to the error that stopped the map.
        """
        for call in self._finished:
            if not call.cancelled():
                call.exception()


class _UnorderedMap:
    """
    One :meth:`AsyncAwareExecutor.imap_unordered`: the zipped items it pulls, the calls it keeps in flight.

    Iterated once, from the thread that drives ``loop``: every pull and every submission runs on the
    loop, and each result is handed out while the loop is paused (see ``imap_unordered``).
    """

    def __init__(
        self,
        *,
        loop: AbstractEventLoop,
        submit: Callable[..., Future[Any]],
        iterables: tuple[AsyncIterable[Any], ...],
        max_workers: int,
        timeout: float | None,
        stop: Callable[[], bool] | None,
        until: Future[Any] | None,
        check: Callable[[], None] | None,
    ) -> None:
        self._loop = loop
        self._submit = submit
        self._iterators = [iterable.__aiter__() for iterable in iterables]
        self._max_workers = max_workers
        self._timeout = timeout
        self._stop = stop
        self._until = until
        self._check = check
        self._calls = _Completions(loop)
        # Whether ``until`` completed: the map ends once the calls that finished are handed out.
        self._interrupted = False
        self._exhausted = False

    def __iter__(self) -> Iterator[Any]:
        start = time.monotonic()
        calls = self._calls
        if self._until is not None:
            self._until.add_done_callback(self._interrupt)
        try:
            # Every pull from the iterables runs on the loop, the initial one included.
            self._run(self._fill())

            while calls.in_flight:
                if not (calls.has_finished or self._interrupted):
                    self._wait(start)

                while calls.has_finished:
                    yield calls.pop().result()

                if self._interrupted:
                    raise MapInterrupted(calls.in_flight)
                if not self._exhausted:
                    self._run(self._fill())
        finally:
            # Left early (a call raised, the consumer stopped, the map was interrupted) with other
            # calls finished: see retrieve_abandoned. What is still in flight is the executor's:
            # its shutdown cancels or awaits it.
            if self._until is not None:
                self._until.remove_done_callback(self._interrupt)
            calls.retrieve_abandoned()

    def _interrupt(self, until: Future[Any]) -> None:
        self._interrupted = True
        self._calls.wake()

    def _wait(self, start: float) -> None:
        """Run the loop until a call finished or ``until`` completed; raise once ``timeout`` is over."""
        waiter = self._calls.start_waiting()
        if (remaining := self._remaining(start)) is None:
            self._run(waiter)
            return
        timer = self._loop.call_later(remaining, self._calls.wake)
        try:
            self._run(waiter)
        finally:
            timer.cancel()
        if not (self._calls.has_finished or self._interrupted):
            raise TimeoutError()

    def _run(self, awaitable: Awaitable[Any]) -> Any:
        """Run the loop until ``awaitable`` is done, then let ``check`` end the map."""
        result = self._loop.run_until_complete(awaitable)
        if self._check is not None:
            self._check()
        return result

    def _remaining(self, start: float) -> float | None:
        """Return the seconds left of ``timeout`` since ``start``; raise once none are."""
        if self._timeout is None:
            return None
        remaining = self._timeout - (time.monotonic() - start)
        if remaining <= 0:
            raise TimeoutError()
        return remaining

    def _stopped(self) -> bool:
        return self._stop is not None and self._stop()

    async def _next_args(self) -> tuple[Any, ...] | None:
        """Return the next argument tuple, or None once any iterable is exhausted (like ``zip``)."""
        args = []
        for iterator in self._iterators:
            try:
                args.append(await iterator.__anext__())
            except StopAsyncIteration:
                return None
        return tuple(args)

    async def _fill(self) -> None:
        """Submit calls until max_workers are in flight or an iterable is exhausted."""
        while not self._exhausted and self._calls.in_flight < self._max_workers:
            if self._stopped():
                self._exhausted = True
                return
            args = await self._next_args()
            if args is None or self._stopped():
                # Exhausted, or stopped while the item was pulled: an item pulled at that
                # moment is dropped rather than started.
                self._exhausted = True
                return
            self._calls.track(self._submit(*args))
