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
import contextvars
import gc
import threading
import time
import warnings
from concurrent.futures import Executor, ThreadPoolExecutor
from unittest import mock

import pytest

from airflow.sdk.bases.operator import event_loop
from airflow.sdk.execution_time.executor import AsyncAwareExecutor, MapInterrupted


async def aiter(items):
    """Expose a list as the async iterable ``AsyncAwareExecutor.imap_unordered`` consumes."""
    for item in items:
        yield item


_ITEM = contextvars.ContextVar("_ITEM", default=None)


class TestAsyncAwareExecutor:
    def test_submit_sync_function_returns_future(self):
        """Sync callables are dispatched to the thread pool and return an asyncio.Future."""
        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                future = executor.submit(lambda: 42)
                assert isinstance(future, asyncio.Future)
                assert loop.run_until_complete(future) == 42

    def test_submit_async_coroutine_function_returns_task(self):
        """Async callables are scheduled on the event loop and return an asyncio.Task."""
        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:

                async def async_fn():
                    return "async_result"

                task = executor.submit(async_fn)
                assert isinstance(task, asyncio.Task)
                result = loop.run_until_complete(task)
                assert result == "async_result"

    def test_submit_coroutine_object_returns_task(self):
        """Passing a coroutine object (not a function) directly is also scheduled on the event loop."""
        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:

                async def async_fn():
                    return "coro_result"

                coro = async_fn()
                task = executor.submit(coro)
                assert isinstance(task, asyncio.Task)
                result = loop.run_until_complete(task)
                assert result == "coro_result"

    def test_submit_sync_function_propagates_exception(self):
        """Exceptions raised inside sync callables are propagated when the future is resolved."""
        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                future = executor.submit(lambda: (_ for _ in ()).throw(ValueError("boom")))
                assert isinstance(future, asyncio.Future)
                with pytest.raises(ValueError, match="boom"):
                    loop.run_until_complete(future)

    def test_submit_async_function_propagates_exception(self):
        """Exceptions raised inside async callables are propagated when the task is awaited."""
        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:

                async def failing():
                    raise RuntimeError("async boom")

                task = executor.submit(failing)
                with pytest.raises(RuntimeError, match="async boom"):
                    loop.run_until_complete(task)

    def test_semaphore_limits_concurrent_async_tasks(self):
        """The semaphore prevents more than max_workers coroutines from running simultaneously."""
        concurrency_high_watermark = 0
        running = 0

        async def count_concurrent():
            nonlocal concurrency_high_watermark, running
            running += 1
            concurrency_high_watermark = max(concurrency_high_watermark, running)
            await asyncio.sleep(0)
            running -= 1

        max_workers = 2
        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=max_workers) as executor:
                tasks = [executor.submit(count_concurrent) for _ in range(6)]
                loop.run_until_complete(asyncio.gather(*tasks))

        assert concurrency_high_watermark <= max_workers

    def test_exit_shuts_down_thread_pool(self):
        """__exit__ calls shutdown on the thread pool without blocking indefinitely on it."""
        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=2)
            with mock.patch.object(
                executor._thread_pool, "shutdown", autospec=True, wraps=executor._thread_pool.shutdown
            ) as shutdown_mock:
                with executor:
                    pass
                # wait=False: the executor itself bounds how long it waits on worker
                # threads afterwards instead of delegating an unbounded wait to the pool.
                shutdown_mock.assert_called_once_with(wait=False, cancel_futures=False)

    def test_context_manager_returns_self(self):
        """__enter__ returns the executor instance itself."""
        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=2)
            with executor as ctx:
                assert ctx is executor

    def test_does_not_override_executor_map(self):
        """Completion-order streaming is imap_unordered; Executor.map keeps its submission-order contract."""
        assert AsyncAwareExecutor.map is Executor.map

    def test_imap_unordered_streams_completed_sync_results(self):
        """A result is handed out as soon as its call finishes, while a slower call is still running."""
        release = threading.Event()
        finished = []

        def run(item: str) -> str:
            if item == "slow":
                release.wait(10)
            finished.append(item)
            return item

        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                first = next(executor.imap_unordered(run, aiter(["slow", "fast"])))
                finished_when_first_arrived = list(finished)
                release.set()

        assert first == "fast"
        assert finished_when_first_arrived == ["fast"]

    def test_imap_unordered_stops_pulling_once_stop_says_so(self):
        """Once ``stop`` answers True nothing more is pulled or submitted; what was submitted drains."""
        pulled: list[int] = []
        results: list[int] = []

        async def source():
            for item in range(6):
                pulled.append(item)
                yield item

        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                for result in executor.imap_unordered(lambda x: x, source(), stop=lambda: len(results) >= 1):
                    results.append(result)

        assert len(pulled) <= 3
        assert sorted(results) == sorted(pulled)

    def test_imap_unordered_ends_once_until_completes_with_a_call_still_in_flight(self):
        """A sync call that cannot be interrupted no longer holds the map: it says how many it left."""
        release = threading.Event()
        started = threading.Event()

        def call(item):
            if item == 0:
                started.set()
                release.wait(30)
            return item

        async def source():
            for item in range(3):
                yield item

        def interrupt(loop, until):
            started.wait(5)
            loop.call_soon_threadsafe(until.set_result, None)

        began = time.monotonic()
        try:
            with (
                event_loop() as loop,
                AsyncAwareExecutor(loop=loop, max_workers=1, shutdown_timeout=0.2) as executor,
            ):
                until = loop.create_future()
                threading.Thread(target=interrupt, args=(loop, until)).start()
                with pytest.raises(MapInterrupted) as info:
                    list(executor.imap_unordered(call, source(), until=until))
        finally:
            release.set()

        assert info.value.in_flight == 1
        assert time.monotonic() - began < 10

    def test_imap_unordered_with_until_pending_drains_as_without_it(self):
        async def source():
            for item in range(5):
                yield item

        with event_loop() as loop, AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
            results = list(executor.imap_unordered(lambda item: item, source(), until=loop.create_future()))

        assert sorted(results) == [0, 1, 2, 3, 4]

    def test_imap_unordered_sets_no_timer_on_the_loop_for_until(self):
        """A timer pending on the loop costs every iteration of it, so the map must not set one."""
        timers = []

        async def source():
            for item in range(3):
                yield item

        with event_loop() as loop, AsyncAwareExecutor(loop=loop, max_workers=1) as executor:
            call_later = loop.call_later
            with mock.patch.object(
                loop,
                "call_later",
                autospec=True,
                side_effect=lambda *args: timers.append(args) or call_later(*args),
            ):
                list(executor.imap_unordered(lambda item: item, source(), until=loop.create_future()))

        assert timers == []

    def test_shutdown_cancel_futures_cancels_async_tasks(self):
        """shutdown(cancel_futures=True) cancels submitted async tasks."""

        async def long_running():
            await asyncio.sleep(60)

        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=2)
            task = executor.submit(long_running)

            executor.shutdown(wait=False, cancel_futures=True)
            loop.run_until_complete(asyncio.sleep(0))

        assert task.cancelled()

    @pytest.mark.parametrize("started", [False, True], ids=["before-its-first-step", "waiting-for-a-slot"])
    @pytest.mark.parametrize("as_object", [False, True], ids=["coroutine-function", "coroutine"])
    def test_a_task_cancelled_before_awaiting_its_coroutine_leaves_none_never_awaited(
        self, started, as_object
    ):
        """
        A coroutine function is only called once its task has a slot, so a task cancelled before
        then created no coroutine; a coroutine handed in ready-made is closed.
        """
        release = asyncio.Event()

        async def holds_the_only_slot():
            await release.wait()

        async def never_runs():
            pass

        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            with event_loop() as loop:
                executor = AsyncAwareExecutor(loop=loop, max_workers=1)
                holder = executor.submit(holds_the_only_slot)
                task = executor.submit(never_runs() if as_object else never_runs)
                if started:
                    # Its first step runs and waits for the slot the holder keeps.
                    loop.run_until_complete(asyncio.sleep(0))
                task.cancel()
                release.set()
                loop.run_until_complete(asyncio.gather(holder, task, return_exceptions=True))
                executor.shutdown()
            del task
            gc.collect()

        assert [str(warning.message) for warning in caught if "never awaited" in str(warning.message)] == []

    @pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
    def test_imap_unordered_leaves_no_unretrieved_exception_when_several_calls_fail(self, is_async):
        """Only the first failure reaches the caller; the others must not be reported at collection."""
        unretrieved: list[dict] = []
        # Item 3 is still in flight when the first failure stops the map: it fails only once the
        # map has raised.
        released = threading.Event()
        areleased = asyncio.Event()

        def fail(item: int) -> None:
            if item == 3:
                released.wait(timeout=5)
            raise ValueError(f"item {item} failed")

        async def afail(item: int) -> None:
            if item == 3:
                await areleased.wait()
            raise ValueError(f"item {item} failed")

        def release_item_3_once_raised(results):
            try:
                yield from results
            finally:
                released.set()
                areleased.set()

        with event_loop() as loop:
            loop.set_exception_handler(lambda _, context: unretrieved.append(context))
            with pytest.raises(ValueError, match="item [012] failed"):
                with AsyncAwareExecutor(loop=loop, max_workers=4) as executor:
                    list(
                        release_item_3_once_raised(
                            executor.imap_unordered(afail if is_async else fail, aiter([0, 1, 2, 3]))
                        )
                    )
            gc.collect()

        assert unretrieved == []

    def test_shutdown_cancel_futures_cancels_sync_calls_not_started(self):
        release = threading.Event()
        ran: list[str] = []

        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=1)
            running = executor.submit(release.wait, 5)
            queued = executor.submit(ran.append, "queued")

            executor.shutdown(wait=False, cancel_futures=True)
            release.set()

        assert running.cancelled()
        assert queued.cancelled()
        assert ran == []

    def test_shutdown_with_a_sync_call_in_flight_joins_its_thread_when_the_loop_is_closed(self):
        release = threading.Event()

        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=1, shutdown_timeout=5.0)
            executor.submit(release.wait, 5)
        release.set()

        executor.shutdown(wait=True)

        assert all(not thread.is_alive() for thread in executor._thread_pool._threads)

    def test_shutdown_from_the_running_loop_with_a_sync_call_in_flight_joins_its_thread(self):
        release = threading.Event()

        async def shut_down_from_the_loop(executor):
            executor.submit(release.wait, 5)
            release.set()
            executor.shutdown(wait=True)

        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=1, shutdown_timeout=5.0)
            loop.run_until_complete(shut_down_from_the_loop(executor))

        assert all(not thread.is_alive() for thread in executor._thread_pool._threads)

    def test_shutdown_gives_a_shared_loop_its_default_executor_back(self):
        """A loop the executor shares with other code keeps offloading to the pool it had."""
        with event_loop() as loop:
            its_own = ThreadPoolExecutor(max_workers=3)
            loop.set_default_executor(its_own)

            executor = AsyncAwareExecutor(loop=loop, max_workers=1)
            while_it_lives = loop._default_executor
            executor.shutdown(wait=True)

            assert while_it_lives is not its_own
            assert loop._default_executor is its_own

    def test_shutdown_leaves_a_loop_without_one_a_default_executor_like_asyncios(self):
        """Not one that runs a single call at a time: what the loop offloads afterwards still runs side by side."""
        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=1)
            executor.shutdown(wait=True)

            assert loop._default_executor._max_workers == ThreadPoolExecutor()._max_workers

    def test_submit_after_shutdown_raises_runtime_error(self):
        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=2)
            executor.shutdown(wait=False)

            with pytest.raises(RuntimeError, match="cannot schedule new futures after shutdown"):
                executor.submit(lambda: 1)

    def test_imap_unordered_zips_async_iterables_and_stops_at_the_shortest(self):
        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                results = sorted(
                    executor.imap_unordered(lambda a, b: (a, b), aiter([1, 2, 3]), aiter([10, 20]))
                )

        assert results == [(1, 10), (2, 20)]

    def test_imap_unordered_pulls_items_on_the_running_loop_and_lazily(self):
        """
        The next item is pulled from a coroutine while the loop runs, and only when a slot frees up.

        Both are the guard against the deadlock of pulling from the main thread between two
        ``run_until_complete`` calls: a pull that needs the supervisor channel then blocks on the lock
        held by a call parked mid-``asend``, which can only complete once the loop runs again.
        """
        pulled: list[int] = []
        loop_running_at_pull: list[bool] = []

        async def source():
            for item in range(6):
                loop_running_at_pull.append(asyncio.get_running_loop().is_running())
                pulled.append(item)
                yield item

        async def work(item: int) -> int:
            await asyncio.sleep(0.01)
            return item

        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                result_iter = executor.imap_unordered(work, source())
                first = next(result_iter)
                # Only max_workers items were pulled to start; the rest wait for free slots.
                assert first in (0, 1)
                assert pulled == [0, 1] or pulled == [0, 1, 2]
                rest = list(result_iter)

        assert sorted([first, *rest]) == list(range(6))
        assert pulled == list(range(6))
        assert loop_running_at_pull == [True] * 6

    def test_imap_unordered_does_not_deadlock_when_pulling_needs_a_lock_held_by_a_parked_call(self):
        """
        Regression test for the IterableOperator freeze.

        A call holds a thread lock across an ``await`` (the supervisor channel's lock held by a
        parked ``asend``), and pulling the next item takes that same lock from a worker thread (a
        synchronous SDK read behind an iterated input). If the pull happened while the loop was
        paused, the parked call could never release the lock and the process would freeze with
        every thread idle. Pulling on the running loop lets the parked call finish first.
        """
        lock = threading.Lock()

        async def source():
            for item in range(4):
                await asyncio.to_thread(lock.acquire)
                lock.release()
                yield item

        async def work(item: int) -> int:
            loop = asyncio.get_running_loop()
            await loop.run_in_executor(None, lock.acquire)
            try:
                await asyncio.sleep(0.02)  # parked while holding the lock
            finally:
                lock.release()
            return item

        results: list[int] = []

        def run() -> None:
            with event_loop() as loop:
                with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                    results.extend(executor.imap_unordered(work, source()))

        thread = threading.Thread(target=run, daemon=True)
        thread.start()
        thread.join(timeout=10)

        assert not thread.is_alive(), "map() deadlocked while pulling the next item"
        assert sorted(results) == [0, 1, 2, 3]

    def test_imap_unordered_timeout_raises_timeout_error(self):
        released = threading.Event()

        def blocked(_: None) -> bool:
            # Returns only once the map timed out, so the timeout cannot lose a race against it.
            return released.wait(timeout=5)

        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=1) as executor:
                with pytest.raises(TimeoutError):
                    list(executor.imap_unordered(blocked, aiter([None]), timeout=0.01))
                released.set()

    def test_imap_unordered_streams_completed_async_results(self):
        finished = []

        with event_loop() as loop:
            release = asyncio.Event()

            async def run(item: str) -> str:
                if item == "slow":
                    await release.wait()
                finished.append(item)
                return item

            with AsyncAwareExecutor(loop=loop, max_workers=2) as executor:
                first = next(executor.imap_unordered(run, aiter(["slow", "fast"])))
                finished_when_first_arrived = list(finished)
                release.set()

        assert first == "fast"
        assert finished_when_first_arrived == ["fast"]

    def test_shutdown_wait_true_waits_for_async_tasks(self):
        async def short_running() -> str:
            await asyncio.sleep(0.01)
            return "done"

        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=2)
            task = executor.submit(short_running)

            executor.shutdown(wait=True)

        assert task.done()
        assert not task.cancelled()
        assert task.result() == "done"

    def test_shutdown_does_not_block_forever_on_stuck_worker_thread(self):
        """shutdown(wait=True) must be bounded by shutdown_timeout, not hang on a stuck thread."""
        release = threading.Event()

        def blocking_fn():
            release.wait(timeout=5)
            return "done"

        with event_loop() as loop:
            executor = AsyncAwareExecutor(loop=loop, max_workers=1, shutdown_timeout=0.05)
            executor.submit(blocking_fn)

            started = time.monotonic()
            executor.shutdown(wait=True)
            elapsed = time.monotonic() - started

        release.set()
        assert elapsed < 1.0

    @pytest.mark.parametrize("call", ["run_sync", "submit"])
    def test_a_sync_callable_runs_in_a_copy_of_the_callers_context(self, call):
        """
        A pool thread does not carry its own context from one call to the next: each call sees what
        its caller set, and not what the previous call on the same thread set.
        """

        def read_then_set(name):
            seen = _ITEM.get()
            _ITEM.set(f"set by {name}")
            return seen

        async def run(name):
            _ITEM.set(f"caller of {name}")
            if call == "run_sync":
                return await executor.run_sync(read_then_set, name)
            return await executor.submit(read_then_set, name)

        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=1) as executor:
                first = loop.run_until_complete(run("first"))
                second = loop.run_until_complete(run("second"))

        assert (first, second) == ("caller of first", "caller of second")

    @pytest.mark.parametrize("call", ["run_sync", "submit"])
    def test_a_stop_iteration_of_a_sync_call_reaches_the_caller_as_a_runtime_error(self, call):
        """Before Python 3.13 asyncio cannot hand it over: the caller would wait forever."""

        def find_in_nothing():
            return next(iter(()))

        async def run():
            if call == "run_sync":
                return await executor.run_sync(find_in_nothing)
            return await executor.submit(find_in_nothing)

        with event_loop() as loop:
            with AsyncAwareExecutor(loop=loop, max_workers=1) as executor:
                with pytest.raises(RuntimeError, match="raised StopIteration") as raised:
                    loop.run_until_complete(asyncio.wait_for(run(), timeout=30))

        assert isinstance(raised.value.__cause__, StopIteration)
