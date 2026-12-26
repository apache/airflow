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
LocalExecutor.

.. seealso::
    For more information on how the LocalExecutor works, take a look at the guide:
    :ref:`executor:LocalExecutor`
"""

from __future__ import annotations

import contextlib
import ctypes
import fcntl
import multiprocessing
import multiprocessing.sharedctypes
import os
import sys
import tempfile
import threading
from multiprocessing import Queue
from multiprocessing.queues import SimpleQueue
from multiprocessing.reduction import DupFd
from multiprocessing.util import register_after_fork
from typing import IO, TYPE_CHECKING

import structlog

from airflow.executors.base_executor import BaseExecutor, get_execution_api_server_url
from airflow.executors.workloads import WorkloadType
from airflow.executors.workloads.types import state_class_for_key

# add logger to parameter of setproctitle to support logging
if sys.platform == "darwin":
    setproctitle = lambda title, logger: logger.debug("Mac OS detected, skipping setproctitle")
else:
    from setproctitle import setproctitle as real_setproctitle

    setproctitle = lambda title, logger: real_setproctitle(title)

if TYPE_CHECKING:
    from airflow.executors.workloads import ExecutorWorkload
    from airflow.executors.workloads.types import WorkloadKey, WorkloadState
    from airflow.models.callback import ExecutorCallback
    from airflow.models.taskinstance import TaskInstance

    LocalResult = tuple[int, WorkloadKey, WorkloadState | None, Exception | None]


def _get_executor_process_title_prefix(team_name: str | None) -> str:
    """
    Build the process title prefix for LocalExecutor workers.

    :param team_name: Team name from executor configuration
    """
    team_suffix = f" [{team_name}]" if team_name else ""
    return f"airflow worker -- LocalExecutor{team_suffix}:"


class _FileLock:
    """
    Reentrant lock between processes, held on an unnamed file.

    Outside ``fork``, multiprocessing locks are named semaphores that each new worker reopens by name, and
    systemd-logind (``RemoveIPC=yes``) deletes them when the last session of a non-system user ends. They also
    stay locked when their holder is killed. This lock has no name, and the kernel releases it when the holder
    dies.
    """

    def __init__(self) -> None:
        if sys.platform == "linux":
            self._set_file(os.fdopen(os.memfd_create("airflow-local-executor-lock"), "r+b"))
        else:
            self._set_file(tempfile.TemporaryFile())

    def _set_file(self, file: IO[bytes]) -> None:
        self._file = file
        self._reset_thread_lock()
        # A thread that does not exist in the forked child may hold the thread lock.
        register_after_fork(self, _FileLock._reset_thread_lock)

    def _reset_thread_lock(self) -> None:
        # lockf() locks belong to the process, so a task process forked by a worker does not inherit them as it
        # would with flock(), but they do not exclude other threads.
        self._thread_lock = threading.RLock()
        self._depth = 0

    def __getstate__(self):
        return DupFd(self._file.fileno())

    def __setstate__(self, dup_fd) -> None:
        self._set_file(os.fdopen(dup_fd.detach(), "r+b"))

    def acquire(self) -> bool:
        self._thread_lock.acquire()
        if self._depth == 0:
            fcntl.lockf(self._file, fcntl.LOCK_EX)
        self._depth += 1
        return True

    def release(self) -> None:
        self._depth -= 1
        if self._depth == 0:
            fcntl.lockf(self._file, fcntl.LOCK_UN)
        self._thread_lock.release()

    def force_release(self) -> None:
        """Release the lock if this process holds it, whatever state an interrupted call left it in."""
        self._reset_thread_lock()
        fcntl.lockf(self._file, fcntl.LOCK_UN)

    def __enter__(self) -> bool:
        return self.acquire()

    def __exit__(self, *args) -> None:
        self.release()


class _FileLockContext:
    """The part of a multiprocessing context that ``SimpleQueue`` uses."""

    Lock = _FileLock


class _FileLockedQueue(SimpleQueue):
    """``SimpleQueue`` that uses file locks instead of semaphores."""

    def __init__(self) -> None:
        super().__init__(ctx=_FileLockContext())


def _run_worker(
    logger_name: str,
    input: SimpleQueue[ExecutorWorkload | None],
    output: Queue[LocalResult],
    unread_messages: multiprocessing.sharedctypes.Synchronized[int],
    team_conf,
):
    import signal

    # Ignore ctrl-c in this process -- we don't want to kill _this_ one. we let tasks run to completion
    signal.signal(signal.SIGINT, signal.SIG_IGN)

    log = structlog.get_logger(logger_name)
    log.info("Worker starting up pid=%d", os.getpid())

    while True:
        setproctitle(f"{_get_executor_process_title_prefix(team_conf.team_name)} <idle>", log)
        try:
            workload = input.get()
        except EOFError:
            log.info(
                "Failed to read tasks from the task queue because the other "
                "end has closed the connection. Terminating worker %s.",
                multiprocessing.current_process().name,
            )
            break

        if workload is None:
            # Received poison pill, no more tasks to run
            return

        # Decrement this as soon as we pick up a message off the queue
        with unread_messages:
            unread_messages.value -= 1

        key = LocalExecutor.get_workload_key(workload)
        output.put((os.getpid(), key, workload.running_state, None))

        try:
            BaseExecutor.run_workload(
                workload,
                server=get_execution_api_server_url(team_conf),
                proctitle=f"{_get_executor_process_title_prefix(team_conf.team_name)} {workload.display_name}",
                subprocess_logs_to_stdout=True,
            )
            output.put((os.getpid(), key, workload.success_state, None))
        except Exception as e:
            log.exception("Workload execution failed.", workload_type=type(workload).__name__)
            output.put((os.getpid(), key, workload.failure_state, e))


class LocalExecutor(BaseExecutor):
    """
    LocalExecutor executes tasks locally in parallel.

    It uses the multiprocessing Python library and queues to parallelize the execution of tasks.

    :param parallelism: how many parallel processes are run in the executor, must be > 0
    """

    is_local: bool = True
    is_mp_using_fork: bool

    supports_multi_team: bool = True
    supports_task_instance_uuid = True
    serve_logs: bool = True
    # The connection-test supervisor uses ``signal.SIGALRM`` (via ``TimeoutPosix``) to bound hook
    # execution, so ``TEST_CONNECTION`` support requires a POSIX worker (LocalExecutor runs on the host).
    supported_workload_types: frozenset[WorkloadType] = frozenset(
        {WorkloadType.EXECUTE_TASK, WorkloadType.EXECUTE_CALLBACK, WorkloadType.TEST_CONNECTION}
    )

    activity_queue: SimpleQueue[ExecutorWorkload | None]
    result_queue: SimpleQueue[LocalResult]
    workers: dict[int, multiprocessing.Process]
    _unread_messages: multiprocessing.sharedctypes.Synchronized[int]

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._worker_tasks: dict[int, WorkloadKey] = {}
        self._dispatch_counts: dict[WorkloadKey, int] = {}
        self._unread_messages_lock = _FileLock()

        # Resolve the start method at instantiation, not at import: the component CLI entry may have
        # set it via [<component>]/[core] mp_start_method before the executor is created.
        self.is_mp_using_fork = multiprocessing.get_start_method() == "fork"

        # Check if self has the ExecutorConf set on the self.conf attribute, and if not, set it to the global
        # configuration object. This allows the changes to be backwards compatible with older versions of
        # Airflow.
        # Can be removed when minimum supported provider version is equal to the version of core airflow
        # which introduces multi-team configuration.
        if not hasattr(self, "conf"):
            from airflow.configuration import conf

            self.conf = conf

    def start(self) -> None:
        """Start the executor."""
        # We delay opening these queues until the start method mostly for unit tests. ExecutorLoader caches
        # instances, so each test reusues the same instance! (i.e. test 1 runs, closes the queues, then test 2
        # comes back and gets the same LocalExecutor instance, so we have to open new here.)
        self.activity_queue = _FileLockedQueue()
        self.result_queue = _FileLockedQueue()
        self.workers = {}
        self._worker_tasks.clear()
        self._dispatch_counts.clear()

        # Mypy sees this value as `SynchronizedBase[c_uint]`, but that isn't the right runtime type behaviour
        # (it looks like an int to python)

        self._unread_messages = multiprocessing.Value(ctypes.c_uint, lock=self._unread_messages_lock)  # type: ignore[call-overload]

        if self.is_mp_using_fork:
            # This creates the maximum number of worker processes (parallelism) at once
            # to minimize gc freeze/unfreeze cycles when using fork in multiprocessing
            self._spawn_workers_with_gc_freeze(self.parallelism)

    def _check_workers(self):
        self._read_results()
        # Reap any dead workers
        to_remove = set()
        for pid, proc in self.workers.items():
            if not proc.is_alive():
                self._read_results()
                # A worker killed between dequeue and START has no entry here; the scheduler's
                # stuck-in-queued handling releases that workload through revoke_task.
                if (key := self._worker_tasks.pop(pid, None)) is not None:
                    self._finish_dispatch(key, state_class_for_key(key).FAILED)
                to_remove.add(pid)
                proc.close()

        if to_remove:
            self.workers = {pid: proc for pid, proc in self.workers.items() if pid not in to_remove}

        with self._unread_messages:
            num_outstanding = self._unread_messages.value

        if num_outstanding <= 0 or self.activity_queue.empty():
            # Nothing to do. Future enhancement if someone wants: shut down workers that have been idle for N
            # seconds
            return

        # If we're using spawn in multiprocessing (default on macOS now) to start tasks, this can get called a
        # via `sync()` a few times before the spawned process actually starts picking up messages. Try not to
        # create too much
        if num_outstanding and len(self.workers) < self.parallelism:
            if self.is_mp_using_fork:
                # This creates the maximum number of worker processes at once
                # to minimize gc freeze/unfreeze cycles when using fork in multiprocessing
                self._spawn_workers_with_gc_freeze(self.parallelism - len(self.workers))
            else:
                # This only creates one worker, which is fine as we call this directly after putting a message on
                # activity_queue in execute_async when using spawn in multiprocessing
                self._spawn_worker()

    def _spawn_worker(self):
        p = multiprocessing.Process(
            target=_run_worker,
            kwargs={
                "logger_name": self.log.name,
                "input": self.activity_queue,
                "output": self.result_queue,
                "unread_messages": self._unread_messages,
                "team_conf": self.conf,
            },
        )
        p.start()
        if TYPE_CHECKING:
            assert p.pid  # Since we've called start
        self.workers[p.pid] = p

    def _spawn_workers_with_gc_freeze(self, spawn_number):
        """
        Freeze the GC before forking worker process and unfreeze it after forking.

        This is done to prevent memory increase due to COW (Copy-on-Write) by moving all
        existing objects to the permanent generation before forking the process. After forking,
        unfreeze is called to ensure there is no impact on gc operations
        in the original running process.

        Ref: https://docs.python.org/3/library/gc.html#gc.freeze
        """
        import gc

        gc.freeze()
        try:
            for _ in range(spawn_number):
                self._spawn_worker()
        finally:
            gc.unfreeze()

    def sync(self) -> None:
        """Sync will get called periodically by the heartbeat method."""
        self._check_workers()

    def _read_results(self):
        try:
            while not self.result_queue.empty():
                pid, key, state, exc = self.result_queue.get()
                if pid not in self.workers or key not in self.running:
                    continue
                if state is None or state == "running":
                    self._worker_tasks[pid] = key
                    if state is not None:
                        self.change_state(key, state, remove_running=False)
                elif self._worker_tasks.get(pid) == key:
                    del self._worker_tasks[pid]
                    self._finish_dispatch(key, state)
        except (OSError, EOFError):
            self.log.exception("Error reading from result queue")

    def end(self) -> None:
        """End the executor."""
        self.log.info(
            "Shutting down LocalExecutor"
            "; waiting for running tasks to finish.  Signal again if you don't want to wait."
        )

        # SIGTERM raises SystemExit anywhere in the scheduler, also while it updates the counter. Workers need this
        # lock to pick up the messages below.
        self._unread_messages_lock.force_release()

        # We can't tell which proc will pick which close message up, so we send all the messages, and then
        # wait on all the procs

        for proc in self.workers.values():
            # Send the shutdown message once for each alive worker
            if proc.is_alive():
                self.activity_queue.put(None)

        # To prevent deadlock, we should consume results from result_queue while waiting for processes to join.
        # Otherwise, a worker blocked on putting results into a full result_queue pipe will never exit,
        # and an unbounded proc.join() will hang the scheduler indefinitely.
        try:
            for proc in self.workers.values():
                while proc.is_alive():
                    self._read_results()
                    proc.join(timeout=0.05)
        except (KeyboardInterrupt, SystemExit):
            self.log.error("KeyboardInterrupt received during shutdown. Force terminating workers.")
            for proc in self.workers.values():
                self._terminate_worker_process(proc)
            raise
        finally:
            # Process any extra results before closing
            self._read_results()

            for proc in self.workers.values():
                with contextlib.suppress(ValueError):
                    proc.close()

            self.activity_queue.close()
            self.result_queue.close()

    def terminate(self):
        """Terminate all worker processes under control of the executor forcefully."""
        self.log.info("Terminating all LocalExecutor worker processes.")
        for proc in self.workers.values():
            self._terminate_worker_process(proc)

    def _terminate_worker_process(self, proc: multiprocessing.Process) -> None:
        """Terminate a worker process, escalating to kill if it stays alive."""
        if not proc.is_alive():
            return

        proc.terminate()
        proc.join(timeout=0.2)
        if proc.is_alive():
            self.log.warning("Worker process %s did not stop after SIGTERM. Sending SIGKILL.", proc.pid)
            proc.kill()
            proc.join(timeout=0.2)

    def _process_workloads(self, workload_list):
        for workload in workload_list:
            key = self.get_workload_key(workload)
            removed = self.executor_queues[workload.type].pop(key, None)
            if not removed:
                raise KeyError(f"Workload {key} was not found in any queue")
            # Register before the put: results read while the put is in flight are dropped for keys
            # that are not running yet.
            self.running.add(key)
            self._dispatch_counts[key] = self._dispatch_counts.get(key, 0) + 1
            # Counted before the put so a worker taking the message never decrements below zero, and so
            # _check_workers sees it as outstanding while the put is blocked.
            with self._unread_messages:
                self._unread_messages.value += 1
            self._read_results()
            if (put_error := self._put_workload(workload)) is not None:
                self._undo_dispatch(key, workload)
                raise put_error
        self._check_workers()

    def _undo_dispatch(self, key: WorkloadKey, workload: ExecutorWorkload) -> None:
        """Reverse the bookkeeping of a workload whose put failed, leaving it queued as it was before."""
        self.executor_queues[workload.type][key] = workload
        remaining = self._dispatch_counts.pop(key, 1) - 1
        if remaining > 0:
            self._dispatch_counts[key] = remaining
        else:
            self.running.discard(key)
        with self._unread_messages:
            self._unread_messages.value -= 1

    def _put_workload(self, workload: ExecutorWorkload) -> BaseException | None:
        """
        Put ``workload`` on the activity queue while continuing to drain the result queue.

        The put blocks while the activity pipe is full. If the workers are at the same time blocked
        writing to a full result pipe, a put on this thread alone would never return, so it runs on a
        helper thread while this thread keeps reading results.

        :return: the error the put itself raised, in which case the workload was not sent.
        """
        put_errors: list[BaseException] = []

        def _put() -> None:
            try:
                self.activity_queue.put(workload)
            except BaseException as e:
                put_errors.append(e)

        putter = threading.Thread(target=_put, name="local-executor-put", daemon=True)
        try:
            putter.start()
            putter.join(timeout=0.05)
            while putter.is_alive():
                if sum(proc.is_alive() for proc in self.workers.values()) < self.parallelism:
                    # Only a live worker can take the pending write, and workers are otherwise only
                    # spawned or replaced after the batch: with spawn there are none before the first one,
                    # and each call starts just one, so a single busy worker must not stop the rest.
                    self._check_workers()
                self._read_results()
                putter.join(timeout=0.05)
        except BaseException:
            # end() sends a shutdown message on the same pipe for each live worker, so an interruption
            # (SIGTERM raises SystemExit here) must not leave this writer blocked behind a full result
            # pipe. Without a live worker nothing can take the pending write, and end() sends nothing.
            while putter.is_alive() and any(proc.is_alive() for proc in self.workers.values()):
                self._read_results()
                putter.join(timeout=0.05)
            raise
        return put_errors[0] if put_errors else None

    def _finish_dispatch(self, key: WorkloadKey, state: WorkloadState) -> None:
        # A resumed attempt reuses its key, so the previous dispatch can finish while the next one is live.
        remaining = self._dispatch_counts.pop(key, 1) - 1
        if remaining > 0:
            self._dispatch_counts[key] = remaining
        super().change_state(key, state, remove_running=remaining <= 0)

    def _forget_workload(self, key: WorkloadKey) -> None:
        self._dispatch_counts.pop(key, None)
        self._worker_tasks = {
            pid: task_key for pid, task_key in self._worker_tasks.items() if task_key != key
        }

    def change_state(self, key, state, info=None, remove_running=True) -> None:
        if remove_running:
            self._forget_workload(key)
        super().change_state(key, state, info=info, remove_running=remove_running)

    def fail_connection_test(self, key) -> None:
        self._forget_workload(key)
        super().fail_connection_test(key)

    def revoke_task(self, *, ti: TaskInstance) -> None:
        self._remove_workload(WorkloadType.EXECUTE_TASK, self.get_task_key(ti))

    def revoke_callback(self, *, callback: ExecutorCallback) -> None:
        self._remove_workload(WorkloadType.EXECUTE_CALLBACK, callback.key)

    def _remove_workload(self, workload_type: WorkloadType, key: WorkloadKey) -> None:
        self.executor_queues[workload_type].pop(key, None)
        for pid, worker_key in self._worker_tasks.items():
            if worker_key == key:
                self._terminate_worker_process(self.workers[pid])
        self._forget_workload(key)
        self.running.discard(key)
