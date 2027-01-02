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

import codecs
import json
import logging
import math
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
import traceback
from asyncio import Event, Task, create_task, gather, get_running_loop, timeout
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import datetime
from functools import cached_property
from http import HTTPStatus
from multiprocessing import Process
from pathlib import Path
from typing import IO, TYPE_CHECKING, NoReturn

import anyio
from aiofiles import open as aio_open
from aiohttp import ClientResponseError
from lockfile.pidlockfile import remove_existing_pidfile

from airflow import __version__ as airflow_version
from airflow.providers.common.compat.sdk import conf, timezone
from airflow.providers.edge3 import __version__ as edge_provider_version
from airflow.providers.edge3.cli.api_client import (
    API_RETRY_WAIT_MAX,
    API_RETRY_WAIT_MIN,
    get_client_timeout,
    is_recoverable_error,
    jobs_fetch,
    jobs_hand_back,
    jobs_set_state,
    logs_push,
    worker_register,
    worker_set_state,
)
from airflow.providers.edge3.cli.dataclasses import Job, JobReport, MaintenanceMarker, WorkerStatus
from airflow.providers.edge3.cli.signalling import (
    SIG_STATUS,
    maintenance_marker_file_path,
    status_file_path,
    write_pid_to_pidfile,
)
from airflow.providers.edge3.models.edge_worker import (
    EdgeWorkerDuplicateException,
    EdgeWorkerState,
    EdgeWorkerVersionException,
)
from airflow.providers.edge3.version_compat import AIRFLOW_V_3_2_PLUS, AIRFLOW_V_3_3_PLUS
from airflow.utils.net import getfqdn
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from uuid import UUID

    from airflow.configuration import AirflowConfigParser
    from airflow.providers.common.compat.sdk import TaskInstanceKey
    from airflow.providers.edge3.models.types import ExecuteTypeBody
    from airflow.providers.edge3.worker_api.datamodels import EdgeJobFetched

    JobKey = tuple[TaskInstanceKey, UUID | None]

logger = logging.getLogger(__name__)

if sys.platform == "darwin":
    setproctitle = lambda title: logger.debug("Mac OS detected, skipping setproctitle")
else:
    from setproctitle import setproctitle


def _make_task_temp_file(prefix: str, suffix: str = ".log") -> tuple[IO[bytes], Path]:
    """Create a named temporary file for a task and return the open file and its path."""
    f = tempfile.NamedTemporaryFile(prefix=prefix, suffix=suffix, delete=False)
    return f, Path(f.name)


def _trim_incomplete_character(data: bytes) -> bytes:
    """Drop a UTF-8 character that is cut off at the end of ``data``, unless nothing else would remain."""
    decoder = codecs.getincrementaldecoder("utf-8")("backslashreplace")
    decoder.decode(data)
    pending = len(decoder.getstate()[0])
    return data[: len(data) - pending] or data


def _edge_hostname() -> str:
    """Get the hostname of the edge worker that should be reported by tasks."""
    return os.environ.get("HOSTNAME", getfqdn())


def _reset_parent_signal_state() -> None:
    """
    Detach a forked child from the parent's asyncio signal plumbing.

    The parent installs asyncio signal handlers for SIGTERM/SIGINT/SIG_STATUS
    via ``loop.add_signal_handler``, which internally uses
    ``signal.set_wakeup_fd`` on one end of a shared socketpair. On Linux
    ``fork()`` duplicates that fd into the child; signals delivered to the
    child then write bytes into the socketpair the parent is reading from,
    re-firing the parent's handlers. Reset the inherited state before the
    child runs any supervised code.
    """
    signal.set_wakeup_fd(-1)
    signal.signal(signal.SIGTERM, signal.SIG_DFL)
    signal.signal(signal.SIGINT, signal.SIG_DFL)
    with suppress(ValueError, OSError):
        signal.signal(SIG_STATUS, signal.SIG_DFL)


class EdgeWorker:
    """Runner instance which executes the Edge Worker."""

    jobs: list[Job]
    """List of jobs that the worker is running currently."""
    drain: bool = False
    """Flag if job processing should be completed and no new jobs fetched for a graceful stop/shutdown."""
    drain_started_at: float | None = None
    """``time.monotonic()`` timestamp of when drain was first requested."""
    drain_timed_out: bool = False
    drain_kill_deadline: float | None = None
    maintenance_mode: bool = False
    """Flag if job processing should be completed and no new jobs fetched for maintenance mode. """
    maintenance_comments: str | None = None
    """Comments for maintenance mode."""
    versions_match: bool = True
    """Whether the worker and the server have matching versions of Airflow and the Edge Provider."""
    background_tasks: set[Task]

    def __init__(
        self,
        pid_file_path: str,
        hostname: str,
        queues: list[str] | None,
        concurrency: int,
        daemon: bool = False,
        team_name: str | None = None,
    ):
        self.pid_file_path = pid_file_path
        self.hostname = hostname
        self.queues = queues
        self.concurrency = concurrency
        self.daemon = daemon
        self.team_name = team_name
        self.jobs = []
        self.background_tasks = set()
        self.pending_job_reports: dict[JobKey, JobReport] = {}
        self._log_tasks: dict[JobKey, Task] = {}
        self._fetch_task: Task | None = None
        self._heartbeat_task: Task | None = None
        self._report_task: Task | None = None
        self._wakeup = Event()
        self._heartbeat_requested = True
        self._api_failures: set[str] = set()
        self._outage_started_at: float | None = None
        self._next_api_attempt_at = 0.0
        self._next_job_poll_at = 0.0
        self._api_retry_count = 0
        self._permanent_api_error: BaseException | None = None
        self._last_successful_communication: datetime | None = None
        self._force_shutdown = False
        self._final_report_deadline: float | None = None
        self._consecutive_launch_failures = 0
        self.drain = False
        self.drain_started_at = None
        self.drain_timed_out = False
        self.drain_kill_deadline = None
        self.maintenance_mode = False
        self.maintenance_comments = None

        self.worker_start_time: datetime = datetime.now()

        if TYPE_CHECKING:
            self.conf: ExecutorConf | AirflowConfigParser

        if AIRFLOW_V_3_2_PLUS:
            from airflow.executors.base_executor import ExecutorConf

            self.conf = ExecutorConf(team_name)

        else:
            self.conf = conf

        self.job_poll_interval = self.conf.getint("edge", "job_poll_interval")
        self.hb_interval = self.conf.getint("edge", "heartbeat_interval")
        self.drain_timeout_sec = self.conf.getint("edge", "drain_timeout_sec")
        self.drain_kill_grace_sec = self.conf.getint("edge", "drain_kill_grace_sec")
        self.api_operation_timeout = self._get_timeout_option("api_operation_timeout", "30.0")
        if self.api_operation_timeout == 0:
            raise ValueError("[edge] api_operation_timeout must be greater than zero")
        self.api_outage_timeout = self._get_timeout_option("api_outage_timeout", "0.0")
        # Reports an invalid [edge] api_request_timeout here instead of at the first request.
        get_client_timeout(limit_response_time=True)
        self.base_log_folder: str = (
            self.conf.get("logging", "base_log_folder", fallback="NOT AVAILABLE") or ""
        )
        self.push_logs = self.conf.getboolean("edge", "push_logs")
        self.push_log_chunk_size = self.conf.getint("edge", "push_log_chunk_size")
        self.automatic_maintenance_on = (
            self.conf.get("edge", "automatic_maintenance_on", fallback="Off") or "Off"
        ).lower()
        self.automatic_maintenance_exit = (
            self.conf.get("edge", "automatic_maintenance_exit", fallback="Off") or "Off"
        ).lower()

        self.extended_sysinfo: Callable[[], Awaitable[dict[str, str | int | float | datetime]]] | None = None
        extended_sysinfo_func_path = self.conf.get("edge", "extended_system_info_function", fallback=None)
        if extended_sysinfo_func_path:
            module_path, func_name = extended_sysinfo_func_path.rsplit(".", 1)
            try:
                module = __import__(module_path, fromlist=[func_name])
                self.extended_sysinfo = getattr(module, func_name)
                logger.info("Using extended sysinfo function: %s", extended_sysinfo_func_path)
            except Exception:
                logger.exception(
                    "Failed to import extended sysinfo function %s, skipping it.",
                    extended_sysinfo_func_path,
                )

    def _get_timeout_option(self, option: str, fallback: str) -> float:
        value = self.conf.get("edge", option, fallback=fallback)
        try:
            seconds = float(value or "")
        except ValueError:
            seconds = math.nan
        if not math.isfinite(seconds) or seconds < 0:
            raise ValueError(f"[edge] {option} must be a nonnegative number of seconds, not {value!r}")
        return seconds

    @cached_property
    def _execution_api_server_url(self) -> str | None:
        """Get the execution api server url from config or environment."""
        execution_api_server_url = self.conf.get("core", "execution_api_server_url", fallback="")
        if not execution_api_server_url:
            # Derive execution api url from edge api url as fallback
            api_url = self.conf.get("edge", "api_url")
            execution_api_server_url = (
                api_url.replace("edge_worker/v1/rpcapi", "execution") if api_url is not None else None
            )
        logger.info("Using execution api server url: %s", execution_api_server_url)
        return execution_api_server_url

    @property
    def free_concurrency(self) -> int:
        """Calculate the free concurrency of the worker."""
        used_concurrency = sum(job.edge_job.concurrency_slots for job in self.jobs)
        return self.concurrency - used_concurrency

    def signal_status(self):
        marker_path = Path(maintenance_marker_file_path(None))
        if marker_path.exists():
            request = MaintenanceMarker.from_json(marker_path.read_text())
            logger.info("Requested to set maintenance mode to %s", request.maintenance)
            self.maintenance_mode = request.maintenance == "on"
            if self.maintenance_mode and request.comments:
                logger.info("Comments: %s", request.comments)
                self.maintenance_comments = request.comments
            marker_path.unlink()
            # send heartbeat immediately to update state
            self._heartbeat_requested = True
            self._wakeup.set()
        else:
            logger.debug("Request to get status of Edge Worker received.")
        status_path = Path(status_file_path(None))
        status_path.write_text(
            WorkerStatus(
                job_count=len(self.jobs),
                jobs=[job.edge_job.key for job in self.jobs],
                state=self._get_state(),
                maintenance=self.maintenance_mode,
                maintenance_comments=self.maintenance_comments,
                drain=self.drain,
                communication_error=bool(self._api_failures or self._permanent_api_error),
                outage_duration=self._get_outage_duration(),
                pending_job_reports=len(self.pending_job_reports),
                oldest_pending_report_age=self._get_oldest_pending_report_age(),
                last_successful_communication=self._last_successful_communication.isoformat()
                if self._last_successful_communication is not None
                else None,
                acquisition_paused=self._is_acquisition_paused(),
                consecutive_launch_failures=self._consecutive_launch_failures,
            ).json
        )

    def signal_drain(self):
        if self._start_draining():
            logger.info(
                "Request to shut down Edge Worker received, waiting for jobs to complete. %s",
                self._drain_policy_description(),
            )

    def shutdown_handler(self):
        if self._force_shutdown:
            return
        self._force_shutdown = True
        self._start_draining()
        logger.info("SIGTERM received. Sending SIGTERM to all jobs and quit")
        try:
            loop = get_running_loop()
        except RuntimeError:
            pass
        else:
            self._track_task(
                loop.create_task(
                    self._push_drain_notice_to_all_jobs(
                        "Edge worker received external SIGTERM; terminating task supervisor."
                    )
                )
            )
        self._terminate_jobs(signal.SIGTERM)

    def _start_draining(self) -> bool:
        """Mark drain start. Returns ``True`` on the first call, ``False`` on subsequent calls."""
        if self.drain:
            return False
        self.drain = True
        self.drain_started_at = time.monotonic()
        self._wakeup.set()
        return True

    def _track_task(self, task: Task) -> Task:
        self.background_tasks.add(task)
        task.add_done_callback(self._handle_background_task_done)
        return task

    def _handle_background_task_done(self, task: Task) -> None:
        self.background_tasks.discard(task)
        self._wakeup.set()
        if task.cancelled():
            return
        error = task.exception()
        if error is not None:
            logger.error(
                "Unexpected error in Edge worker background task",
                exc_info=(type(error), error, error.__traceback__),
            )
        elif task is self._heartbeat_task and task.result():
            self._heartbeat_requested = True

    def _get_outage_duration(self) -> float:
        if self._outage_started_at is None:
            return 0.0
        return time.monotonic() - self._outage_started_at

    def _get_oldest_pending_report_age(self) -> float:
        if not self.pending_job_reports:
            return 0.0
        return time.monotonic() - min(report.queued_at for report in self.pending_job_reports.values())

    def _is_acquisition_paused(self) -> bool:
        if self.drain or self.maintenance_mode or self._api_failures or self._permanent_api_error:
            return True
        # A repeated hand-back would release the job again if this worker had claimed it anew in the meantime.
        return any(report.state == TaskInstanceState.QUEUED for report in self.pending_job_reports.values())

    def _handle_api_error(self, operation: str, error: BaseException) -> None:
        if self._permanent_api_error is None and not is_recoverable_error(error):
            self._permanent_api_error = error
            self._start_draining()
            logger.error(
                "Edge API operation failed permanently; draining worker",
                extra={"operation": operation},
                exc_info=(type(error), error, error.__traceback__),
            )
        self._api_failures.add(operation)
        if self._outage_started_at is None:
            self._outage_started_at = time.monotonic()
            logger.warning("Edge API communication interrupted; pausing job acquisition")
        self._api_retry_count += 1
        retry_max = max(API_RETRY_WAIT_MIN, min(API_RETRY_WAIT_MAX, 2 ** min(self._api_retry_count, 20)))
        self._next_api_attempt_at = time.monotonic() + random.uniform(API_RETRY_WAIT_MIN, retry_max)
        self._heartbeat_requested = True
        logger.warning("Edge API operation will be retried: %s", error, extra={"operation": operation})

    def _mark_api_recovered(self, operation: str) -> None:
        self._last_successful_communication = timezone.utcnow()
        self._api_failures.discard(operation)
        if operation == "heartbeat":
            self._api_failures.discard("fetch")
        if not self._api_failures:
            if self._outage_started_at is not None:
                logger.info("Edge API communication recovered after %.1fs", self._get_outage_duration())
            self._outage_started_at = None
            self._api_retry_count = 0
            self._next_api_attempt_at = 0.0

    def _enforce_api_outage_timeout(self) -> None:
        if (
            self.api_outage_timeout > 0
            and self._outage_started_at is not None
            and self._get_outage_duration() >= self.api_outage_timeout
            and self._start_draining()
        ):
            logger.warning("Edge API outage timeout exceeded; draining worker")

    def _get_job_key(self, edge_job: EdgeJobFetched) -> JobKey:
        return edge_job.key, edge_job.task_instance_id

    def _collect_completed_jobs(self) -> None:
        for job in list(self.jobs):
            if job.is_running:
                continue
            state = TaskInstanceState.SUCCESS if job.is_success else TaskInstanceState.FAILED
            failure_details = None if job.is_success else job.failure_details()
            self.pending_job_reports[self._get_job_key(job.edge_job)] = JobReport(
                edge_job=job.edge_job,
                state=state,
                job=job,
                failure_details=failure_details,
            )
            if failure_details is None:
                logger.info("Job completed: %s", job.edge_job.identifier)
            else:
                logger.error("Job failed: %s with:\n%s", job.edge_job.identifier, failure_details)
            self.jobs.remove(job)
            job.cleanup()

    async def _push_job_logs(self, job: Job) -> None:
        try:
            async with timeout(self.api_operation_timeout):
                await self._push_logs_in_chunks(job)
        except TimeoutError:
            logger.warning("Log upload timed out for %s", job.edge_job.identifier)

    async def _push_final_logs(self, report: JobReport) -> bool:
        """Push the remaining logs and error details. Returns ``False`` if a later attempt can still succeed."""
        logs_pushed = True
        if report.job is not None:
            log_task = self._log_tasks.get(self._get_job_key(report.edge_job))
            if log_task is not None:
                await gather(log_task, return_exceptions=True)
            logs_pushed = await self._push_logs_in_chunks(report.job)
        if report.failure_details is not None and getattr(report.edge_job.command, "log_path", None):
            try:
                await logs_push(
                    task=report.edge_job.key,
                    log_chunk_time=timezone.utcnow(),
                    log_chunk_data=f"Error executing job:\n{report.failure_details}",
                    task_instance_id=report.edge_job.task_instance_id,
                )
            except Exception as error:
                logger.exception("Failed to push error details for %s", report.edge_job.identifier)
                if is_recoverable_error(error):
                    return False
            report.failure_details = None
        return logs_pushed

    def _is_stopping(self) -> bool:
        """Tell whether the worker exits soon after its last job, even if reports are still pending."""
        return self._force_shutdown or self._permanent_api_error is not None

    def _get_final_log_timeout(self) -> float:
        if not self._is_stopping():
            return self.api_operation_timeout
        # Stalled log uploads must leave time to send the state of this job and of the ones after it.
        if self._final_report_deadline is None:
            # The deadline is about to be set: it starts once the loop sees that the last job has exited.
            return self.api_operation_timeout / 2
        return max(0.0, (self._final_report_deadline - time.monotonic()) / 2)

    def _move_report_to_end(self, job_key: JobKey, report: JobReport) -> None:
        """Retry a report last, so that one the server always rejects or a slow one cannot block the others."""
        if self.pending_job_reports.get(job_key) is report:
            self.pending_job_reports[job_key] = self.pending_job_reports.pop(job_key)

    async def _flush_job_reports(self) -> None:
        for job_key, report in list(self.pending_job_reports.items()):
            if self.pending_job_reports.get(job_key) is not report:
                continue
            if report.state != TaskInstanceState.RUNNING and not report.logs_pushed:
                acknowledged_logsize = report.job.logsize if report.job else 0
                try:
                    async with timeout(self._get_final_log_timeout()):
                        report.logs_pushed = await self._push_final_logs(report)
                except TimeoutError:
                    if (
                        report.job is not None
                        and report.job.logsize > acknowledged_logsize
                        and self._final_report_deadline is None
                    ):
                        # Slow but not stalled: sending the state now would drop the rest of the log.
                        self._move_report_to_end(job_key, report)
                        continue
                    logger.warning("Final log upload timed out for %s", report.edge_job.identifier)
            try:
                async with timeout(self.api_operation_timeout):
                    if report.state == TaskInstanceState.QUEUED:
                        await jobs_hand_back(
                            self.hostname,
                            report.edge_job.key,
                            task_instance_id=report.edge_job.task_instance_id,
                        )
                    else:
                        await jobs_set_state(
                            report.edge_job.key,
                            report.state,
                            task_instance_id=report.edge_job.task_instance_id,
                        )
            except Exception as error:
                self._handle_api_error("state", error)
                self._move_report_to_end(job_key, report)
                return
            self._mark_api_recovered("state")
            if self.pending_job_reports.get(job_key) is report:
                del self.pending_job_reports[job_key]
                if report.state != TaskInstanceState.RUNNING:
                    self._log_tasks.pop(job_key, None)

    def _should_wait_for_reports(self) -> bool:
        """Decide whether a draining worker without jobs stays up to deliver its pending reports."""
        if not self.pending_job_reports:
            return False
        now = time.monotonic()
        if (
            self.drain_timeout_sec > 0
            and self.drain_started_at is not None
            and now >= self.drain_started_at + self.drain_timeout_sec + self.drain_kill_grace_sec
        ):
            return False
        if not self._is_stopping():
            return True
        if self._final_report_deadline is None:
            self._final_report_deadline = now + self.api_operation_timeout
            # A backoff left from an outage can be longer than the time that remains.
            self._next_api_attempt_at = 0.0
        return now < self._final_report_deadline

    def _drain_policy_description(self) -> str:
        """One-line description of the configured drain-timeout policy for logging."""
        if self.drain_timeout_sec <= 0:
            return "Drain timeout disabled; will wait indefinitely."
        return (
            f"Drain timeout: {self.drain_timeout_sec}s (then SIGTERM), "
            f"kill grace: {self.drain_kill_grace_sec}s (then SIGKILL)."
        )

    def _terminate_jobs(self, sig: int) -> None:
        """Send ``sig`` to every running job process. Safe to call repeatedly."""
        for job in self.jobs:
            if job.process.pid:
                with suppress(ProcessLookupError, PermissionError):
                    os.kill(job.process.pid, sig)

    async def _push_drain_notice_to_all_jobs(self, message: str) -> None:
        """Best-effort push of ``message`` into each running job's task log stream."""

        async def push_one(job: Job) -> None:
            try:
                async with timeout(self.api_operation_timeout):
                    await logs_push(
                        task=job.edge_job.key,
                        log_chunk_time=timezone.utcnow(),
                        log_chunk_data=f"{message}\n",
                        task_instance_id=job.edge_job.task_instance_id,
                    )
            except Exception:
                logger.exception("Failed to push drain notice to task log for %s", job.edge_job.identifier)

        await gather(*(push_one(job) for job in list(self.jobs)))

    async def _enforce_drain_timeout(self) -> bool:
        """
        Apply drain-timeout policy when configured.

        Two-phase escalation: once ``drain_timeout_sec`` elapses, SIGTERM remaining jobs;
        after ``drain_kill_grace_sec`` more, SIGKILL and return ``True`` so the loop exits.
        Returns ``False`` otherwise (not configured, not draining, deadline not hit, or waiting out grace).
        """
        if self.drain_timeout_sec <= 0:
            return False
        if not self.drain or not self.jobs or self.drain_started_at is None:
            return False
        now = time.monotonic()
        if now - self.drain_started_at < self.drain_timeout_sec:
            return False
        if not self.drain_timed_out:
            self.drain_timed_out = True
            self.drain_kill_deadline = now + self.drain_kill_grace_sec
            logger.warning(
                "Drain timeout of %ds exceeded with %d job(s) still running. Sending SIGTERM.",
                self.drain_timeout_sec,
                len(self.jobs),
            )
            self._terminate_jobs(signal.SIGTERM)
            self._track_task(
                create_task(
                    self._push_drain_notice_to_all_jobs(
                        f"Edge worker drain timeout of {self.drain_timeout_sec}s expired; "
                        f"sending SIGTERM to task supervisor. "
                        f"Will escalate to SIGKILL after {self.drain_kill_grace_sec}s grace."
                    )
                )
            )
            return False
        if self.drain_kill_deadline is not None and now >= self.drain_kill_deadline:
            logger.warning(
                "Drain kill grace of %ds exceeded with %d job(s) still running. Sending SIGKILL and exiting.",
                self.drain_kill_grace_sec,
                len(self.jobs),
            )
            self._terminate_jobs(signal.SIGKILL)
            self._track_task(
                create_task(
                    self._push_drain_notice_to_all_jobs(
                        f"Edge worker drain kill-grace of {self.drain_kill_grace_sec}s expired; "
                        f"sending SIGKILL and exiting worker."
                    )
                )
            )
            return True
        return False

    def _adjust_maintenance_mode_based_on_sysinfo(
        self, sysinfo: dict[str, str | int | float | datetime]
    ) -> None:
        """Adjust maintenance mode based on sysinfo status and config."""
        status: int = sysinfo.get("status")  # type: ignore
        if not self.maintenance_mode and (
            (status >= logging.WARNING and self.automatic_maintenance_on == "warning")
            or (status >= logging.ERROR and self.automatic_maintenance_on == "error")
        ):
            logger.info(
                "Entering maintenance mode due to status %s in sysinfo.", logging.getLevelName(status)
            )
            self.maintenance_mode = True
            self.maintenance_comments = f"[{datetime.now().strftime('%Y-%m-%d %H:%M')}] - Automatic maintenance mode entered due to status {logging.getLevelName(status)} in sysinfo."
        elif (
            self.maintenance_mode
            and self.maintenance_comments
            and "] - Automatic maintenance mode entered due to status " in self.maintenance_comments
            and (
                (status < logging.WARNING and self.automatic_maintenance_exit == "info")
                or (status < logging.ERROR and self.automatic_maintenance_exit == "warning")
            )
        ):
            logger.info("Exiting maintenance mode due to status %s in sysinfo.", logging.getLevelName(status))
            self.maintenance_mode = False
            self.maintenance_comments = None

    async def _get_sysinfo(self) -> dict[str, str | int | float | datetime]:
        """Produce the sysinfo from worker to post to central site."""
        sysinfo: dict[str, str | int | float | datetime] = {
            **(
                {
                    "status": logging.INFO,
                }
                if self.versions_match
                else {
                    "status": logging.WARNING,
                    "status_text": "Healthy but version mismatch",
                    "version_mismatch_description": "The version between the Edge Worker and the "
                    "Airflow Core is not matching for either the edge or airflow package version. "
                    "Please check if the Edge Provider version is compatible with your Airflow "
                    "version. The worker will still operate but you might miss some features or "
                    "have issues. Please consider upgrading the Edge Provider to a compatible "
                    "version.",
                }
            ),
            "airflow_version": airflow_version,
            "edge_provider_version": edge_provider_version,
            "python_version": sys.version,
            "worker_start_time": self.worker_start_time,
            "concurrency": self.concurrency,
            "free_concurrency": self.free_concurrency,
            "communication_error": bool(self._api_failures or self._permanent_api_error),
            "outage_duration": self._get_outage_duration(),
            "pending_job_reports": len(self.pending_job_reports),
            "oldest_pending_report_age": self._get_oldest_pending_report_age(),
            "acquisition_paused": self._is_acquisition_paused(),
            "consecutive_launch_failures": self._consecutive_launch_failures,
        }
        if self._last_successful_communication is not None:
            sysinfo["last_successful_communication"] = self._last_successful_communication
        if self.extended_sysinfo:
            try:
                sysinfo.update(await self.extended_sysinfo())
            except Exception:
                logger.exception("Failed to get extended sysinfo, skipping it.")

        # After grabbing status, check if we need to enter/exit maintenance mode
        self._adjust_maintenance_mode_based_on_sysinfo(sysinfo)
        return sysinfo

    def _get_state(self) -> EdgeWorkerState:
        """State of the Edge Worker."""
        if self.jobs:
            if self.drain:
                return EdgeWorkerState.TERMINATING
            if self.maintenance_mode:
                return EdgeWorkerState.MAINTENANCE_PENDING
            return EdgeWorkerState.RUNNING

        if self.drain:
            if self.maintenance_mode:
                return EdgeWorkerState.OFFLINE_MAINTENANCE
            return EdgeWorkerState.OFFLINE

        if self.maintenance_mode:
            return EdgeWorkerState.MAINTENANCE_MODE
        return EdgeWorkerState.IDLE

    def _run_job_via_supervisor(self, workload: ExecuteTypeBody, error_file_path: Path) -> NoReturn:
        """Run a task by calling the supervisor directly (executes inside a forked child process)."""
        _reset_parent_signal_state()

        # Ignore ctrl-c in this process -- we don't want to kill _this_ one. we let tasks run to completion
        os.setpgrp()

        logger.info("Worker starting up pid=%d", os.getpid())

        try:
            if AIRFLOW_V_3_3_PLUS:
                from airflow.executors.base_executor import BaseExecutor

                exit_code = BaseExecutor.run_workload(
                    workload=workload,
                    server=self._execution_api_server_url,
                )
            else:
                from airflow.sdk.execution_time.supervisor import supervise

                ti = workload.ti
                setproctitle(
                    "airflow edge supervisor: "
                    f"dag_id={ti.dag_id} task_id={ti.task_id} run_id={ti.run_id} map_index={ti.map_index} "
                    f"try_number={ti.try_number}"
                )
                exit_code = supervise(
                    # This is the "wrong" ti type, but it duck types the same. TODO: Create a protocol for this.
                    # Same like in airflow/executors/local_executor.py:_execute_workload()
                    ti=ti,  # type: ignore[arg-type]
                    dag_rel_path=workload.dag_rel_path,
                    bundle_info=workload.bundle_info,
                    token=workload.token,
                    server=self._execution_api_server_url,
                    log_path=workload.log_path,
                )
        except Exception:
            logger.exception("Task execution failed")
            with suppress(Exception):
                error_file_path.write_text(traceback.format_exc())
            exit_code = 1

        # Exit explicitly so the real exit code propagates to the parent process.
        # the child would always exit 0 without this, so a failed supervisor
        # (non-zero ``exit_code``, e.g. when ``run_workload`` reports a task failure without raising)
        # would be misreported as success by the parent's ``Job.is_success`` check.
        sys.exit(exit_code)

    def _launch_job_subprocess(self, workload: ExecuteTypeBody) -> tuple[subprocess.Popen, Path, Path]:
        """Launch workload via a fresh Python interpreter (subprocess.Popen)."""
        env = os.environ.copy()
        if self._execution_api_server_url:
            env["AIRFLOW__CORE__EXECUTION_API_SERVER_URL"] = self._execution_api_server_url

        # Keep stderr off a PIPE: the worker only inspects stderr after the task finishes,
        # so a verbose child could otherwise fill the pipe buffer and block forever. Also keep
        # it task-scoped instead of inheriting the worker's stderr/stdout; supervisor startup
        # failures should be pushed to the task log, not only the worker/container log.
        stderr_file, stderr_file_path = _make_task_temp_file("airflow-edge-task-stderr-")
        workload_file_path: Path | None = None
        try:
            # Hand the workload over in a file (mode 0600). It stays until the process has ended,
            # because the child reads it at some point after it has started.
            workload_file, workload_file_path = _make_task_temp_file("airflow-edge-workload-", ".json")
            with workload_file:
                # json.dumps() writes ASCII only: the child opens the file with the locale's encoding.
                workload_file.write(json.dumps(json.loads(workload.model_dump_json())).encode())
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "airflow.sdk.execution_time.execute_workload",
                    "--json-path",
                    str(workload_file_path),
                ],
                env=env,
                start_new_session=True,
                stderr=stderr_file,
            )
        except Exception:
            stderr_file_path.unlink(missing_ok=True)
            if workload_file_path:
                workload_file_path.unlink(missing_ok=True)
            raise
        finally:
            # Close the parent's copy of the fd. Popen already dup2()'d it into the child,
            # so the child's stderr remains open and writable. The parent reads the output
            # later via stderr_file_path (the Path) once the child has exited.
            stderr_file.close()
        logger.info(
            "Launched task subprocess pid=%d for %s",
            process.pid,
            workload.display_name if AIRFLOW_V_3_3_PLUS else workload.ti.id,
        )
        return process, stderr_file_path, workload_file_path

    def _launch_job_fork(self, workload: ExecuteTypeBody) -> tuple[Process, Path]:
        """Launch workload by forking the current process (multiprocessing.Process)."""
        # Improvement: Use frozen GC to prevent child process from copying unnecessary memory
        # See _spawn_workers_with_gc_freeze() in airflow-core/src/airflow/executors/local_executor.py
        error_file, error_file_path = _make_task_temp_file("airflow-edge-task-error-")
        error_file.close()  # child writes to the file by path; parent only reads it after exit
        process = Process(
            target=self._run_job_via_supervisor,
            kwargs={"workload": workload, "error_file_path": error_file_path},
        )
        process.start()
        logger.info(
            "Launched task fork pid=%d for %s",
            process.pid,
            workload.display_name if AIRFLOW_V_3_3_PLUS else workload.ti.id,
        )
        return process, error_file_path

    def _launch_job(self, edge_job: EdgeJobFetched, workload: ExecuteTypeBody, logfile: Path) -> Job:
        """
        Launch a task process.

        Uses ``subprocess.Popen`` (fresh interpreter) when
        ``core.execute_tasks_new_python_interpreter`` is ``True`` or when
        ``os.fork`` is unavailable (e.g. Windows).  Falls back to
        ``multiprocessing.Process`` (fork) otherwise — preserving the
        original behaviour for existing deployments.
        """
        use_new_interpreter = not hasattr(os, "fork") or self.conf.getboolean(
            "core",
            "execute_tasks_new_python_interpreter",
            fallback=False,
        )
        if use_new_interpreter:
            # Fresh subprocess path: spawn a new Python interpreter; no shared memory with parent
            # Technically safer and more robust, but with more overhead
            subprocess_process, stderr_file_path, workload_file_path = self._launch_job_subprocess(workload)
            return Job(
                edge_job,
                subprocess_process,
                logfile,
                stderr_file_path=stderr_file_path,
                workload_file_path=workload_file_path,
            )
        # Fork path: clone the current process; child inherits parent memory
        fork_process, error_file_path = self._launch_job_fork(workload)
        return Job(edge_job, fork_process, logfile, stderr_file_path=error_file_path)

    async def _push_logs_in_chunks(self, job: Job) -> bool:
        """
        Push the part of the task log that the central site has not acknowledged yet.

        Returns ``False`` if a recoverable error interrupted the upload, so that calling again resumes it.
        """
        aio_logfile = anyio.Path(job.logfile)
        try:
            if not self.push_logs or not await aio_logfile.exists():
                return True
            end = (await aio_logfile.stat()).st_size
            if end <= job.logsize:
                return True
            async with aio_open(job.logfile, mode="rb") as logf:
                while job.logsize < end:
                    await logf.seek(job.logsize, os.SEEK_SET)
                    chunk = await logf.read(self.push_log_chunk_size)
                    if not chunk:
                        break
                    if job.logsize + len(chunk) < end:
                        chunk = _trim_incomplete_character(chunk)
                    if not await self._push_log_chunk(job, chunk):
                        return False
                    job.logsize += len(chunk)
        except OSError:
            logger.exception("Log file %s vanished while reading, ignoring.", job.logfile)
            # Swallow the exception; the file may have been removed by log rotation or cleanup while we were reading it.
            # We'll catch up on the next heartbeat/log push or file was uploaded by log integration in parallel.
        return True

    async def _push_log_chunk(self, job: Job, chunk: bytes) -> bool:
        """Push one chunk of a task log. Returns ``False`` if the same chunk should be sent again later."""
        try:
            await logs_push(
                task=job.edge_job.key,
                log_chunk_time=timezone.utcnow(),
                # backslashreplace to keep not decoded characters and not raising exception
                # replace null with question mark to fix issue during DB push
                log_chunk_data=chunk.decode(errors="backslashreplace").replace("\x00", "\ufffd"),
                task_instance_id=job.edge_job.task_instance_id,
            )
        except Exception as error:
            if is_recoverable_error(error):
                logger.warning("Log upload of %s will be resumed later: %s", job.edge_job.identifier, error)
                return False
            # Log pushing is best effort. The job state must still reach the central site, or the job
            # stays RUNNING there until [scheduler] task_instance_heartbeat_timeout passes.
            logger.exception(
                "Failed to push logs of %s to the central site. This part of the log will not be sent again.",
                job.edge_job.identifier,
            )
        return True

    async def start(self):
        """Start the execution in a loop until terminated."""
        try:
            sysinfo = await self._get_sysinfo()
            register_result = await worker_register(
                self.hostname,
                EdgeWorkerState.MAINTENANCE_MODE if self.maintenance_mode else EdgeWorkerState.STARTING,
                self.queues,
                sysinfo,
                self.team_name,
            )
            self.versions_match = register_result.versions_match
            self._last_successful_communication = timezone.utcnow()
        except EdgeWorkerVersionException as e:
            logger.info("Version mismatch of Edge worker and Core. Shutting down worker.")
            raise SystemExit(str(e))
        except EdgeWorkerDuplicateException as e:
            logger.error(str(e))
            raise SystemExit(str(e))
        except ClientResponseError as e:
            # Note: Method not allowed is raised by FastAPI if the API is not enabled (not 404)
            if e.status in {HTTPStatus.NOT_FOUND, HTTPStatus.METHOD_NOT_ALLOWED}:
                raise SystemExit(
                    "Error: API endpoint is not ready, please set [edge] api_enabled=True. Or check if the URL is correct to your deployment."
                )
            raise SystemExit(str(e))
        if not self.daemon:
            write_pid_to_pidfile(self.pid_file_path)
        loop = get_running_loop()
        loop.add_signal_handler(signal.SIGINT, self.signal_drain)
        loop.add_signal_handler(SIG_STATUS, self.signal_status)
        loop.add_signal_handler(signal.SIGTERM, self.shutdown_handler)
        setproctitle(f"airflow edge worker: {self.hostname}")
        os.environ["HOSTNAME"] = self.hostname
        os.environ["AIRFLOW__CORE__HOSTNAME_CALLABLE"] = f"{_edge_hostname.__module__}._edge_hostname"
        try:
            await self.loop()

            logger.info("Quitting worker, signal being offline.")
            try:
                async with timeout(self.api_operation_timeout):
                    sysinfo = await self._get_sysinfo()
                    sysinfo["status"] = logging.NOTSET
                    if "status_text" in sysinfo:
                        del sysinfo["status_text"]  # Remove old status text if exists
                    await worker_set_state(
                        self.hostname,
                        EdgeWorkerState.OFFLINE_MAINTENANCE
                        if self.maintenance_mode
                        else EdgeWorkerState.OFFLINE,
                        0,
                        self.queues,
                        sysinfo,
                        team_name=self.team_name,
                    )
            except EdgeWorkerVersionException:
                logger.info("Version mismatch of Edge worker and Core. Quitting worker anyway.")
            except Exception as error:
                if not is_recoverable_error(error):
                    raise
                logger.warning("Unable to announce that Edge worker is offline: %s", error)
            if self._permanent_api_error is not None:
                raise self._permanent_api_error
        finally:
            if not self.daemon:
                remove_existing_pidfile(self.pid_file_path)

    async def loop(self):
        """Run a loop of scheduling and monitoring tasks."""
        last_hb = float("-inf")
        next_log_push = 0.0
        previous_jobs = -1
        try:
            while (
                not self.drain
                or self.jobs
                or (self._fetch_task is not None and not self._fetch_task.done())
                or self._should_wait_for_reports()
            ):
                self._wakeup.clear()
                self._collect_completed_jobs()
                self._enforce_api_outage_timeout()
                now = time.monotonic()
                if now >= self._next_api_attempt_at:
                    if (self._heartbeat_task is None or self._heartbeat_task.done()) and (
                        self._heartbeat_requested
                        or now - last_hb >= self.hb_interval
                        or previous_jobs != len(self.jobs)
                    ):
                        self._heartbeat_requested = False
                        self._heartbeat_task = self._track_task(create_task(self.heartbeat()))
                        last_hb = now
                        previous_jobs = len(self.jobs)
                    if self.pending_job_reports and (self._report_task is None or self._report_task.done()):
                        self._report_task = self._track_task(create_task(self._flush_job_reports()))
                    if (
                        not self._is_acquisition_paused()
                        and self._heartbeat_task is not None
                        and self._heartbeat_task.done()
                        and self.free_concurrency > 0
                        and now >= self._next_job_poll_at
                        and (self._fetch_task is None or self._fetch_task.done())
                    ):
                        self._fetch_task = self._track_task(create_task(self.fetch_and_run_job()))
                    if now >= next_log_push:
                        for job in self.jobs:
                            job_key = self._get_job_key(job.edge_job)
                            log_task = self._log_tasks.get(job_key)
                            if log_task is None or log_task.done():
                                self._log_tasks[job_key] = self._track_task(
                                    create_task(self._push_job_logs(job))
                                )
                        next_log_push = now + self.job_poll_interval
                if await self._enforce_drain_timeout():
                    break
                await self.interruptible_sleep()
        finally:
            tasks = list(self.background_tasks)
            for task in tasks:
                task.cancel()
            await gather(*tasks, return_exceptions=True)
            self._log_tasks.clear()
            if self.pending_job_reports:
                logger.warning(
                    "Edge worker stops with undelivered job reports: %s",
                    ", ".join(
                        f"{report.edge_job.identifier} ({report.state})"
                        for report in self.pending_job_reports.values()
                    ),
                )

    def _handle_launch_failure(self, edge_job: EdgeJobFetched) -> None:
        """Report a job whose process could not be started and slow down fetching more of them."""
        logger.exception("Unable to launch job: %s", edge_job.identifier)
        self.pending_job_reports[self._get_job_key(edge_job)] = JobReport(
            edge_job=edge_job, state=TaskInstanceState.FAILED, failure_details=traceback.format_exc()
        )
        self._consecutive_launch_failures += 1
        # Without a growing delay, a worker with a local fault such as a full disk fails the whole queue.
        delay_max = max(
            self.job_poll_interval,
            min(API_RETRY_WAIT_MAX, self.job_poll_interval * 2 ** min(self._consecutive_launch_failures, 20)),
        )
        self._next_job_poll_at = time.monotonic() + random.uniform(self.job_poll_interval, delay_max)
        self._wakeup.set()

    async def fetch_and_run_job(self) -> None:
        """Fetch and launch a job while retaining local ownership until its process exits."""
        logger.debug("Attempting to fetch a new job...")
        self._next_job_poll_at = time.monotonic() + self.job_poll_interval
        try:
            async with timeout(self.api_operation_timeout):
                edge_job = await jobs_fetch(
                    self.hostname,
                    self.queues,
                    self.free_concurrency,
                    self.team_name,
                    supports_task_instance_uuid=True,
                )
        except Exception as error:
            self._handle_api_error("fetch", error)
            return
        self._mark_api_recovered("fetch")
        if not edge_job:
            self._next_job_poll_at = time.monotonic() + self.job_poll_interval
            logger.debug(
                "No new job to process%s",
                f", {len(self.jobs)} still running" if self.jobs else "",
            )
            return

        logger.info("Received job: %s", edge_job.identifier)

        if self.drain or self.maintenance_mode or edge_job.concurrency_slots > self.free_concurrency:
            # The fetch already committed the claim; a QUEUED report releases it to any worker.
            self.pending_job_reports[self._get_job_key(edge_job)] = JobReport(
                edge_job=edge_job, state=TaskInstanceState.QUEUED
            )
            logger.warning(
                "Returning claimed job to the queue because the worker stopped accepting jobs: %s",
                edge_job.identifier,
            )
            return

        workload: ExecuteTypeBody = edge_job.command
        try:
            log_path = getattr(workload, "log_path", None) or f"{edge_job.dag_id}/{edge_job.task_id}.log"
            logfile = Path(self.base_log_folder, log_path)
            job = self._launch_job(edge_job, workload, logfile)
        except Exception:
            self._handle_launch_failure(edge_job)
            return
        self._consecutive_launch_failures = 0
        self.jobs.append(job)
        self._next_job_poll_at = 0.0
        self.pending_job_reports[self._get_job_key(edge_job)] = JobReport(
            edge_job=edge_job, state=TaskInstanceState.RUNNING, job=job
        )
        self._wakeup.set()

    async def heartbeat(self, new_maintenance_comments: str | None = None) -> bool:
        """Report liveness state of worker to central site with stats."""
        worker_state_changed: bool = False
        try:
            async with timeout(self.api_operation_timeout):
                sysinfo = await self._get_sysinfo()
                state = self._get_state()
                worker_info = await worker_set_state(
                    self.hostname,
                    state,
                    len(self.jobs),
                    self.queues,
                    sysinfo,
                    new_maintenance_comments or self.maintenance_comments,
                    team_name=self.team_name,
                )
            self._mark_api_recovered("heartbeat")
            self.versions_match = worker_info.versions_match
            self.queues = worker_info.queues
            if worker_info.concurrency is not None and worker_info.concurrency != self.concurrency:
                logger.info(
                    "Concurrency updated from %d to %d by remote request.",
                    self.concurrency,
                    worker_info.concurrency,
                )
                self.concurrency = worker_info.concurrency
            if worker_info.state == EdgeWorkerState.MAINTENANCE_REQUEST:
                logger.info("Maintenance mode requested!")
                self.maintenance_mode = True
            elif (
                worker_info.state in [EdgeWorkerState.IDLE, EdgeWorkerState.RUNNING] and self.maintenance_mode
            ):
                logger.info("Exit Maintenance mode requested!")
                self.maintenance_mode = False
            if self.maintenance_mode:
                self.maintenance_comments = worker_info.maintenance_comments
            else:
                self.maintenance_comments = None
            if worker_info.state == EdgeWorkerState.SHUTDOWN_REQUEST and self._start_draining():
                logger.info("Shutdown requested!")

            # The server repeats a shutdown or maintenance request for as long as a draining worker has jobs, so
            # comparing with the returned state would request heartbeats back to back.
            worker_state_changed = self._get_state() != state
        except EdgeWorkerVersionException:
            logger.info("Version mismatch of Edge worker and Core. Shutting down worker.")
            self._start_draining()
        except Exception as error:
            self._handle_api_error("heartbeat", error)
        return worker_state_changed

    async def interruptible_sleep(self):
        """Keep local monitoring and deadlines responsive independently of the acquisition interval."""
        with suppress(TimeoutError):
            async with timeout(0.1):
                await self._wakeup.wait()
