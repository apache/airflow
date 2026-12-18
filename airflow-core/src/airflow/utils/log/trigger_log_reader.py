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
"""Read a trigger's log lines, whatever its kind, live from its triggerer, from remote logging and locally."""

from __future__ import annotations

import datetime
import functools
import hashlib
import heapq
import inspect
import itertools
import json
import os
import threading
import time
from collections import deque
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import not_, or_, select

from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.jobs.job import Job
from airflow.logging_config import get_remote_task_log
from airflow.models.trigger import TriggerKind
from airflow.utils.log.file_task_handler import (
    DEFAULT_SORT_DATETIME,
    FileTaskHandler,
    LogType,
    StructuredLogMessage,
    _get_compatible_log_stream,
    fetch_logs_from_service,
    get_log_server_url,
    log_stream_to_parsed_log_stream,
)
from airflow.utils.log.path_log_reader import read_local_logs, validate_log_path_component
from airflow.utils.log.task_log_address import prepare_task_log_contexts, render_task_log_filename
from airflow.utils.log.trigger_log import (
    TRIGGERER_JOB_ID_KEY,
    get_callback_trigger_log_relative_path,
    get_trigger_log_dir,
    get_trigger_log_held_path,
    get_trigger_log_relative_path,
    get_trigger_log_rotated_path,
    list_trigger_log_files,
    parse_trigger_log_dir_id,
)
from airflow.utils.session import create_session

if TYPE_CHECKING:
    from collections.abc import Generator, Iterable, Sequence

    from requests import Response
    from sqlalchemy.orm import Session

    from airflow._shared.logging.remote import RawLogStream
    from airflow.models.trigger import Trigger

# Bytes asked of a log server per line; a tail with fewer whole lines is asked again, GROWTH times larger.
LIVE_TAIL_BYTES_PER_LINE = 2048
LIVE_TAIL_GROWTH = 8
LIVE_TAIL_MAX_BYTES = 64 * 1024 * 1024
# Most bytes of log lines one request keeps; past it, older files and triggerer jobs are not read.
READ_MAX_BYTES = 64 * 1024 * 1024
_REMOTE_READ_FAILED = "Could not read remote logs"
# How a store that does not raise answers a file it could not read (S3).
_STORE_COULD_NOT_READ = "Could not read logs from "
# How Azure Blob Storage, which does not raise either, says in its sources that a listing or a blob failed.
_STORE_COULD_NOT_LIST = "could not list blobs"
_STORE_BLOB_NOT_READ = "Unable to read remote blob"
# How OSS, HDFS and CloudWatch say in their sources that a listing failed before they read by exact name.
_HANDLER_COULD_NOT_LIST = "Could not list "
_REMOTE_NOT_READ_AFTER_FAILURE = (
    "Remote logs of older triggerer jobs were not read: the remote log store failed."
)
# Most remote files one request asks for after the store could not read them: each can cost its retries, seconds.
READ_MAX_UNREADABLE_FILES = 3
_REMOTE_NOT_READ_AFTER_NOTICE = (
    f"Older remote log files were not read: the remote log store could not read {READ_MAX_UNREADABLE_FILES}."
)
_TRIGGERER_NOT_READ = "Older files of a triggerer were not read once the store could not read a newer one."
_LAST_TRIGGERER_NO_LOGS_PREFIX = "No logs found in remote storage for the last triggerer"
_NOT_READ_PAST_CAP = f"Older lines were not shown: a request keeps at most {READ_MAX_BYTES // 2**20} MiB."
# A triggerer late to heartbeat (stalled or gone) is read live, briefly, up to this many health check
# thresholds late: 5 min by default, about when the Helm chart's liveness probe restarts a stalled one.
LATE_OWNER_READ_THRESHOLDS = 10
LATE_OWNER_TIMEOUT = 2
# Most reads of one late triggerer at once per API server process: one that does not answer holds each for the
# timeout, and the rest are answered at once, without its live lines.
LATE_OWNER_MAX_READS = 4
_late_owner_reads: dict[str, threading.BoundedSemaphore] = {}
# Most triggerer jobs looked at for a watcher: each costs a remote read, and every triggerer start is a job.
READ_MAX_JOBS = 50
# Recent lines remembered to drop copies read from another source.
_SEEN_MAX = 10_000
# While set, where each live file read ends (just past its last whole line), and a mark of the line before.
_live_ends: ContextVar[dict[str, tuple[int, list]] | None] = ContextVar("_live_ends", default=None)
# Most bytes before a cursor's offset it checks are still there: a rotation replaces the file.
_MARK_MAX_BYTES = 4096
# Longest one live read, and all remote reads of one request, take past each socket read's own timeout: a log
# server or store that keeps sending, slowly or without end, can't hold a request longer.
LIVE_READ_MAX_SECONDS = 30
REMOTE_READ_MAX_SECONDS = 30
# A cursor read of more lines than this is a big one, and only one runs at once per API server process: parsing
# them takes seconds of CPU that every other request of the process waits for.
CURSOR_BIG_READ_BYTES = 16 * 1024 * 1024
_big_cursor_read = threading.Lock()
# While a read runs: its database session, and when its remote reads stop.
_reading: ContextVar[tuple[Session | None, float] | None] = ContextVar("_reading", default=None)
# While set, the files read live of late triggerers that lost the trigger: [path, hostname, read until], and
# the job's id when its host did not answer.
_lost_files: ContextVar[list[list] | None] = ContextVar("_lost_files", default=None)


class TriggerLogsBusyError(Exception):
    """A read refused for now, as a read as big already runs: asked again, it reads the same lines."""


def _mark(before: bytes) -> list:
    """Return how a cursor recognizes its file: the length and a digest of the line just before its offset."""
    line = before[before.rfind(b"\n", 0, len(before) - 1) + 1 :][-_MARK_MAX_BYTES:]
    return [len(line), hashlib.sha256(line).hexdigest()[:16]] if line else [0, ""]


def _recorded_task_instance(trigger: Trigger, *, session: Session) -> Any:
    """Return the task instance a finished trigger recorded, as it no longer points at the trigger."""
    ti_id = (trigger.used_by_ref or {}).get("ti_id")
    if not isinstance(ti_id, str):
        return None
    from airflow.models.taskinstance import TaskInstance

    try:
        return session.get(TaskInstance, UUID(ti_id))
    except ValueError:
        return None


def _recorded_callback(trigger: Trigger, *, session: Session) -> Any:
    """Return the callback a finished trigger recorded, as it no longer points at the trigger."""
    callback_id = (trigger.used_by_ref or {}).get("callback_id")
    if not isinstance(callback_id, str):
        return None
    from airflow.models.callback import Callback

    try:
        return session.get(Callback, UUID(callback_id))
    except ValueError:
        return None


def read_trigger_logs(trigger: Trigger, *, tail_lines: int, session: Session) -> list[StructuredLogMessage]:
    """
    Return the last ``tail_lines`` lines a trigger logged, read live, from remote logging and from local disk.

    A task's trigger logs to ``<try log>.trigger.<triggerer job id>.log``, a callback's to the callback's log,
    and an asset watcher to its own files. Needs ``triggerer_job`` and the owner loaded.
    """
    job = trigger.triggerer_job
    stale = not trigger.is_owner_alive()
    owner = (job.id, job.hostname) if job is not None and (not stale or _is_a_little_late(job)) else None
    lost = _get_other_late_jobs(trigger, session=session)
    kind = trigger.kind
    if (
        kind == TriggerKind.TASK
        and (ti := trigger.task_instance or _recorded_task_instance(trigger, session=session)) is not None
    ):
        context = prepare_task_log_contexts([ti], session=session)[ti.id]
        try_log = render_task_log_filename(ti, ti.try_number, context=context)
        prefix = f"{FileTaskHandler.add_triggerer_suffix(try_log)}."
        live = FileTaskHandler.add_triggerer_suffix(try_log, job_id=owner[0]) if owner else None
        if _is_remote_handler_streaming() and (
            job_ids := _get_triggerer_job_ids(trigger, session=session, limit=READ_MAX_JOBS)
        ):
            return _read_task_trigger_streams(
                str(ti.id),
                try_log,
                prefix,
                job_ids,
                live=live,
                owner=owner,
                live_late=stale,
                lost=lost,
                tail_lines=tail_lines,
                session=session,
            )
        return _read_tail(
            stored=prefix,
            local=[prefix],
            live=live,
            owner=owner,
            live_late=stale,
            tail_lines=tail_lines,
            lost=[
                (FileTaskHandler.add_triggerer_suffix(try_log, job_id=job_id), job_id, late)
                for job_id, late in lost.items()
            ],
        )
    if (
        kind == TriggerKind.CALLBACK
        and (callback := trigger.callback or _recorded_callback(trigger, session=session)) is not None
    ):
        path = get_callback_trigger_log_relative_path(callback)
        try:
            for component in path.split("/"):
                validate_log_path_component(component)
        except ValueError:
            return [StructuredLogMessage(event=f"Not reading a log outside the log folder: {path}")]
        return _read_tail(
            stored=path,
            local=[path],
            live=path,
            owner=owner,
            live_late=stale,
            tail_lines=tail_lines,
            lost=[(path, job_id, late) for job_id, late in lost.items()],
        )
    return _read_watcher_tail(trigger, owner=owner, lost=lost, tail_lines=tail_lines, session=session)


def read_trigger_logs_with_cursor(
    trigger: Trigger, *, tail_lines: int, session: Session
) -> tuple[list[StructuredLogMessage], dict | None]:
    """
    Return what ``read_trigger_logs`` does, and a cursor to read only the lines its triggerer logs next.

    There is no cursor without a live triggerer to ask, nor when its file could not be read. To hold no
    database connection while a log server or store answers, it commits the session before each such read,
    unless the session has changes not flushed yet when called; changes already flushed are committed.
    """
    ends: dict[str, tuple[int, list]] = {}
    lost: list[list] = []
    reset = _live_ends.set(ends)
    reset_lost = _lost_files.set(lost)
    reset_read = _reading.set((_releasable(session), time.monotonic() + REMOTE_READ_MAX_SECONDS))
    try:
        lines = read_trigger_logs(trigger, tail_lines=tail_lines, session=session)
    finally:
        _live_ends.reset(reset)
        _lost_files.reset(reset_lost)
        _reading.reset(reset_read)
    job = trigger.triggerer_job
    if not ends or job is None or not job.hostname or not trigger.is_owner_alive():
        return lines, None
    path = _get_live_path(trigger, job.id, session=session)
    if path is None or path not in ends:
        return lines, None
    offset, mark = ends[path]
    cursor = {"trigger_id": trigger.id, "job_id": job.id, "path": path, "offset": offset, "mark": mark}
    return lines, {**cursor, "lost": lost} if lost else cursor


def read_trigger_logs_since(
    trigger: Trigger, cursor: dict, *, session: Session | None = None
) -> tuple[list[StructuredLogMessage], dict] | None:
    """
    Return the lines the trigger's triggerer logged since ``cursor``, and the cursor to read on from.

    Only the live file is read, never remote logging. None when the lines can't be read this way: the trigger
    moved to another triggerer, its file shrank as when it was rotated or uploaded, the read failed, or a late
    triggerer that lost the trigger uploaded the lines a full read showed live or could not read. Raises
    ``TriggerLogsBusyError`` for more than ``CURSOR_BIG_READ_BYTES`` while another such read runs. Commits the
    session before the read, as ``read_trigger_logs_with_cursor`` does.
    """
    releasable = _releasable(session)
    job = trigger.triggerer_job
    if cursor.get("trigger_id") != trigger.id or job is None or job.id != cursor["job_id"]:
        return None
    if not job.hostname or not trigger.is_owner_alive():
        return None
    path, offset = cursor["path"], cursor["offset"]
    # The line before the offset is read again: if it is not the same, the file was replaced, as by a rotation.
    marked, digest = cursor.get("mark") or [0, ""]
    lost = cursor.get("lost") or []
    unread = [entry[3] for entry in lost if len(entry) > 3]
    back = _get_jobs_no_longer_late(unread, session=session) if unread else set()
    _release_connection(releasable)
    for lost_path, hostname, until, *job_id in lost:
        if job_id and job_id[0] not in back and time.time() <= until:
            # Its host did not answer: not asked again until its triggerer heartbeats again or stops.
            continue
        # A full read shows their lines from the store once they left its host, and stops reading it when too late.
        if time.time() > until or not _has_lines_on(
            lost_path, hostname, watcher=trigger.kind == TriggerKind.ASSET_WATCHER
        ):
            return None
    big = False
    try:
        response = fetch_logs_from_service(
            get_log_server_url(job.hostname, path, LogType.TRIGGER),
            path,
            headers={"Range": f"bytes={offset - marked}-{offset + READ_MAX_BYTES - 1}"},
        )
        size = response.headers.get("content-range", "").rpartition("/")[2]
        if response.status_code == 206 and size.isdigit() and int(size) - offset > READ_MAX_BYTES:
            # More was logged since than a request keeps: a full read reads only the tail.
            response.close()
            return None
        if response.status_code == 206 and size.isdigit() and int(size) - offset > CURSOR_BIG_READ_BYTES:
            if not _big_cursor_read.acquire(blocking=False):
                response.close()
                raise TriggerLogsBusyError
            big = True
        data = _read_body(response, marked + READ_MAX_BYTES) if response.status_code == 206 else b""
    except TriggerLogsBusyError:
        raise
    except Exception:
        if big:
            _big_cursor_read.release()
        return None
    try:
        if response.status_code == 404 and offset == 0:
            # The trigger has not logged on this triggerer yet.
            return [], cursor
        if response.status_code == 416:
            # Nothing past the offset: no new line if the file is as long as read before, else it was replaced.
            return ([], cursor) if size == str(offset) and not marked else None
        if response.status_code != 206:
            return None
        if marked:
            if _mark(data[:marked]) != [marked, digest]:
                return None
            data = data[marked:]
        # A line still being written is read next time, whole.
        whole = data[: data.rfind(b"\n") + 1]
        lines = list(_merge_lines([whole.decode(errors="replace").split("\n")[:-1]]))
        if not whole:
            return lines, cursor
        return lines, {**cursor, "offset": offset + len(whole), "mark": _mark(whole)}
    finally:
        if big:
            _big_cursor_read.release()


def _get_live_path(trigger: Trigger, job_id: int, *, session: Session) -> str | None:
    """Return the file the trigger writes on triggerer job ``job_id``, as ``read_trigger_logs`` names it."""
    if trigger.kind == TriggerKind.TASK and (ti := trigger.task_instance) is not None:
        context = prepare_task_log_contexts([ti], session=session)[ti.id]
        try_log = render_task_log_filename(ti, ti.try_number, context=context)
        return FileTaskHandler.add_triggerer_suffix(try_log, job_id=job_id)
    if trigger.kind == TriggerKind.CALLBACK and (callback := trigger.callback) is not None:
        return get_callback_trigger_log_relative_path(callback)
    if trigger.kind == TriggerKind.ASSET_WATCHER:
        return get_trigger_log_relative_path(trigger.id, job_id)
    return None


def _read_tail(
    *, tail_lines: int, lost: Sequence[tuple[str, int, tuple[str, float]]] = (), **read: Any
) -> list[StructuredLogMessage]:
    sources, lines, size = _read_sources(tail_lines=tail_lines, max_bytes=READ_MAX_BYTES, **read)
    for path, job_id, (hostname, until) in lost:
        lost_sources, lost_lines, lost_size = _read_lost(
            until,
            stored=path,
            local=[],
            live=path,
            owner=(job_id, hostname),
            remote=False,
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES,
        )
        sources.extend(lost_sources)
        lines.extend(lost_lines)
        size += lost_size
    if size > READ_MAX_BYTES:
        sources.append(_NOT_READ_PAST_CAP)
    return _build_tail(sources, lines, tail_lines=tail_lines)


def _read_task_trigger_streams(
    ti_id: str,
    try_log: str,
    prefix: str,
    job_ids: list[int],
    *,
    live: str | None,
    owner: tuple[int, str | None] | None,
    live_late: bool,
    lost: dict[int, tuple[str, float]],
    tail_lines: int,
    session: Session,
) -> list[StructuredLogMessage]:
    """Read a task trigger's remote streams by name: a streaming handler keeps one per triggerer job."""

    def read_job(job_id: int, read: int, unreadable: int) -> tuple[list[str], list[list[str]], int]:
        job_sources, job_lines, job_size = _read_sources(
            stored=FileTaskHandler.add_triggerer_suffix(try_log, job_id=job_id),
            local=[],
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES - read,
            unreadable_left=READ_MAX_UNREADABLE_FILES - unreadable,
        )
        # A job that never ran the trigger answers with a notice, not a line of the try.
        return job_sources, [s for s in job_lines if next(_filter_lines(s, "ti_id", ti_id), None)], job_size

    # The owner's stream is read first, before its live file, as a cursor starts where the live read ends.
    first = {owner[0]: read_job(owner[0], 0, 0)} if owner and owner[0] in job_ids else {}
    sources, lines, size = _read_sources(
        stored=prefix,
        local=[prefix],
        live=live,
        owner=owner,
        live_late=live_late,
        tail_lines=tail_lines,
        max_bytes=READ_MAX_BYTES - sum(job_size for _, _, job_size in first.values()),
        remote=False,
    )
    found = unreadable = 0
    ends: dict[int, datetime.datetime] | None = None
    for job_id in [*first, *(job_id for job_id in job_ids if job_id not in first)]:
        if size >= READ_MAX_BYTES:
            break
        if found >= tail_lines:
            # The trigger can be back on a triggerer that ran it before: read on while a job wrote after them.
            if ends is None:
                ends = _get_triggerer_job_ends(job_ids, session=session)
            if _has_ended_before_tail(ends.get(job_id), lines, tail_lines=tail_lines):
                break
        job_sources, job_lines, job_size = first.get(job_id) or read_job(job_id, size, unreadable)
        unreadable += _count_unreadable(job_sources)
        failed = _stop_remote_reads(job_sources, unreadable)
        if job_lines or any(map(_is_unread, job_sources)):
            sources.extend(job_sources)
        lines.extend(job_lines)
        found += sum(map(len, job_lines))
        size += job_size
        if failed:
            break
    # A late triggerer that lost the trigger to another keeps its lines on its host until it is back and
    # uploads them: read its file live, and keep it for a cursor to ask a full read once it is uploaded.
    for job_id, (hostname, until) in lost.items():
        if size >= READ_MAX_BYTES:
            break
        path = FileTaskHandler.add_triggerer_suffix(try_log, job_id=job_id)
        lost_sources, lost_lines, lost_size = _read_lost(
            until,
            stored=path,
            local=[],
            live=path,
            owner=(job_id, hostname),
            remote=False,
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES - size,
        )
        sources.extend(source for source in lost_sources if _is_unread(source))
        lines.extend(line for line in lost_lines if next(_filter_lines(line, "ti_id", ti_id), None))
        size += lost_size
    if size > READ_MAX_BYTES:
        sources.append(_NOT_READ_PAST_CAP)
    return _build_tail(sources, lines, tail_lines=tail_lines)


def _read_watcher_tail(
    trigger: Trigger,
    *,
    owner: tuple[int, str | None] | None,
    lost: dict[int, tuple[str, float]],
    tail_lines: int,
    session: Session,
) -> list[StructuredLogMessage]:
    """
    Read an asset watcher's files newest triggerer first, and stop once enough lines are read.

    With no triggerer known, as after ``airflow db clean``, the trigger's whole directory is read. A triggerer
    without a ``Job`` names its directory by an id no ``Job`` row has: those local files are always read, and
    the whole directory remotely while no live ``Job`` holds the trigger.
    """
    base = Path(os.path.realpath(conf.get("logging", "base_log_folder")))
    local_by_job: dict[int, list[str]] = {}
    jobless: list[str] = []
    for job_dir in sorted(base.glob(f"{get_trigger_log_dir(trigger.id)}/{TRIGGERER_JOB_ID_KEY}=*")):
        files = [
            path.relative_to(base).as_posix() for path in list_trigger_log_files(job_dir) if path.is_file()
        ]
        if (job_id := parse_trigger_log_dir_id(TRIGGERER_JOB_ID_KEY, job_dir.name)) is None:
            jobless.extend(files)
        elif files:
            local_by_job.setdefault(job_id, []).extend(files)
    recent = _get_triggerer_job_ids(trigger, session=session, limit=READ_MAX_JOBS + 1)
    newest, more_jobs = recent[:READ_MAX_JOBS], len(recent) > READ_MAX_JOBS
    local_only = sorted(local_by_job.keys() - set(newest), reverse=True)
    # Jobs with files here and no recent row, as on a log folder shared with the triggerers: at most as many again.
    local_only, not_read = local_only[:READ_MAX_JOBS], local_only[READ_MAX_JOBS:]
    stopped_owner_id = (
        trigger.triggerer_job.id if owner is None and trigger.triggerer_job is not None else None
    )
    last_job_id = owner[0] if owner else stopped_owner_id
    # The owner (or last stopped job) first, then the last to heartbeat: a watcher moves to an older job when a newer one stops.
    job_ids = list(dict.fromkeys([*([last_job_id] if last_job_id is not None else []), *newest, *local_only]))
    dead_on_live_host = _get_last_dead_jobs_on_live_hosts(newest, session=session)
    if not job_ids:
        # The trailing slash keeps "trigger_id=1/" from also matching "trigger_id=10/".
        return _read_tail(stored=f"{get_trigger_log_dir(trigger.id)}/", local=jobless, tail_lines=tail_lines)
    sources: list[str] = (
        [f"Local logs of triggerer jobs {min(not_read)} to {max(not_read)} were not read."]
        if not_read
        else []
    )
    lines: list[list[str]] = []
    found = read = unreadable = 0
    remote = True
    # Apart from the walk, which goes by job: these lines can be older or newer than any job's.
    jobless_lines: list[list[str]] = []
    streaming = _is_remote_handler_streaming()
    read_jobless_remote = trigger.triggerer_id is None or stopped_owner_id is not None
    if jobless or read_jobless_remote:
        jobless_sources, jobless_lines, _ = _read_sources(
            stored=f"{get_trigger_log_dir(trigger.id)}/",
            local=jobless,
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES,
            remote=read_jobless_remote,
            jobless_only=True,
        )
        unreadable = _count_unreadable(jobless_sources)
        # A streaming handler reads the jobs' streams by name, which a failed listing doesn't stop.
        if not streaming and _stop_remote_reads(jobless_sources, unreadable):
            remote = False
        if any(jobless_lines) or not remote or any(map(_is_unread, jobless_sources)):
            sources.extend(jobless_sources)
    ends: dict[int, datetime.datetime] | None = None
    for job_id in job_ids:
        if read >= READ_MAX_BYTES:
            sources.append(_NOT_READ_PAST_CAP)
            break
        if found >= tail_lines:
            # A watcher can be back on a triggerer that ran it before: read on while a job wrote after them.
            if ends is None:
                ends = _get_triggerer_job_ends(job_ids, session=session)
            if _has_ended_before_tail(ends.get(job_id), lines, tail_lines=tail_lines):
                rest = job_ids[job_ids.index(job_id) :]
                jobs = f"job {job_id}" if len(rest) == 1 else f"jobs {min(rest)} to {max(rest)}"
                sources.append(f"Older logs, of triggerer {jobs}, were not read.")
                break
        is_owner = owner is not None and owner[0] == job_id
        if is_owner:
            live_on = owner
        elif job_id in lost:
            live_on = (job_id, lost[job_id][0])
        else:
            live_on = (job_id, dead_on_live_host[job_id]) if job_id in dead_on_live_host else None
        live = get_trigger_log_relative_path(trigger.id, job_id) if live_on else None
        read_job = functools.partial(_read_lost, lost[job_id][1]) if job_id in lost else _read_sources
        job_sources, job_lines, size = read_job(
            # A streaming handler keeps one stream per job, named after the live file: read it by name.
            stored=get_trigger_log_relative_path(trigger.id, job_id)
            if streaming
            else f"{get_trigger_log_dir(trigger.id, job_id)}/",
            local=local_by_job.get(job_id, []),
            live=live,
            owner=live_on,
            live_missing_ok=not is_owner,
            live_late=is_owner and not trigger.is_owner_alive(),
            # Up to tail_lines from each: jobs are not read in time order.
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES - read,
            remote=remote,
            trigger_id=trigger.id,
            unreadable_left=READ_MAX_UNREADABLE_FILES - unreadable,
        )
        unreadable += _count_unreadable(job_sources)
        # Each attempt can take minutes: don't ask an unreachable store again for every older job.
        if remote and _stop_remote_reads(job_sources, unreadable):
            remote = False
        if is_owner or any(job_lines) or any(map(_is_unread, job_sources)):
            sources.extend(job_sources)
        elif job_id == stopped_owner_id and remote and get_remote_task_log() is not None:
            sources.append(f"{_LAST_TRIGGERER_NO_LOGS_PREFIX} (job {job_id}).")
        lines.extend(job_lines)
        found += sum(1 for _ in _merge_lines(job_lines))
        read += size
    else:
        if read > READ_MAX_BYTES:
            sources.append(_NOT_READ_PAST_CAP)
        elif more_jobs:
            sources.append(
                f"Logs of triggerer jobs before {min(recent[:READ_MAX_JOBS])} were not looked for."
            )
    return _build_tail(sources, [*jobless_lines, *lines], tail_lines=tail_lines)


def _read_lost(until: float, **read: Any) -> tuple[list[str], list[list[str]], int]:
    """
    Read a late triggerer that lost the trigger to another as ``_read_sources`` reads a late owner.

    Its lines are on its host until it is back and uploads them. While ``_lost_files`` is set, its file is
    named there if it has lines, or with its job if its host did not answer, for a cursor to ask a full read
    once they are in the store.
    """
    ends: dict[str, tuple[int, list]] = {}
    # Not where a cursor reads on, though a callback's file has the same name on every triggerer.
    reset = _live_ends.set(ends)
    try:
        found = _read_sources(**{**read, "live_late": True})
    finally:
        _live_ends.reset(reset)
    if (files := _lost_files.get()) is not None:
        job_id, hostname = read["owner"]
        if read["live"] not in ends:
            files.append([read["live"], hostname, until, job_id])
        elif any(offset for offset, _ in ends.values()):
            files.append([read["live"], hostname, until])
    return found


def _has_lines_on(path: str, hostname: str, *, watcher: bool) -> bool:
    """Whether a late triggerer that lost the trigger still has lines of it, as it has not uploaded them yet."""
    paths = [path]
    if watcher:
        paths += [get_trigger_log_held_path(path), get_trigger_log_rotated_path(path)]
    return any(
        _read_late_live_tail_lines(one, hostname, tail_lines=1, missing_ok=True, timeout=LATE_OWNER_TIMEOUT)[
            0
        ]
        for one in paths
    )


def _is_a_little_late(job: Job) -> bool:
    late_for = conf.getfloat("triggerer", "triggerer_health_check_threshold") * LATE_OWNER_READ_THRESHOLDS
    since = timezone.utcnow() - datetime.timedelta(seconds=late_for)
    return job.end_date is None and job.latest_heartbeat is not None and job.latest_heartbeat > since


def _get_triggerer_job_ids(trigger: Trigger, *, session: Session, limit: int | None = None) -> list[int]:
    """Return the triggerer jobs that ran while the trigger existed, the last to heartbeat first."""
    return list(
        session.scalars(
            select(Job.id)
            .where(Job.job_type == "TriggererJob", Job.latest_heartbeat >= trigger.created_date)
            .order_by(Job.latest_heartbeat.desc(), Job.id.desc())
            .limit(limit)
        )
    )


def _get_other_late_jobs(trigger: Trigger, *, session: Session) -> dict[int, tuple[str, float]]:
    """
    Return the triggerer jobs, but the trigger's, that ran since it was created and are late to heartbeat.

    A triggerer that stalls loses its triggers to another, and the lines it logged stay on its host until it is
    back and uploads them. Each is returned with its host and until when it is read live, as a late owner is.
    Stopped jobs are not: they uploaded at their stop.
    """
    late_for = datetime.timedelta(
        seconds=conf.getfloat("triggerer", "triggerer_health_check_threshold") * LATE_OWNER_READ_THRESHOLDS
    )
    rows = session.execute(
        select(Job.id, Job.hostname, Job.latest_heartbeat).where(
            Job.job_type == "TriggererJob",
            Job.end_date.is_(None),
            Job.hostname.is_not(None),
            Job.latest_heartbeat >= trigger.created_date,
            Job.latest_heartbeat > timezone.utcnow() - late_for,
            not_(Job.is_alive_clause(["TriggererJob"])),
            *([Job.id != trigger.triggerer_id] if trigger.triggerer_id is not None else []),
        )
    )
    return {job_id: (hostname, (heartbeat + late_for).timestamp()) for job_id, hostname, heartbeat in rows}


def _get_jobs_no_longer_late(job_ids: list[int], *, session: Session | None) -> set[int]:
    """Return those of these triggerer jobs that heartbeat again or stopped."""
    query = select(Job.id).where(
        Job.id.in_(job_ids), or_(Job.end_date.is_not(None), Job.is_alive_clause(["TriggererJob"]))
    )
    if session is not None:
        return set(session.scalars(query))
    with create_session() as own:
        return set(own.scalars(query))


def _get_last_dead_jobs_on_live_hosts(job_ids: list[int], *, session: Session) -> dict[int, str]:
    """
    Return the last of these triggerer jobs to stop on each host a live triggerer runs on, with that host.

    A triggerer restarted in place uploads the killed job's files a health check threshold after it starts;
    until then its log server serves them.
    """
    if not job_ids:
        return {}
    alive = Job.is_alive_clause(["TriggererJob"])
    rows = session.execute(
        select(Job.id, Job.hostname)
        .where(
            Job.id.in_(job_ids),
            not_(alive),
            Job.hostname.in_(select(Job.hostname).where(Job.job_type == "TriggererJob", alive)),
        )
        .order_by(Job.latest_heartbeat.desc(), Job.id.desc())
    )
    last: dict[str, int] = {}
    for job_id, hostname in rows:
        if hostname is None:
            continue
        last.setdefault(hostname, job_id)
    return {job_id: hostname for hostname, job_id in last.items()}


def _get_triggerer_job_ends(job_ids: Iterable[int], *, session: Session) -> dict[int, datetime.datetime]:
    """Return when each of these triggerer jobs last wrote a line: its end, else when its heartbeat lapsed."""
    threshold = datetime.timedelta(seconds=conf.getfloat("triggerer", "triggerer_health_check_threshold"))
    ends: dict[int, datetime.datetime] = {}
    for job_id, end_date, latest_heartbeat in session.execute(
        select(Job.id, Job.end_date, Job.latest_heartbeat).where(Job.id.in_(list(job_ids)))
    ):
        if end_date is not None:
            ends[job_id] = end_date
        elif latest_heartbeat is not None:
            ends[job_id] = latest_heartbeat + threshold
    return ends


def _has_ended_before_tail(
    ended: datetime.datetime | None, lines: list[list[str]], *, tail_lines: int
) -> bool:
    """Return whether ``tail_lines`` lines are kept and a job that ended at ``ended`` wrote none of them."""
    tail = deque(_merge_lines(lines), maxlen=tail_lines)
    if len(tail) < tail_lines:
        return False
    oldest = tail[0].timestamp
    return oldest is None or ended is None or ended < oldest


def _read_sources(
    *,
    stored: str,
    local: list[str],
    live: str | None = None,
    owner: tuple[int, str | None] | None = None,
    tail_lines: int,
    max_bytes: int,
    remote: bool = True,
    trigger_id: int | None = None,
    live_missing_ok: bool = False,
    live_late: bool = False,
    jobless_only: bool = False,
    unreadable_left: int = READ_MAX_UNREADABLE_FILES,
) -> tuple[list[str], list[list[str]], int]:
    """
    Read every copy of a log, keeping the newest ``max_bytes`` of each; also return the bytes read.

    ``local`` paths are read with the files whose name they start. With ``trigger_id``, a watcher's files on
    one triggerer: its held and rotated files too, and the remote ones newest first until they hold enough.
    """
    sources: list[str] = []
    streams: list[Iterable[str]] = []
    # Copies, which can be the live file or stream it, are read first: a cursor starts where the live read ends.
    local_sources: list[str] = []
    local_kept: list[tuple[list[str], int]] = []
    base = os.path.realpath(conf.get("logging", "base_log_folder"))
    for relative_path in local:
        found_sources, found_streams = read_local_logs(relative_path)
        local_sources.extend(os.path.relpath(source, base) for source in found_sources)
        local_kept.extend(_keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in found_streams)
    try:
        remote_sources, remote_streams = (
            _read_remote_streams(stored, tail_lines=tail_lines) if remote else ([], [])
        )
        notices: list[str] = []
        diverted = [_divert_notices(stream, notices, unreadable_left) for stream in remote_streams]
        # Streams can be lazy: read them inside this ``try``, or their errors fail the whole request.
        if jobless_only:
            remote_sources, by_triggerer = _of_triggerers_without_a_job(remote_sources, remote_streams)
            remote_kept = []
            for files in by_triggerer:
                # Listed by id, not time: an unreadable file stops only the older files of its triggerer.
                left = min(_count_unreadable(notices) + 1, unreadable_left)
                note = _REMOTE_NOT_READ_AFTER_NOTICE if left == unreadable_left else _TRIGGERER_NOT_READ
                streams_of = [_divert_notices(stream, notices, left, note) for stream in files]
                remote_kept.append(_keep_newest_files(streams_of, tail_lines=tail_lines, max_bytes=max_bytes))
        elif trigger_id is None:
            remote_kept = [_keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in diverted]
        else:
            # A handler can answer a job it has no stream for with a notice stamped now.
            of_trigger = [_filter_lines(stream, "trigger_id", trigger_id) for stream in diverted]
            remote_kept = [_keep_newest_files(of_trigger, tail_lines=tail_lines, max_bytes=max_bytes)]
        remote_sources = [*remote_sources, *notices]
    except Exception as e:
        remote_sources, remote_kept = [f"{_REMOTE_READ_FAILED}: {e}"], []
    if live is not None and owner is not None and (hostname := owner[1]):
        timeout = LATE_OWNER_TIMEOUT if live_late else None
        read_live = _read_late_live_tail_lines if live_late else _read_live_tail_lines
        lines, source = read_live(
            live, hostname, tail_lines=tail_lines, missing_ok=live_missing_ok or live_late, timeout=timeout
        )
        if source:
            sources.append(source)
        streams.append(lines)
        found = len(lines)
        # Older lines until they are uploaded: a release held them, or the local size cap moved them aside.
        for older_path in (get_trigger_log_held_path(live), get_trigger_log_rotated_path(live)):
            # Not asked again once it could not be read.
            if trigger_id is None or found >= tail_lines or source.startswith("Could not read"):
                break
            older, older_source = read_live(
                older_path, hostname, tail_lines=tail_lines - found, missing_ok=True, timeout=timeout
            )
            if older:
                sources.append(older_source)
                streams.append(older)
                found += len(older)
    sources.extend([*remote_sources, *local_sources])
    kept = [*remote_kept, *(_keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in streams)]
    kept.extend(local_kept)
    return sources, [lines for lines, _ in kept], sum(size for _, size in kept)


def _of_triggerers_without_a_job(
    sources: list[str], streams: list[RawLogStream]
) -> tuple[list[str], list[list[RawLogStream]]]:
    """
    Keep the files of triggerers without a ``Job`` from a watcher's listing, grouped by triggerer, as listed.

    The walk reads the jobs' files: reading them here too would fetch the whole history on every request.
    """
    if len(sources) != len(streams):
        return sources, [[stream] for stream in streams]
    kept: list[str] = []
    by_triggerer: dict[str, list[RawLogStream]] = {}
    for index, (source, stream) in enumerate(zip(sources, streams)):
        _, key, rest = source.partition(f"{TRIGGERER_JOB_ID_KEY}=")
        producer = rest.split("/", 1)[0] if key else ""
        if producer and parse_trigger_log_dir_id(TRIGGERER_JOB_ID_KEY, f"{key}{producer}") is not None:
            continue
        kept.append(source)
        by_triggerer.setdefault(producer or f"/{index}", []).append(stream)
    return kept, list(by_triggerer.values())


def _divert_notices(
    lines: Iterable[str], notices: list[str], max_unreadable: int, note: str = _REMOTE_NOT_READ_AFTER_NOTICE
) -> Generator[str, None, None]:
    """
    Yield a remote file's JSON lines and move any other line to ``notices``, so the tail says what it lacks.

    A store can answer a file it could not read with such a line (S3: "Could not read logs from ...").
    Once ``max_unreadable`` files got one, later files are not fetched: each can cost seconds of retries.
    """
    if _count_unreadable(notices) >= max_unreadable:
        if note not in notices:
            notices.append(note)
        return
    read = _reading.get()
    for line in _stop_at_error(lines, notices):
        if read is not None and time.monotonic() > read[1]:
            raise TimeoutError(f"a request reads them for at most {REMOTE_READ_MAX_SECONDS} s")
        if line and not line.startswith("{"):
            notices.append(line)
        else:
            yield line


def _stop_at_error(lines: Iterable[str], notices: list[str]) -> Generator[str, None, None]:
    """Yield a remote file's lines until reading it fails: a lazy stream fails while read, losing only that file."""
    try:
        yield from lines
    except Exception as e:
        notices.append(f"{_REMOTE_READ_FAILED}: {e}")


def _is_unread(source: str) -> bool:
    """Whether a source reports unreadable or missing logs to show the user."""
    unread = source.startswith(
        (
            "Could not read",
            _STORE_COULD_NOT_LIST,
            _HANDLER_COULD_NOT_LIST,
            _STORE_BLOB_NOT_READ,
            _LAST_TRIGGERER_NO_LOGS_PREFIX,
        )
    )
    return unread and not _is_folder(source)


def _count_unreadable(sources: Iterable[str]) -> int:
    """Count the files the store answered with a notice that it could not read them."""
    return sum(
        source.startswith((_STORE_COULD_NOT_READ, _STORE_BLOB_NOT_READ)) and not _is_folder(source)
        for source in sources
    )


def _is_folder(source: str) -> bool:
    """Whether Azure Blob Storage, listing a directory one level deep, failed to read a folder as a blob."""
    prefix = f"{_STORE_BLOB_NOT_READ} '"
    name, found, _ = source.removeprefix(prefix).partition("' in container")
    return source.startswith(prefix) and bool(found) and name.endswith("/")


def _stop_remote_reads(sources: list[str], unreadable: int) -> bool:
    """Whether to stop reading remote files, as a read raised or too many were unreadable; if so, says why."""
    if any(source.startswith((_REMOTE_READ_FAILED, _STORE_COULD_NOT_LIST)) for source in sources):
        note = _REMOTE_NOT_READ_AFTER_FAILURE
    elif unreadable >= READ_MAX_UNREADABLE_FILES:
        note = _REMOTE_NOT_READ_AFTER_NOTICE
    else:
        return False
    if note not in sources:
        sources.append(note)
    return True


def _filter_lines(lines: Iterable[str], key: str, value: object) -> Generator[str, None, None]:
    """Keep the JSON lines whose ``key`` is ``value``."""
    for line in lines:
        if key not in line:
            continue
        try:
            fields = json.loads(line)
        except ValueError:
            continue
        if isinstance(fields, dict) and fields.get(key) == value:
            yield line


def _keep_newest(lines: Iterable[str], max_bytes: int, *, max_lines: int) -> tuple[list[str], int]:
    """
    Return the newest ``max_lines`` lines that fit in ``max_bytes``, and the size of all of them.

    The newest ``tail_lines`` of the merged streams are always among the newest ``tail_lines`` of each.
    """
    kept: deque[str] = deque()
    kept_size = size = 0
    for line in lines:
        if len(kept) == max_lines:
            kept_size -= len(kept.popleft()) + 1
        kept.append(line)
        kept_size += len(line) + 1
        size += len(line) + 1
        while kept_size > max_bytes and kept:
            kept_size -= len(kept.popleft()) + 1
    return list(kept), size


def _keep_newest_files(
    streams: Sequence[Iterable[str]], *, tail_lines: int, max_bytes: int
) -> tuple[list[str], int]:
    """
    Keep the newest lines of a watcher's remote files on one triggerer, given oldest first, read newest first.

    One stream: the merge orders lines of the same millisecond by their line number in their stream.
    """
    kept: list[list[str]] = []
    size = 0
    for stream in reversed(streams):
        if tail_lines <= 0 or max_bytes < size:
            break
        lines, file_size = _keep_newest(stream, max_bytes - size, max_lines=tail_lines)
        kept.append(lines)
        tail_lines, size = tail_lines - len(lines), size + file_size
    return [line for lines in reversed(kept) for line in lines], size


def _build_tail(sources: list[str], lines: list[list[str]], *, tail_lines: int) -> list[StructuredLogMessage]:
    tail = deque(_merge_lines(lines), maxlen=tail_lines)
    if not tail:
        tail.append(StructuredLogMessage(event="No logs found."))
        if not sources:
            return list(tail)
    # The UI does not show the sources: say what could not be read after the lines, where the newest would be.
    unread = [StructuredLogMessage(event=source) for source in sources if _is_unread(source)]
    return [
        StructuredLogMessage(event="::group::Log message source details", sources=sources),  # type: ignore[call-arg]
        StructuredLogMessage(event="::endgroup::"),
        *tail,
        *unread,
    ]


def _merge_lines(lines: list[list[str]]) -> Generator[StructuredLogMessage, None, None]:
    return _drop_copies(_interleave_in_time_order(*map(_iter_lines, lines)))


def _interleave_in_time_order(
    *streams: RawLogStream,
) -> Generator[tuple[int, StructuredLogMessage], None, None]:
    """
    Merge streams, each oldest first, by timestamp, then stream, then line; yield each line with its stream.

    ``_interleave_logs`` sorts only within a 5,000-line buffer: files that don't overlap come out of order.
    """

    def keyed(index: int, stream: RawLogStream):
        for timestamp, line_num, message in log_stream_to_parsed_log_stream(stream):
            yield (timestamp or DEFAULT_SORT_DATETIME, index, line_num), message

    for (_, index, _), message in heapq.merge(
        *(keyed(index, stream) for index, stream in enumerate(streams)), key=lambda record: record[0]
    ):
        yield index, message


def _is_remote_handler_streaming() -> bool:
    """
    Whether the remote log handler streams each line as it is logged, which it does when it has processors.

    Looked up without building them: that can create remote resources, and fail with the store unreachable.
    """
    processors = inspect.getattr_static(get_remote_task_log(), "processors", None)
    return isinstance(processors, (property, functools.cached_property)) or bool(processors)


def _read_remote_streams(relative_path: str, *, tail_lines: int) -> tuple[list[str], list[RawLogStream]]:
    """Read the remote logs at ``relative_path``, one stream per log, to merge by time, not key order."""
    if (remote_io := get_remote_task_log()) is None:
        return [], []
    if (read := _reading.get()) is not None:
        if time.monotonic() > read[1]:
            raise TimeoutError(f"a request reads them for at most {REMOTE_READ_MAX_SECONDS} s")
        _release_connection(read[0])
    if stream_method := getattr(remote_io, "stream", None):
        kwargs = {"tail_lines": tail_lines} if _accepts_tail_lines(stream_method) else {}
        sources, logs = stream_method(relative_path, None, **kwargs)
        return list(sources), list(logs or [])
    sources, logs = remote_io.read(relative_path, None)
    return list(sources), [_get_compatible_log_stream([log]) for log in logs or []]


def _accepts_tail_lines(method) -> bool:
    try:
        return "tail_lines" in inspect.signature(method).parameters
    except (TypeError, ValueError):
        return False


def _drop_copies(
    messages: Iterable[tuple[int, StructuredLogMessage]],
) -> Generator[StructuredLogMessage, None, None]:
    """Drop a line already read from another stream, which may have kept its time only to the millisecond."""
    seen: dict[tuple[str, int], int] = {}
    for stream, message in messages:
        if message.timestamp is None:
            yield message
            continue
        # The whole line but its time: lines that share only their text are not copies.
        fields = message.model_dump(mode="json", exclude={"timestamp"}, exclude_none=True)
        event, ms = json.dumps(fields, sort_keys=True, default=str), int(message.timestamp.timestamp() * 1000)
        if any(seen.get((event, ms + d), stream) != stream for d in (0, -1, 1)):
            continue
        seen[(event, ms)] = stream
        if len(seen) > _SEEN_MAX:
            # Lines arrive in time order, so a copy is always of a recent line.
            for key in list(itertools.islice(seen, _SEEN_MAX // 2)):
                del seen[key]
        yield message


def _read_live_tail_lines(
    relative_path: str, hostname: str, *, tail_lines: int, missing_ok: bool, timeout: float | None
) -> tuple[list[str], str]:
    """Read at least ``tail_lines`` whole lines from the end of a live file, or all of it if it has fewer."""
    max_bytes = tail_lines * LIVE_TAIL_BYTES_PER_LINE
    while True:
        lines, source, whole_file = _read_live_tail(
            relative_path, hostname, max_bytes=max_bytes, missing_ok=missing_ok, timeout=timeout
        )
        if whole_file or len(lines) >= tail_lines or max_bytes >= LIVE_TAIL_MAX_BYTES:
            return lines[-tail_lines:], source
        max_bytes = min(max_bytes * LIVE_TAIL_GROWTH, LIVE_TAIL_MAX_BYTES)


def _read_late_live_tail_lines(relative_path: str, hostname: str, **read: Any) -> tuple[list[str], str]:
    """Read a late triggerer's live file as ``_read_live_tail_lines`` does, unless it has enough reads waiting."""
    reads = _late_owner_reads.setdefault(hostname, threading.BoundedSemaphore(LATE_OWNER_MAX_READS))
    if not reads.acquire(blocking=False):
        url = get_log_server_url(hostname, relative_path, LogType.TRIGGER)
        return [], (
            f"Could not read {url}: its triggerer is late to heartbeat and has not answered "
            f"{LATE_OWNER_MAX_READS} other reads yet"
        )
    try:
        return _read_live_tail_lines(relative_path, hostname, **read)
    finally:
        reads.release()


def _read_live_tail(
    relative_path: str, hostname: str, *, max_bytes: int, missing_ok: bool, timeout: float | None
) -> tuple[list[str], str, bool]:
    """Return the lines in the last ``max_bytes`` of a live file, their source, and whether that was all."""
    url = get_log_server_url(hostname, relative_path, LogType.TRIGGER)
    if (read := _reading.get()) is not None:
        _release_connection(read[0])
    try:
        response = fetch_logs_from_service(
            url, relative_path, headers={"Range": f"bytes=-{max_bytes}"}, timeout=timeout
        )
        # The body is streamed: a log server that stops mid-body fails here.
        data = _read_body(response, max_bytes) if response.status_code in (200, 206) else b""
    except Exception as e:
        return [], f"Could not read {url}: {e}", True
    ends = _live_ends.get()
    if response.status_code in (404, 416) and ends is not None:
        # No file yet, or an empty one: what it logs next starts at its beginning.
        ends[relative_path] = (0, [0, ""])
    if response.status_code == 404 and missing_ok:
        return [], "", True
    if response.status_code == 404:
        return [], f"{url}: no file yet, the trigger has not logged on this triggerer", True
    if response.status_code == 416:
        # An empty file has no range to serve.
        return [], url, True
    if response.status_code not in (200, 206):
        return [], f"Could not read {url}: the log server answered HTTP {response.status_code}", True
    # Not str.splitlines(): it also splits at U+2028 and other characters JSON leaves unescaped in a line.
    # The last is empty or a line still being written, which is read next time, whole.
    lines = data.decode(errors="replace").split("\n")[:-1]
    content_range = response.headers.get("content-range", "")
    if ends is not None:
        size = int(content_range.rpartition("/")[2]) if content_range else len(data)
        whole = data[: data.rfind(b"\n") + 1]
        ends[relative_path] = (size - len(data) + len(whole), _mark(whole))
    whole_file = response.status_code == 200 or content_range.startswith("bytes 0-")
    if not whole_file:
        # The range starts in the middle of a line.
        lines = lines[1:]
    return lines, url, whole_file


def _read_body(response: Response, max_bytes: int) -> bytes:
    """Read a log server's answer: an error past ``max_bytes``, or ``LIVE_READ_MAX_SECONDS`` after it started."""
    deadline = time.monotonic() + LIVE_READ_MAX_SECONDS
    chunks: list[bytes] = []
    size = 0
    try:
        for chunk in response.iter_content(chunk_size=1024 * 1024):
            chunks.append(chunk)
            size += len(chunk)
            if size > max_bytes:
                raise ValueError(f"the log server answered more than the {max_bytes} bytes asked")
            if time.monotonic() > deadline:
                raise TimeoutError(f"the log server took more than {LIVE_READ_MAX_SECONDS} s to answer")
    finally:
        response.close()
    return b"".join(chunks)


def _releasable(session: Session | None) -> Session | None:
    """Return ``session`` unless it has changes not flushed yet, which committing it would write."""
    return None if session is None or session.new or session.dirty or session.deleted else session


def _release_connection(session: Session | None) -> None:
    """End a read's transaction, which only reads: a log server or store can take seconds, with no connection held."""
    if session is not None and session.in_transaction():
        session.commit()


def _iter_lines(lines: list[str]) -> RawLogStream:
    yield from lines
