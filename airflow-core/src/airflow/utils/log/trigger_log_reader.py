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
from collections.abc import Iterable as IterableABC
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any
from uuid import UUID

from sqlalchemy import func, not_, select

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
# Fallback notice kept in sources when a streaming handler lacks listing permission and reads by job name.
_REMOTE_LIST_FALLBACK_PREFIX = "Could not list remote logs: "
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
# Most triggerer jobs whose remote files or streams are read for one trigger.
READ_MAX_JOBS = 50
_EPOCH = datetime.datetime.min.replace(tzinfo=datetime.UTC)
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
    kind = trigger.kind
    if (
        kind == TriggerKind.TASK
        and (ti := trigger.task_instance or _recorded_task_instance(trigger, session=session)) is not None
    ):
        context = prepare_task_log_contexts([ti], session=session)[ti.id]
        try_log = render_task_log_filename(ti, ti.try_number, context=context)
        prefix = f"{FileTaskHandler.add_triggerer_suffix(try_log)}."
        live = FileTaskHandler.add_triggerer_suffix(try_log, job_id=owner[0]) if owner else None
        if _is_remote_handler_streaming():
            return _read_task_trigger_streams(
                trigger,
                str(ti.id),
                try_log,
                prefix,
                live=live,
                owner=owner,
                live_late=stale,
                tail_lines=tail_lines,
                session=session,
            )
        return _read_tail(
            stored=prefix, local=[prefix], live=live, owner=owner, live_late=stale, tail_lines=tail_lines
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
            stored=path, local=[path], live=path, owner=owner, live_late=stale, tail_lines=tail_lines
        )
    return _read_watcher_tail(trigger, owner=owner, tail_lines=tail_lines, session=session)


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
    reset = _live_ends.set(ends)
    reset_read = _reading.set((_releasable(session), time.monotonic() + REMOTE_READ_MAX_SECONDS))
    try:
        lines = read_trigger_logs(trigger, tail_lines=tail_lines, session=session)
    finally:
        _live_ends.reset(reset)
        _reading.reset(reset_read)
    job = trigger.triggerer_job
    if not ends or job is None or not job.hostname or not trigger.is_owner_alive():
        return lines, None
    path = _get_live_path(trigger, job.id, session=session)
    if path is None or path not in ends:
        return lines, None
    offset, mark = ends[path]
    return lines, {"trigger_id": trigger.id, "job_id": job.id, "path": path, "offset": offset, "mark": mark}


def read_trigger_logs_since(
    trigger: Trigger, cursor: dict, *, session: Session | None = None
) -> tuple[list[StructuredLogMessage], dict] | None:
    """
    Return the lines the trigger's triggerer logged since ``cursor``, and the cursor to read on from.

    Only the live file is read, never remote logging. None when the lines can't be read this way: the trigger
    moved to another triggerer, its file shrank as when it was rotated or uploaded, or the read failed. Raises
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
    _release_connection(releasable)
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


def _read_tail(*, tail_lines: int, **read: Any) -> list[StructuredLogMessage]:
    sources, lines, size = _read_sources(tail_lines=tail_lines, max_bytes=READ_MAX_BYTES, **read)
    if size > READ_MAX_BYTES:
        sources.append(_NOT_READ_PAST_CAP)
    return _build_tail(sources, lines, tail_lines=tail_lines)


def _format_job_range(job_ids: Sequence[int]) -> str:
    return f"job {job_ids[0]}" if len(job_ids) == 1 else f"jobs {min(job_ids)} to {max(job_ids)}"


def _is_list_permission_error(error: Exception) -> bool:
    return (
        isinstance(error, PermissionError) or "AccessDenied" in str(error) or "not authorized" in str(error)
    )


def _order_job_ids(job_ids: Iterable[int], *, session: Session) -> list[int]:
    """Order triggerer job ids newest first using DB heartbeats when available, else descending job id."""
    ids = list(dict.fromkeys(job_ids))
    if len(ids) <= 1:
        return ids
    heartbeats: dict[int, datetime.datetime] = {}
    rows = session.execute(select(Job.id, Job.latest_heartbeat).where(Job.id.in_(ids)))
    if isinstance(rows, IterableABC):
        for job_id, latest_heartbeat in rows:
            if latest_heartbeat is not None:
                heartbeats[job_id] = (
                    latest_heartbeat
                    if latest_heartbeat.tzinfo is not None
                    else latest_heartbeat.replace(tzinfo=datetime.UTC)
                )
    return sorted(ids, key=lambda job_id: (heartbeats.get(job_id, _EPOCH), job_id), reverse=True)


def _task_job_id_from_source(source: str, prefix: str) -> int | None:
    _, found, rest = source.partition(prefix)
    if not found and ":" in prefix:
        _, found, rest = source.partition(prefix.replace(":", "_"))
    if not found:
        return None
    candidate = rest.partition(".")[0].split("/", 1)[0]
    return int(candidate) if candidate.isascii() and candidate.isdigit() else None


def _partition_task_remote(
    sources: list[str], streams: list[RawLogStream], prefix: str
) -> tuple[dict[int, tuple[list[str], list[RawLogStream]]], tuple[list[str], list[RawLogStream]]]:
    by_job: dict[int, tuple[list[str], list[RawLogStream]]] = {}
    unkeyed_sources: list[str] = []
    unkeyed_streams: list[RawLogStream] = []
    for src, stream in zip(sources, streams):
        job_id = _task_job_id_from_source(src, prefix)
        if job_id is not None:
            job_srcs, job_streams = by_job.setdefault(job_id, ([], []))
            job_srcs.append(src)
            job_streams.append(stream)
        else:
            unkeyed_sources.append(src)
            unkeyed_streams.append(stream)
    return by_job, (unkeyed_sources, unkeyed_streams)


def _partition_watcher_remote(
    sources: list[str], streams: list[RawLogStream]
) -> tuple[
    dict[int, tuple[list[str], list[RawLogStream]]],
    dict[str, tuple[list[str], list[RawLogStream]]],
    tuple[list[str], list[RawLogStream]],
]:
    by_job: dict[int, tuple[list[str], list[RawLogStream]]] = {}
    jobless: dict[str, tuple[list[str], list[RawLogStream]]] = {}
    unkeyed_sources: list[str] = []
    unkeyed_streams: list[RawLogStream] = []
    for index, (src, stream) in enumerate(zip(sources, streams)):
        _, key, rest = src.partition(f"{TRIGGERER_JOB_ID_KEY}=")
        if not key:
            unkeyed_sources.append(src)
            unkeyed_streams.append(stream)
            continue
        producer = rest.split("/", 1)[0]
        if (job_id := parse_trigger_log_dir_id(TRIGGERER_JOB_ID_KEY, f"{key}{producer}")) is not None:
            job_srcs, job_streams = by_job.setdefault(job_id, ([], []))
            job_srcs.append(src)
            job_streams.append(stream)
        else:
            jl_srcs, jl_streams = jobless.setdefault(producer or f"/{index}", ([], []))
            jl_srcs.append(src)
            jl_streams.append(stream)
    return by_job, jobless, (unkeyed_sources, unkeyed_streams)


def _append_skipped_job_notices(
    sources: list[str],
    *,
    skipped: Sequence[int],
    more_jobs: bool,
    fallback_jobs: Sequence[int],
    local_only: bool = False,
    over_cap: bool = False,
) -> None:
    if skipped:
        if local_only:
            sources.append(f"Local logs of triggerer {_format_job_range(skipped)} were not read.")
        else:
            sources.append(f"Older logs, of triggerer {_format_job_range(skipped)}, were not read.")
    if more_jobs and fallback_jobs:
        sources.append(f"Logs of triggerer jobs before {min(fallback_jobs)} were not looked for.")
    if over_cap:
        sources.append(_NOT_READ_PAST_CAP)


def _read_task_trigger_streams(
    trigger: Trigger,
    ti_id: str,
    try_log: str,
    prefix: str,
    *,
    live: str | None,
    owner: tuple[int, str | None] | None,
    live_late: bool,
    tail_lines: int,
    session: Session,
) -> list[StructuredLogMessage]:
    """Read a task trigger's remote streams by prefix once, or by job name if listing is not permitted."""
    listed_sources: list[str] = []
    listed_streams: list[RawLogStream] = []
    remote_notes: list[str] = []
    fallback = False
    remote = True
    try:
        listed_sources, listed_streams = _read_remote_streams(prefix, tail_lines=tail_lines)
    except Exception as e:
        if _is_list_permission_error(e):
            remote_notes.append(f"{_REMOTE_LIST_FALLBACK_PREFIX}{e}")
            fallback = True
        else:
            remote_notes.append(f"{_REMOTE_READ_FAILED}: {e}")
            remote_notes.append(_REMOTE_NOT_READ_AFTER_FAILURE)
            remote = False

    remote_by_job: dict[int, tuple[list[str], list[RawLogStream]] | None] = {}
    unkeyed: tuple[list[str], list[RawLogStream]] = ([], [])
    more_jobs = False
    skipped_cap_jobs: list[int] = []
    fallback_jobs: list[int] = []

    if fallback:
        recent = _get_triggerer_job_ids(trigger, session=session, limit=READ_MAX_JOBS + 1)
        fallback_jobs, more_jobs = recent[:READ_MAX_JOBS], len(recent) > READ_MAX_JOBS
        candidates = list(dict.fromkeys([*([owner[0]] if owner else []), *fallback_jobs]))
        if len(candidates) > READ_MAX_JOBS:
            candidates = candidates[:READ_MAX_JOBS]
            more_jobs = True
        job_ids = candidates
        remote_by_job = {job_id: None for job_id in job_ids}
    elif remote:
        if len(listed_sources) != len(listed_streams):
            unkeyed = (listed_sources, listed_streams)
            job_ids = []
        else:
            partitioned, unkeyed = _partition_task_remote(listed_sources, listed_streams, prefix)
            other_jobs = _order_job_ids(
                partitioned.keys() - ({owner[0]} if owner else set()), session=session
            )
            all_jobs = [*([owner[0]] if owner and owner[0] in partitioned else []), *other_jobs]
            job_ids, skipped_cap_jobs = all_jobs[:READ_MAX_JOBS], all_jobs[READ_MAX_JOBS:]
            remote_by_job = {job_id: partitioned[job_id] for job_id in job_ids}
    else:
        job_ids = []

    def read_unkeyed(read: int, unreadable_count: int) -> tuple[list[str], list[list[str]], int]:
        u_sources, u_lines, u_size = _read_sources(
            stored=prefix,
            local=[],
            tail_lines=tail_lines,
            max_bytes=max(READ_MAX_BYTES - read, 0),
            remote=remote,
            remote_result=unkeyed,
            unreadable_left=max(READ_MAX_UNREADABLE_FILES - unreadable_count, 0),
        )
        return u_sources, [s for s in u_lines if next(_filter_lines(s, "ti_id", ti_id), None)], u_size

    def read_job(job_id: int, read: int, unreadable_count: int) -> tuple[list[str], list[list[str]], int]:
        job_sources, job_lines, job_size = _read_sources(
            stored=FileTaskHandler.add_triggerer_suffix(try_log, job_id=job_id),
            local=[],
            tail_lines=tail_lines,
            max_bytes=max(READ_MAX_BYTES - read, 0),
            remote=remote,
            remote_result=remote_by_job[job_id],
            unreadable_left=max(READ_MAX_UNREADABLE_FILES - unreadable_count, 0),
        )
        # A job that never ran the trigger answers with a notice, not a line of the try.
        return job_sources, [s for s in job_lines if next(_filter_lines(s, "ti_id", ti_id), None)], job_size

    unreadable = _count_unreadable(remote_notes)
    unkeyed_sources: list[str] = []
    unkeyed_lines: list[list[str]] = []
    unkeyed_size = 0
    if remote and (unkeyed[0] or unkeyed[1]):
        unkeyed_sources, unkeyed_lines, unkeyed_size = read_unkeyed(0, unreadable)
        unreadable += _count_unreadable(unkeyed_sources)

    # The owner's stream is read first, before its live file, as a cursor starts where the live read ends.
    first = (
        {owner[0]: read_job(owner[0], unkeyed_size, unreadable)}
        if owner and owner[0] in remote_by_job
        else {}
    )
    pre_read_size = unkeyed_size + sum(job_size for _, _, job_size in first.values())
    sources, lines, live_size = _read_sources(
        stored=prefix,
        local=[prefix],
        live=live,
        owner=owner,
        live_late=live_late,
        tail_lines=tail_lines,
        max_bytes=max(READ_MAX_BYTES - pre_read_size, 0),
        remote=False,
    )
    if remote_notes:
        sources.extend(remote_notes)
    if unkeyed_lines or any(map(_is_unread, unkeyed_sources)):
        sources.extend(unkeyed_sources)
    lines.extend(unkeyed_lines)
    size = pre_read_size + live_size
    found = sum(1 for _ in _merge_lines(lines))
    ends: dict[int, datetime.datetime] | None = None

    for idx, job_id in enumerate(job_ids):
        is_first = job_id in first
        if not is_first:
            if size >= READ_MAX_BYTES:
                _append_skipped_job_notices(
                    sources,
                    skipped=skipped_cap_jobs,
                    more_jobs=more_jobs,
                    fallback_jobs=fallback_jobs,
                    over_cap=True,
                )
                break
            if found >= tail_lines:
                # The trigger can be back on a triggerer that ran it before: read on while a job wrote after them.
                if ends is None:
                    ends = _get_triggerer_job_ends(job_ids, session=session)
                if _has_ended_before_tail(ends.get(job_id), lines, tail_lines=tail_lines):
                    _append_skipped_job_notices(
                        sources,
                        skipped=[*job_ids[idx:], *skipped_cap_jobs],
                        more_jobs=more_jobs,
                        fallback_jobs=fallback_jobs,
                    )
                    break
        job_sources, job_lines, job_size = first[job_id] if is_first else read_job(job_id, size, unreadable)
        unreadable += _count_unreadable(job_sources)
        failed = _stop_remote_reads(job_sources, unreadable)
        if job_lines or any(map(_is_unread, job_sources)):
            sources.extend(job_sources)
        lines.extend(job_lines)
        found += sum(map(len, job_lines))
        if not is_first:
            size += job_size
        if failed:
            if more_jobs and fallback_jobs:
                sources.append(f"Logs of triggerer jobs before {min(fallback_jobs)} were not looked for.")
            break
    else:
        _append_skipped_job_notices(
            sources,
            skipped=skipped_cap_jobs,
            more_jobs=more_jobs,
            fallback_jobs=fallback_jobs,
            over_cap=size > READ_MAX_BYTES,
        )
    return _build_tail(sources, lines, tail_lines=tail_lines)


def _read_watcher_tail(
    trigger: Trigger, *, owner: tuple[int, str | None] | None, tail_lines: int, session: Session
) -> list[StructuredLogMessage]:
    """
    Read an asset watcher's files newest triggerer first, and stop once enough lines are read.

    Discovers jobs that actually ran the trigger by listing the trigger's own folder once and scanning local
    directories, falling back to recent TriggererJob rows only when a streaming handler cannot list streams.
    A triggerer without a ``Job`` names its directory by an id no ``Job`` row has: those local files are
    always read, and its remote files while no live ``Job`` holds the trigger.
    """
    base = Path(os.path.realpath(conf.get("logging", "base_log_folder")))
    local_by_job: dict[int, list[str]] = {}
    jobless_local: list[str] = []
    for job_dir in sorted(base.glob(f"{get_trigger_log_dir(trigger.id)}/{TRIGGERER_JOB_ID_KEY}=*")):
        files = [
            path.relative_to(base).as_posix() for path in list_trigger_log_files(job_dir) if path.is_file()
        ]
        if (job_id := parse_trigger_log_dir_id(TRIGGERER_JOB_ID_KEY, job_dir.name)) is None:
            jobless_local.extend(files)
        elif files:
            local_by_job.setdefault(job_id, []).extend(files)

    stopped_owner_id = (
        trigger.triggerer_job.id if owner is None and trigger.triggerer_job is not None else None
    )
    last_job_id = owner[0] if owner else stopped_owner_id
    read_jobless_remote = trigger.triggerer_id is None or stopped_owner_id is not None

    # The trailing slash keeps "trigger_id=1/" from also matching "trigger_id=10/".
    trigger_dir = f"{get_trigger_log_dir(trigger.id)}/"
    listed_sources: list[str] = []
    listed_streams: list[RawLogStream] = []
    sources: list[str] = []
    remote = True
    fallback = False
    eager = _remote_handler_lacks_stream()
    streaming = _is_remote_handler_streaming()
    if not eager:
        try:
            listed_sources, listed_streams = _read_remote_streams(trigger_dir, tail_lines=tail_lines)
        except Exception as e:
            # A streaming handler reads the jobs' streams by name, which a failed permissioned listing doesn't stop.
            if streaming and _is_list_permission_error(e):
                sources.append(f"{_REMOTE_LIST_FALLBACK_PREFIX}{e}")
                fallback = True
            else:
                sources.append(f"{_REMOTE_READ_FAILED}: {e}")
                sources.append(_REMOTE_NOT_READ_AFTER_FAILURE)
                remote = False

        if remote and any(src.startswith(_STORE_COULD_NOT_LIST) for src in listed_sources):
            sources.extend(listed_sources)
            sources.append(_REMOTE_NOT_READ_AFTER_FAILURE)
            remote = False

    remote_by_job: dict[int, tuple[list[str], list[RawLogStream]]] = {}
    jobless_remote: dict[str, tuple[list[str], list[RawLogStream]]] = {}
    unkeyed_remote: tuple[list[str], list[RawLogStream]] = ([], [])
    unpaired_remote: tuple[list[str], list[RawLogStream]] | None = None
    if not eager and remote and not fallback:
        if len(listed_sources) != len(listed_streams):
            # Stores that read eagerly (e.g. Azure Blob) may omit streams for failed blobs.
            unpaired_remote = (listed_sources, listed_streams)
            remote = False
        else:
            remote_by_job, jobless_remote, unkeyed_remote = _partition_watcher_remote(
                listed_sources, listed_streams
            )

    lines: list[list[str]] = []
    jobless_lines: list[list[str]] = []
    found = read = 0
    unreadable = _count_unreadable(sources)

    if unpaired_remote is not None:
        up_sources, up_lines, up_size = _read_sources(
            stored=trigger_dir,
            local=[],
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES,
            remote=True,
            remote_result=unpaired_remote,
            trigger_id=trigger.id,
            unreadable_left=READ_MAX_UNREADABLE_FILES - unreadable,
            keep_per_stream=True,
        )
        unreadable += _count_unreadable(up_sources)
        _stop_remote_reads(up_sources, unreadable)
        if up_lines or any(map(_is_unread, up_sources)):
            sources.extend(up_sources)
        lines.extend(up_lines)
        found += sum(1 for _ in _merge_lines(up_lines))
        read += up_size

    if unkeyed_remote[0] or unkeyed_remote[1]:
        u_sources, u_lines, _ = _read_sources(
            stored=trigger_dir,
            local=[],
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES,
            remote=True,
            remote_result=unkeyed_remote,
            unreadable_left=READ_MAX_UNREADABLE_FILES - unreadable,
        )
        unreadable += _count_unreadable(u_sources)
        if _stop_remote_reads(u_sources, unreadable):
            remote = False
        if any(u_lines) or not remote or any(map(_is_unread, u_sources)):
            sources.extend(u_sources)
        jobless_lines.extend(u_lines)

    per_job = eager or fallback
    since = trigger.created_date if isinstance(trigger.created_date, datetime.datetime) else None
    more_jobs = False
    fallback_jobs: list[int] = []
    skipped_cap_jobs: list[int] = []

    if per_job:
        recent = _get_triggerer_job_ids(trigger, session=session, limit=READ_MAX_JOBS + 1)
        fallback_jobs, more_jobs = recent[:READ_MAX_JOBS], len(recent) > READ_MAX_JOBS
        local_only = sorted(local_by_job.keys() - set(fallback_jobs), reverse=True)
        local_only, local_not_read = local_only[:READ_MAX_JOBS], local_only[READ_MAX_JOBS:]
        if local_not_read:
            sources.append(f"Local logs of triggerer {_format_job_range(local_not_read)} were not read.")
        dead_on_live_host = _get_last_dead_jobs_on_live_hosts(fallback_jobs, session=session)
        job_ids = list(
            dict.fromkeys(
                [
                    *([last_job_id] if last_job_id is not None else []),
                    *fallback_jobs,
                    *dead_on_live_host,
                    *local_only,
                ]
            )
        )
        if eager and not job_ids:
            return _read_tail(stored=trigger_dir, local=jobless_local, tail_lines=tail_lines)
    else:
        dead_on_live_host = _get_last_dead_jobs_on_live_hosts(since=since, session=session)
        discovered = set(local_by_job) | set(remote_by_job) | set(dead_on_live_host)
        if last_job_id is not None:
            discovered.discard(last_job_id)
        ordered_other = _order_job_ids(discovered, session=session)
        all_jobs = [*([last_job_id] if last_job_id is not None else []), *ordered_other]
        job_ids, skipped_cap_jobs = all_jobs[:READ_MAX_JOBS], all_jobs[READ_MAX_JOBS:]

    # Apart from the job walk: jobless triggerers' lines can be older or newer than any job's.
    if eager and (jobless_local or read_jobless_remote):
        jobless_sources, jl_lines, _ = _read_sources(
            stored=trigger_dir,
            local=jobless_local,
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES,
            remote=read_jobless_remote,
            jobless_only=True,
        )
        unreadable += _count_unreadable(jobless_sources)
        if _stop_remote_reads(jobless_sources, unreadable):
            remote = False
        if any(jl_lines) or not remote or any(map(_is_unread, jobless_sources)):
            sources.extend(jobless_sources)
        jobless_lines.extend(jl_lines)
    elif not eager and (jobless_local or (remote and read_jobless_remote and jobless_remote)):
        jl_sources, jl_lines, _ = _read_sources(
            stored=trigger_dir,
            local=jobless_local,
            tail_lines=tail_lines,
            max_bytes=READ_MAX_BYTES,
            remote=False,
        )
        jobless_lines.extend(jl_lines)
        remote_jl_sources: list[str] = []
        if remote and read_jobless_remote and jobless_remote:
            notices: list[str] = []
            try:
                for p_sources, p_streams in jobless_remote.values():
                    remote_jl_sources.extend(p_sources)
                    # Listed by id, not time: an unreadable file stops only the older files of its triggerer.
                    left = min(_count_unreadable(notices) + 1, max(READ_MAX_UNREADABLE_FILES - unreadable, 0))
                    note = (
                        _REMOTE_NOT_READ_AFTER_NOTICE
                        if left == READ_MAX_UNREADABLE_FILES - unreadable
                        else _TRIGGERER_NOT_READ
                    )
                    streams_of = [
                        _filter_lines(_divert_notices(stream, notices, left, note), "trigger_id", trigger.id)
                        for stream in p_streams
                    ]
                    kept_jl, _ = _keep_newest_files(
                        streams_of, tail_lines=tail_lines, max_bytes=READ_MAX_BYTES
                    )
                    jobless_lines.append(kept_jl)
                remote_jl_sources.extend(notices)
            except Exception as e:
                remote_jl_sources = [f"{_REMOTE_READ_FAILED}: {e}"]
            unreadable += _count_unreadable(remote_jl_sources)
            if _stop_remote_reads(remote_jl_sources, unreadable):
                remote = False
        combined_jl_sources = [*remote_jl_sources, *jl_sources]
        if any(jobless_lines) or not remote or any(map(_is_unread, combined_jl_sources)):
            sources.extend(combined_jl_sources)

    ends: dict[int, datetime.datetime] | None = None
    for idx, job_id in enumerate(job_ids):
        if read >= READ_MAX_BYTES:
            _append_skipped_job_notices(
                sources,
                skipped=skipped_cap_jobs,
                more_jobs=more_jobs,
                fallback_jobs=fallback_jobs,
                local_only=bool(skipped_cap_jobs)
                and all(j not in remote_by_job and j not in dead_on_live_host for j in skipped_cap_jobs),
                over_cap=True,
            )
            break
        if found >= tail_lines:
            # A watcher can be back on a triggerer that ran it before: read on while a job wrote after them.
            if ends is None:
                ends = _get_triggerer_job_ends(job_ids, session=session)
            if _has_ended_before_tail(ends.get(job_id), lines, tail_lines=tail_lines):
                _append_skipped_job_notices(
                    sources,
                    skipped=[*job_ids[idx:], *skipped_cap_jobs],
                    more_jobs=more_jobs,
                    fallback_jobs=fallback_jobs,
                )
                break
        is_owner = owner is not None and owner[0] == job_id
        if is_owner:
            live_on = owner
        else:
            live_on = (job_id, dead_on_live_host[job_id]) if job_id in dead_on_live_host else None
        live = get_trigger_log_relative_path(trigger.id, job_id) if live_on else None
        if fallback:
            job_remote = remote
            job_remote_result = None
            stored = get_trigger_log_relative_path(trigger.id, job_id)
        elif eager:
            job_remote = remote
            job_remote_result = None
            stored = f"{get_trigger_log_dir(trigger.id, job_id)}/"
        else:
            job_remote_result = remote_by_job.get(job_id)
            job_remote = remote and job_remote_result is not None
            stored = f"{get_trigger_log_dir(trigger.id, job_id)}/"
        job_sources, job_lines, size = _read_sources(
            stored=stored,
            local=local_by_job.get(job_id, []),
            live=live,
            owner=live_on,
            live_missing_ok=not is_owner,
            live_late=is_owner and not trigger.is_owner_alive(),
            # Up to tail_lines from each: jobs are not read in time order.
            tail_lines=tail_lines,
            max_bytes=max(READ_MAX_BYTES - read, 0),
            remote=job_remote,
            remote_result=job_remote_result,
            trigger_id=trigger.id,
            unreadable_left=max(READ_MAX_UNREADABLE_FILES - unreadable, 0),
        )
        unreadable += _count_unreadable(job_sources)
        # Each attempt can take minutes: don't ask an unreachable store again for every older job.
        if job_remote and _stop_remote_reads(job_sources, unreadable):
            remote = False
        if is_owner or any(job_lines) or any(map(_is_unread, job_sources)):
            sources.extend(job_sources)
        elif job_id == stopped_owner_id and remote and get_remote_task_log() is not None:
            sources.append(f"{_LAST_TRIGGERER_NO_LOGS_PREFIX} (job {job_id}).")
        lines.extend(job_lines)
        found += sum(1 for _ in _merge_lines(job_lines))
        read += size
    else:
        _append_skipped_job_notices(
            sources,
            skipped=skipped_cap_jobs,
            more_jobs=more_jobs,
            fallback_jobs=fallback_jobs,
            local_only=bool(skipped_cap_jobs)
            and all(j not in remote_by_job and j not in dead_on_live_host for j in skipped_cap_jobs),
            over_cap=read > READ_MAX_BYTES,
        )
    return _build_tail(sources, [*jobless_lines, *lines], tail_lines=tail_lines)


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


def _get_last_dead_jobs_on_live_hosts(
    job_ids: Iterable[int] | None = None,
    *,
    since: datetime.datetime | None = None,
    session: Session,
) -> dict[int, str]:
    """
    Return the last triggerer job to stop on each host a live triggerer runs on, with that host.

    A triggerer restarted in place uploads the killed job's files a health check threshold after it starts;
    until then its log server serves them.
    """
    alive = Job.is_alive_clause(["TriggererJob"])
    live_hosts = select(Job.hostname).where(Job.job_type == "TriggererJob", alive, Job.hostname.is_not(None))
    where_clauses = [
        Job.job_type == "TriggererJob",
        not_(alive),
        Job.hostname.is_not(None),
        Job.hostname.in_(live_hosts),
    ]
    if since is not None:
        where_clauses.append(Job.latest_heartbeat >= since)
    if job_ids is not None:
        ids = list(job_ids)
        if not ids:
            return {}
        where_clauses.append(Job.id.in_(ids))
    ranked = (
        select(
            Job.id,
            Job.hostname,
            func.row_number()
            .over(partition_by=Job.hostname, order_by=(Job.latest_heartbeat.desc(), Job.id.desc()))
            .label("rn"),
        )
        .where(*where_clauses)
        .subquery()
    )
    stmt = select(ranked.c.id, ranked.c.hostname).where(ranked.c.rn == 1)
    return {job_id: hostname for job_id, hostname in session.execute(stmt) if hostname is not None}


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
    remote_result: tuple[list[str], list[RawLogStream]] | None = None,
    trigger_id: int | None = None,
    live_missing_ok: bool = False,
    live_late: bool = False,
    jobless_only: bool = False,
    keep_per_stream: bool = False,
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
        if remote_result is not None:
            remote_sources, remote_streams = remote_result
        else:
            remote_sources, remote_streams = (
                _read_remote_streams(stored, tail_lines=tail_lines) if remote else ([], [])
            )
        notices: list[str] = []
        diverted = [_divert_notices(stream, notices, unreadable_left) for stream in remote_streams]
        # Streams can be lazy: read them inside this ``try``, or their errors fail the whole request.
        if jobless_only:
            _, by_triggerer, unkeyed = _partition_watcher_remote(remote_sources, remote_streams)
            if len(remote_sources) != len(remote_streams):
                groups = [[stream] for stream in remote_streams]
            else:
                remote_sources = [*unkeyed[0], *(s for srcs, _ in by_triggerer.values() for s in srcs)]
                groups = [
                    *([unkeyed[1]] if unkeyed[1] else []),
                    *(strms for _, strms in by_triggerer.values()),
                ]
            remote_kept = []
            for files in groups:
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
            if keep_per_stream:
                remote_kept = [_keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in of_trigger]
            else:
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
    return unread and not _is_folder(source) and not source.startswith(_REMOTE_LIST_FALLBACK_PREFIX)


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


def _remote_handler_lacks_stream() -> bool:
    """Whether the configured remote log handler lacks lazy ``stream()`` and reads eagerly per call."""
    remote_io = get_remote_task_log()
    return remote_io is not None and not callable(getattr(remote_io, "stream", None))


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
