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

import contextlib
import datetime
import functools
import hashlib
import heapq
import inspect
import itertools
import json
import os
import posixpath
import re
import threading
import time
from collections import OrderedDict, deque
from collections.abc import Iterable as IterableABC
from contextvars import ContextVar
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple
from uuid import UUID

import requests
from sqlalchemy import func, or_, select

from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.jobs.job import Job, JobState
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
    get_trigger_log_part_path,
    get_trigger_log_relative_path,
    get_trigger_log_rotated_mark_path,
    get_trigger_log_rotated_path,
    list_trigger_log_files,
    parse_trigger_log_dir_id,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Sequence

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
# A watcher's rotated files on a store that keeps files: rotated/trigger.<part>.log.
_PART_NUMBER = re.compile(r"rotated/trigger\.(\d+)\.log")
_TRIGGERER_NOT_READ = "Older files of a triggerer were not read once the store could not read a newer one."
_LAST_TRIGGERER_NO_LOGS_PREFIX = "No logs found in remote storage for the last triggerer"
_NOT_READ_PAST_CAP = f"Older lines were not shown: a request keeps at most {READ_MAX_BYTES // 2**20} MiB."
# Most bytes a cursor read asks of a log server; past them, the cursor it returns reads on from there.
CURSOR_READ_MAX_BYTES = 16 * 1024 * 1024
_LINE_PAST_CURSOR_READ = (
    f"A line longer than {CURSOR_READ_MAX_BYTES // 2**20} MiB was not shown; the lines after it are."
)
# How a store's answer starts when it failed to list, as opposed to finding nothing.
_STORE_FAILED = ("could not", "unable to")
_ROTATED_LINES_NOT_FOUND = (
    "Lines logged since the last refresh may be missing before these: the log file was rotated, and a file it"
    " was rotated to could not be read."
)
_MOVED_LINES_NOT_FOUND = (
    "Lines an older triggerer job logged since the last refresh may be missing: its log file moved, and could not"
    " be read where it went."
)
_ROTATED_OFF_NOT_STORED = (
    "Could not read the lines just before the oldest still on the triggerer: it rotated them off before the remote"
    " log store had them, so some may be missing."
)
# A triggerer late to heartbeat (stalled or gone) is read live, briefly, up to this many health check
# thresholds late: 5 min by default, about when the Helm chart's liveness probe restarts a stalled one.
LATE_OWNER_READ_THRESHOLDS = 10
LATE_OWNER_TIMEOUT = 2
# Most reads of one late triggerer at once per API server process: one that does not answer holds each for the
# timeout, and the rest are answered at once, without its live lines.
LATE_OWNER_MAX_READS = 4
_late_owner_reads: dict[str, threading.BoundedSemaphore] = {}
# A triggerer job's host whose log server timed out once a watcher left it is not asked again for this long, per
# process: each later refresh of a tab still on it would wait out the timeout, holding other reads that long.
LOG_SERVER_GONE_SECONDS = 30
# When each of those (host, job directory) is asked again, and the lock that guards them.
_log_servers_gone: dict[tuple[str, str], float] = {}
_log_servers_gone_lock = threading.Lock()
# When a late triggerer's log server last could not be read, by host: it is not asked again for one health check
# threshold, so a triggerer that stopped answering costs each API server process one wait, not one per read.
_late_unanswered: dict[str, float] = {}
# Most triggerer jobs whose remote files or streams are read for one trigger.
READ_MAX_JOBS = 50
_EPOCH = datetime.datetime.min.replace(tzinfo=datetime.UTC)
# Recent lines remembered to drop copies read from another source.
_SEEN_MAX = 10_000
# While set, where each live file read ends (just past its last whole line), and a mark of the line before.
_live_ends: ContextVar[dict[str, tuple[int, list]] | None] = ContextVar("_live_ends", default=None)
# While set, where each live file a log server had ends and its mark, by host and file; None for one not read.
_live_reads: ContextVar[dict[tuple[str, str], tuple[int, list] | None] | None] = ContextVar(
    "_live_reads", default=None
)
# While a read runs, the hosts whose log server could not be read, each asked once: with why, until that is said.
_hosts_failed: ContextVar[dict[str, str | None] | None] = ContextVar("_hosts_failed", default=None)
# The files log servers last answered with, by host and path, per process: another job's file on a host that does
# not answer is said not to be read only if it was there, as only such a file can hold lines no store has.
SERVED_FILES_MAX = 10_000
_served_files: OrderedDict[tuple[str, str], None] = OrderedDict()
_served_files_lock = threading.Lock()
# Most bytes before a cursor's offset it checks are still there: a rotation replaces the file, and the new one can
# have a line as long, ending alike, at the same offset, so a line is marked from its start, where its time is.
_MARK_MAX_BYTES = CURSOR_READ_MAX_BYTES
# Newest lines a token read first asks a streaming store for, to read the files a rotation took off the triggerer
# before the tab read them; four times as many each time until it finds the tab's line, up to the most.
STREAM_READ_FIRST_LINES = 1_000
STREAM_READ_MAX_LINES = 64_000
# A streaming store gets each line a little after it is logged: a token read waits this long at most for the lines
# before the oldest file still on the triggerer, then says lines may be missing. Counted on this clock from when a
# read first found the store behind, not from a line's time, which is on the triggerer's clock.
STREAM_LAG_MAX_SECONDS = 60
# Longest one live read, and all remote reads of one request, take past each socket read's own timeout: a log
# server or store that keeps sending, slowly or without end, can't hold a request longer.
LIVE_READ_MAX_SECONDS = 30
REMOTE_READ_MAX_SECONDS = 30
_ROTATED_READ_TIMED_OUT = (
    "Newer lines are not shown yet: reading a file the log was rotated to from the remote log store took longer"
    f" than {REMOTE_READ_MAX_SECONDS} s. Each refresh reads on from where the last one stopped."
)
_LOG_SERVER_NOT_READ = (
    "Newer lines are not shown yet: the triggerer's log server did not answer. Each refresh reads on from where"
    " the last one stopped."
)
# A cursor read of more lines than this is a big one, and only one runs at once per API server process: parsing
# them takes seconds of CPU that every other request of the process waits for.
CURSOR_BIG_READ_BYTES = 16 * 1024 * 1024
_big_cursor_read = threading.Lock()
# While a read runs: its database session, and when its remote reads stop.
_reading: ContextVar[tuple[Session | None, float] | None] = ContextVar("_reading", default=None)


class TriggerLogsBusyError(Exception):
    """A read refused for now, as a read as big already runs: asked again, it reads the same lines."""


def _mark(before: bytes) -> list:
    """
    Return how a cursor recognizes its file: the length and a digest of the whole line just before its offset.

    Then, to find that line in a store that streams the lines, its time and fields as ``_get_stream_mark`` gives.
    """
    mark = _get_file_mark(before)
    return [*mark, *_get_stream_mark(before[len(before) - mark[0] :])] if mark[0] else mark


def _get_file_mark(before: bytes) -> list:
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


def _is_marked(before: bytes, mark: list) -> bool:
    """Whether the line just before the end of ``before`` is the one ``mark`` marks in a file."""
    return _get_file_mark(before) == list(mark[:2])


def _get_stream_mark(line: bytes | str) -> list:
    """Return a line's time to the millisecond and a digest of its other fields, as a stream keeps them; [] if none."""
    text = line.decode(errors="replace") if isinstance(line, bytes) else line
    message = next(_merge_lines([[text.removesuffix("\n")]]), None)
    if message is None or (key := _get_copy_key(message)) is None:
        return []
    return [key[1], hashlib.sha256(key[0].encode()).hexdigest()[:16]]


def read_trigger_logs(trigger: Trigger, *, tail_lines: int, session: Session) -> list[StructuredLogMessage]:
    """
    Return the last ``tail_lines`` lines a trigger logged, read live, from remote logging and from local disk.

    A task's trigger logs to ``<try log>.trigger.<triggerer job id>.log``, a callback's to the callback's log,
    and an asset watcher to its own files. Needs ``triggerer_job`` and the owner loaded.
    """
    reset = _hosts_failed.set({})
    try:
        return _read_trigger_logs(trigger, tail_lines=tail_lines, session=session)
    finally:
        _hosts_failed.reset(reset)


def _read_trigger_logs(trigger: Trigger, *, tail_lines: int, session: Session) -> list[StructuredLogMessage]:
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
        others = [
            (FileTaskHandler.add_triggerer_suffix(try_log, job_id=job_id), (job_id, hostname), late)
            for job_id, (hostname, late) in _get_served_jobs(trigger, session=session).items()
            if owner is None or job_id != owner[0]
        ]
        if _is_remote_handler_streaming():
            return _read_task_trigger_streams(
                trigger,
                str(ti.id),
                try_log,
                prefix,
                live=live,
                owner=owner,
                live_late=stale,
                others=others,
                tail_lines=tail_lines,
                session=session,
            )
        return _read_tail(
            stored=prefix,
            local=[prefix],
            live=live,
            owner=owner,
            live_late=stale,
            others=others,
            others_by_name=True,
            tail_lines=tail_lines,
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
        # A callback's file has the same name on every triggerer: ask each other host that serves a job's files.
        hosts: dict[str, tuple[tuple[int, str | None], bool]] = {}
        for job_id, (hostname, late) in _get_served_jobs(trigger, session=session).items():
            if owner is None or hostname != owner[1]:
                hosts.setdefault(hostname, ((job_id, hostname), late))
        return _read_tail(
            stored=path,
            local=[path],
            live=path,
            owner=owner,
            live_late=stale,
            others=[(path, job, late) for job, late in hosts.values()],
            tail_lines=tail_lines,
        )
    return _read_watcher_tail(trigger, owner=owner, tail_lines=tail_lines, session=session)


def read_trigger_logs_with_cursor(
    trigger: Trigger, *, tail_lines: int, session: Session
) -> tuple[list[StructuredLogMessage], dict | None]:
    """
    Return what ``read_trigger_logs`` does, and a cursor to read only the lines its triggerer logs next.

    The lines end where the cursor reads on: a line logged during the read past those read from the live file is
    left to the next read, unless it is in the file the live file was rotated to, as read from the triggerer.

    There is no cursor without a live triggerer to ask, nor when its file could not be read. To hold no
    database connection while a log server or store answers, it commits the session before each such read,
    unless the session has changes not flushed yet when called; changes already flushed are committed.
    """
    job = trigger.triggerer_job
    ends: dict[str, tuple[int, list]] = {}
    reads: dict[tuple[str, str], tuple[int, list] | None] = {}
    reset = _live_ends.set(ends)
    reset_reads = _live_reads.set(reads)
    reset_read = _reading.set((_releasable(session), time.monotonic() + REMOTE_READ_MAX_SECONDS))
    try:
        lines = read_trigger_logs(trigger, tail_lines=tail_lines, session=session)
    finally:
        _live_ends.reset(reset)
        _live_reads.reset(reset_reads)
        _reading.reset(reset_read)
    if not ends or job is None or not job.hostname or not trigger.is_owner_alive():
        return lines, None
    path = _get_live_path(trigger, job.id, session=session)
    if path is None or path not in ends:
        return lines, None
    offset, mark = ends[path]
    cursor = {"trigger_id": trigger.id, "job_id": job.id, "path": path, "offset": offset, "mark": mark}
    watcher = trigger.kind == TriggerKind.ASSET_WATCHER
    # The other jobs' files read live, each read on from where this read ended in it.
    others = []
    for (host, other), end in reads.items():
        if (host, other) == (job.hostname, path):
            continue
        at = _get_other(host, other, end if end is None or not watcher else ends.get(other, end))
        # A watcher's is placed as its own file is: past the file before a live file with no line yet, if one was read.
        if watcher and end is not None and (past := _get_cursor_past_rotation(at, ends)).get("part") != 0:
            at = past
        others.append(at)
    if others:
        cursor["others"] = others
    if watcher:
        cursor = _get_cursor_past_rotation(cursor, ends)
    return lines, cursor


def _get_cursor_past_rotation(cursor: dict, ends: dict[str, tuple[int, list]]) -> dict:
    """
    Return a cursor that names the file it reads on in, or one at a live file with no line yet moved past a rotation.

    A live file rotated during the read: the cursor reads on at the end of the file it was rotated to. A live file
    with no line to tell a rotation since by: at the end of the newest file the read showed, the one before it or
    the live file itself once rotated, and with none, from the start of the files.
    """
    path, offset, mark = cursor["path"], cursor["offset"], cursor["mark"]
    older: list[tuple[int | float, int | str, int, list]] = []
    for rotated, (end, end_mark) in ends.items():
        if rotated == get_trigger_log_rotated_path(path):
            name: int | str = "rotated"
        elif (number := _PART_NUMBER.search(rotated)) and rotated == get_trigger_log_part_path(
            path, int(number.group(1))
        ):
            name = int(number.group(1))
        else:
            continue
        if mark[0] and (end, list(end_mark)) == (offset, list(mark)):
            return _get_cursor_at(cursor, name, end, end_mark)
        if end_mark[0]:
            older.append((name if isinstance(name, int) else float("inf"), name, end, end_mark))
    if offset or mark[0]:
        return cursor
    if not older:
        # Nothing read here yet: from the start of the files, as a rotation since can't be told either.
        return {**cursor, "part": 0}
    _, name, end, end_mark = max(older)
    return _get_cursor_at(cursor, name, end, end_mark)


def read_trigger_logs_since(
    trigger: Trigger, cursor: dict, *, session: Session | None = None
) -> tuple[list[StructuredLogMessage], dict, bool] | None:
    """
    Return the lines the trigger's triggerer logged since ``cursor``, the cursor to read on from, and whether more.

    The live file is read, and at most ``CURSOR_READ_MAX_BYTES`` of it: when more was logged since, the lines
    up to the last whole one read are returned, with a cursor that reads on from it and True. An asset watcher's
    file replaced by a rotation is read on in the files it was rotated to. A watcher no longer on the cursor's
    triggerer, or whose triggerer is late, is read on in its files there or as stored, to their end; then, once it
    is on another live triggerer, in that one's files from their start. Each other job's file a full read read live,
    and the files of a job a watcher left, are read on too, as ``_read_others_since`` does, and the lines are merged
    in time order. None when the lines can't be read this way: another kind's trigger moved to another
    triggerer, its file was replaced, or its read failed. A watcher whose log server fails keeps its cursor, and
    says once that newer lines are not shown yet. Raises ``TriggerLogsBusyError`` for more than
    ``CURSOR_BIG_READ_BYTES`` since, or a read of rotated files, while another such read runs. Commits the session
    before the read, as ``read_trigger_logs_with_cursor`` does.
    """
    releasable = _releasable(session)
    job = trigger.triggerer_job
    if cursor.get("trigger_id") != trigger.id:
        return None
    owner = job if job is not None and job.hostname and trigger.is_owner_alive() else None
    left_on = None
    if owner is None or owner.id != cursor["job_id"]:
        if (left_on := _get_left_host(trigger, cursor, session=session)) is None:
            return None
    watched = cursor.get("others", [])
    hosts: dict[str, bool] = {}
    if watched:
        # Whether the host of each file is late, to wait for it briefly; one no triggerer runs on serves none.
        # Without a session that can't be told, so it is read in full.
        if session is None:
            return None
        hosts = {hostname: late for hostname, late in _get_served_jobs(trigger, session=session).values()}
    _release_connection(releasable)
    # A watcher's rotated files can be in the store: read for at most ``REMOTE_READ_MAX_SECONDS``, as a full read.
    reset_read = _reading.set((releasable, time.monotonic() + REMOTE_READ_MAX_SECONDS))
    try:
        if (read := _read_own_since(trigger, cursor, left_on=left_on, owner=owner)) is None:
            return None
        lines, after, more = read
        if not watched and not after.get("others"):
            return read
        own_host = owner.hostname if owner is not None and after["job_id"] == owner.id else left_on
        # A file this read handed over from is read on from the next one.
        added = after.get("others", [])[len(watched) :]
        other_lines, others, other_more = _read_others_since(trigger, watched, hosts)
        return (
            _merge_in_time([lines, *other_lines]),
            _watch(after, [*others, *added], own_host),
            more or other_more,
        )
    finally:
        _reading.reset(reset_read)


def _read_own_since(
    trigger: Trigger, cursor: dict, *, left_on: str | None, owner: Job | None
) -> tuple[list[StructuredLogMessage], dict, bool] | None:
    """Read on from ``cursor`` in the trigger's own files, as ``read_trigger_logs_since`` does."""
    if left_on is not None:
        return _read_rotated_since(trigger, cursor, left_on=left_on, moved_to=owner)
    hostname = trigger.triggerer_job.hostname
    # A rotation can move a file between the log server finding it and opening it, which cuts its answer
    # off: asked again, it answers for the file where it is now. Not again once the notice was shown.
    for _ in range(1 if cursor.get("slow") else 2):
        try:
            return _read_since(trigger, cursor, hostname)
        except _LogServerUnreadable as e:
            if trigger.kind != TriggerKind.ASSET_WATCHER:
                return None
            if not e.cut_off:
                break
    notice = [] if cursor.get("slow") else [StructuredLogMessage(event=_LOG_SERVER_NOT_READ)]
    return notice, {**cursor, "slow": True}, False


def _get_other(host: str, path: str, end: tuple[int, list] | None) -> dict:
    """Return how a cursor keeps another job's file it reads on in: offset None for one not read yet."""
    offset, mark = end if end is not None else (None, [0, ""])
    return {"host": host, "path": path, "offset": offset, "mark": mark}


def _watch(cursor: dict, others: list[dict], own_host: str | None) -> dict:
    """
    Return ``cursor`` reading on in ``others`` too, but in its own file.

    A cursor before the first file of the job it moved to reads on in that file where the tab's read of it ended.
    """
    kept = [other for other in others if (other["host"], other["path"]) != (own_host, cursor["path"])]
    own = next((other for other in others if other not in kept and other["offset"] is not None), None)
    after = {key: value for key, value in cursor.items() if key != "others"}
    if own is not None and after.get("part") == 0 and not after["offset"]:
        position = {key: value for key, value in own.items() if key not in ("host", "path")}
        after = {**_get_cursor_at(after, None, own["offset"], own["mark"]), **position}
    return {**after, "others": kept} if kept else after


def _read_others_since(
    trigger: Trigger, others: list[dict], hosts: dict[str, bool]
) -> tuple[list[list[StructuredLogMessage]], list[dict], bool]:
    """
    Read on in each of ``others``, other jobs' files a cursor reads on in, from where the last read of it ended.

    Return their lines, where each ends now, and whether one has more than a read keeps, as
    ``_read_other_since`` reads each. A file is dropped once no triggerer runs on its host. A host that does not
    answer is asked again next time, and, late, after one health check threshold.
    """
    lines: list[list[StructuredLogMessage]] = []
    kept: list[dict] = []
    more = False
    failed: set[str] = set()
    for other in others:
        host = other["host"]
        if host not in hosts:
            continue
        late = hosts[host]
        if host in failed or (late and _get_late_unanswered_reason(host) is not None):
            kept.append(other)
            continue
        try:
            other_lines, after, other_more = _read_other_since(
                trigger, other, timeout=LATE_OWNER_TIMEOUT if late else None
            )
        except _LogServerUnreadable:
            failed.add(host)
            if late:
                _mark_late_unanswered(host)
            kept.append(other)
            continue
        lines.append(other_lines)
        if after is not None:
            kept.append(after)
        more = more or other_more
    return lines, kept, more


def _read_other_since(
    trigger: Trigger, other: dict, *, timeout: float | None
) -> tuple[list[StructuredLogMessage], dict | None, bool]:
    """
    Read on in one other job's file a cursor reads on in; return its lines, where it ends now, and whether more.

    Where it ends is None once it is read to its end and gone from its host, or its host has none of it. A file a
    full read could not read is read from its start. An asset watcher's is one place in all of that job's files, as
    the trigger's own is: one no longer where it was read is read on in the files it went to, on its host or in the
    store, as ``_read_rotated_since`` reads them, and so is one with no line read yet, from their start. Another
    kind's, stored and then removed or emptied by its host, is read on as stored, as ``_read_moved_since`` does.
    """
    host, path = other["host"], other["path"]
    at = other if other["offset"] is not None else {**other, "offset": 0}
    watcher = trigger.kind == TriggerKind.ASSET_WATCHER
    gone = False
    if not (watcher and {"part", "search", "stream"} & other.keys()):
        try:
            return _read_live_since(at, host, timeout=timeout, missing_ok=False)
        except _LiveFileReplaced as e:
            gone = isinstance(e, _LiveFileGone)
        if gone and (other["offset"] is None or not (watcher or at["offset"])):
            return [], None, False
        if not watcher:
            try:
                moved_lines, stored_live = _read_moved_since(at)
            except _RemoteReadsTimedOut:
                # Looked for again next time.
                return [], other, False
            return moved_lines, None if gone or stored_live else _get_other(host, path, (0, [0, ""])), False
        if not at["mark"][0]:
            at = {**at, "part": 0}
    files = _RotatedFiles(host, path, timeout=timeout)
    files.live_gone = gone
    read = _read_rotated_since(trigger, at, beside=files)
    if read is None:
        return [], None, False
    lines, after, more = read
    return lines, None if after.pop("ended", False) else after, more


def _read_moved_since(other: dict) -> tuple[list[StructuredLogMessage], bool]:
    """
    Return the lines past ``other``'s offset in its file as stored once its host removed or emptied it, and if found.

    Read to its end, else with a notice that lines may be missing after them; not found, the notice alone.
    """
    mark = other["mark"]
    found = _RotatedFiles(other["host"], other["path"], left=True).read_stored_live(
        other["offset"] - mark[0], CURSOR_READ_MAX_BYTES, mark
    )
    stored_live = found is not None
    if found is None:
        return [StructuredLogMessage(event=_MOVED_LINES_NOT_FOUND)], False
    data, ended = found
    data = data[: data.rfind(b"\n") + 1]
    first = data.find(b"\n") + 1 if other.get("long_line") else 0
    moved = list(_merge_lines([data[first:].decode(errors="replace").split("\n")[:-1]]))
    if not ended:
        moved.append(StructuredLogMessage(event=_MOVED_LINES_NOT_FOUND))
    return moved, stored_live


def _merge_in_time(streams: list[list[StructuredLogMessage]]) -> list[StructuredLogMessage]:
    """Merge lines read from several files, each in time order, by time; a line without one stays after its last."""

    def keyed(index: int, messages: list[StructuredLogMessage]):
        last: datetime.datetime = DEFAULT_SORT_DATETIME
        for number, message in enumerate(messages):
            last = message.timestamp or last
            yield (last, index, number), message

    merged = heapq.merge(
        *(keyed(i, messages) for i, messages in enumerate(streams)), key=lambda line: line[0]
    )
    return [message for _, message in merged]


def _get_left_host(trigger: Trigger, cursor: dict, *, session: Session | None) -> str | None:
    """Return the host of a watcher cursor's triggerer job, which the watcher left or whose triggerer is late."""
    if trigger.kind != TriggerKind.ASSET_WATCHER:
        return None
    if cursor["path"] != get_trigger_log_relative_path(trigger.id, cursor["job_id"]):
        return None
    if (job := trigger.triggerer_job) is not None and job.id == cursor["job_id"]:
        return job.hostname or None
    if session is None:
        return None
    return session.scalar(select(Job.hostname).where(Job.id == cursor["job_id"])) or None


def _get_start_cursor(trigger: Trigger, job: Job) -> dict:
    """Return a cursor before the first of a watcher's files on triggerer job ``job``."""
    path = get_trigger_log_relative_path(trigger.id, job.id)
    return {"trigger_id": trigger.id, "job_id": job.id, "path": path, "offset": 0, "mark": [0, ""], "part": 0}


def _hand_over(trigger: Trigger, cursor: dict, job: Job, left_at: dict | None = None) -> dict:
    """
    Return a cursor before the first of a watcher's files on job ``job``, reading on in those ``cursor`` reads on in.

    With ``left_at``, where the read ended in the files of the job it left, as another job's file a cursor reads on
    in: also there, as that triggerer can still log to them, as once it resumes after a stall.
    """
    start = _get_start_cursor(trigger, job)
    others = [*cursor.get("others", []), *([] if left_at is None else [left_at])]
    return {**start, "others": others} if others else start


def _read_since(
    trigger: Trigger, cursor: dict, hostname: str
) -> tuple[list[StructuredLogMessage], dict, bool] | None:
    with contextlib.suppress(_LiveFileReplaced):
        if "part" not in cursor and "search" not in cursor and "stream" not in cursor:
            return _read_live_since(cursor, hostname)
    return _read_rotated_since(trigger, cursor)


def _read_live_since(
    cursor: dict, hostname: str, *, timeout: float | None = None, missing_ok: bool = True
) -> tuple[list[StructuredLogMessage], dict, bool]:
    """
    Read on from ``cursor`` in the trigger's live file on ``hostname``, as ``read_trigger_logs_since`` does.

    Raises ``_LiveFileReplaced`` when the file is not the cursor's any more, as after a rotation, ``_LiveFileGone``
    when it is not there past its start (or at all, unless ``missing_ok``), and ``_LogServerUnreadable`` when the
    log server did not answer as one does.
    """
    path, offset = cursor["path"], cursor["offset"]
    # The line before the offset is read again: if it is not the same, the file was replaced, as by a rotation.
    mark = cursor.get("mark") or [0, ""]
    marked = mark[0]
    big = False
    try:
        response = fetch_logs_from_service(
            get_log_server_url(hostname, path, LogType.TRIGGER),
            path,
            headers={"Range": f"bytes={offset - marked}-{offset + CURSOR_READ_MAX_BYTES - 1}"},
            **({"timeout": timeout} if timeout else {}),
        )
        size = response.headers.get("content-range", "").rpartition("/")[2]
        if response.status_code == 206 and size.isdigit() and int(size) - offset > CURSOR_BIG_READ_BYTES:
            if not _big_cursor_read.acquire(blocking=False):
                response.close()
                raise TriggerLogsBusyError
            big = True
        # Bytes, not text: the range can end inside a character.
        data = _read_body(response, marked + CURSOR_READ_MAX_BYTES) if response.status_code == 206 else b""
    except TriggerLogsBusyError:
        raise
    except Exception as e:
        if big:
            _big_cursor_read.release()
        raise _LogServerUnreadable(path) from e
    try:
        if response.status_code == 404 and offset == 0 and missing_ok:
            # The trigger has not logged on this triggerer yet.
            return [], cursor, False
        if response.status_code == 416:
            # Nothing past the offset: no new line if the file is as long as read before, else it was replaced.
            if size == str(offset) and not marked:
                return [], cursor, False
            raise _LiveFileReplaced
        if response.status_code == 404:
            raise _LiveFileGone
        if response.status_code != 206:
            raise _LogServerUnreadable(path)
        if marked:
            if not _is_marked(data[:marked], mark):
                raise _LiveFileReplaced
            data = data[marked:]
        more = size.isdigit() and int(size) > offset + len(data)
        in_long_line = cursor.get("long_line", False)
        # A line still being written is read next time, whole.
        whole = data.rfind(b"\n") + 1
        if not whole and len(data) >= CURSOR_READ_MAX_BYTES:
            # One line is longer than a read keeps: it is not shown, and the next read skips to its end.
            notice = [] if in_long_line else [StructuredLogMessage(event=_LINE_PAST_CURSOR_READ)]
            return (
                notice,
                {**cursor, "offset": offset + len(data), "mark": _mark(data), "long_line": True},
                more,
            )
        if not whole:
            return [], cursor, False
        first = data.find(b"\n") + 1 if in_long_line else 0
        lines = list(_merge_lines([data[first:whole].decode(errors="replace").split("\n")[:-1]]))
        after = {**cursor, "offset": offset + whole, "mark": _mark(data[:whole])}
        after.pop("long_line", None)
        after.pop("slow", None)
        after.pop("behind", None)
        return lines, after, more
    finally:
        if big:
            _big_cursor_read.release()


def _read_rotated_since(
    trigger: Trigger,
    cursor: dict,
    *,
    left_on: str | None = None,
    moved_to: Job | None = None,
    beside: _RotatedFiles | None = None,
) -> tuple[list[StructuredLogMessage], dict, bool] | None:
    """
    Read on from ``cursor`` in the files an asset watcher's live file was rotated to, then in the new live file.

    A cursor in a replaced live file finds its file again, newest first, by the line before its offset; one before
    the watcher's first file on its triggerer reads them from their start. With ``left_on``, the host of a
    triggerer job the watcher left or whose triggerer is late, its files are read there or as stored, to their
    end, and then, if the watcher is on live triggerer ``moved_to``, the cursor returned is before its files. With
    ``beside``, another job's files the cursor is in, beside the trigger's own, read as those of its triggerer are:
    once read to their end with that job's live file gone, the cursor returned is marked ``ended``.
    """
    job = trigger.triggerer_job
    mark = cursor.get("mark") or [0, ""]
    start = cursor.get("part") == 0 or (left_on is not None and not mark[0] and "part" not in cursor)
    if left_on is None and beside is None:
        if job is None or not job.hostname or trigger.kind != TriggerKind.ASSET_WATCHER:
            return None
        if not (mark[0] or start) or cursor["path"] != get_trigger_log_relative_path(trigger.id, job.id):
            return None
    files = beside or _RotatedFiles(left_on or job.hostname, cursor["path"], left=left_on is not None)
    missing = _ROTATED_LINES_NOT_FOUND if beside is None else _MOVED_LINES_NOT_FOUND
    lines: list[StructuredLogMessage] = []
    after = cursor
    found: tuple[int | str | None, bytes, bool] | None = None
    searching: int | str | None = None
    # Bytes of the lines read from a streaming store, which the files read after them have that many fewer of.
    streamed_bytes = 0

    def add_streamed(streamed: _Streamed | None) -> dict | None:
        """Add a streaming store's lines; return the cursor after them while it has more than one answer keeps."""
        nonlocal after, streamed_bytes
        if streamed is None:
            lines.append(StructuredLogMessage(event=missing))
            return None
        lines.extend(streamed.messages)
        if streamed.more:
            return {**cursor, "stream": streamed.last}
        if streamed.last:
            # Until the read moves on into a file, it reads on after the last of them, which leave fewer bytes.
            after, streamed_bytes = {**cursor, "stream": streamed.last}, streamed.size
        return None

    def wait_for_store(behind: _StoreBehind) -> tuple[list[StructuredLogMessage], dict, bool]:
        """
        Return a cursor that waits for a store behind the files here, from when a read first found it so.

        None of the lines it has yet: until it has that line, some before the last of them can be missing for good.
        """
        return (
            lines,
            cursor if behind.waited_from is None else {**cursor, "behind": behind.waited_from},
            False,
        )

    def end(at: dict) -> dict:
        """Return ``at``, past the last of the files, marked ended once read beside and that job's live file is gone."""
        return {**at, "ended": True} if beside is not None and files.live_gone else at

    def read_rest_streamed(left_at: dict | None) -> tuple[list[StructuredLogMessage], dict, bool]:
        """Read the rest of the lines in a streaming store, with no file left; then on in ``moved_to``'s, or end."""
        since = _get_stream_since(cursor, mark)
        streamed = _read_stream_since(cursor["path"], since, None, trigger_id=trigger.id)
        last = (streamed.last if streamed is not None else None) or since
        # The store can still be behind on what the job logged after its newest line here, while that line is that
        # new: read on there, and from when a read first found nothing newer at most ``STREAM_LAG_MAX_SECONDS`` on
        # this clock, as a triggerer's clock can be ahead of it.
        new = streamed is not None and bool(streamed.messages)
        recent = bool(last and time.time() * 1000 - last[0] < STREAM_LAG_MAX_SECONDS * 1000)
        waited_from = _get_store_wait(cursor.get("behind")) if recent and not new else None
        behind = recent and (new or waited_from is not None)
        if streamed is None and behind:
            return lines, {**after, "behind": waited_from}, False
        if (more := add_streamed(streamed)) is not None:
            more.pop("behind", None)
            return lines, more, True
        if behind:
            if new:
                return lines, {key: value for key, value in after.items() if key != "behind"}, False
            return lines, {**after, "behind": waited_from}, False
        if moved_to is None:
            return lines, {**after, "ended": True}, False
        return lines, _hand_over(trigger, cursor, moved_to, left_at), False

    # As a big live read: it can parse ``CURSOR_READ_MAX_BYTES`` of lines, and stream more looking for its file.
    if not _big_cursor_read.acquire(blocking=False):
        raise TriggerLogsBusyError
    try:
        if start:
            # Nothing read on this triggerer yet: from the start of its files.
            step = files.read_next(0, cursor, CURSOR_READ_MAX_BYTES)
            if isinstance(step, bool):
                if files.left and moved_to is not None and not step:
                    if _is_remote_handler_streaming():
                        # No file of it is left there: a streaming store keeps no copy of one, only its lines.
                        return read_rest_streamed(None)
                    return [], _hand_over(trigger, cursor, moved_to), False
                return [], cursor if step else end(cursor), step
            if step[3]:
                lines.append(StructuredLogMessage(event=missing))
            elif step[0] != 1 and _is_remote_handler_streaming():
                # A streaming store keeps no rotated file: lines before the first file here are only in its stream.
                try:
                    streamed = _read_stream_since(
                        cursor["path"],
                        _get_stream_since(cursor, [0, ""]),
                        step[1],
                        trigger_id=trigger.id,
                        waited_from=cursor.get("behind"),
                    )
                except _StoreBehind as behind:
                    return wait_for_store(behind)
                if (more := add_streamed(streamed)) is not None:
                    return lines, more, True
            found = step[:3]
        candidates = files.list_newest_first(cursor.get("part"), below=cursor.get("search"))
        # Not looked for again once a read showed lines from a streaming store after its line.
        for candidate in [] if start or "stream" in cursor else candidates:
            if files.streamed > READ_MAX_BYTES:
                # Enough looked through for one answer: the next one looks on from this file.
                return [], {**cursor, "search": candidate}, True
            if files.unreadable >= READ_MAX_UNREADABLE_FILES:
                # As a full read: older files are not asked for once the store could not read this many.
                break
            searching = candidate
            if (
                read := files.read(candidate, cursor["offset"] - mark[0], CURSOR_READ_MAX_BYTES, mark=mark)
            ) is not None:
                found = candidate, *read
                break
        position, long_line = (0, False) if start else (cursor["offset"], cursor.get("long_line", False))
        newest = None
        if found is None and files.left:
            # The newest file of the job still on the triggerer it left is read on in, as on its own triggerer: the
            # store need not have what that triggerer logged there, as while it was frozen.
            newest = files.read_newest(CURSOR_READ_MAX_BYTES)
        if found is None and files.left and newest is not None and newest[0] is None and not newest[1]:
            # Not found on the triggerer it left nor in the store, with no file of it left there: on from the start
            # of the files of the one it is on now, saying lines may be missing; until then, looked for again.
            if moved_to is None:
                # A streaming store has the lines it logged until it stopped: read on there, as no file is left.
                try:
                    streamed = _read_stream_since(
                        cursor["path"], _get_stream_since(cursor, mark), None, trigger_id=trigger.id
                    )
                except _StoreBehind:
                    return [], cursor, False
                if streamed is None:
                    return [], cursor, False
                if (more := add_streamed(streamed)) is not None:
                    return lines, more, True
                return lines, after, False
            # A streaming store has the rest of its lines there, if any. Its log server can answer again, as a
            # triggerer frozen whole resumes: read on there then.
            in_live = files.log_server_gone and not {"part", "search", "stream"} & cursor.keys()
            return read_rest_streamed(
                _get_other(files.hostname, cursor["path"], (cursor["offset"], mark)) if in_live else None
            )
        if found is None and newest is None and "part" not in cursor and "stream" not in cursor:
            # A stopping triggerer stores its live file, then empties or removes it: read on in the stored copy.
            stored = files.read_stored_live(position - mark[0], CURSOR_READ_MAX_BYTES, mark)
            if stored is not None and stored[0]:
                found = None, *stored
            elif stored is not None:
                # Read to its end: on in the live file from its start.
                live = files.read(None, 0, CURSOR_READ_MAX_BYTES) or (b"", True)
                found, position, long_line = (None, *live), 0, False
        if found is None:
            newest = newest or files.read_newest(CURSOR_READ_MAX_BYTES)
            if beside is not None and newest[0] is None and files.live_gone:
                # None of its files is left on its host.
                return read_rest_streamed(None)
            found, position, long_line = newest, 0, False
            try:
                streamed = _read_stream_since(
                    cursor["path"],
                    _get_stream_since(cursor, mark),
                    found[1],
                    trigger_id=trigger.id,
                    waited_from=cursor.get("behind"),
                )
            except _StoreBehind as behind:
                return wait_for_store(behind)
            if (more := add_streamed(streamed)) is not None:
                return lines, more, True
        name, data, ended = found
        left = CURSOR_READ_MAX_BYTES - streamed_bytes
        if len(data) > left:
            # The lines from the store took part of what one answer keeps: the rest of the file is read next time.
            data, ended = data[:left], False
        while True:
            # A rotated file ends with whole lines; the live file's last can still be being written.
            whole = len(data) if ended and name is not None else data.rfind(b"\n") + 1
            if not whole and len(data) >= left:
                if left < CURSOR_READ_MAX_BYTES:
                    # Its first line is read whole next time.
                    return lines, after, True
                # One line is longer than a read keeps: it is not shown, and the next read skips to its end.
                if not long_line:
                    lines.append(StructuredLogMessage(event=_LINE_PAST_CURSOR_READ))
                return (
                    lines,
                    {**_get_cursor_at(after, name, position + len(data), _mark(data)), "long_line": True},
                    True,
                )
            first = data.find(b"\n") + 1 if long_line else 0
            if text := data[first:whole].decode(errors="replace"):
                lines.extend(_merge_lines([text.removesuffix("\n").split("\n")]))
            mark = _mark(data[:whole]) if whole else after["mark"] if position else [0, ""]
            after = _get_cursor_at(after, name, position + whole, mark)
            left -= whole
            if name is None:
                if files.left and ended and moved_to is not None:
                    # Read to the end of its files on the triggerer it left: on in those of the one it is on now.
                    left_at = _get_other(files.hostname, cursor["path"], (after["offset"], after["mark"]))
                    return lines, _hand_over(trigger, cursor, moved_to, left_at), False
                return lines, end(after) if ended else after, not ended
            if not ended or left <= 0:
                return lines, after, True
            step = files.read_next(name, after, left)
            if isinstance(step, bool):
                if files.left and moved_to is not None and not step:
                    # Its files there end in a live file with no line, or one that can't be read: on in those of
                    # the one it is on now, saying lines may be missing when it can't, and on there too, after the
                    # file before that live file, as a rotation before its next line is told by that file's.
                    if files.log_server_gone and files.read_stored_live(0, 1, [0, ""]) is None:
                        lines.append(StructuredLogMessage(event=missing))
                    left_at = _get_other(files.hostname, cursor["path"], (after["offset"], after["mark"]))
                    return lines, _hand_over(trigger, cursor, moved_to, {**left_at, "part": name}), False
                return lines, after if step else end(after), step
            name, data, ended, gone = step
            if gone:
                lines.append(StructuredLogMessage(event=missing))
            position, long_line = 0, False
    except _RemoteReadsTimedOut:
        if found is None and isinstance(searching, int) and not isinstance(cursor.get("part"), int):
            # The files already looked through are not looked through again.
            after = {**cursor, "search": searching}
        if lines or cursor.get("slow"):
            return lines, after, False
        return [StructuredLogMessage(event=_ROTATED_READ_TIMED_OUT)], {**after, "slow": True}, False
    finally:
        _big_cursor_read.release()


def _get_cursor_at(cursor: dict, name: int | str | None, offset: int, mark: list) -> dict:
    """Return ``cursor`` moved to ``offset`` in file ``name`` (a part number, "rotated", or None: the live file)."""
    at = {
        key: value
        for key, value in cursor.items()
        if key not in ("part", "search", "stream", "behind", "long_line", "slow")
    }
    return {**at, "offset": offset, "mark": mark, **({} if name is None else {"part": name})}


class _LiveFileReplaced(Exception):
    """A cursor's live file was replaced, as by a rotation: read on in the files it was rotated to."""


class _LiveFileGone(_LiveFileReplaced):
    """A cursor's live file is not on its triggerer any more, as once stored and removed, or rotated."""


class _LogServerUnreadable(Exception):
    """A triggerer's log server did not answer as a log server does."""

    @property
    def cut_off(self) -> bool:
        """Whether its answer stopped after it began, as when the file moved before the log server opened it."""
        import requests

        return isinstance(self.__cause__, requests.exceptions.ChunkedEncodingError)


class _StoreBehind(Exception):
    """A streaming store does not have yet all the lines a token read would read from it: asked again later."""

    def __init__(self, waited_from: int | None = None):
        super().__init__()
        # When a read first found it behind, on this clock, which it is waited for from.
        self.waited_from = waited_from


class _RemoteReadsTimedOut(Exception):
    """A request read the store for ``REMOTE_READ_MAX_SECONDS``: a rotated file not read whole is read next time."""


def _check_remote_read_time() -> None:
    if (read := _reading.get()) is not None and time.monotonic() > read[1]:
        raise _RemoteReadsTimedOut


class _RotatedFiles:
    """
    An asset watcher's files on one triggerer for one answer: parts by number, "rotated", and None (live).

    ``left``: the watcher left that triggerer, or it is late, so its log server may be gone, and its live file
    can be stored, as a triggerer stores it when it stops.
    """

    def __init__(self, hostname: str, path: str, *, left: bool = False, timeout: float | None = None):
        self.hostname, self.path, self.left = hostname, path, left
        self.timeout = LATE_OWNER_TIMEOUT if left else timeout
        # Its host answered that it has no live file, nor the store a copy of it, at the last read of it.
        self.live_gone = False
        # Bytes read from the store, which reads a file from its start.
        self.streamed = 0
        self._stored: dict[int, RawLogStream] | None = None
        self._read_streams: set[int] = set()
        # The store failed to list or to give a part: a part it holds may not have been read.
        self.failed = False
        self.unreadable = 0
        # The log server of a triggerer left did not answer: each request to a host that is gone can wait out
        # its timeout, so this answer reads the rest from the store, and so do those of the next few seconds.
        self._gone_key = (hostname, posixpath.basename(posixpath.dirname(path)))
        self.log_server_gone = left and _is_log_server_gone(self._gone_key)

    def get_stored(self) -> dict[int, RawLogStream]:
        if self._stored is None:
            self._stored = self._list(f"{self.path.rpartition('/')[0]}/")
        return self._stored

    def _list(self, prefix: str) -> dict[int, RawLogStream]:
        if (parts := _list_rotated_parts(prefix)) is None:
            self.failed = True
            return {}
        return parts

    def list_newest_first(
        self, part: int | str | None, *, below: int | None = None
    ) -> Generator[int | str | None, None, None]:
        """Yield the files the file a cursor in ``part`` was in can be now, newest first."""
        if isinstance(part, int):
            # A part keeps its number.
            yield part
            return
        if below is None:
            if self.left:
                # Its triggerer may have stopped since, without rotating it.
                yield None
            yield "rotated"
            below = max(self.get_stored(), default=0) + 1
        yield from sorted((number for number in {below, *self.get_stored()} if number <= below), reverse=True)

    def read(
        self, name: int | str | None, start: int, max_bytes: int, *, mark: list | None = None
    ) -> tuple[bytes, bool] | None:
        """
        Return at most ``max_bytes`` of file ``name`` from ``start``, and whether it ends there; None if it is not there.

        With ``mark``, the file is only the cursor's if the bytes at ``start`` are its line, which is not returned.
        """
        marked = mark[0] if mark else 0
        if isinstance(name, int):
            read = self.read_log_server(get_trigger_log_part_path(self.path, name), start, marked + max_bytes)
            if not (read and read[0]):
                # Not on the triggerer, or emptied there once stored, as with delete_local_logs off.
                read = self._read_store(name, start, marked + max_bytes, mark)
        else:
            path = self.path if name is None else get_trigger_log_rotated_path(self.path)
            read = self.read_log_server(path, start, marked + max_bytes)
            if name is None and self.left and not (read and len(read[0]) > marked):
                # Stored when its triggerer stopped, which then empties or removes it.
                read = self._read_store(None, start, marked + max_bytes, mark) or read
            if name is None:
                self.live_gone = read is None and not self.log_server_gone
        if read is None or not mark:
            return read
        data, ended = read
        if len(data) < marked or not _is_marked(data[:marked], mark):
            return None
        return data[marked:], ended

    def read_newest(self, max_bytes: int) -> tuple[int | str | None, bytes, bool]:
        """Return the newest rotated file from its start, or the live file when there is none."""
        for name in itertools.islice((name for name in self.list_newest_first(None) if name is not None), 3):
            if (read := self.read(name, 0, max_bytes)) is not None:
                return name, *read
        return None, *(self.read(None, 0, max_bytes) or (b"", True))

    def read_next(
        self, name: int | str, cursor: dict, max_bytes: int
    ) -> tuple[int | str | None, bytes, bool, bool] | bool:
        """
        Return the file after rotated file ``name`` from its start, and whether a file between them is gone.

        Else whether the next answer should read on at once: not for a live file with no whole line yet, which a
        cursor at its start could not tell from one rotated since.
        """
        # Newest first: a file rotated between two of these reads is met twice, never missed.
        live = self.read(None, 0, max_bytes) or (b"", True)
        missed = False
        if name == "rotated":
            if self.read(name, cursor["offset"] - cursor["mark"][0], 1, mark=cursor["mark"]) != (b"", True):
                return True
        elif isinstance(name, int):
            rotated = self.read("rotated", 0, max_bytes)
            if (read := self.read(name + 1, 0, max_bytes)) is not None:
                return name + 1, *read, False
            for number in sorted(number for number in self.get_stored() if number > name + 1):
                if (read := self.read(number, 0, max_bytes)) is not None:
                    return number, *read, True
            # Part ``name + 1`` can be one the store failed to list or give.
            missed = self.failed
            if rotated and rotated[0] and not _starts_alike(rotated[0], live[0]):
                return "rotated", *rotated, missed
        if b"\n" not in live[0]:
            # Unless the read stopped short of its first line's end.
            return not live[1]
        return None, *live, missed

    def read_stored_live(self, start: int, max_bytes: int, mark: list) -> tuple[bytes, bool] | None:
        """Return the live file as stored, as ``read`` does with ``mark``; None if it is not, or not the cursor's."""
        read = self._read_store(None, start, mark[0] + max_bytes, mark)
        if read is None or len(read[0]) < mark[0] or not _is_marked(read[0][: mark[0]], mark):
            return None
        return read[0][mark[0] :], read[1]

    def _get_stored_live(self) -> RawLogStream | None:
        if _is_remote_handler_streaming():
            return None
        _check_remote_read_time()
        try:
            sources, streams = _read_remote_streams(self.path, tail_lines=1)
        except Exception:
            return None
        if len(streams) == 1 and not sources:
            # HDFS names no file when it reads one at its exact path.
            return streams[0]
        return next((stream for source, stream in zip(sources, streams) if source.endswith(self.path)), None)

    def read_log_server(self, path: str, start: int, max_bytes: int) -> tuple[bytes, bool] | None:
        """Return what ``read`` does, from the log server; when it fails, raise, or None for a triggerer left."""
        if self.log_server_gone:
            return None
        try:
            response = fetch_logs_from_service(
                get_log_server_url(self.hostname, path, LogType.TRIGGER),
                path,
                headers={"Range": f"bytes={start}-{start + max_bytes - 1}"},
                **({"timeout": self.timeout} if self.timeout else {}),
            )
            data = _read_body(response, max_bytes) if response.status_code == 206 else b""
        except Exception as e:
            if self.left:
                self.log_server_gone = True
                if isinstance(e, requests.exceptions.Timeout):
                    _note_log_server_gone(self._gone_key)
                return None
            raise _LogServerUnreadable(path) from e
        if response.status_code == 404:
            return None
        if response.status_code == 416:
            # Nothing at or past ``start``.
            return b"", True
        size = response.headers.get("content-range", "").rpartition("/")[2]
        if response.status_code != 206 or not size.isdigit():
            if self.left:
                return None
            raise _LogServerUnreadable(path)
        return data, start + len(data) >= int(size)

    def _read_store(
        self, part: int | None, start: int, max_bytes: int, mark: list | None
    ) -> tuple[bytes, bool] | None:
        """Read a stored part (None: the live file) from its start, keeping only the bytes from ``start``; None if not."""
        stream: RawLogStream | None
        if part is None:
            stream = self._get_stored_live()
        elif part in self.get_stored() and part not in self._read_streams:
            self._read_streams.add(part)
            stream = self.get_stored()[part]
        else:
            # Stored since the listing, or read already: a stream is read once.
            stream = self._list(get_trigger_log_part_path(self.path, part)).get(part)
        if stream is None:
            return None
        kept: list[bytes] = []
        position = size = 0
        try:
            for line in stream:
                _check_remote_read_time()
                if not position and _count_unreadable([line]):
                    # The store answered with a notice that it could not read the part, not with the part.
                    self.failed = True
                    self.unreadable += 1
                    return None
                chunk = _get_line_bytes(line)
                position += len(chunk)
                self.streamed += len(chunk)
                if position <= start:
                    continue
                kept.append(chunk[max(len(chunk) - (position - start), 0) :])
                size += len(kept[-1])
                if mark and size >= mark[0] and len(kept) == 1 and not _is_marked(kept[0][: mark[0]], mark):
                    return None
                if size >= max_bytes:
                    break
            else:
                return b"".join(kept), True
        except _RemoteReadsTimedOut:
            raise
        except Exception:
            # The store failed: the file is as good as gone, which the notice says.
            self.failed = True
            self.unreadable += 1
            return None
        finally:
            stream.close()
        return b"".join(kept)[:max_bytes], False


def _is_log_server_gone(key: tuple[str, str]) -> bool:
    with _log_servers_gone_lock:
        return time.monotonic() < _log_servers_gone.get(key, 0)


def _note_log_server_gone(key: tuple[str, str]) -> None:
    now = time.monotonic()
    with _log_servers_gone_lock:
        for gone in [gone for gone, until in _log_servers_gone.items() if until <= now]:
            del _log_servers_gone[gone]
        _log_servers_gone[key] = now + LOG_SERVER_GONE_SECONDS


def _list_rotated_parts(prefix: str) -> dict[int, RawLogStream] | None:
    """Return the watcher's parts stored under ``prefix`` by number; None when the store could not list them."""
    if _is_remote_handler_streaming():
        return {}
    _check_remote_read_time()
    try:
        sources, streams = _read_remote_streams(prefix, tail_lines=1)
    except Exception:
        return None
    if not streams:
        # Stores answer "nothing here" with a message or the bare path; only a "could not" one is a failure.
        return None if any(source.lower().startswith(_STORE_FAILED) for source in sources) else {}
    if len(sources) != len(streams):
        # HDFS names no file when it reads one at its exact path.
        if len(streams) == 1 and not sources and (m := _PART_NUMBER.search(prefix)):
            return {int(m[1]): streams[0]}
        return None
    return {
        int(m[1]): stream for source, stream in zip(sources, streams) if (m := _PART_NUMBER.search(source))
    }


def _starts_alike(data: bytes, other: bytes) -> bool:
    head = min(len(data), len(other), _MARK_MAX_BYTES)
    return head > 0 and data[:head] == other[:head]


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
    *,
    tail_lines: int,
    others: Iterable[tuple[str, tuple[int, str | None], bool]] = (),
    others_by_name: bool = False,
    **read: Any,
) -> list[StructuredLogMessage]:
    """Read a log's copies, then each of ``others``: with ``others_by_name``, each is stored under its own name."""
    sources, lines, size = _read_sources(tail_lines=tail_lines, max_bytes=READ_MAX_BYTES, **read)
    more_sources, more_lines, size = _read_others(
        others, tail_lines=tail_lines, size=size, stored=sources if others_by_name else ()
    )
    sources.extend(more_sources)
    lines.extend(more_lines)
    if size > READ_MAX_BYTES:
        sources.append(_NOT_READ_PAST_CAP)
    return _build_tail(sources, lines, tail_lines=tail_lines)


def _read_others(
    others: Iterable[tuple[str, tuple[int, str | None], bool]],
    *,
    tail_lines: int,
    size: int,
    stored: Sequence[str] = (),
) -> tuple[list[str], list[list[str]], int]:
    """
    Read each of ``others``, a job's file, live from its host (briefly if late), after ``size`` bytes read.

    One whose host does not answer is said not to be read only if it can hold lines no store has, as
    ``_may_hold_unstored`` tells from the ``stored`` sources.
    """
    sources: list[str] = []
    lines: list[list[str]] = []
    for path, job, late in others:
        if size >= READ_MAX_BYTES:
            break
        # A cursor reads on in the owner's file only: another host's file of the same name does not move it.
        reset = _live_ends.set({})
        try:
            job_sources, job_lines, job_size = _read_sources(
                stored=path,
                local=[],
                live=path,
                owner=job,
                remote=False,
                live_missing_ok=True,
                live_late=late,
                live_named=_may_hold_unstored(job[1], path, stored),
                tail_lines=tail_lines,
                max_bytes=READ_MAX_BYTES - size,
            )
        finally:
            _live_ends.reset(reset)
        sources.extend(job_sources)
        lines.extend(job_lines)
        size += job_size
    return sources, lines, size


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


def _task_job_id_from_source(source: str) -> int | None:
    # A store can encode or shorten the try log's path in a name, but keeps its ``.trigger.<job id>.log`` end.
    _, found, rest = source.rpartition(f".{LogType.TRIGGER.value}.")
    if not found:
        return None
    candidate = rest.partition(".")[0].split("/", 1)[0]
    return int(candidate) if candidate.isascii() and candidate.isdigit() else None


def _partition_task_remote(
    sources: list[str], streams: list[RawLogStream]
) -> tuple[dict[int, tuple[list[str], list[RawLogStream]]], tuple[list[str], list[RawLogStream]]]:
    by_job: dict[int, tuple[list[str], list[RawLogStream]]] = {}
    unkeyed_sources: list[str] = []
    unkeyed_streams: list[RawLogStream] = []
    for src, stream in zip(sources, streams):
        job_id = _task_job_id_from_source(src)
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
    others: Iterable[tuple[str, tuple[int, str | None], bool]],
    tail_lines: int,
    session: Session,
) -> list[StructuredLogMessage]:
    """
    Read a task trigger's remote streams by prefix once, or by job name if listing is not permitted.

    Then the files of ``others`` live, as ``_read_tail`` does: a triggerer sends its lines to the store a little
    after it logs them, and one late to heartbeat not at all until it is back.
    """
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
            partitioned, unkeyed = _partition_task_remote(listed_sources, listed_streams)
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
    more_sources, more_lines, _ = _read_others(others, tail_lines=tail_lines, size=size)
    sources.extend(more_sources)
    lines.extend(more_lines)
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
    served = _get_served_jobs(trigger, session=session)
    # The newest job on each host that serves files, live or late: it can have run the watcher before the owner.
    newest_on_host: dict[str, int] = {}
    for job_id, (hostname, _) in served.items():
        newest_on_host[hostname] = max(job_id, newest_on_host.get(hostname, job_id))
    running = set(newest_on_host.values())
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
        on_live_host = _get_jobs_on_live_hosts(fallback_jobs, session=session)
        job_ids = list(
            dict.fromkeys(
                [
                    *([last_job_id] if last_job_id is not None else []),
                    *fallback_jobs,
                    *on_live_host,
                    *running,
                    *local_only,
                ]
            )
        )
        if eager and not job_ids:
            return _read_tail(stored=trigger_dir, local=jobless_local, tail_lines=tail_lines)
    else:
        on_live_host = _get_jobs_on_live_hosts(since=since, session=session)
        discovered = set(local_by_job) | set(remote_by_job) | set(on_live_host) | running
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

    live_hosts = {**{job_id: (hostname, False) for job_id, hostname in on_live_host.items()}, **served}
    ends: dict[int, datetime.datetime] | None = None
    for idx, job_id in enumerate(job_ids):
        if read >= READ_MAX_BYTES:
            _append_skipped_job_notices(
                sources,
                skipped=skipped_cap_jobs,
                more_jobs=more_jobs,
                fallback_jobs=fallback_jobs,
                local_only=bool(skipped_cap_jobs)
                and all(j not in remote_by_job and j not in on_live_host for j in skipped_cap_jobs),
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
        live_on, late = _live_on(job_id, owner, live_hosts, owner_late=not trigger.is_owner_alive())
        live = get_trigger_log_relative_path(trigger.id, job_id) if live_on else None
        # Another job's file whose host does not answer is said not to be read only if it can hold lines no store has.
        named = is_owner or (
            live_on is not None
            and live is not None
            and _may_hold_unstored(live_on[1], live, remote_by_job.get(job_id, ([], []))[0])
        )
        if fallback:
            job_remote = remote
            job_remote_result = None
            stored = get_trigger_log_relative_path(trigger.id, job_id)
        elif eager:
            job_remote = remote
            job_remote_result = None
            stored = f"{get_trigger_log_dir(trigger.id, job_id)}/"
        else:
            # The listing is what the store had for the job; a read again lists it anew, as a part can be stored
            # meanwhile, even for a job the listing had nothing of yet.
            job_remote_result = remote_by_job.get(job_id, ([], []))
            job_remote = remote
            # A streaming handler keeps one stream per job, named after the live file: read again by name.
            stored = (
                get_trigger_log_relative_path(trigger.id, job_id)
                if streaming
                else f"{get_trigger_log_dir(trigger.id, job_id)}/"
            )
        job_sources, job_lines, size = _read_sources(
            stored=stored,
            local=local_by_job.get(job_id, []),
            live=live,
            owner=live_on,
            live_missing_ok=not is_owner,
            live_late=late,
            live_named=named,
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
            and all(j not in remote_by_job and j not in on_live_host for j in skipped_cap_jobs),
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


def _get_jobs_on_live_hosts(
    job_ids: Iterable[int] | None = None,
    *,
    since: datetime.datetime | None = None,
    session: Session,
) -> dict[int, str]:
    """
    Return these triggerer jobs whose log server is up, with their host.

    That is every live job, as one that ran a watcher before another job took it or it was paused, and the
    last job to stop on each host a live triggerer runs on: a triggerer restarted in place uploads the killed
    job's files a health check threshold after it starts, and until then its log server serves them.
    """
    alive = Job.is_alive_clause(["TriggererJob"])
    live_hosts = select(Job.hostname).where(Job.job_type == "TriggererJob", alive, Job.hostname.is_not(None))
    where_clauses = [
        Job.job_type == "TriggererJob",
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
            alive.label("alive"),
            func.row_number()
            .over(partition_by=(Job.hostname, alive), order_by=(Job.latest_heartbeat.desc(), Job.id.desc()))
            .label("rn"),
        )
        .where(*where_clauses)
        .subquery()
    )
    stmt = select(ranked.c.id, ranked.c.hostname).where(or_(ranked.c.alive, ranked.c.rn == 1))
    return {job_id: hostname for job_id, hostname in session.execute(stmt) if hostname is not None}


def _get_served_jobs(trigger: Trigger, *, session: Session) -> dict[int, tuple[str, bool]]:
    """
    Return the triggerer jobs since the trigger was created whose files a log server serves now.

    A triggerer's log server serves every file on its host while it runs: its own, those it logged before another took
    its triggers, and those of the jobs before it on that host, as after a restart in place. Each job comes with its
    host and whether that host's triggerer is late to heartbeat (read briefly, as a late owner is). With remote
    logging, a job that stopped cleanly is not one: it uploaded its files as it stopped, and is read from the store.
    """
    threshold = conf.getfloat("triggerer", "triggerer_health_check_threshold")
    not_stopped_cleanly = or_(Job.end_date.is_(None), Job.state.is_(None), Job.state != JobState.SUCCESS)
    now = timezone.utcnow()
    hosts = (
        select(Job.hostname, func.max(Job.latest_heartbeat).label("latest_heartbeat"))
        .where(
            Job.job_type == "TriggererJob",
            Job.end_date.is_(None),
            Job.latest_heartbeat > now - datetime.timedelta(seconds=threshold * LATE_OWNER_READ_THRESHOLDS),
        )
        .group_by(Job.hostname)
        .subquery()
    )
    rows = session.execute(
        select(Job.id, Job.hostname, hosts.c.latest_heartbeat)
        .join(hosts, hosts.c.hostname == Job.hostname)
        .where(
            Job.job_type == "TriggererJob",
            Job.latest_heartbeat >= trigger.created_date,
            *([not_stopped_cleanly] if get_remote_task_log() is not None else []),
        )
    )
    late_before = now - datetime.timedelta(seconds=threshold)
    return {job_id: (hostname, latest <= late_before) for job_id, hostname, latest in rows}


def _live_on(
    job_id: int,
    owner: tuple[int, str | None] | None,
    served: dict[int, tuple[str, bool]],
    *,
    owner_late: bool,
) -> tuple[tuple[int, str | None] | None, bool]:
    """Return where a job's file is read live, the owner's triggerer or its own host's, and whether that is late."""
    if owner is not None and owner[0] == job_id:
        return owner, owner_late
    if job_id in served:
        hostname, late = served[job_id]
        return (job_id, hostname), late
    return None, False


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
    live_named: bool = True,
    jobless_only: bool = False,
    keep_per_stream: bool = False,
    unreadable_left: int = READ_MAX_UNREADABLE_FILES,
) -> tuple[list[str], list[list[str]], int]:
    """
    Read every copy of a log, keeping the newest ``max_bytes`` of each; also return the bytes read.

    ``local`` paths are read with the files whose name they start. With ``trigger_id``, a watcher's files on
    one triggerer: its held and rotated files too, and the remote ones newest first until they hold enough. Without
    ``live_named``, a live file whose host does not answer is not said to be unread.
    """
    sources: list[str] = []
    streams: list[list[str]] = []
    # Copies, which can be the live file or stream it, are read first: a cursor starts where the live read ends.
    local_sources: list[str] = []
    local_kept: list[tuple[list[str], int]] = []
    base = os.path.realpath(conf.get("logging", "base_log_folder"))
    for relative_path in local:
        found_sources, found_streams = read_local_logs(relative_path)
        local_sources.extend(os.path.relpath(source, base) for source in found_sources)
        local_kept.extend(_keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in found_streams)

    def read_remote(
        live_end: tuple[int, list] | None = None,
        last: str | None = None,
        listed: tuple[list[str], list[RawLogStream]] | None = None,
    ) -> tuple[list[str], list[tuple[list[str], int]]]:
        try:
            if listed is not None:
                remote_sources, remote_streams = listed
            else:
                remote_sources, remote_streams = (
                    _read_remote_streams(stored, tail_lines=tail_lines) if remote else ([], [])
                )
            if live_end is not None:
                remote_streams = [_stop_at_live_line(stream, live_end[1], last) for stream in remote_streams]
                if live is not None and not live_end[1][0] and len(remote_sources) == len(remote_streams):
                    # The live file had no line yet: a cursor starts where the newest part shown ends.
                    remote_streams = [
                        _note_part_end(stream, get_trigger_log_part_path(live, int(m[1])))
                        if (m := _PART_NUMBER.search(source))
                        else stream
                        for source, stream in zip(remote_sources, remote_streams)
                    ]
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
                    remote_kept.append(
                        _keep_newest_files(streams_of, tail_lines=tail_lines, max_bytes=max_bytes)
                    )
            elif trigger_id is None:
                remote_kept = [_keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in diverted]
            else:
                # A handler can answer a job it has no stream for with a notice stamped now.
                of_trigger = [_filter_lines(stream, "trigger_id", trigger_id) for stream in diverted]
                if keep_per_stream:
                    remote_kept = [
                        _keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in of_trigger
                    ]
                else:
                    remote_kept = [_keep_newest_files(of_trigger, tail_lines=tail_lines, max_bytes=max_bytes)]
            remote_sources = [*remote_sources, *notices]
        except Exception as e:
            remote_sources, remote_kept = [f"{_REMOTE_READ_FAILED}: {e}"], []
        return remote_sources, remote_kept

    # A listing already read for every job is the first answer; a read again asks the store anew.
    remote_sources, remote_kept = read_remote(listed=remote_result)
    # A file store's part is renamed from the rotated file before it is stored: while it uploads it is on the owner.
    in_parts = trigger_id is not None and remote and stored.endswith("/")
    found = 0
    joined = False
    owner_read = False
    # Whether the triggerer had a file older than the live one: lines rotated off it are past such a file.
    older_read = False
    # Reads the file the triggerer leaves once the live file rotated: a source says it is there, or was not read.
    read_rotated_mark: Callable[[], tuple[list[str], str]] | None = None
    live_end = last = None
    if live is not None and owner is not None and (hostname := owner[1]):
        owner_read = True
        timeout = LATE_OWNER_TIMEOUT if live_late else None
        read_live = functools.partial(
            _read_late_live_tail_lines if live_late else _read_live_tail_lines, named=live_named
        )
        lines, source = read_live(
            live, hostname, tail_lines=tail_lines, missing_ok=live_missing_ok or live_late, timeout=timeout
        )
        if source:
            sources.append(source)
        streams.append(lines)
        found = len(lines)
        live_end = (_live_ends.get() or {}).get(live)
        # The line its cursor marks: none read after the live file is shown past it.
        last = lines[-1] if lines else None
        # Older lines until they are uploaded: a release held them, or the local size cap moved them aside.
        older_paths = [get_trigger_log_held_path(live), get_trigger_log_rotated_path(live)]
        if in_parts:
            newest = max((int(m.group(1)) for m in map(_PART_NUMBER.search, remote_sources) if m), default=0)
            older_paths += [get_trigger_log_part_path(live, newest + n) for n in (1, 2)]
        for older_path in older_paths:
            # Not asked again once it could not be read.
            if (
                trigger_id is None
                or found >= tail_lines
                or source.startswith("Could not read")
                or _has_failed_in_read(hostname)
            ):
                break
            older, older_source = read_live(
                older_path, hostname, tail_lines=tail_lines - found, missing_ok=True, timeout=timeout
            )
            # Found, or not read: only a file that is not there answers with no source.
            older_read = older_read or bool(older or older_source)
            if live_end is not None:
                rotated_to, older, live_end, last = _keep_lines_to_live_end(older, older_path, live_end, last)
                if rotated_to:
                    # The live file, rotated during this read: its lines past the live read's are the newest. The
                    # file before it is no longer here, and is read from the store below.
                    sources.append(older_source)
                    lines.extend(older)
                    found += len(older)
                    continue
            if older:
                sources.append(older_source)
                streams.append(older)
                found += len(older)
                joined = joined or older_path in older_paths[2:3]
        if live_end is not None and (ends := _live_ends.get()) is not None:
            ends[live] = live_end
        if (reads := _live_reads.get()) is not None:
            # Only a file the log server has, or might have as it did not answer, is read on in by a cursor.
            if _has_failed_in_read(hostname):
                reads[hostname, live] = None
            elif live_end is not None and (lines or source):
                reads[hostname, live] = live_end
        read_rotated_mark = functools.partial(
            read_live,
            get_trigger_log_rotated_mark_path(live),
            hostname,
            tail_lines=1,
            missing_ok=True,
            timeout=timeout,
        )
    if in_parts and owner_read and found < tail_lines and not joined:
        # Still short, and the part after the newest listed was not on the triggerer: stored during this read, and
        # removed there even while the next one uploads, it is listed now. It can be the live file, rotated since
        # its read: the cursor reads its lines past the live read's end.
        again_sources, again_kept = read_remote(live_end, last)
        remote_kept = [*remote_kept, *again_kept]
        failed = [x for x in again_sources if x.startswith(_REMOTE_READ_FAILED) and x not in remote_sources]
        remote_sources = [*remote_sources, *failed]
    elif (
        trigger_id is not None
        and remote
        and not in_parts
        and found < tail_lines
        and (oldest := next((lines[0] for lines in reversed(streams) if lines), None)) is not None
        # Not asked again once it could not be read.
        and not any(source.startswith(_REMOTE_READ_FAILED) for source in remote_sources)
        and not (
            stored_before := _get_lines_before(
                stored_lines := [line for lines, _ in remote_kept for line in lines], oldest
            )
        )[1]
        # Lines can only be rotated off once the job logged lines before the oldest file read there: the store has
        # some, a file older than the live one was there, or the triggerer marked a rotation, as it does when the
        # handler can remove the rotated file once uploaded. Else the live file is all it logged, and the store is
        # only behind.
        and (
            stored_before[0] or older_read or (read_rotated_mark is not None and bool(read_rotated_mark()[1]))
        )
    ):
        # A streaming store, read by the live file's name, keeps no rotated file and gets each line a little after
        # it is logged: lines rotated off the triggerer between its read and the triggerer's are in neither, even
        # when it had no line of the job yet. Read it again, up to the first line of the oldest file read from the
        # triggerer.
        again_sources, again_kept = read_remote()
        again_lines = [line for lines, _ in again_kept for line in lines]
        before, joined = _get_lines_before(again_lines, oldest)
        # What both reads have before it: the second, of the store's newest lines, can start after the first ends,
        # and lines between them are then shown only if the second has too few.
        remote_kept = [(stored_before[0], sum(size for _, size in [*remote_kept, *again_kept])), (before, 0)]
        apart = bool(stored_lines) and (not again_lines or _is_logged_after(again_lines[0], stored_lines[-1]))
        if not joined or (apart and len(before) + found < tail_lines):
            remote_sources = [*remote_sources, _ROTATED_OFF_NOT_STORED]
        failed = [x for x in again_sources if x.startswith(_REMOTE_READ_FAILED) and x not in remote_sources]
        remote_sources = [*remote_sources, *failed]
    if (
        live is not None
        and live_end is not None
        and not live_end[1][0]
        and not in_parts
        and not any(streams)
        and (stream_ends := [lines[-1] for lines, _ in remote_kept if lines])
        and (ends := _live_ends.get()) is not None
    ):
        # No line on the triggerer to mark, only a streaming store's: a cursor reads on after its newest.
        stream_end = _get_line_bytes(max(stream_ends, key=lambda line: _get_stream_mark(line)[:1]))
        ends[live] = (len(stream_end), _mark(stream_end))
    sources.extend([*remote_sources, *local_sources])
    kept = [*remote_kept, *(_keep_newest(stream, max_bytes, max_lines=tail_lines) for stream in streams)]
    kept.extend(local_kept)
    return sources, [lines for lines, _ in kept], sum(size for _, size in kept)


def _stop_at_live_line(lines: Iterable[str], mark: list, last: str | None) -> Generator[str, None, None]:
    """
    Yield a stored file's lines, but none past ``last``, the line ``mark`` marks, where the lines shown end.

    The file the live file was rotated to has that line; a file whose first line was logged after it, one the live
    file was rotated to later, has none to show.
    """
    for index, line in enumerate(lines):
        if not index and last is not None and _is_logged_after(line, last):
            return
        yield line
        if _is_marked(_get_line_bytes(line), mark):
            return


def _keep_lines_to_live_end(
    lines: list[str], path: str, live_end: tuple[int, list], last: str | None
) -> tuple[bool, list[str], tuple[int, list], str | None]:
    """
    Return whether a file read after the live file is the one it was rotated to, its lines, and the new end and line.

    None of its lines are past ``last``. The file the live file was rotated to has that line: its lines after it are
    shown, which end where its read ends, as the file can be gone by the next read. A file whose first line was
    logged after it has none to show.
    """
    for index, line in enumerate(lines):
        if _is_marked(_get_line_bytes(line), live_end[1]):
            return True, lines[index + 1 :], (_live_ends.get() or {}).get(path, live_end), lines[-1]
    if lines and last is not None and _is_logged_after(lines[0], last):
        return False, [], live_end, last
    return False, lines, live_end, last


def _is_logged_after(line: str, other: str) -> bool:
    """Whether a line of a file was logged after another, by their times as the file has them, to the microsecond."""
    first, second = (
        getattr(next(_merge_lines([[text.removesuffix("\n")]]), None), "timestamp", None)
        for text in (line, other)
    )
    return first is not None and second is not None and first > second


def _get_lines_before(stream: list[str], line: str) -> tuple[list[str], bool]:
    """
    Return a stream's lines before ``line``, the first of the oldest file read from the triggerer, and if it gets there.

    It gets there if it has that line, or lines logged both before and after it. Not if its newest line is older, nor
    if its oldest is newer, as a newest-lines read of a store that got more lines since: lines between them can be
    missing. A line with no time is not looked for: all of the stream.
    """
    if not (mark := _get_stream_mark(line)):
        return stream, True
    end = len(stream)
    for i in reversed(range(len(stream))):
        if not (other := _get_stream_mark(stream[i])):
            continue
        if other[0] > mark[0] + 1:
            # Logged after it: the triggerer's files have it.
            end = i
        elif other[0] < mark[0] - 1:
            return stream[:end], end < len(stream)
        elif other[1] == mark[1]:
            return stream[:i], True
    return stream[:end], False


def _note_part_end(lines: Iterable[str], path: str) -> Generator[str, None, None]:
    """Yield a stored part's lines; once all are read, note where it ends, as a live read notes the live file's."""
    position, last, whole = 0, b"", True
    for line in lines:
        yield line
        whole = whole and line.startswith("{")
        last = _get_line_bytes(line)
        position += len(last)
    if whole and (ends := _live_ends.get()) is not None:
        ends[path] = (position, _mark(last))


def _get_line_bytes(line: str) -> bytes:
    """Return a stored line as it is in its file: a store gives it with its newline (GCS) or without (S3)."""
    return line.removesuffix("\n").encode() + b"\n"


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
        if (key := _get_copy_key(message)) is None:
            yield message
            continue
        event, ms = key
        if any(seen.get((event, ms + d), stream) != stream for d in (0, -1, 1)):
            continue
        seen[(event, ms)] = stream
        if len(seen) > _SEEN_MAX:
            # Lines arrive in time order, so a copy is always of a recent line.
            for key in list(itertools.islice(seen, _SEEN_MAX // 2)):
                del seen[key]
        yield message


def _get_copy_key(message: StructuredLogMessage) -> tuple[str, int] | None:
    """Return a line's fields but its time, and its time to the millisecond, which a stream can keep it to."""
    if message.timestamp is None:
        return None
    # The whole line but its time: lines that share only their text are not copies.
    fields = message.model_dump(mode="json", exclude={"timestamp"}, exclude_none=True)
    return json.dumps(fields, sort_keys=True, default=str), int(message.timestamp.timestamp() * 1000)


def _is_stream_marked(message: StructuredLogMessage, stream_mark: list) -> bool:
    """Whether a streamed line is the one ``stream_mark`` marks, its time kept to the millisecond either way."""
    if (key := _get_copy_key(message)) is None or not stream_mark:
        return False
    return (
        hashlib.sha256(key[0].encode()).hexdigest()[:16] == stream_mark[1]
        and abs(key[1] - stream_mark[0]) <= 1
    )


def _get_stream_since(cursor: dict, mark: list) -> list | None:
    """
    Return the line a cursor reads on after in a streaming store, as ``_get_stream_mark`` marks it.

    The last line a read showed from the store, else the one its ``mark`` marks; [] before the first line, and
    None for a line with no time, which the store can't be searched for.
    """
    if "stream" in cursor:
        return cursor["stream"]
    if not mark[0]:
        return []
    return mark[2:] or None


class _Streamed(NamedTuple):
    """A watcher's lines read from a streaming store, their bytes, the mark of the last with a time, and if more."""

    messages: list[StructuredLogMessage]
    size: int
    last: list
    more: bool


def _read_stream_since(
    path: str, since: list | None, until: bytes | None, *, trigger_id: int, waited_from: int | None = None
) -> _Streamed | None:
    """
    Return a watcher's lines that a streaming store holds after the line ``since`` marks, up to the first of ``until``.

    With an empty ``since``, from the stream's first line; with no ``until``, to its last. Lines of more than
    ``CURSOR_READ_MAX_BYTES`` are cut after the last that fits, and it says there are more. None when the handler
    does not stream, or its newest ``STREAM_READ_MAX_LINES`` lines don't have that line. Raises ``_StoreBehind``
    while ``until`` has no whole line, or the store not yet its first line, for at most ``STREAM_LAG_MAX_SECONDS``
    after ``waited_from``, when a read first found it so, by this clock; past that, the lines it has before it and
    that lines may be missing.
    """
    if since is None or not _is_remote_handler_streaming():
        return None
    if until is not None and b"\n" not in until:
        # Where the lines it reads end is told by the first line of the file read on from: until it has one.
        raise _StoreBehind
    end = _get_stream_mark(until[: until.find(b"\n")]) if until is not None else []
    tail_lines = STREAM_READ_FIRST_LINES
    while True:
        _check_remote_read_time()
        try:
            sources, streams = _read_remote_streams(path, tail_lines=tail_lines)
            lines = [line for stream in streams for line in _filter_lines(stream, "trigger_id", trigger_id)]
        except _RemoteReadsTimedOut:
            raise
        except Exception:
            return None
        if any(map(_is_unread, sources)):
            return None
        if not since:
            # From the first line, once the answer holds them all.
            start = -1 if len(lines) < tail_lines else None
        else:
            # Parsed one at a time: only the lines shown are kept parsed, however many the store gave to find it.
            start = next(
                (i for i in reversed(range(len(lines))) if _is_stream_marked(_parse_line(lines[i]), since)),
                None,
            )
        if start is not None:
            rest = lines[start + 1 :]
            after, after_lines, more, at_end = _take_read_size(rest, end)
            if more:
                # More than one answer keeps: the next one reads on after the last line of this one.
                return _get_streamed(after, after_lines, more=True)
            if at_end or not end:
                return _get_streamed(after, after_lines, more=False)
            # A live file rotated more often than the store catches up always starts with a line this new: waited for
            # from when a read first found the store without it, however often the files rotate meanwhile.
            if (waited_from := _get_store_wait(waited_from)) is not None:
                raise _StoreBehind(waited_from)
            streamed = _get_streamed(after, after_lines, more=False)
            return streamed._replace(messages=[*after, StructuredLogMessage(event=_ROTATED_LINES_NOT_FOUND)])
        if len(lines) < tail_lines or tail_lines >= STREAM_READ_MAX_LINES:
            # The store has no more lines, or none older that a request reads.
            return None
        tail_lines = min(tail_lines * 4, STREAM_READ_MAX_LINES)


def _get_store_wait(waited_from: int | None) -> int | None:
    """
    Return when a wait for a streaming store began: ``waited_from``, or now; None once it lasted the most it can.

    In milliseconds on this clock, never later than now: a line's time is on its triggerer's clock, which can be
    ahead or behind, so a wait is never measured from one.
    """
    now = int(time.time() * 1000)
    began = min(waited_from, now) if isinstance(waited_from, int) else now
    return began if now - began < STREAM_LAG_MAX_SECONDS * 1000 else None


def _get_streamed(messages: list[StructuredLogMessage], lines: list[str], *, more: bool) -> _Streamed:
    last = next((mark for mark in map(_get_stream_mark, reversed(lines)) if mark), [])
    return _Streamed(messages, sum(len(_get_line_bytes(line)) for line in lines), last, more)


def _parse_line(line: str) -> StructuredLogMessage:
    """Parse a stored line, as ``_merge_lines`` does each line of one stream."""
    return next(_merge_lines([[line]]), None) or StructuredLogMessage(event=line)


def _take_read_size(lines: list[str], end: list) -> tuple[list[StructuredLogMessage], list[str], bool, bool]:
    """
    Return the lines before the one ``end`` marks, parsed and as given, whether more are left, and if it is there.

    Never one logged after it, which a store that lacks it can have: those are read in the file it starts. At
    most ``CURSOR_READ_MAX_BYTES`` of them: when there are more, up to the last that fits with a time, at least
    one, as a line longer than that is shown alone; all, when none of those has a time.
    """
    messages: list[StructuredLogMessage] = []
    size = 0
    fit = None
    for count, line in enumerate(lines, 1):
        message = _parse_line(line)
        if _is_stream_marked(message, end):
            return messages, lines[: len(messages)], False, True
        if end and message.timestamp is not None and int(message.timestamp.timestamp() * 1000) > end[0] + 1:
            break
        size += len(_get_line_bytes(line))
        if size > CURSOR_READ_MAX_BYTES and fit is not None:
            return messages[:fit], lines[:fit], True, False
        messages.append(message)
        if message.timestamp is not None:
            fit = count
    return messages, lines[: len(messages)], False, False


def _read_live_tail_lines(
    relative_path: str,
    hostname: str,
    *,
    tail_lines: int,
    missing_ok: bool,
    timeout: float | None,
    named: bool = True,
) -> tuple[list[str], str]:
    """
    Read at least ``tail_lines`` whole lines from the end of a live file, or all of it if it has fewer.

    Without ``named``, a log server that does not answer is not said to be unread, unless a read named so asks it.
    """
    max_bytes = tail_lines * LIVE_TAIL_BYTES_PER_LINE
    while True:
        lines, source, whole_file = _read_live_tail(
            relative_path, hostname, max_bytes=max_bytes, missing_ok=missing_ok, timeout=timeout, named=named
        )
        if whole_file or len(lines) >= tail_lines or max_bytes >= LIVE_TAIL_MAX_BYTES:
            return lines[-tail_lines:], source
        max_bytes = min(max_bytes * LIVE_TAIL_GROWTH, LIVE_TAIL_MAX_BYTES)


def _read_late_live_tail_lines(
    relative_path: str, hostname: str, *, named: bool = True, **read: Any
) -> tuple[list[str], str]:
    """Read a late triggerer's live file as ``_read_live_tail_lines`` does, unless it has enough reads waiting."""
    url = get_log_server_url(hostname, relative_path, LogType.TRIGGER)
    if _has_failed_in_read(hostname):
        return [], _get_failed_in_read_notice(hostname, url, named=named)
    if (not_asked := _get_late_unanswered_reason(hostname)) is not None:
        return [], _note_failed_in_read(hostname, url, not_asked, named=named)
    reads = _late_owner_reads.setdefault(hostname, threading.BoundedSemaphore(LATE_OWNER_MAX_READS))
    if not reads.acquire(blocking=False):
        reason = (
            f"its triggerer is late to heartbeat and has not answered {LATE_OWNER_MAX_READS} other reads yet"
        )
        return [], _note_failed_in_read(hostname, url, reason, named=named)
    try:
        lines, source = _read_live_tail_lines(relative_path, hostname, named=named, **read)
    finally:
        reads.release()
    if _has_failed_in_read(hostname):
        _mark_late_unanswered(hostname)
    return lines, source


def _mark_late_unanswered(hostname: str) -> None:
    _late_unanswered[hostname] = time.monotonic()


def _has_failed_in_read(hostname: str) -> bool:
    return hostname in (_hosts_failed.get() or {})


def _note_failed_in_read(hostname: str, url: str, reason: str, *, named: bool) -> str:
    """Note that a host's log server could not be read; return the notice that says so, if ``named``."""
    if (failed := _hosts_failed.get()) is not None:
        failed[hostname] = None if named else reason
    return f"Could not read {url}: {reason}" if named else ""


def _get_failed_in_read_notice(hostname: str, url: str, *, named: bool) -> str:
    """Return, if ``named``, the notice a host that could not be read earlier in this read has not had yet."""
    failed = _hosts_failed.get() or {}
    if not named or (reason := failed.get(hostname)) is None:
        return ""
    failed[hostname] = None
    return f"Could not read {url}: {reason}"


def _note_served(hostname: str, path: str) -> None:
    with _served_files_lock:
        _served_files[hostname, path] = None
        _served_files.move_to_end((hostname, path))
        if len(_served_files) > SERVED_FILES_MAX:
            _served_files.popitem(last=False)


def _forget_served(hostname: str, path: str) -> None:
    with _served_files_lock:
        _served_files.pop((hostname, path), None)


def _may_hold_unstored(hostname: str | None, path: str, stored: Iterable[str] = ()) -> bool:
    """
    Return whether another job's file on ``hostname`` can hold lines of the trigger that no store has.

    Only one its log server had when last asked can; and not one a store that keeps whole files has, as ``stored``
    names it: once uploaded, it has every line its job logged.
    """
    if hostname is None:
        return False
    if not _is_remote_handler_streaming() and any(
        source.endswith(f"/{path}") and source != get_log_server_url(hostname, path, LogType.TRIGGER)
        for source in stored
    ):
        return False
    with _served_files_lock:
        return (hostname, path) in _served_files


def _get_late_unanswered_reason(hostname: str) -> str | None:
    """Say why a late triggerer's log server is not asked, if it could not be read within one health check threshold."""
    threshold = conf.getfloat("triggerer", "triggerer_health_check_threshold")
    failed = _late_unanswered.get(hostname)
    if failed is None or time.monotonic() - failed >= threshold:
        return None
    return (
        f"its triggerer is late to heartbeat and its log server could not be read in the last {threshold:g} s"
    )


def _read_live_tail(
    relative_path: str,
    hostname: str,
    *,
    max_bytes: int,
    missing_ok: bool,
    timeout: float | None,
    named: bool = True,
) -> tuple[list[str], str, bool]:
    """Return the lines in the last ``max_bytes`` of a live file, their source, and whether that was all."""
    url = get_log_server_url(hostname, relative_path, LogType.TRIGGER)
    if _has_failed_in_read(hostname):
        # Asked once only, and named once, with the first file it was asked for that is named.
        return [], _get_failed_in_read_notice(hostname, url, named=named), True
    if (read := _reading.get()) is not None:
        _release_connection(read[0])
    if (ends := _live_ends.get()) is not None:
        # Only the read whose lines are shown says where they end: not an earlier, shorter one, nor one that failed.
        ends.pop(relative_path, None)
    try:
        response = fetch_logs_from_service(
            url, relative_path, headers={"Range": f"bytes=-{max_bytes}"}, timeout=timeout
        )
        # The body is streamed: a log server that stops mid-body fails here.
        data = _read_body(response, max_bytes) if response.status_code in (200, 206) else b""
    except Exception as e:
        return [], _note_failed_in_read(hostname, url, str(e), named=named), True
    if response.status_code == 404:
        _forget_served(hostname, relative_path)
    elif response.status_code in (200, 206, 416):
        _note_served(hostname, relative_path)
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
        reason = f"the log server answered HTTP {response.status_code}"
        return [], _note_failed_in_read(hostname, url, reason, named=named), True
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
