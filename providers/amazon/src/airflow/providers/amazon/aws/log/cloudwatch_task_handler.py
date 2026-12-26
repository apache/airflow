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

import atexit
import contextlib
import copy
import hashlib
import inspect
import json
import logging
import math
import os
import re
import shutil
import threading
import time
import weakref
from collections import OrderedDict
from collections.abc import Generator, Iterable
from datetime import UTC, date, datetime, timedelta
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any, ClassVar
from urllib.parse import urlsplit

import attrs
import watchtower
from botocore.exceptions import BotoCoreError, ClientError

from airflow.providers.amazon.aws.hooks.logs import AwsLogsHook
from airflow.providers.amazon.aws.utils import datetime_to_epoch_utc_ms
from airflow.providers.common.compat.sdk import conf
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    import structlog.typing

    from airflow.models.taskinstance import TaskInstance
    from airflow.providers.amazon.aws.hooks.logs import CloudWatchLogEvent
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import (
        LogMessages,
        LogResponse,
        LogSourceInfo,
        RawLogStream,
        StreamingLogResponse,
    )


_GET_LOG_EVENTS_MAX_LIMIT = 10_000
_CLOUDWATCH_MAX_STREAM_NAME_LENGTH = 512
_CLOUDWATCH_HASH_LEN = 16
# Reserve headroom for ``.trigger.<job_id>.log`` so a task's stream name stays a prefix
# of its trigger streams even when the task log path itself is close to 512 characters.
_CLOUDWATCH_MAX_BASE_LENGTH = 460
_CLOUDWATCH_TRIGGER_SUFFIX_RE = re.compile(r"\.trigger\.\d+\.log$")


def _shorten_stream_name(name: str, max_length: int) -> str:
    if len(name) <= max_length:
        return name
    digest = hashlib.sha256(name.encode("utf-8")).hexdigest()[:_CLOUDWATCH_HASH_LEN]
    return f"{name[: max_length - _CLOUDWATCH_HASH_LEN - 1]}_{digest}"


def _cloudwatch_stream_name(path: str) -> str:
    """
    Build a valid, distinct CloudWatch Logs stream name from a relative log path.

    Percent-encodes ``%``, ``:``, and ``*`` so distinct paths (such as run IDs differing only
    in ``:`` vs ``_``) never collide, and hashes paths longer than 460 characters so both the
    stream and any ``.trigger.<job_id>.log`` suffix stay within CloudWatch's 512-character
    limit while preserving prefix matching.
    """
    escaped = path.replace("%", "%25").replace(":", "%3A").replace("*", "%2A")
    if match := _CLOUDWATCH_TRIGGER_SUFFIX_RE.search(escaped):
        base, suffix = escaped[: match.start()], escaped[match.start() :]
    else:
        base, suffix = escaped, ""
    shortened = _shorten_stream_name(base, _CLOUDWATCH_MAX_BASE_LENGTH) + suffix
    return _shorten_stream_name(shortened, _CLOUDWATCH_MAX_STREAM_NAME_LENGTH)


def _legacy_cloudwatch_stream_name(path: str) -> str | None:
    """Return the pre-encoding ``replace(':', '_')`` stream name if distinct and valid for CloudWatch."""
    legacy = path.replace(":", "_")
    if (
        legacy == _cloudwatch_stream_name(path)
        or "*" in legacy
        or len(legacy) > _CLOUDWATCH_MAX_STREAM_NAME_LENGTH
    ):
        return None
    return legacy


def _ensure_stream_name(name: str) -> str:
    if ":" in name or "*" in name or len(name) > _CLOUDWATCH_MAX_STREAM_NAME_LENGTH:
        return _cloudwatch_stream_name(name)
    return name


def json_serialize_legacy(value: Any) -> str | None:
    """
    JSON serializer replicating legacy watchtower behavior.

    The legacy `watchtower@2.0.1` json serializer function that serialized
    datetime objects as ISO format and all other non-JSON-serializable to `null`.

    :param value: the object to serialize
    :return: string representation of `value` if it is an instance of datetime or `None` otherwise
    """
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    return None


def json_serialize(value: Any) -> str | None:
    """
    JSON serializer replicating current watchtower behavior.

    This provides customers with an accessible import,
    `airflow.providers.amazon.aws.log.cloudwatch_task_handler.json_serialize`

    :param value: the object to serialize
    :return: string representation of `value`
    """
    return watchtower._json_serialize_default(value)


def _parse_log_level(level: int | str) -> int:
    if isinstance(level, int) and not isinstance(level, bool):
        return level
    if isinstance(level, str) and (resolved := logging.getLevelNamesMapping().get(level.upper())) is not None:
        return resolved
    raise ValueError(
        f"Invalid log_level {level!r}: expected a logging level name, such as 'WARNING', or an int"
    )


def _check_bool(instance: Any, attribute: attrs.Attribute, value: Any) -> None:
    if not isinstance(value, bool):
        raise ValueError(f"Invalid {attribute.name} {value!r}: expected true or false")


def _check_positive_number(instance: Any, attribute: attrs.Attribute, value: Any) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value <= 0
    ):
        raise ValueError(f"Invalid {attribute.name} {value!r}: expected a positive int or float")


# How long, in seconds, a task log's stream listing is reused, and how many listings are kept.
_STREAM_NAMES_TTL = 60
_STREAM_NAMES_MAX_ENTRIES = 1024
# Watchtower defaults to 60 s, which loses up to a minute of logs on an abrupt stop (kill -9 / OOM).
_DEFAULT_SEND_INTERVAL = 5


def _unregister_handler_from_stdlib(handler: logging.Handler) -> None:
    """
    Remove a private watchtower handler from stdlib ``logging._handlerList``.

    ``CloudWatchRemoteLogIO`` drives its handler directly from structlog processors rather than
    attaching it to a stdlib logger. Leaving it in ``logging._handlerList`` causes
    ``logging.config.dictConfig`` (non-incremental ``configure_logging()``) to call ``flush()``
    and ``close()`` on it while holding ``logging._lock``, which can block or deadlock when a
    sender thread is retrying a throttled ``CreateLogStream`` call.
    """
    handler_list = getattr(logging, "_handlerList", None)
    remove_ref = getattr(logging, "_removeHandlerRef", None)
    if handler_list is None or remove_ref is None:
        return
    for wr in handler_list[:]:
        if wr() is handler:
            remove_ref(wr)


@attrs.define(kw_only=True)
class CloudWatchRemoteLogIO(LoggingMixin):  # noqa: D101
    base_log_folder: Path = attrs.field(converter=Path)
    remote_base: str = ""
    delete_local_copy: bool = True
    log_level: int = attrs.field(default=logging.NOTSET, converter=_parse_log_level)
    write_to_cloudwatch: bool = attrs.field(default=True, validator=_check_bool)

    log_group_arn: str
    trigger_log_group_arn: str | None = None
    log_stream_name: str = ""
    send_interval: int | float = attrs.field(default=_DEFAULT_SEND_INTERVAL, validator=_check_positive_number)
    log_group: str = attrs.field(init=False, repr=False)
    region_name: str = attrs.field(init=False, repr=False)
    _live_handlers: ClassVar[weakref.WeakSet[watchtower.CloudWatchLogHandler]] = weakref.WeakSet()
    trigger_log_group: str | None = attrs.field(init=False, repr=False)
    _cached_handler: watchtower.CloudWatchLogHandler | None = attrs.field(
        init=False, default=None, repr=False
    )
    _cached_trigger_handler: watchtower.CloudWatchLogHandler | None = attrs.field(
        init=False, default=None, repr=False
    )
    _closed: bool = attrs.field(init=False, default=False, repr=False)
    _stream_names: OrderedDict[tuple, tuple[float, list[str]]] = attrs.field(
        init=False, factory=OrderedDict, repr=False
    )
    _stream_names_lock: threading.Lock = attrs.field(init=False, factory=threading.Lock, repr=False, eq=False)
    _stream_dirs: dict[Path, str] = attrs.field(init=False, factory=dict, repr=False)
    _warned_flush_fallback: bool = attrs.field(init=False, default=False, repr=False)

    @log_group.default
    def _(self):
        return self.log_group_arn.split(":")[6]

    @trigger_log_group.default
    def _(self):
        if self.trigger_log_group_arn is None:
            return None
        parts = self.trigger_log_group_arn.split(":")
        if len(parts) < 7 or not parts[6]:
            raise ValueError(
                f"Cannot derive a CloudWatch log group from trigger_log_group_arn: {self.trigger_log_group_arn!r}"
            )
        if parts[3] != self.region_name:
            raise ValueError(
                f"trigger_log_group_arn region {parts[3]!r} must match log_group_arn region {self.region_name!r}"
            )
        return parts[6]

    @region_name.default
    def _(self):
        return self.log_group_arn.split(":")[3]

    @classmethod
    def from_config(cls) -> CloudWatchRemoteLogIO:
        """Build the remote log IO from Airflow logging configuration."""
        remote_task_handler_kwargs = conf.getjson("logging", "remote_task_handler_kwargs", fallback={})
        if not isinstance(remote_task_handler_kwargs, dict):
            raise ValueError(
                "logging/remote_task_handler_kwargs must be a JSON object (a python dict), we got "
                f"{type(remote_task_handler_kwargs)}"
            )
        # remote_task_handler_kwargs mixes FileTaskHandler kwargs with IO kwargs; only the
        # latter belong to this class (same split as airflow_local_settings.py).
        fth_params = frozenset(inspect.signature(FileTaskHandler.__init__).parameters) - {
            "self",
            "base_log_folder",
        }
        io_kwargs = {k: v for k, v in remote_task_handler_kwargs.items() if k not in fth_params}
        remote_base_log_folder = conf.get_mandatory_value("logging", "remote_base_log_folder")
        url_parts = urlsplit(remote_base_log_folder)
        log_group_arn = url_parts.netloc + url_parts.path
        if not log_group_arn:
            raise ValueError(
                "Cannot derive a CloudWatch log group ARN from "
                f"logging/remote_base_log_folder: {remote_base_log_folder!r}"
            )
        return cls(
            **{
                "base_log_folder": os.path.expanduser(conf.get_mandatory_value("logging", "base_log_folder")),
                "remote_base": remote_base_log_folder,
                "delete_local_copy": conf.getboolean("logging", "delete_local_logs"),
                "log_group_arn": log_group_arn,
            }
            | io_kwargs,
        )

    @cached_property
    def hook(self):
        """Returns AwsLogsHook."""
        return AwsLogsHook(
            aws_conn_id=conf.get("logging", "remote_log_conn_id"), region_name=self.region_name
        )

    def _log_group_for(self, stream_name: str) -> str:
        if self.trigger_log_group is not None and stream_name.startswith("triggers/"):
            return self.trigger_log_group
        return self.log_group

    def _build_handler(self, log_group: str | None = None) -> watchtower.CloudWatchLogHandler:
        _json_serialize = conf.getimport("aws", "cloudwatch_task_handler_json_serializer", fallback=None)
        handler = watchtower.CloudWatchLogHandler(
            log_group_name=log_group or self.log_group,
            log_stream_name=self.log_stream_name,
            use_queues=True,
            send_interval=self.send_interval,  # type: ignore[arg-type]
            boto3_client=self.hook.get_conn(),
            json_serialize_default=_json_serialize or json_serialize_legacy,
        )
        _unregister_handler_from_stdlib(handler)
        self._live_handlers.add(handler)
        return handler

    def _get_or_rebuild_handler(self, attr_name: str, log_group: str) -> watchtower.CloudWatchLogHandler:
        cached = getattr(self, attr_name)
        if cached is None or (not self._closed and cached.shutting_down):
            cached = self._build_handler(log_group)
            setattr(self, attr_name, cached)
        return cached

    @property
    def handler(self) -> watchtower.CloudWatchLogHandler:
        """
        Return the streaming handler, rebuilding it if it was closed externally while the IO is live.

        The handler is removed from ``logging._handlerList`` so ``dictConfig`` resets do not close it,
        but an explicit ``handler.close()`` still leaves ``shutting_down=True`` (silently dropping
        subsequent records). Rebuild only while the IO is live: once :meth:`close` has run, keep the
        closed handler so a late record is dropped instead of spawning an orphan handler and background
        thread.
        """
        return self._get_or_rebuild_handler("_cached_handler", self.log_group)

    @property
    def _trigger_handler(self) -> watchtower.CloudWatchLogHandler:
        if self.trigger_log_group is None:
            return self.handler
        return self._get_or_rebuild_handler("_cached_trigger_handler", self.trigger_log_group)

    @property
    def keeps_local_files(self) -> bool:
        """Whether the local log files are kept, as they hold lines that are not sent to Cloudwatch."""
        return not self.write_to_cloudwatch or (
            self.log_level > logging.NOTSET and not self.delete_local_copy
        )

    @cached_property
    def processors(self) -> tuple[structlog.typing.Processor, ...]:
        if not self.write_to_cloudwatch:
            return ()

        from logging import getLogRecordFactory

        import structlog.stdlib

        logRecordFactory = getLogRecordFactory()
        # The handler MUST be initted here, before the processor is actually used to log anything.
        # Otherwise, logging that occurs during the creation of the handler can create infinite loops.
        _ = self.handler
        if self.trigger_log_group is not None:
            _ = self._trigger_handler
        from airflow.sdk.log import relative_path_from_logger as _relative_path_from_logger

        def relative_path_from_logger(logger) -> Path | None:
            try:
                return _relative_path_from_logger(logger)
            except ValueError:
                # Skip log files outside ``base_log_folder``, such as a Dag processor log directory
                # configured elsewhere, as ``upload_to_remote`` does.
                return None

        def proc(logger: structlog.typing.WrappedLogger, method_name: str, event: structlog.typing.EventDict):
            if not logger or not (stream_name := relative_path_from_logger(logger)):
                return event
            level = structlog.stdlib.NAME_TO_LEVEL.get(method_name.lower(), logging.INFO)
            if level < self.log_level:
                return event
            # We can't set the log stream name in the above init handler because
            # the log path isn't known at that stage.
            # Instead, we should always rely on the path (log stream name) provided by the logger.
            stream = _cloudwatch_stream_name(stream_name.as_posix())
            # Resolve the handler on every record so an externally closed handler is rebuilt while the IO is live.
            handler = self._trigger_handler if self._log_group_for(stream) != self.log_group else self.handler
            handler.log_stream_name = stream
            self._stream_dirs[stream_name.parent] = stream
            name = event.get("logger_name") or event.get("logger", "")
            msg = copy.copy(event)
            created = None
            if ts := msg.get("timestamp"):
                if isinstance(ts, datetime):
                    created = ts
                else:
                    with contextlib.suppress(Exception):
                        created = datetime.fromisoformat(ts)
            record = logRecordFactory(
                name, level, pathname="", lineno=0, msg=msg, args=(), exc_info=None, func=None, sinfo=None
            )
            if created is not None:
                ct = created.timestamp()
                record.created = ct
                record.msecs = int((ct - int(ct)) * 1000) + 0.0  # Copied from stdlib logging
            handler.handle(record)
            return event

        return (proc,)

    def close(self):
        """
        Flush pending events one last time and mark the IO closed.

        Mark the IO closed first so ``handler`` stops rebuilding: a record arriving after
        teardown must be dropped, not revive a fresh handler. Read the cached handler directly
        so we never build one just to flush it.
        """
        self._closed = True
        for handler in (self._cached_handler, self._cached_trigger_handler):
            if handler is None or handler.shutting_down:
                continue

            handler.flush()
            with contextlib.suppress(AttributeError, TypeError):
                for stream, q in list(handler.queues.items()):
                    if q.unfinished_tasks > 0:
                        self.log.warning(
                            "Timed out waiting to flush CloudWatch log stream %s; queued items remain",
                            stream,
                        )

    def _flush_stream(self, path: os.PathLike | str) -> None:
        rel = Path(path)
        if rel.is_absolute():
            try:
                rel = rel.resolve().relative_to(self.base_log_folder.resolve())
            except ValueError:
                return

        direct = _cloudwatch_stream_name(rel.as_posix())
        handler = (
            self._cached_trigger_handler
            if self._log_group_for(direct) != self.log_group
            else self._cached_handler
        )
        if handler is None or handler.shutting_down:
            return
        dir_stream = self._stream_dirs.get(rel.parent) or self._stream_dirs.get(rel.parent.parent)

        try:
            queues = handler.queues
            target_stream = direct
            q = queues.get(direct)
            if q is None and dir_stream is not None:
                # Rotated and held watcher files share the live file's stream under its producer dir.
                target_stream = dir_stream
                q = queues.get(dir_stream)
            if q is not None:
                q.put(handler.FLUSH)
                with q.all_tasks_done:
                    drained = q.all_tasks_done.wait_for(
                        lambda: q.unfinished_tasks == 0, timeout=handler.FLUSH_TIMEOUT
                    )
                if not drained:
                    self.log.warning(
                        "Timed out waiting to flush CloudWatch log stream %s; queued items remain",
                        target_stream,
                    )
        except (AttributeError, TypeError):
            if dir_stream is not None:
                if not self._warned_flush_fallback:
                    self._warned_flush_fallback = True
                    self.log.warning(
                        "watchtower handler does not expose expected per-stream queue attributes; "
                        "falling back to full handler.flush()",
                        exc_info=True,
                    )
                handler.flush()

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        # No batch upload — logs stream in real-time. Flush this path's stream and clean up.
        # Do not mark the IO closed here: a triggerer shares one IO across all triggers and calls
        # upload() each time a trigger finishes, so closing on upload() would drop later logs.
        self._flush_stream(path)
        if self.delete_local_copy and self.write_to_cloudwatch:
            base = self.base_log_folder.resolve()
            raw = Path(path)
            local_path = (raw if raw.is_absolute() else base / raw).resolve()
            try:
                local_path.relative_to(base)
            except ValueError:
                self.log.warning(
                    "Skipping deletion: path %s is outside base_log_folder %s",
                    local_path,
                    base,
                )
                return
            parent = local_path.parent
            if parent == base:
                # Never delete base_log_folder itself, only a log file directly under it.
                local_path.unlink(missing_ok=True)
            elif base in parent.parents and parent.exists():
                shutil.rmtree(parent, ignore_errors=True)
                if parent.exists():
                    self.log.warning("Failed to delete local log dir: %s", parent)

    def read(self, relative_path: str, ti: RuntimeTI | None) -> LogResponse:
        messages, logs = self.stream(relative_path, ti)
        str_logs: list[str] = [f"{msg}\n" for group in logs for msg in group]

        return messages, str_logs

    def stream(
        self, relative_path: str, ti: RuntimeTI | None, *, tail_lines: int | None = None
    ) -> StreamingLogResponse:
        """
        Read the stream at the path, or every stream under a path ending in ``/``.

        For a task's log, also read its trigger's streams, which the path is a prefix of.

        With ``tail_lines``, read only the last ``tail_lines`` events of each stream, from its end.
        """
        messages: list[str] = []
        state = getattr(ti, "state", None)
        job = getattr(ti, "triggerer_job", None) if state == TaskInstanceState.DEFERRED else None
        job_id = job.id if job and job.is_alive() else None
        fallback_stream: str | None = None
        streams: list[tuple[str, str]]
        if relative_path.endswith("/"):
            # Read as a stream name, a directory would give a "No log stream found" notice as a log line.
            # One that can't be listed raises, as the S3 reader does.
            target_group = self._log_group_for(relative_path)
            if target_group != self.log_group:
                # Include streams written to the task log group before trigger_log_group_arn was enabled.
                streams = [
                    (self.log_group, name)
                    for name in self._list_log_stream_names(relative_path, log_group=self.log_group)
                ] + [
                    (target_group, name)
                    for name in self._list_log_stream_names(relative_path, log_group=target_group)
                ]
            else:
                streams = [(target_group, name) for name in self._list_log_stream_names(relative_path)]
        elif ti is None or (state == TaskInstanceState.RUNNING and getattr(ti, "next_method", None) is None):
            # A read with no task instance names its stream. The UI polls a running task's log, and a try
            # that hasn't deferred has no trigger log streams.
            name = _cloudwatch_stream_name(relative_path)
            fallback_stream = _legacy_cloudwatch_stream_name(relative_path)
            target_group = self._log_group_for(name)
            streams = [(target_group, name)]
            if target_group != self.log_group:
                # A watcher's stream from before trigger_log_group_arn was set is in the task log group.
                streams.insert(0, (self.log_group, name))
        else:
            primary = _cloudwatch_stream_name(relative_path)
            try:
                names = self._list_task_log_stream_names(relative_path, ti, job_id)
                if not names:
                    names = [primary]
                    fallback_stream = _legacy_cloudwatch_stream_name(relative_path)
            except (ClientError, BotoCoreError) as e:
                messages.append(f"Could not list Cloudwatch log streams under {relative_path}: {e}")
                names = [primary]
                fallback_stream = _legacy_cloudwatch_stream_name(relative_path)
            streams = [(self._log_group_for(name), name) for name in names]
        live = None
        live_fallback: str | None = None
        if job_id is not None:
            # The triggerer's log server may be out of reach, so its live stream is read here too; where both
            # are read, FileTaskHandler drops the lines they share. It is read by name, as it only exists
            # from the trigger's first upload on, which a listing can predate.
            live_path = FileTaskHandler.add_triggerer_suffix(relative_path, job_id=job_id)
            live = _cloudwatch_stream_name(live_path)
            legacy_live = _legacy_cloudwatch_stream_name(live_path)
            if all(name != live and (legacy_live is None or name != legacy_live) for _, name in streams):
                streams = [*streams, (self._log_group_for(live), live)]
                live_fallback = legacy_live
        # For a named triggers/ read checked across both log groups, only emit a missing-stream
        # notice from the target group if the task log group also had no stream for that name.
        dual_group_streams = {name for lg, name in streams if lg != self._log_group_for(name)}
        found_in_fallback: set[str] = set()

        def _iter_parsed_events(
            ev_iter: Iterable[CloudWatchLogEvent], stream_name: str, lg: str, is_fallback: bool
        ) -> Generator[str, None, None]:
            for ev in ev_iter:
                if stream_name in dual_group_streams:
                    if is_fallback:
                        found_in_fallback.add(stream_name)
                    elif stream_name in found_in_fallback and ev.get("message", "").startswith(
                        f"No log stream found in CloudWatch (log_group={lg},"
                    ):
                        continue
                yield self._parse_log_event_as_dumped_json(ev)

        logs: list[RawLogStream] = []
        for log_group, name in streams:
            is_fallback_group = log_group != self._log_group_for(name)
            missing_ok = name == live or is_fallback_group
            messages.append(f"Reading remote log from Cloudwatch log_group: {log_group} log_stream: {name}")
            stream_fallback = live_fallback if name == live else fallback_stream
            events = (
                self.get_cloudwatch_logs(
                    name,
                    ti,
                    missing_ok=missing_ok,
                    fallback_stream_name=stream_fallback,
                    log_group=log_group,
                )
                if tail_lines is None
                else self.get_cloudwatch_logs_tail(
                    name,
                    ti,
                    tail_lines=tail_lines,
                    missing_ok=missing_ok,
                    fallback_stream_name=stream_fallback,
                    log_group=log_group,
                )
            )
            logs.append(_iter_parsed_events(events, name, log_group, is_fallback_group))

        return messages, logs

    def _list_task_log_stream_names(self, relative_path: str, ti: RuntimeTI, job_id: int | None) -> list[str]:
        """
        List a task log's streams, reusing a listing for a minute while its state and triggerer job stay.

        A new trigger stream comes with a new state or triggerer job, as the current job's stream is read
        by name while the task is deferred. The minute covers a stream whose first upload comes late.
        """
        key = (relative_path, getattr(ti, "try_number", None), getattr(ti, "state", None), job_id)
        with self._stream_names_lock:
            cached = self._stream_names.get(key)
        if cached and time.monotonic() - cached[0] < _STREAM_NAMES_TTL:
            return cached[1]
        names = self._list_log_stream_names(relative_path)
        with self._stream_names_lock:
            self._stream_names[key] = (time.monotonic(), names)
            while len(self._stream_names) > _STREAM_NAMES_MAX_ENTRIES:
                self._stream_names.popitem(last=False)
        return names

    def _list_log_stream_names(self, prefix: str, *, log_group: str | None = None) -> list[str]:
        paginator = self.hook.conn.get_paginator("describe_log_streams")
        resolved_log_group = log_group or self._log_group_for(prefix)
        pages = paginator.paginate(
            logGroupName=resolved_log_group, logStreamNamePrefix=_cloudwatch_stream_name(prefix)
        )
        names = [log_stream["logStreamName"] for page in pages for log_stream in page["logStreams"]]
        if not names and (legacy_prefix := _legacy_cloudwatch_stream_name(prefix)):
            legacy_pages = paginator.paginate(
                logGroupName=resolved_log_group, logStreamNamePrefix=legacy_prefix
            )
            names = [
                log_stream["logStreamName"] for page in legacy_pages for log_stream in page["logStreams"]
            ]
        return names

    def get_cloudwatch_logs(
        self,
        stream_name: str,
        task_instance: RuntimeTI | None,
        *,
        missing_ok: bool = False,
        fallback_stream_name: str | None = None,
        log_group: str | None = None,
    ) -> Generator[CloudWatchLogEvent, None, None]:
        """
        Return all logs from the given log stream.

        :param stream_name: name of the Cloudwatch log stream to get all logs from
        :param task_instance: the task instance to get logs about
        :param missing_ok: return no logs, instead of a notice, when the stream does not exist
        :param log_group: CloudWatch log group to read from; defaults based on stream prefix
        :return: string of all logs from the given log stream
        """
        stream_name = _ensure_stream_name(stream_name)
        log_group = log_group or self._log_group_for(stream_name)
        end_time = self._get_end_time(task_instance)
        events = self.hook.get_log_events(
            log_group=log_group,
            log_stream_name=stream_name,
            end_time=end_time,
        )

        def _iter_events() -> Generator[CloudWatchLogEvent, None, None]:
            try:
                yield from self._dedupe_events(events)
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                    raise
                if fallback_stream_name and fallback_stream_name != stream_name:
                    fallback_events = self.hook.get_log_events(
                        log_group=log_group,
                        log_stream_name=fallback_stream_name,
                        end_time=end_time,
                    )
                    try:
                        yield from self._dedupe_events(fallback_events)
                        return
                    except ClientError as fallback_err:
                        if fallback_err.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                            raise
                if not missing_ok:
                    yield self._missing_stream_notice(stream_name, end_time, log_group=log_group)

        return _iter_events()

    def get_cloudwatch_logs_tail(
        self,
        stream_name: str,
        task_instance: RuntimeTI | None,
        *,
        tail_lines: int,
        missing_ok: bool = False,
        fallback_stream_name: str | None = None,
        log_group: str | None = None,
    ) -> Generator[CloudWatchLogEvent, None, None]:
        """
        Return the last ``tail_lines`` events of the given log stream, oldest first, read lazily from its end.

        With ``missing_ok``, return no events, instead of a notice, when the stream does not exist.
        """
        stream_name = _ensure_stream_name(stream_name)
        log_group = log_group or self._log_group_for(stream_name)
        end_time = self._get_end_time(task_instance)

        def _read_tail(name: str) -> list[CloudWatchLogEvent]:
            pages: list[list[CloudWatchLogEvent]] = []
            seen: set[tuple[int, str]] = set()
            token: str | None = None
            while len(seen) < tail_lines:
                response = self.hook.conn.get_log_events(
                    logGroupName=log_group,
                    logStreamName=name,
                    startFromHead=False,
                    limit=min(tail_lines - len(seen), _GET_LOG_EVENTS_MAX_LIMIT),
                    **({"endTime": end_time} if end_time is not None else {}),
                    **({"nextToken": token} if token is not None else {}),
                )
                page = response["events"]
                pages.append(page)
                seen.update((event["timestamp"], event["message"]) for event in page)
                # The same token back means the head of the stream was reached.
                if response.get("nextBackwardToken") in (None, token):
                    break
                token = response["nextBackwardToken"]
            # Each page is oldest first, and older than the one before it.
            return list(self._dedupe_events(event for page in reversed(pages) for event in page))

        def _iter_events() -> Generator[CloudWatchLogEvent, None, None]:
            try:
                events = _read_tail(stream_name)
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                    raise
                if fallback_stream_name and fallback_stream_name != stream_name:
                    try:
                        events = _read_tail(fallback_stream_name)
                    except ClientError as fallback_err:
                        if fallback_err.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                            raise
                        if not missing_ok:
                            yield self._missing_stream_notice(stream_name, end_time, log_group=log_group)
                        return
                else:
                    if not missing_ok:
                        yield self._missing_stream_notice(stream_name, end_time, log_group=log_group)
                    return
            yield from events[-tail_lines:]

        return _iter_events()

    @staticmethod
    def _dedupe_events(events: Iterable[CloudWatchLogEvent]) -> Generator[CloudWatchLogEvent, None, None]:
        """
        Drop events that repeat ``(timestamp, message)`` from a retried ``PutLogEvents`` batch.

        Relies on CloudWatch returning events in ascending ``timestamp`` order. Trade-off: two
        legitimately identical messages logged within the same millisecond in one stream are
        collapsed to one.
        """
        current_ts: int | None = None
        seen_messages: set[str] = set()
        for event in events:
            ts = event["timestamp"]
            msg = event["message"]
            if ts != current_ts:
                current_ts = ts
                seen_messages = {msg}
                yield event
            elif msg not in seen_messages:
                seen_messages.add(msg)
                yield event

    @staticmethod
    def _get_end_time(task_instance: RuntimeTI | None) -> int | None:
        # If there is an end_date to the task instance, fetch logs until that date + 30 seconds
        # 30 seconds is an arbitrary buffer so that we don't miss any logs that were emitted
        if (end_date := getattr(task_instance, "end_date", None)) is None:
            return None
        return datetime_to_epoch_utc_ms(end_date + timedelta(seconds=30))

    def _missing_stream_notice(
        self, stream_name: str, end_time: int | None, *, log_group: str | None = None
    ) -> CloudWatchLogEvent:
        # A missing log stream means no logs were written for this stream (e.g. the task logged
        # to stdout instead of remote storage, or has not produced any logs). Surface a hint
        # instead of a 500 error, or an empty view that looks like remote logging silently failed.
        notice_ts = end_time or datetime_to_epoch_utc_ms(datetime.now(tz=UTC))
        return {
            "timestamp": notice_ts,
            "ingestionTime": notice_ts,
            "message": (
                f"No log stream found in CloudWatch (log_group={log_group or self.log_group}, "
                f"log_stream={stream_name}). The task may have logged to stdout only, "
                f"not produced any logs yet, or remote logging may be misconfigured."
            ),
        }

    @classmethod
    def _close_live_handlers(cls) -> None:
        """Flush and close all live watchtower handlers at process exit."""
        for handler in list(cls._live_handlers):
            with contextlib.suppress(Exception):
                handler.close()

    def _parse_log_event_as_dumped_json(self, event: CloudWatchLogEvent) -> str:
        event_dt = datetime.fromtimestamp(event["timestamp"] / 1000.0, tz=UTC).isoformat()
        event_msg = event["message"]
        try:
            message = json.loads(event_msg)
            if not message.get("timestamp"):
                message["timestamp"] = event_dt
        except Exception:
            message = {"timestamp": event_dt, "event": event_msg}

        return json.dumps(message)


# Watchtower handlers owned by CloudWatchRemoteLogIO are unregistered from stdlib
# logging._handlerList so dictConfig() resets do not close or block on them.
# Flush them explicitly on normal process exit via atexit instead.
atexit.register(CloudWatchRemoteLogIO._close_live_handlers)


class CloudwatchTaskHandler(FileTaskHandler, LoggingMixin):
    """
    CloudwatchTaskHandler is a python log handler that handles and reads task instance logs.

    It extends airflow FileTaskHandler and uploads to and reads from Cloudwatch.

    :param base_log_folder: base folder to store logs locally
    :param log_group_arn: ARN of the Cloudwatch log group for remote log storage
        with format ``arn:aws:logs:{region name}:{account id}:log-group:{group name}``
    """

    trigger_should_wrap = True

    def __init__(
        self,
        base_log_folder: str,
        log_group_arn: str,
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        **kwargs,
    ) -> None:
        # support log file size handling of FileTaskHandler
        super().__init__(
            base_log_folder=base_log_folder, max_bytes=max_bytes, backup_count=backup_count, delay=delay
        )
        split_arn = log_group_arn.split(":")

        self.handler = None
        self.log_group = split_arn[6]
        self.region_name = split_arn[3]
        self.closed = False
        self.log_relative_path: str = ""

        self.io = CloudWatchRemoteLogIO(
            base_log_folder=base_log_folder,
            log_group_arn=log_group_arn,
            delete_local_copy=conf.getboolean("logging", "delete_local_logs"),
        )

    @cached_property
    def hook(self):
        """Returns AwsLogsHook."""
        return AwsLogsHook(
            aws_conn_id=conf.get("logging", "REMOTE_LOG_CONN_ID"), region_name=self.region_name
        )

    def _render_filename(self, ti, try_number):
        return _cloudwatch_stream_name(super()._render_filename(ti, try_number))

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None):
        super().set_context(ti)
        self.io.log_stream_name = self._render_filename(ti, ti.try_number)
        self.handler = self.io.handler
        self.ti = ti
        self.log_relative_path = self.io.log_stream_name

    def close(self):
        """Close the handler responsible for the upload of the local log file to Cloudwatch."""
        # When application exit, system shuts down all handlers by
        # calling close method. Here we check if logger is already
        # closed to prevent uploading the log to remote storage multiple
        # times when `logging.shutdown` is called.
        if self.closed:
            return

        # Close the handler the IO is actually using now, not the reference captured in
        # set_context(): dictConfig may have closed that one and the IO rebuilt since, and
        # closing the stale handler would leak the live handler's background thread.
        live_handler = self.io._cached_handler
        if live_handler is not None:
            live_handler.close()
        if hasattr(self, "ti"):
            try:
                self.io.upload(self.log_relative_path, self.ti)
            except Exception:
                self.log.exception("Failed to delete local log after streaming to CloudWatch")
        # Mark closed so we don't double write if close is called twice
        self.closed = True

    def _read_remote_logs(
        self, task_instance, try_number, metadata=None
    ) -> tuple[LogSourceInfo, LogMessages]:
        raw_path = super()._render_filename(task_instance, try_number)
        stream_name = _cloudwatch_stream_name(raw_path)
        fallback = _legacy_cloudwatch_stream_name(raw_path)
        messages = [
            f"Reading remote log from Cloudwatch log_group: {self.io.log_group} log_stream: {stream_name}"
        ]
        try:
            events = self.io.get_cloudwatch_logs(stream_name, task_instance, fallback_stream_name=fallback)
            logs = ["\n".join(self._event_to_str(event) for event in events)]
        except Exception as e:
            logs = []
            messages.append(str(e))

        return messages, logs

    def _event_to_str(self, event: CloudWatchLogEvent) -> str:
        event_dt = datetime.fromtimestamp(event["timestamp"] / 1000.0, tz=UTC)
        # Format a datetime object to a string in Zulu time without milliseconds.
        formatted_event_dt = event_dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        message = event["message"]
        return f"[{formatted_event_dt}] {message}"
