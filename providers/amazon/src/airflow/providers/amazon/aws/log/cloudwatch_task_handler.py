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

import contextlib
import copy
import inspect
import json
import logging
import os
import shutil
import threading
import time
import warnings
from collections import OrderedDict
from collections.abc import Generator, Iterable
from datetime import UTC, date, datetime, timedelta
from functools import cached_property
from operator import itemgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any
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


# How long, in seconds, a task log's stream listing is reused, and how many listings are kept.
_STREAM_NAMES_TTL = 60
_STREAM_NAMES_MAX_ENTRIES = 1024
# Watchtower defaults to 60 s, which loses up to a minute of logs on an abrupt stop (kill -9 / OOM).
_DEFAULT_SEND_INTERVAL = 5


class _AirflowCloudWatchLogHandler(watchtower.CloudWatchLogHandler):
    """CloudWatchLogHandler subclass that names failing streams and tracks dropped events."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._dropped_events: dict[str, int] = {}
        self._dropped_events_lock = threading.Lock()

    def _record_dropped(self, log_stream_name: str, count: int) -> None:
        with self._dropped_events_lock:
            self._dropped_events[log_stream_name] = self._dropped_events.get(log_stream_name, 0) + count

    def pop_dropped_events(self, stream_name: str | None = None) -> dict[str, int]:
        """Return and clear dropped event counts, for one stream or all streams."""
        with self._dropped_events_lock:
            if stream_name is not None:
                count = self._dropped_events.pop(stream_name, 0)
                return {stream_name: count} if count else {}
            dropped = dict(self._dropped_events)
            self._dropped_events.clear()
            return dropped

    def _submit_batch(self, batch, log_stream_name, max_retries=5):
        if len(batch) < 1:
            return
        sorted_batch = sorted(batch, key=itemgetter("timestamp"), reverse=False)
        kwargs: dict[str, Any] = {
            "logGroupName": self.log_group_name,
            "logStreamName": log_stream_name,
            "logEvents": sorted_batch,
        }
        if self.sequence_tokens[log_stream_name] is not None:
            kwargs["sequenceToken"] = self.sequence_tokens[log_stream_name]
        response = None
        last_error: Exception | None = None

        for _ in range(max_retries):
            try:
                response = self.cwl_client.put_log_events(**kwargs)
                break
            except ClientError as e:
                if isinstance(
                    e,
                    (
                        self.cwl_client.exceptions.DataAlreadyAcceptedException,
                        self.cwl_client.exceptions.InvalidSequenceTokenException,
                    ),
                ):
                    last_error = e
                    next_expected_token = e.response["Error"]["Message"].rsplit(" ", 1)[-1]
                    if next_expected_token == "null":
                        kwargs.pop("sequenceToken", None)
                    else:
                        kwargs["sequenceToken"] = next_expected_token
                elif isinstance(e, self.cwl_client.exceptions.ResourceNotFoundException):
                    if self.create_log_stream:
                        self.creating_log_stream = True
                        try:
                            self._idempotent_call(
                                "create_log_stream",
                                logGroupName=self.log_group_name,
                                logStreamName=log_stream_name,
                            )
                            kwargs.pop("sequenceToken", None)
                        except ClientError as e2:
                            last_error = e2
                            warnings.warn(
                                f"Failed to create log stream {log_stream_name} when delivering logs: {e2}",
                                watchtower.WatchtowerWarning,
                                stacklevel=2,
                            )
                        finally:
                            self.creating_log_stream = False
                else:
                    last_error = e
                    warnings.warn(
                        f"Failed to deliver logs for stream {log_stream_name}: {e}",
                        watchtower.WatchtowerWarning,
                        stacklevel=2,
                    )
            except Exception as e:
                last_error = e
                warnings.warn(
                    f"Failed to deliver logs for stream {log_stream_name}: {e}",
                    watchtower.WatchtowerWarning,
                    stacklevel=2,
                )

        if response is None:
            self._record_dropped(log_stream_name, len(batch))
            warnings.warn(
                f"Failed to deliver {len(batch)} log event(s) for stream {log_stream_name}: {last_error}",
                watchtower.WatchtowerWarning,
                stacklevel=2,
            )
        elif "rejectedLogEventsInfo" in response:
            self._record_dropped(log_stream_name, len(batch))
            warnings.warn(
                f"CloudWatch rejected log event(s) for stream {log_stream_name}: {response}",
                watchtower.WatchtowerWarning,
                stacklevel=2,
            )
        elif "nextSequenceToken" in response:
            self.sequence_tokens[log_stream_name] = response["nextSequenceToken"]


@attrs.define(kw_only=True)
class CloudWatchRemoteLogIO(LoggingMixin):  # noqa: D101
    base_log_folder: Path = attrs.field(converter=Path)
    remote_base: str = ""
    delete_local_copy: bool = True

    log_group_arn: str
    log_stream_name: str = ""
    send_interval: int = _DEFAULT_SEND_INTERVAL
    log_group: str = attrs.field(init=False, repr=False)
    region_name: str = attrs.field(init=False, repr=False)
    _cached_handler: watchtower.CloudWatchLogHandler | None = attrs.field(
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

    def _build_handler(self) -> watchtower.CloudWatchLogHandler:
        _json_serialize = conf.getimport("aws", "cloudwatch_task_handler_json_serializer", fallback=None)
        return _AirflowCloudWatchLogHandler(
            log_group_name=self.log_group,
            log_stream_name=self.log_stream_name,
            use_queues=True,
            send_interval=self.send_interval,
            boto3_client=self.hook.get_conn(),
            json_serialize_default=_json_serialize or json_serialize_legacy,
        )

    @property
    def handler(self) -> watchtower.CloudWatchLogHandler:
        """
        Return the streaming handler, rebuilding it if dictConfig closed it mid-task.

        dictConfig's non-incremental reset closes every handler in ``logging._handlerList``,
        leaving this one with ``shutting_down=True`` (it then silently drops every record).
        Rebuild only while the IO is live: once :meth:`close` has run, keep the closed handler
        so a late record is dropped instead of spawning an orphan handler and background thread.
        """
        if self._cached_handler is None or (not self._closed and self._cached_handler.shutting_down):
            self._cached_handler = self._build_handler()
        return self._cached_handler

    @cached_property
    def processors(self) -> tuple[structlog.typing.Processor, ...]:
        from logging import getLogRecordFactory

        import structlog.stdlib

        logRecordFactory = getLogRecordFactory()
        # The handler MUST be initted here, before the processor is actually used to log anything.
        # Otherwise, logging that occurs during the creation of the handler can create infinite loops.
        _ = self.handler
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
            # Resolve the handler on every record: configure_logging() may have
            # closed the one built above, in which case ``handler`` rebuilds it.
            handler = self.handler
            # We can't set the log stream name in the above init handler because
            # the log path isn't known at that stage.
            # Instead, we should always rely on the path (log stream name) provided by the logger.
            stream = stream_name.as_posix().replace(":", "_")
            handler.log_stream_name = stream
            self._stream_dirs[stream_name.parent] = stream
            name = event.get("logger_name") or event.get("logger", "")
            level = structlog.stdlib.NAME_TO_LEVEL.get(method_name.lower(), logging.INFO)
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

    def _report_dropped_events(
        self, handler: watchtower.CloudWatchLogHandler, stream_name: str | None = None
    ) -> None:
        if not isinstance(handler, _AirflowCloudWatchLogHandler):
            return
        for stream, count in handler.pop_dropped_events(stream_name).items():
            self.log.warning(
                "Dropped %d log event(s) for CloudWatch log stream %s",
                count,
                stream,
            )

    def close(self):
        """
        Flush pending events one last time and mark the IO closed.

        Mark the IO closed first so ``handler`` stops rebuilding: a record arriving after
        teardown must be dropped, not revive a fresh handler. Read the cached handler directly
        so we never build one just to flush it.
        """
        self._closed = True
        handler = self._cached_handler
        if handler is None or handler.shutting_down:
            return

        handler.flush()
        with contextlib.suppress(AttributeError, TypeError):
            for stream, q in list(handler.queues.items()):
                if q.unfinished_tasks > 0:
                    self.log.warning(
                        "Timed out waiting to flush CloudWatch log stream %s; %d queued item(s) remain",
                        stream,
                        q.unfinished_tasks,
                    )
        self._report_dropped_events(handler)

    def _flush_stream(self, path: os.PathLike | str) -> None:
        handler = self._cached_handler
        if handler is None or handler.shutting_down:
            return

        rel = Path(path)
        if rel.is_absolute():
            try:
                rel = rel.resolve().relative_to(self.base_log_folder.resolve())
            except ValueError:
                return

        direct = rel.as_posix().replace(":", "_")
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
                        "Timed out waiting to flush CloudWatch log stream %s; %d queued item(s) remain",
                        target_stream,
                        q.unfinished_tasks,
                    )
                self._report_dropped_events(handler, target_stream)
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
                self._report_dropped_events(handler)

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        # No batch upload — logs stream in real-time. Flush this path's stream and clean up.
        self._closed = True
        self._flush_stream(path)
        if self.delete_local_copy:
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
            if parent.exists():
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
        if relative_path.endswith("/"):
            # Read as a stream name, a directory would give a "No log stream found" notice as a log line.
            # One that can't be listed raises, as the S3 reader does.
            names = self._list_log_stream_names(relative_path)
        elif ti is None or (state == TaskInstanceState.RUNNING and getattr(ti, "next_method", None) is None):
            # A read with no task instance names its stream. The UI polls a running task's log, and a try
            # that hasn't deferred has no trigger log streams.
            names = [relative_path]
        else:
            try:
                names = self._list_task_log_stream_names(relative_path, ti, job_id) or [relative_path]
            except (ClientError, BotoCoreError) as e:
                messages.append(f"Could not list Cloudwatch log streams under {relative_path}: {e}")
                names = [relative_path]
        if job_id is not None:
            # FileTaskHandler reads this stream live; reading it here too would show each line twice.
            live = FileTaskHandler.add_triggerer_suffix(relative_path, job_id=job_id).replace(":", "_")
            names = [name for name in names if name != live]
        logs: list[RawLogStream] = []
        for name in names:
            messages.append(
                f"Reading remote log from Cloudwatch log_group: {self.log_group} log_stream: {name}"
            )
            events = (
                self.get_cloudwatch_logs(name, ti)
                if tail_lines is None
                else self.get_cloudwatch_logs_tail(name, ti, tail_lines=tail_lines)
            )
            logs.append(self._parse_log_event_as_dumped_json(event) for event in events)

        return messages, logs

    def _list_task_log_stream_names(self, relative_path: str, ti: RuntimeTI, job_id: int | None) -> list[str]:
        """
        List a task log's streams, reusing a listing for a minute while its state and triggerer job stay.

        A new trigger stream comes with a new state or triggerer job, as the current job's stream is read
        live while the task is deferred. The minute covers a stream whose first upload comes late.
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

    def _list_log_stream_names(self, prefix: str) -> list[str]:
        paginator = self.hook.conn.get_paginator("describe_log_streams")
        pages = paginator.paginate(logGroupName=self.log_group, logStreamNamePrefix=prefix.replace(":", "_"))
        return [log_stream["logStreamName"] for page in pages for log_stream in page["logStreams"]]

    def get_cloudwatch_logs(
        self, stream_name: str, task_instance: RuntimeTI | None
    ) -> Generator[CloudWatchLogEvent, None, None]:
        """
        Return all logs from the given log stream.

        :param stream_name: name of the Cloudwatch log stream to get all logs from
        :param task_instance: the task instance to get logs about
        :return: string of all logs from the given log stream
        """
        stream_name = stream_name.replace(":", "_")
        end_time = self._get_end_time(task_instance)
        events = self.hook.get_log_events(
            log_group=self.log_group,
            log_stream_name=stream_name,
            end_time=end_time,
        )

        def _iter_events() -> Generator[CloudWatchLogEvent, None, None]:
            try:
                yield from self._dedupe_events(events)
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                    raise
                yield self._missing_stream_notice(stream_name, end_time)

        return _iter_events()

    def get_cloudwatch_logs_tail(
        self, stream_name: str, task_instance: RuntimeTI | None, *, tail_lines: int
    ) -> Generator[CloudWatchLogEvent, None, None]:
        """Return the last ``tail_lines`` events of the given log stream, oldest first, read lazily from its end."""
        stream_name = stream_name.replace(":", "_")
        end_time = self._get_end_time(task_instance)

        def _iter_events() -> Generator[CloudWatchLogEvent, None, None]:
            pages: list[list[CloudWatchLogEvent]] = []
            seen: set[tuple[int, str]] = set()
            token: str | None = None
            try:
                while len(seen) < tail_lines:
                    response = self.hook.conn.get_log_events(
                        logGroupName=self.log_group,
                        logStreamName=stream_name,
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
            except ClientError as e:
                if e.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                    raise
                yield self._missing_stream_notice(stream_name, end_time)
                return
            # Each page is oldest first, and older than the one before it.
            events = list(self._dedupe_events(event for page in reversed(pages) for event in page))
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

    def _missing_stream_notice(self, stream_name: str, end_time: int | None) -> CloudWatchLogEvent:
        # A missing log stream means no logs were written for this stream (e.g. the task logged
        # to stdout instead of remote storage, or has not produced any logs). Surface a hint
        # instead of a 500 error, or an empty view that looks like remote logging silently failed.
        notice_ts = end_time or datetime_to_epoch_utc_ms(datetime.now(tz=UTC))
        return {
            "timestamp": notice_ts,
            "ingestionTime": notice_ts,
            "message": (
                f"No log stream found in CloudWatch (log_group={self.log_group}, "
                f"log_stream={stream_name}). The task may have logged to stdout only, "
                f"not produced any logs yet, or remote logging may be misconfigured."
            ),
        }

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
        # Replace unsupported log group name characters
        return super()._render_filename(ti, try_number).replace(":", "_")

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
        stream_name = self._render_filename(task_instance, try_number)
        messages = [
            f"Reading remote log from Cloudwatch log_group: {self.io.log_group} log_stream: {stream_name}"
        ]
        try:
            events = self.io.get_cloudwatch_logs(stream_name, task_instance)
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
