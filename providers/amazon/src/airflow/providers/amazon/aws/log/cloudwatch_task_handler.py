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
from collections.abc import Generator
from datetime import UTC, date, datetime, timedelta
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

import attrs
import watchtower
from botocore.exceptions import ClientError

from airflow.providers.amazon.aws.hooks.logs import AwsLogsHook
from airflow.providers.amazon.aws.utils import datetime_to_epoch_utc_ms
from airflow.providers.common.compat.sdk import conf
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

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


@attrs.define(kw_only=True)
class CloudWatchRemoteLogIO(LoggingMixin):  # noqa: D101
    base_log_folder: Path = attrs.field(converter=Path)
    remote_base: str = ""
    delete_local_copy: bool = True

    log_group_arn: str
    log_stream_name: str = ""
    log_group: str = attrs.field(init=False, repr=False)
    region_name: str = attrs.field(init=False, repr=False)
    _cached_handler: watchtower.CloudWatchLogHandler | None = attrs.field(
        init=False, default=None, repr=False
    )
    _stream_handlers: dict[str, watchtower.CloudWatchLogHandler] = attrs.field(
        init=False, factory=dict, repr=False
    )
    _stream_lock: threading.RLock = attrs.field(init=False, factory=threading.RLock, repr=False)
    _closing_streams: set[str] = attrs.field(init=False, factory=set, repr=False)
    _building_stream_handler: bool = attrs.field(init=False, default=False, repr=False)
    _streaming_by_path: bool = attrs.field(init=False, default=False, repr=False)
    _closed: bool = attrs.field(init=False, default=False, repr=False)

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

    def _build_handler(self, stream_name: str | None = None) -> watchtower.CloudWatchLogHandler:
        create_log_group = stream_name is None
        if stream_name is None:
            stream_name = self.log_stream_name
        _json_serialize = conf.getimport("aws", "cloudwatch_task_handler_json_serializer", fallback=None)
        return watchtower.CloudWatchLogHandler(
            log_group_name=self.log_group,
            log_stream_name=stream_name,
            create_log_group=create_log_group,
            use_queues=True,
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
        with self._stream_lock:
            if self._cached_handler is None or (not self._closed and self._cached_handler.shutting_down):
                self._cached_handler = self._build_handler()
            return self._cached_handler

    def _get_stream_handler(self, stream_name: str) -> watchtower.CloudWatchLogHandler | None:
        """Return the live handler for ``stream_name`` while holding ``_stream_lock``."""
        if self._closed or self._building_stream_handler or stream_name in self._closing_streams:
            return None

        handler = self._stream_handlers.get(stream_name)
        if handler is not None and not handler.shutting_down:
            return handler

        self._stream_handlers.pop(stream_name, None)
        if (
            not self._stream_handlers
            and self._cached_handler is not None
            and not self._cached_handler.shutting_down
        ):
            handler = self._cached_handler
            handler.log_stream_name = stream_name
        else:
            self._building_stream_handler = True
            try:
                handler = self._build_handler(stream_name)
            finally:
                self._building_stream_handler = False
        self._stream_handlers[stream_name] = handler
        self._cached_handler = handler
        return handler

    def _close_stream(self, stream_name: str) -> None:
        with self._stream_lock:
            handler = self._stream_handlers.pop(stream_name, None)
            if handler is not None:
                self._closing_streams.add(stream_name)
                if self._cached_handler is handler:
                    self._cached_handler = next(reversed(self._stream_handlers.values()), None)

        if handler is None:
            self.log.debug("No active CloudWatch handler for completed stream %s", stream_name)
            return

        try:
            handler.close()
        finally:
            with self._stream_lock:
                self._closing_streams.discard(stream_name)

    @cached_property
    def processors(self) -> tuple[structlog.typing.Processor, ...]:
        from logging import getLogRecordFactory

        import structlog.stdlib

        self._streaming_by_path = True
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
            if not logger or not (stream_path := relative_path_from_logger(logger)):
                return event
            stream_name = stream_path.as_posix().replace(":", "_")
            name = event.get("logger_name") or event.get("logger", "")
            level = structlog.stdlib.NAME_TO_LEVEL.get(method_name.lower(), logging.INFO)
            msg = copy.copy(event)
            created = None
            if ts := msg.pop("timestamp", None):
                with contextlib.suppress(Exception):
                    created = datetime.fromisoformat(ts)
            record = logRecordFactory(
                name, level, pathname="", lineno=0, msg=msg, args=(), exc_info=None, func=None, sinfo=None
            )
            if created is not None:
                ct = created.timestamp()
                record.created = ct
                record.msecs = int((ct - int(ct)) * 1000) + 0.0  # Copied from stdlib logging
            with self._stream_lock:
                if handler := self._get_stream_handler(stream_name):
                    handler.handle(record)
            return event

        return (proc,)

    def close(self):
        """
        Flush pending events one last time and mark the IO closed.

        Called from :meth:`upload` when logs are not streamed by path. Mark the IO closed
        first so ``handler`` stops rebuilding: a record arriving after teardown must be
        dropped, not revive a fresh handler. Read the cached handlers directly so we never
        build one just to flush it.
        """
        with self._stream_lock:
            self._closed = True
            handlers = {
                id(handler): handler
                for handler in (*self._stream_handlers.values(), self._cached_handler)
                if handler is not None
            }.values()
        for handler in handlers:
            if not handler.shutting_down:
                handler.flush()

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        # No batch upload — logs stream in real-time. Close the completed stream and clean up.
        if self._streaming_by_path:
            stream_path = Path(path)
            if stream_path.is_absolute():
                base = self.base_log_folder.absolute()
                try:
                    resolved_relative_path = stream_path.resolve().relative_to(base.resolve())
                except ValueError:
                    self.log.warning("Skipping upload: path %s is outside base_log_folder %s", path, base)
                    return
                # The SDK derives stream keys from the logger's path without resolving symlinks.
                stream_path = (
                    stream_path.relative_to(base)
                    if stream_path.is_relative_to(base)
                    else resolved_relative_path
                )
            stream_name = stream_path.as_posix().replace(":", "_")
            self._close_stream(stream_name)
        else:
            self.close()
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

    def stream(self, relative_path: str, ti: RuntimeTI | None) -> StreamingLogResponse:
        logs: list[RawLogStream] = []
        messages = [
            f"Reading remote log from Cloudwatch log_group: {self.log_group} log_stream: {relative_path}"
        ]
        try:
            gen: RawLogStream = (
                self._parse_log_event_as_dumped_json(event)
                for event in self.get_cloudwatch_logs(relative_path, ti)
            )
            logs = [gen]
        except Exception as e:
            messages.append(str(e))

        return messages, logs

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
        # If there is an end_date to the task instance, fetch logs until that date + 30 seconds
        # 30 seconds is an arbitrary buffer so that we don't miss any logs that were emitted
        end_time = (
            None
            if (end_date := getattr(task_instance, "end_date", None)) is None
            else datetime_to_epoch_utc_ms(end_date + timedelta(seconds=30))
        )
        events = self.hook.get_log_events(
            log_group=self.log_group,
            log_stream_name=stream_name,
            end_time=end_time,
        )

        def _iter_events() -> Generator[CloudWatchLogEvent, None, None]:
            try:
                yield from events
            except ClientError as e:
                # A missing log stream means no logs were written for this stream
                # (e.g. the task logged to stdout instead of remote storage, or has
                # not produced any logs). Surface a hint instead of a 500 error, and
                # instead of an empty view that looks like remote logging silently failed.
                if e.response.get("Error", {}).get("Code") != "ResourceNotFoundException":
                    raise
                notice_ts = end_time or datetime_to_epoch_utc_ms(datetime.now(tz=UTC))
                yield {
                    "timestamp": notice_ts,
                    "ingestionTime": notice_ts,
                    "message": (
                        f"No log stream found in CloudWatch (log_group={self.log_group}, "
                        f"log_stream={stream_name}). The task may have logged to stdout only, "
                        f"not produced any logs yet, or remote logging may be misconfigured."
                    ),
                }

        return _iter_events()

    def _parse_log_event_as_dumped_json(self, event: CloudWatchLogEvent) -> str:
        event_dt = datetime.fromtimestamp(event["timestamp"] / 1000.0, tz=UTC).isoformat()
        event_msg = event["message"]
        try:
            message = json.loads(event_msg)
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
        messages, logs = self.io.read(stream_name, task_instance)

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
