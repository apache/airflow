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
"""Handler that integrates with Google Cloud Logging."""

from __future__ import annotations

import contextlib
import copy
import inspect
import itertools
import json
import logging
import os
import re
import shutil
import sys
import warnings
from collections.abc import Collection, Mapping
from datetime import datetime
from functools import cached_property
from logging import getLogRecordFactory
from pathlib import Path, PurePosixPath
from typing import TYPE_CHECKING, Any
from urllib.parse import urlencode, urlsplit

import attrs
from google.cloud import logging as gcp_logging
from google.cloud.logging import Resource
from google.cloud.logging.handlers.transports import BackgroundThreadTransport, Transport
from google.cloud.logging_v2.services.logging_service_v2 import LoggingServiceV2Client
from google.cloud.logging_v2.types import ListLogEntriesRequest, ListLogEntriesResponse, LogEntry
from google.logging.type import log_severity_pb2
from google.protobuf import json_format

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import conf
from airflow.providers.google.cloud.utils.credentials_provider import get_credentials_and_project_id
from airflow.providers.google.common.consts import CLIENT_INFO
from airflow.providers.google.common.hooks.base_google import GoogleBaseHook
from airflow.providers.google.version_compat import AIRFLOW_V_3_0_PLUS, AIRFLOW_V_3_4_PLUS
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

try:
    from airflow.sdk.definitions._internal.types import NOTSET, ArgNotSet
except ImportError:
    from airflow.utils.types import NOTSET, ArgNotSet  # type: ignore[attr-defined,no-redef]

if not AIRFLOW_V_3_0_PLUS:
    from airflow.utils.log.trigger_handler import ctx_indiv_trigger

if TYPE_CHECKING:
    import structlog.typing
    from google.auth.credentials import Credentials

    from airflow.models import TaskInstance
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogResponse, StreamingLogResponse

DEFAULT_LOGGER_NAME = "airflow"
_GLOBAL_RESOURCE = Resource(type="global", labels={})

# Dedicated logger for handler-internal failures (Cloud Logging unavailable, gRPC errors).
# Routed to the same ``airflow.providers.google.cloud.log.cloud_logging_task_handler`` namespace
# so operators see these alongside the rest of the handler's logs.
_logger = logging.getLogger(__name__)

_DEFAULT_SCOPESS = frozenset(
    ["https://www.googleapis.com/auth/logging.read", "https://www.googleapis.com/auth/logging.write"]
)

LABEL_TASK_ID = "task_id"
LABEL_DAG_ID = "dag_id"
LABEL_LOGICAL_DATE = "logical_date" if AIRFLOW_V_3_0_PLUS else "execution_date"
LABEL_TRY_NUMBER = "try_number"
LABEL_TI_ID = "ti_id"
LABEL_RUN_ID = "run_id"
LABEL_MAP_INDEX = "map_index"
LABEL_LOG_PATH = "log_path"

# An asset watcher's own log, as Airflow core lays it out (``airflow.utils.log.trigger_log``): a file per triggerer
# that ran the watcher, under the trigger's directory. Matched here rather than imported, so that the provider
# still loads on cores without asset watcher logs. A triggerer is named by its job id, or by a UUID without a job.
_TRIGGER_LOG_FILE_RE = re.compile(r"triggers/trigger_id=(\d+)/triggerer_job_id=[\w-]+/[\w.-]+\.log")
_TRIGGER_LOG_DIR_RE = re.compile(r"triggers/trigger_id=(\d+)/(?:triggerer_job_id=[\w-]+/)?")
# The most entries Cloud Logging returns per page, and so how many of a watcher's lines are read when not told.
_MAX_PAGE_SIZE = 1000
# Cloud Logging stores a JSON payload's numbers as doubles, which hold every integer up to this size exactly.
_MAX_EXACT_INTEGER = 2**53
# The field of a watcher's line that also carries its exact JSON text, when its numbers can't all be stored exactly.
_EXACT_LINE_FIELD = "airflow_exact_line"


@attrs.define(kw_only=True)
class CloudLoggingRemoteLogIO(LoggingMixin):
    """Remote log IO that streams logs to and reads from Google Cloud Logging."""

    base_log_folder: Path = attrs.field(converter=Path)
    delete_local_copy: bool = True

    gcp_key_path: str | None = None
    scopes: Collection[str] | None = _DEFAULT_SCOPESS
    gcp_log_name: str = DEFAULT_LOGGER_NAME
    transport_type: type[Transport] = BackgroundThreadTransport
    resource: Resource = _GLOBAL_RESOURCE
    labels: dict[str, str] | None = None

    @classmethod
    def from_config(cls) -> CloudLoggingRemoteLogIO:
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
        log_name = urlsplit(remote_base_log_folder).path[1:]
        if not log_name:
            raise ValueError(
                "Cannot derive a Cloud Logging log name from "
                f"logging/remote_base_log_folder: {remote_base_log_folder!r}"
            )
        return cls(
            **{
                "base_log_folder": os.path.expanduser(conf.get_mandatory_value("logging", "base_log_folder")),
                "gcp_log_name": log_name,
                "gcp_key_path": conf.get_mandatory_value("logging", "GOOGLE_KEY_PATH", fallback=None),
                "delete_local_copy": conf.getboolean("logging", "delete_local_logs"),
            }
            | io_kwargs,
        )

    @cached_property
    def credentials_and_project(self) -> tuple[Credentials, str]:
        credentials, project = get_credentials_and_project_id(
            key_path=self.gcp_key_path, scopes=self.scopes, disable_logging=True
        )
        return credentials, project

    @cached_property
    def _client(self) -> gcp_logging.Client:
        """The Cloud Library API client."""
        credentials, project = self.credentials_and_project
        return gcp_logging.Client(
            credentials=credentials,
            project=project,
            client_info=CLIENT_INFO,
        )

    @cached_property
    def _logging_service_client(self) -> LoggingServiceV2Client:
        """The Cloud logging service v2 client."""
        credentials, _ = self.credentials_and_project
        return LoggingServiceV2Client(
            credentials=credentials,
            client_info=CLIENT_INFO,
        )

    @cached_property
    def transport(self) -> Transport:
        """Object responsible for sending data to Cloud Logging."""
        return self.transport_type(self._client, self.gcp_log_name)

    @cached_property
    def processors(self) -> tuple[structlog.typing.Processor, ...]:
        import structlog.stdlib

        from airflow.sdk.log import relative_path_from_logger as _relative_path_from_logger

        def relative_path_from_logger(logger) -> Path | None:
            try:
                return _relative_path_from_logger(logger)
            except ValueError:
                # Skip log files outside ``base_log_folder``, such as a Dag processor log directory
                # configured elsewhere, as ``upload_to_remote`` does.
                return None

        log_record_factory = getLogRecordFactory()
        _transport = self.transport

        def proc(
            logger: structlog.typing.WrappedLogger,
            method_name: str,
            event: structlog.typing.EventDict,
        ):
            if not logger or not (log_path := relative_path_from_logger(logger)):
                return event

            name = event.get("logger_name") or event.get("logger", "")
            level = structlog.stdlib.NAME_TO_LEVEL.get(method_name.lower(), logging.INFO)
            msg = copy.copy(event)
            created = None
            if ts := msg.pop("timestamp", None):
                with contextlib.suppress(Exception):
                    created = datetime.fromisoformat(ts)
            record = log_record_factory(
                name,
                level,
                pathname="",
                lineno=0,
                msg=msg,
                args=(),
                exc_info=None,
                func=None,
                sinfo=None,
            )
            if created is not None:
                ct = created.timestamp()
                record.created = ct
                record.msecs = int((ct - int(ct)) * 1000) + 0.0

            ti = getattr(record, "task_instance", None)
            labels: dict[str, str] = {}
            if self.labels:
                labels.update(self.labels)
            if ti:
                labels.update(_task_instance_to_labels(ti))
            else:
                if ti_id := event.get("ti_id"):
                    labels[LABEL_TI_ID] = str(ti_id)
                if dag_id := event.get("dag_id"):
                    labels[LABEL_DAG_ID] = str(dag_id)
                if task_id := event.get("task_id"):
                    labels[LABEL_TASK_ID] = str(task_id)
                if run_id := event.get("run_id"):
                    labels[LABEL_RUN_ID] = str(run_id)
                if try_number := event.get("try_number"):
                    labels[LABEL_TRY_NUMBER] = str(try_number)
                if (map_index := event.get("map_index")) is not None:
                    labels[LABEL_MAP_INDEX] = str(map_index)

            labels[LABEL_LOG_PATH] = str(log_path)
            message: str | dict[str, Any] = str(msg.get("event", ""))
            if _TRIGGER_LOG_FILE_RE.fullmatch(labels[LABEL_LOG_PATH]):
                # ``stream`` returns an asset watcher's lines as they are in its file, so the whole line is sent.
                message = _get_json_payload(event) or message
            _transport.send(record, message, resource=self.resource, labels=labels)
            return event

        return (proc,)

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Flush the transport and optionally delete local log files."""
        self.transport.flush()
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

    def read(self, relative_path: str, ti: RuntimeTI | None) -> LogResponse:
        """Read a task instance's logs by its labels, or an asset watcher's newest lines by their log path."""
        if ti is None and _get_trigger_id(relative_path) is None:
            return [], None
        sources, streams = self.stream(relative_path, ti)
        return sources, ["\n".join(stream) for stream in streams]

    def stream(
        self, relative_path: str, ti: RuntimeTI | None, *, tail_lines: int | None = None
    ) -> StreamingLogResponse:
        """
        Stream a task instance's logs by its labels, or an asset watcher's newest lines by their log path.

        :param tail_lines: How many of an asset watcher's newest lines to read; one page (1,000) if not given.
        """
        if ti is None:
            # Without a task instance, only an asset watcher's lines are found, by the file they were written to.
            if (trigger_id := _get_trigger_id(relative_path)) is None:
                return [], []
            limit = _MAX_PAGE_SIZE if tail_lines is None else tail_lines
            if limit <= 0:
                return [], []
            return self._stream_trigger_log(relative_path, trigger_id, limit)
        ti_labels = _task_instance_to_labels(ti)
        # The writer's path went through ``pathlib``, which drops empty and ``.`` segments.
        log_filter = self.prepare_log_filter(ti_labels, log_path=PurePosixPath(relative_path).as_posix())
        messages, _, _ = self.read_logs(log_filter, next_page_token=None, all_pages=True)
        sources = [f"Reading remote log from Cloud Logging for {relative_path}"]
        if not messages:
            return sources, []
        return sources, [(line for line in messages.split("\n"))]

    def _stream_trigger_log(
        self, relative_path: str, trigger_id: int, tail_lines: int
    ) -> StreamingLogResponse:
        """
        Stream an asset watcher's newest ``tail_lines`` lines, from one file or from every file under a directory.

        Each file's lines are yielded as one stream, oldest first, and each line as the watcher wrote it to its file,
        so that core sees a line it also reads from a triggerer's disk as the same line.
        """
        if relative_path.endswith("/"):
            # Core reads the whole trigger's directory when it knows no triggerer of the watcher.
            path_condition = f'labels.{LABEL_LOG_PATH}=~"^{re.escape(relative_path)}"'
        else:
            path_condition = f'labels.{LABEL_LOG_PATH}="{relative_path}"'
        _, project = self.credentials_and_project
        request = ListLogEntriesRequest(
            resource_names=[f"projects/{project}"],
            # Without task labels, the filter keeps only this handler's log name and resource.
            filter="\n".join([self.prepare_log_filter({}), path_condition]),
            order_by="timestamp desc",
            page_size=min(tail_lines, _MAX_PAGE_SIZE),
        )
        lines_by_path: dict[str, list[str]] = {}
        read = 0
        for page in self._logging_service_client.list_log_entries(request=request).pages:
            for entry in itertools.islice(page.entries, tail_lines - read):
                path = entry.labels.get(LABEL_LOG_PATH, relative_path)
                lines_by_path.setdefault(path, []).append(_get_trigger_log_line(entry, trigger_id))
                read += 1
            if read >= tail_lines:
                break
        sources = [f"Reading remote log from Cloud Logging for {path}" for path in lines_by_path]
        return sources, [(line for line in reversed(lines)) for lines in lines_by_path.values()]

    def prepare_log_filter(self, ti_labels: dict[str, str], log_path: str | None = None) -> str:
        def escape_label_key(key: str) -> str:
            return f'"{key}"' if "." in key else key

        def escape_label_value(value: str) -> str:
            escaped_value = value.replace("\\", "\\\\").replace('"', '\\"')
            return f'"{escaped_value}"'

        def build_regex_value(pattern: str) -> str:
            # Cloud Logging passes a regex string's backslashes to RE2 unchanged, so only quotes are escaped.
            return pattern.replace('"', '\\"')

        _, project = self.credentials_and_project
        log_filters = [
            f"resource.type={escape_label_value(self.resource.type)}",
            f'logName="projects/{project}/logs/{self.gcp_log_name}"',
        ]

        for key, value in self.resource.labels.items():
            log_filters.append(f"resource.labels.{escape_label_key(key)}={escape_label_value(value)}")

        label_conditions = {
            key: f"labels.{escape_label_key(key)}={escape_label_value(value)}"
            for key, value in ti_labels.items()
        }
        if LABEL_RUN_ID in ti_labels:
            # ``=`` ignores letter case, which would mix the lines of runs whose ids differ only in case.
            run_id_regex = build_regex_value(f"^{re.escape(ti_labels[LABEL_RUN_ID])}$")
            label_conditions[LABEL_RUN_ID] = f'labels.{LABEL_RUN_ID}=~"{run_id_regex}"'
        if ti_labels.get(LABEL_MAP_INDEX) == "0":
            # Earlier provider releases wrote no ``map_index`` label for map index 0.
            label_conditions[LABEL_MAP_INDEX] = (
                f"({label_conditions[LABEL_MAP_INDEX]} OR NOT labels.{LABEL_MAP_INDEX}:*)"
            )
        ti_id_condition = label_conditions.pop(LABEL_TI_ID, None)
        # Before 3.4 a cleared task instance gets a new id, which can differ from the id its logs were written under.
        match_ti_id = bool(ti_id_condition) and AIRFLOW_V_3_4_PLUS
        if match_ti_id:
            # Entries written before the ``ti_id`` label existed are matched by the other labels.
            legacy_conditions = [*label_conditions.values(), f"NOT labels.{LABEL_TI_ID}:*"]
            task_filters = [f"({ti_id_condition} OR ({' AND '.join(legacy_conditions)}))"]
        else:
            task_filters = list(label_conditions.values())
        if log_path:
            # Workers before 3.4 ship a task's stdout and the supervisor's own lines without task context.
            # The path is matched only for such lines, so other tries that wrote to the same path stay out.
            # Before 3.2.2 the triggerer binds no task context and writes to ``<task path>.trigger.<job id>.log``.
            path_regex = build_regex_value(f"^{re.escape(log_path)}(\\.trigger\\.[0-9]+\\.log)?$")
            path_conditions = [
                f'labels.{LABEL_LOG_PATH}=~"{path_regex}"',
                f"NOT labels.{LABEL_TASK_ID}:*",
            ]
            if match_ti_id:
                path_conditions.append(f"NOT labels.{LABEL_TI_ID}:*")
            # Cloud Logging binds OR tighter than AND, so each side of the OR must be grouped.
            task_filter = task_filters[0] if len(task_filters) == 1 else f"({' AND '.join(task_filters)})"
            task_filters = [f"({task_filter} OR ({' AND '.join(path_conditions)}))"]
        log_filters.extend(task_filters)
        return "\n".join(log_filters)

    def read_logs(
        self, log_filter: str, next_page_token: str | None, all_pages: bool
    ) -> tuple[str, bool, str | None]:
        messages = []
        new_messages, next_page_token = self._read_single_logs_page(
            log_filter=log_filter,
            page_token=next_page_token,
        )
        messages.append(new_messages)
        if all_pages:
            while next_page_token:
                new_messages, next_page_token = self._read_single_logs_page(
                    log_filter=log_filter, page_token=next_page_token
                )
                messages.append(new_messages)

            end_of_log = True
            next_page_token = None
        else:
            end_of_log = not bool(next_page_token)
        return "\n".join(messages), end_of_log, next_page_token

    def _read_single_logs_page(self, log_filter: str, page_token: str | None = None) -> tuple[str, str]:
        _, project = self.credentials_and_project
        request = ListLogEntriesRequest(
            resource_names=[f"projects/{project}"],
            filter=log_filter,
            page_token=page_token,
            order_by="timestamp asc",
            page_size=1000,
        )
        response = self._logging_service_client.list_log_entries(request=request)
        page: ListLogEntriesResponse = next(response.pages)
        messages: list[str] = []
        for entry in page.entries:
            if "message" in (entry.json_payload or {}):
                messages.append(entry.json_payload["message"])  # type: ignore
            elif entry.text_payload:
                messages.append(entry.text_payload)
        return "\n".join(messages), page.next_page_token


def _get_trigger_id(relative_path: str) -> int | None:
    """Return the trigger id of an asset watcher's log file or directory, or None for any other log."""
    if match := _TRIGGER_LOG_FILE_RE.fullmatch(relative_path) or _TRIGGER_LOG_DIR_RE.fullmatch(relative_path):
        return int(match[1])
    return None


def _get_json_payload(event: Mapping[str, Any]) -> dict[str, Any] | None:
    """
    Return a log line's fields as a JSON payload holds them, or None if they can't be written as JSON.

    A line that would not be read back as written, because Cloud Logging stores its numbers as doubles, also
    carries its exact text, and an integer too large for a double to hold exactly is stored as text.
    """
    try:
        line = json.dumps(event, default=str, allow_nan=False)
    except (TypeError, ValueError):
        return None
    payload = json.loads(line, parse_int=_parse_payload_int)
    if _EXACT_LINE_FIELD in payload or json.dumps(_restore_integers(payload)) != line:
        payload[_EXACT_LINE_FIELD] = line
    return payload


def _parse_payload_int(text: str) -> int | str:
    """Return a JSON integer, or its text if a double can't hold it exactly."""
    value = int(text)
    return value if abs(value) <= _MAX_EXACT_INTEGER else text


def _restore_integers(value: Any) -> Any:
    """Return a JSON payload's value with its whole numbers as integers: Cloud Logging stores numbers as floats."""
    if isinstance(value, float) and value.is_integer():
        return int(value)
    if isinstance(value, dict):
        return {key: _restore_integers(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_restore_integers(item) for item in value]
    return value


def _get_trigger_log_line(entry: LogEntry, trigger_id: int) -> str:
    """Return an asset watcher's entry as the JSON line it wrote to its file, with its ``trigger_id``."""
    pb = LogEntry.pb(entry)
    payload = json_format.MessageToDict(pb.json_payload) if pb.HasField("json_payload") else {}
    if isinstance(exact_line := payload.get(_EXACT_LINE_FIELD), str):
        # Sent with its exact text, as its numbers could not all be stored as written.
        line = json.loads(exact_line)
    elif "event" in payload:
        line = _restore_integers(payload)
    else:
        # Sent before whole lines were: only its time, severity and message are known.
        line = {
            "timestamp": pb.timestamp.ToJsonString() if pb.HasField("timestamp") else None,
            "level": log_severity_pb2.LogSeverity.Name(pb.severity).lower(),
            "event": pb.text_payload or payload.get("message", ""),
        }
    # Core keeps only the lines that carry the watcher's trigger_id.
    line["trigger_id"] = trigger_id
    return json.dumps(line)


def _task_instance_to_labels(ti) -> dict[str, str]:
    """Convert a task instance to Cloud Logging labels."""
    labels = {LABEL_TASK_ID: ti.task_id, LABEL_DAG_ID: ti.dag_id}
    if AIRFLOW_V_3_0_PLUS:
        # Match the labels CloudLoggingRemoteLogIO.processors stamps; a run may have no logical date.
        labels[LABEL_RUN_ID] = str(ti.run_id)
        labels[LABEL_MAP_INDEX] = str(ti.map_index)
    else:
        labels[LABEL_LOGICAL_DATE] = str(ti.execution_date.isoformat())
    labels[LABEL_TRY_NUMBER] = str(ti.try_number)
    # Before 3.4 a try can reuse the previous try's id, so only the other labels identify it.
    if AIRFLOW_V_3_4_PLUS and (ti_id := getattr(ti, "id", None)):
        labels[LABEL_TI_ID] = str(ti_id)
    return labels


class CloudLoggingTaskHandler(logging.Handler):
    """
    Handler that directly makes Cloud Logging API calls.

    This is a Python standard ``logging`` handler using that can be used to
    route Python standard logging messages directly to the Cloud Logging
    API.

    It can also be used to save logs for executing tasks. To do this, you should set as a handler with
    the name "tasks". In this case, it will also be used to read the log for display in Web UI.

    This handler supports both an asynchronous and synchronous transport.

    :param gcp_key_path: Path to Google Cloud Credential JSON file.
        If omitted, authorization based on `the Application Default Credentials
        <https://cloud.google.com/docs/authentication/production#finding_credentials_automatically>`__ will
        be used.
    :param scopes: OAuth scopes for the credentials,
    :param name: the name of the custom log in Cloud Logging. Defaults
        to 'airflow'. The name of the Python logger will be represented
        in the ``python_logger`` field.
    :param transport: Class for creating new transport objects. It should
        extend from the base :class:`google.cloud.logging.handlers.Transport` type and
        implement :meth`google.cloud.logging.handlers.Transport.send`. Defaults to
        :class:`google.cloud.logging.handlers.BackgroundThreadTransport`. The other
        option is :class:`google.cloud.logging.handlers.SyncTransport`.
    :param resource: (Optional) Monitored resource of the entry, defaults
                     to the global resource type.
    :param labels: (Optional) Mapping of labels for the entry.
    """

    # Re-export module-level constants for back-compat with external code reading them off the class
    LABEL_TASK_ID = LABEL_TASK_ID
    LABEL_DAG_ID = LABEL_DAG_ID
    LABEL_LOGICAL_DATE = LABEL_LOGICAL_DATE
    LABEL_TRY_NUMBER = LABEL_TRY_NUMBER
    LOG_VIEWER_BASE_URL = "https://console.cloud.{domain}/logs/viewer"
    LOG_NAME = "Google Cloud Logging"

    trigger_supported = True
    trigger_should_queue = False
    trigger_should_wrap = False
    trigger_send_end_marker = False

    def __init__(
        self,
        gcp_key_path: str | None = None,
        scopes: Collection[str] | None = _DEFAULT_SCOPESS,
        name: str | ArgNotSet = NOTSET,
        transport: type[Transport] = BackgroundThreadTransport,
        resource: Resource = _GLOBAL_RESOURCE,
        labels: dict[str, str] | None = None,
        gcp_log_name: str = DEFAULT_LOGGER_NAME,
    ):
        if name is not NOTSET:
            warnings.warn(
                "Param `name` is deprecated and will be removed in a future release. "
                "Please use `gcp_log_name` instead. Planned removal date: October 5, 2026.",
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
            gcp_log_name = str(name)

        super().__init__()
        self.io = CloudLoggingRemoteLogIO(
            base_log_folder=Path("."),
            gcp_key_path=gcp_key_path,
            scopes=scopes,
            gcp_log_name=gcp_log_name,
            transport_type=transport,
            resource=resource,
            labels=labels,
        )
        self.labels: dict[str, str] | None = labels
        self.resource: Resource = resource
        self.task_instance_labels: dict[str, str] | None = {}
        self.task_instance_hostname = "default-hostname"

    def _get_labels(self, task_instance=None):
        if task_instance:
            ti_labels = _task_instance_to_labels(task_instance)
        else:
            ti_labels = self.task_instance_labels
        labels: dict[str, str] | None
        if self.labels and ti_labels:
            labels = {}
            labels.update(self.labels)
            labels.update(ti_labels)
        elif self.labels:
            labels = self.labels
        elif ti_labels:
            labels = ti_labels
        else:
            labels = None
        return labels or {}

    def emit(self, record: logging.LogRecord) -> None:
        """
        Actually log the specified logging record.

        :param record: The record to be logged.
        """
        message = self.format(record)
        ti = None
        if not AIRFLOW_V_3_0_PLUS and getattr(record, ctx_indiv_trigger.name, None):
            ti = getattr(record, "task_instance", None)  # trigger context
        labels = self._get_labels(ti)
        self.io.transport.send(record, message, resource=self.resource, labels=labels)

    def set_context(self, task_instance: TaskInstance) -> None:
        """
        Configure the logger to add information with information about the current task.

        :param task_instance: Currently executed task
        """
        self.task_instance_labels = _task_instance_to_labels(task_instance)
        self.task_instance_hostname = task_instance.hostname or "default-hostname"

    def read(
        self, task_instance: TaskInstance, try_number: int | None = None, metadata: dict | None = None
    ) -> tuple[list[tuple[tuple[str, str]]], list[dict[str, str | bool]]]:
        """
        Read logs of given task instance from Cloud Logging.

        :param task_instance: task instance object
        :param try_number: task instance try_number to read logs from. If None
           it returns all logs
        :param metadata: log metadata. It is used for steaming log reading and auto-tailing.
        :return: a tuple of (
            list of (one element tuple with two element tuple - hostname and logs)
            and list of metadata)
        """
        if try_number is not None and try_number < 1:
            logs = f"Error fetching the logs. Try number {try_number} is invalid."
            return [((self.task_instance_hostname, logs),)], [{"end_of_log": "true"}]

        if not metadata:
            metadata = {}

        ti_labels = _task_instance_to_labels(task_instance)

        if try_number is not None:
            ti_labels[LABEL_TRY_NUMBER] = str(try_number)
        else:
            del ti_labels[LABEL_TRY_NUMBER]
            ti_labels.pop(LABEL_TI_ID, None)

        log_filter = self.io.prepare_log_filter(ti_labels)
        next_page_token = metadata.get("next_page_token", None)
        all_pages = "download_logs" in metadata and metadata["download_logs"]

        try:
            messages, end_of_log, next_page_token = self.io.read_logs(log_filter, next_page_token, all_pages)
        except Exception:
            # Cloud Logging unavailable / IAM glitch / gRPC error. Without a guard, the
            # exception used to propagate up as HTTP 500 from the log viewer. Degrade
            # gracefully instead: surface a short user-facing message, mark the read
            # complete (no spinning retry), and log the full traceback to the handler's
            # own logger for the operator.
            _logger.exception("Failed to read logs from Cloud Logging for filter %s", log_filter)
            return (
                [((self.task_instance_hostname, "Cloud Logging is currently unavailable."),)],
                [{"end_of_log": True}],
            )

        new_metadata: dict[str, str | bool] = {"end_of_log": end_of_log}

        if next_page_token:
            new_metadata["next_page_token"] = next_page_token

        return [((self.task_instance_hostname, messages),)], [new_metadata]

    @classmethod
    def _task_instance_to_labels(cls, ti: TaskInstance) -> dict[str, str]:
        return {
            cls.LABEL_TASK_ID: ti.task_id,
            cls.LABEL_DAG_ID: ti.dag_id,
            cls.LABEL_LOGICAL_DATE: str(ti.logical_date.isoformat())
            if AIRFLOW_V_3_0_PLUS
            else str(ti.execution_date.isoformat()),
            cls.LABEL_TRY_NUMBER: str(ti.try_number),
        }

    @property
    def log_name(self):
        """Return log name."""
        return self.LOG_NAME

    @cached_property
    def _resource_path(self):
        segments = [self.resource.type]

        for key, value in self.resource.labels:
            segments += [key]
            segments += [value]

        return "/".join(segments)

    def get_external_log_url(self, task_instance: TaskInstance, try_number: int) -> str:
        """
        Create an address for an external log collecting service.

        :param task_instance: task instance object
        :param try_number: task instance try_number to read logs from
        :return: URL to the external log collection service
        """
        _, project_id = self.io.credentials_and_project

        ti_labels = _task_instance_to_labels(task_instance)
        ti_labels[LABEL_TRY_NUMBER] = str(try_number)

        log_filter = self.io.prepare_log_filter(ti_labels)

        url_query_string = {
            "project": project_id,
            "interval": "NO_LIMIT",
            "resource": self._resource_path,
            "advancedFilter": log_filter,
        }

        log_viewer_url = self.LOG_VIEWER_BASE_URL.format(domain=GoogleBaseHook.get_high_value_cookie_domain())
        url = f"{log_viewer_url}?{urlencode(url_query_string)}"
        return url

    def close(self) -> None:
        # ``flush()`` is best-effort during shutdown — if Cloud Logging is unavailable or
        # the transport raises, that's not a reason to break the rest of the handler's
        # shutdown chain (and the stdlib logging machinery does not handle exceptions
        # from ``Handler.close()`` gracefully). Print to stderr as last resort since
        # logging itself may be shutting down.
        try:
            # Read the attrs (>=23.2) cached_property slot directly so close() never builds a
            # transport (and starts its worker thread) during logging.shutdown.
            try:
                transport = object.__getattribute__(self.io, "transport")
            except AttributeError:
                return
            transport.flush()
        except Exception as exc:
            print(
                f"CloudLoggingTaskHandler.close: transport flush failed: {type(exc).__name__}: {exc}",
                file=sys.stderr,
            )
