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
import hashlib
import json
import logging
import os
import re
import sys
import time
import warnings
from collections import Counter, defaultdict
from collections.abc import Callable, Sequence
from datetime import UTC, datetime, timedelta
from operator import attrgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import urlparse

import attrs
import pendulum
from opensearchpy import OpenSearch, helpers
from opensearchpy.exceptions import NotFoundError
from pydantic import ValidationError
from sqlalchemy import select

import airflow.logging_config as alc
from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import DagRun
from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import AirflowException, TaskInstanceState, conf, mask_secret
from airflow.providers.opensearch.log.os_json_formatter import OpensearchJSONFormatter
from airflow.providers.opensearch.log.os_response import Hit, OpensearchResponse
from airflow.providers.opensearch.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import ExternalLoggingMixin, LoggingMixin
from airflow.utils.session import create_session

if TYPE_CHECKING:
    from airflow.models.taskinstance import TaskInstance, TaskInstanceKey
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogMetadata, LogSourceInfo

if AIRFLOW_V_3_0_PLUS:
    from airflow.utils.log.file_task_handler import StructuredLogMessage

    OsLogMsgType = list[StructuredLogMessage] | str
else:
    OsLogMsgType = list[tuple[str, str]]  # type: ignore[assignment,misc]

from airflow.providers.common.compat.sdk import timezone

USE_PER_RUN_LOG_ID = hasattr(DagRun, "get_log_template")
LOG_LINE_DEFAULTS = {"exc_text": "", "stack_info": ""}
TASK_LOG_FIELDS = ["timestamp", "event", "level", "chan", "logger", "error_detail", "message", "levelname"]

logger = logging.getLogger(__name__)


def _format_error_detail(error_detail: Any) -> str | None:
    """Render the structured ``error_detail`` written by the Airflow 3 supervisor as a traceback string."""
    if not error_detail:
        return None
    if not isinstance(error_detail, list):
        return str(error_detail)

    lines: list[str] = ["Traceback (most recent call last):"]
    for exc_info in error_detail:
        if not isinstance(exc_info, dict):
            lines.append(str(exc_info))
            continue
        if exc_info.get("is_cause"):
            lines.append("\nThe above exception was the direct cause of the following exception:\n")
            lines.append("Traceback (most recent call last):")
        for frame in exc_info.get("frames", []):
            lines.append(
                f'  File "{frame.get("filename", "<unknown>")}", line {frame.get("lineno", "?")}, in {frame.get("name", "<unknown>")}'
            )
        exc_type = exc_info.get("exc_type", "")
        exc_value = exc_info.get("exc_value", "")
        if exc_type:
            lines.append(f"{exc_type}: {exc_value}" if exc_value else exc_type)
    return "\n".join(lines)


def _build_log_fields(hit_dict: dict[str, Any]) -> dict[str, Any]:
    """Filter an OpenSearch hit to ``TASK_LOG_FIELDS`` and ensure compatibility with StructuredLogMessage."""
    fields = {k: v for k, v in hit_dict.items() if k.lower() in TASK_LOG_FIELDS}

    # Map @timestamp to timestamp but not include `@timestamp` in log fields
    if "@timestamp" in hit_dict and "timestamp" not in fields:
        fields["timestamp"] = hit_dict["@timestamp"]

    # Map levelname to level
    if "levelname" in fields and "level" not in fields:
        fields["level"] = fields.pop("levelname")

    # Airflow 3 StructuredLogMessage requires 'event'
    if "event" not in fields:
        fields["event"] = fields.pop("message", "")

    # Clean up error_detail if it's empty
    if "error_detail" in fields and not fields["error_detail"]:
        fields.pop("error_detail")
    return fields


def _safe_build_structured_log_message(hit_dict: dict[str, Any]) -> StructuredLogMessage:
    """
    Build a StructuredLogMessage from a stored OpenSearch hit, tolerating malformed fields.

    A single malformed stored log entry (for example a non-string ``event`` produced by
    logging a list or dict as the sole message argument) must not fail the entire
    log-fetch request. Fall back to a stringified event, mirroring the fallback used for
    unparsable raw log lines in ``log_stream_to_parsed_log_stream``.
    """
    fields = _build_log_fields(hit_dict)
    try:
        return StructuredLogMessage(**fields)
    except ValidationError:
        logger.debug(
            "Failed to parse stored log entry into StructuredLogMessage; falling back to "
            "stringified event. Offending fields: %s",
            fields,
        )
        return StructuredLogMessage(
            event=str(fields.get("event", hit_dict)), timestamp=fields.get("timestamp")
        )


def getattr_nested(obj, item, default):
    """
    Get item from obj but return default if not found.

    E.g. calling ``getattr_nested(a, 'b.c', "NA")`` will return
    ``a.b.c`` if such a value exists, and "NA" otherwise.

    :meta private:
    """
    try:
        return attrgetter(item)(obj)
    except AttributeError:
        return default


def _ensure_ti(ti: TaskInstanceKey | TaskInstance, session) -> TaskInstance:
    """
    Given TI | TIKey, return a TI object.

    Will raise exception if no TI is found in the database.
    """
    from airflow.models.taskinstance import TaskInstance, TaskInstanceKey

    if not isinstance(ti, TaskInstanceKey):
        return ti
    val = session.scalar(
        select(TaskInstance).where(
            TaskInstance.task_id == ti.task_id,
            TaskInstance.dag_id == ti.dag_id,
            TaskInstance.run_id == ti.run_id,
            TaskInstance.map_index == ti.map_index,
        )
    )
    if isinstance(val, TaskInstance):
        val.try_number = ti.try_number
        return val
    raise AirflowException(f"Could not find TaskInstance for {ti}")


OS_AUTH_CONFIG_KEYS = ("http_auth",)


def get_os_kwargs_from_config() -> dict[str, Any]:
    open_search_config = conf.getsection("opensearch_configs")
    kwargs_dict = {key: value for key, value in open_search_config.items()} if open_search_config else {}
    # ``ca_certs`` defaults to an empty string, which means "not configured". opensearch-py only uses its
    # default CA bundle when the argument is left out entirely. Passing an empty string instead makes it
    # raise ImproperlyConfigured when both ``use_ssl`` and ``verify_certs`` are enabled.
    if not kwargs_dict.get("ca_certs"):
        kwargs_dict.pop("ca_certs", None)
    # ``getsection`` returns the ``_cmd`` / ``_secret`` variants of the auth options under their own
    # names, so drop those and read the auth options through ``conf.get``, which resolves them.
    for key in OS_AUTH_CONFIG_KEYS:
        kwargs_dict.pop(f"{key}_cmd", None)
        kwargs_dict.pop(f"{key}_secret", None)
        value = conf.get("opensearch_configs", key, fallback=None)
        if value:
            kwargs_dict[key] = value
    return kwargs_dict


def _format_url(host: str) -> str:
    """
    Format the given host string to ensure it starts with 'http' and check if it represents a valid URL.

    :params host: The host string to format and check.
    """
    parsed_url = urlparse(host)

    if parsed_url.scheme not in ("http", "https"):
        host = "http://" + host
        parsed_url = urlparse(host)

    if not parsed_url.netloc:
        raise ValueError(f"'{host}' is not a valid URL.")

    return host


def _create_opensearch_client(
    host: str,
    port: int | None,
    username: str,
    password: str,
    os_kwargs: dict[str, Any],
) -> OpenSearch:
    parsed_url = urlparse(_format_url(host))
    # ``host`` is not a sensitive option, because masking a bare host name such as ``opensearch``
    # would mask that word everywhere in the logs. Mask only a password embedded in the URL.
    if parsed_url.password:
        mask_secret(parsed_url.password)
    resolved_port = port if port is not None else (parsed_url.port or 9200)
    connection_kwargs: dict[str, Any] = {
        "hosts": [{"host": parsed_url.hostname, "port": resolved_port, "scheme": parsed_url.scheme}]
    }
    if username or password:
        if "http_auth" in os_kwargs:
            raise ValueError(
                "Both [opensearch] username/password and [opensearch_configs] http_auth are set. "
                "Set only one of them."
            )
        connection_kwargs["http_auth"] = (username, password)
    return OpenSearch(
        **connection_kwargs,
        **os_kwargs,
    )


def _strip_userinfo(url: str) -> str:
    """
    Return ``url`` with any ``user:password@`` userinfo removed.

    The OpenSearch ``[opensearch] host`` config commonly embeds
    credentials (``https://user:password@opensearch.example.com:9200``).
    This value is reused as a display label for log-source grouping, so
    the credentials would otherwise end up in task logs. Anything that
    is not a valid URL is returned unchanged.
    """
    try:
        parsed = urlparse(url)
    except (TypeError, ValueError):
        return url
    if not parsed.hostname or (not parsed.username and not parsed.password):
        return url
    netloc = parsed.hostname
    if parsed.port is not None:
        netloc = f"{netloc}:{parsed.port}"
    return parsed._replace(netloc=netloc).geturl()


def _render_log_id(
    log_id_template: str, ti: TaskInstance | TaskInstanceKey | RuntimeTI, try_number: int
) -> str:
    stored_index = getattr(ti, "region_index", None)
    return log_id_template.format(
        dag_id=ti.dag_id,
        task_id=ti.task_id,
        run_id=getattr(ti, "run_id", ""),
        try_number=try_number,
        map_index=stored_index if stored_index is not None else getattr(ti, "map_index", ""),
    )


def _get_ti_id_fields(ti: TaskInstance | RuntimeTI) -> dict[str, str]:
    # Before 3.4 a try can reuse the previous try's id, so only log_id identifies it.
    if not AIRFLOW_V_3_4_PLUS:
        return {}
    return {"ti_id": str(ti.id)}


def _build_log_query(log_id: str, ti: TaskInstance | RuntimeTI) -> list[dict[str, Any]]:
    log_id_match = {"match_phrase": {"log_id": log_id}}
    # Before 3.4 a cleared task instance gets a new id, which can differ from the id its logs were written under.
    if not AIRFLOW_V_3_4_PLUS:
        return [log_id_match]
    return [
        {
            "bool": {
                "should": [
                    {"match_phrase": {"ti_id": str(ti.id)}},
                    {"bool": {"must": [log_id_match], "must_not": {"exists": {"field": "ti_id"}}}},
                ],
                "minimum_should_match": 1,
            }
        }
    ]


# An asset watcher's own log, as Airflow core lays it out (``airflow.utils.log.trigger_log``): a directory per
# triggerer that ran the watcher, holding its files, with the older lines moved to ``rotated/``. Matched here
# rather than imported, so that the provider still loads on cores without asset watcher logs.
_TRIGGER_LOG_FILE_RE = re.compile(
    r"triggers/trigger_id=(\d+)/triggerer_job_id=([^/]+)/(?:rotated/)?[^/]+\.log"
)
_TRIGGER_LOG_DIR_RE = re.compile(r"triggers/trigger_id=(\d+)/(?:triggerer_job_id=([^/]+)/)?")
# A triggerer without a job names its directory after its supervisor's id, a UUID. It goes in a field of its own,
# so that an index which mapped ``triggerer_job_id`` as a number still takes those lines.
_TRIGGERER_JOB_ID_FIELD = "triggerer_job_id"
_TRIGGERER_SUPERVISOR_ID_FIELD = "triggerer_supervisor_id"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _parse_trigger_log_file(relative_path: str) -> tuple[int, str] | None:
    """Return the trigger id and triggerer id of an asset watcher's log file, or None for any other log."""
    if match := _TRIGGER_LOG_FILE_RE.fullmatch(relative_path):
        return int(match[1]), match[2]
    return None


def _parse_trigger_log_dir(relative_path: str) -> tuple[int, str | None] | None:
    """
    Return the trigger id, and the triggerer id if there is one, of an asset watcher's log directory.

    Core reads a watcher's log by directory: one triggerer's, or the whole trigger's when it knows no triggerer.
    """
    if match := _TRIGGER_LOG_DIR_RE.fullmatch(relative_path):
        return int(match[1]), match[2]
    return None


def _get_triggerer_fields(triggerer_id: str) -> dict[str, Any]:
    if triggerer_id.isdigit():
        return {_TRIGGERER_JOB_ID_FIELD: int(triggerer_id)}
    return {_TRIGGERER_SUPERVISOR_ID_FIELD: triggerer_id}


def _get_timestamp_ns(value: Any) -> int | None:
    """Return an ISO 8601 ``timestamp`` in nanoseconds since the epoch, or None if it is not one."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return (parsed - _EPOCH) // timedelta(microseconds=1) * 1000


# Bulk item errors that reject the document itself, however often it is sent. Only these lines are dropped;
# an index-level rejection (a closed index, a shard limit) rejects every line in the file, so dropping those
# lines would lose the whole file when the local copy is deleted.
_PER_DOCUMENT_BULK_ERROR_TYPES = frozenset({"mapper_parsing_exception", "document_parsing_exception"})


def _is_retryable_bulk_error(error: Any) -> bool:
    """Return whether a bulk item error should leave the file unstored for a later retry."""
    if not isinstance(error, dict) or len(error) != 1:
        return True
    info = next(iter(error.values()))
    if not isinstance(info, dict):
        return True
    if info.get("status") != 400:
        return True
    detail = info.get("error")
    if not isinstance(detail, dict):
        return True
    return detail.get("type") not in _PER_DOCUMENT_BULK_ERROR_TYPES


def _resolve_nested(hit: dict[Any, Any], parent_class=None) -> type[Hit]:
    """
    Resolve nested hits from OpenSearch by iteratively navigating the `_nested` field.

    The result is used to fetch the appropriate document class to handle the hit.
    """
    doc_class = Hit
    nested_field = None

    nested_path: list[str] = []
    nesting = hit["_nested"]
    while nesting and "field" in nesting:
        nested_path.append(nesting["field"])
        nesting = nesting.get("_nested")
    nested_path_str = ".".join(nested_path)

    if hasattr(parent_class, "_index"):
        nested_field = parent_class._index.resolve_field(nested_path_str)

    if nested_field is not None:
        return nested_field._doc_class

    return doc_class


class OpensearchTaskHandler(FileTaskHandler, ExternalLoggingMixin, LoggingMixin):
    """
    OpensearchTaskHandler is a Python log handler that reads logs from OpenSearch.

    Airflow flushes task logs to local files. Additional software setup can then ship those
    logs to OpenSearch. On Airflow 3, this task handler also registers a matching
    ``OpensearchRemoteLogIO`` so the new remote logging path can read from OpenSearch too.
    Airflow can also be configured to write task logs to OpenSearch directly. To enable this
    feature, set ``json_format`` and ``write_to_opensearch`` to ``True``.

    To efficiently query and sort OpenSearch results, this handler assumes each
    log message has a field `log_id` consists of ti primary keys:
    `log_id = {dag_id}-{task_id}-{logical_date}-{try_number}`
    Log messages with specific log_id are sorted based on `offset`,
    which is a unique integer indicates log message's order.
    Timestamps here are unreliable because multiple log messages
    might have the same timestamp.

    :param base_log_folder: Base folder to store logs locally.
    :param end_of_log_mark: A marker string to signify the end of logs.
    :param write_stdout: Whether to also write logs to stdout.
    :param json_format: Whether to format logs as JSON.
    :param json_fields: Comma-separated list of fields to include in the JSON log output.
    :param host: OpenSearch host name.
    :param port: OpenSearch port.
    :param username: Username for OpenSearch authentication.
    :param password: Password for OpenSearch authentication.
    :param write_to_opensearch: Whether to write logs directly to OpenSearch.
    :param target_index: Name of the index to write to when direct OpenSearch writes are enabled.
    :param host_field: The field name for the host in the logs (default is "host").
    :param offset_field: The field name for the log offset (default is "offset").
    :param index_patterns: Index pattern or template for storing logs.
    :param index_patterns_callable: Callable that dynamically generates index patterns based on context.
    :param os_kwargs: Additional OpenSearch client options. This can be set to "default_os_kwargs" to
                      load the default configuration from Airflow's settings.
    """

    PAGE = 0
    MAX_LINE_PER_PAGE = 1000
    LOG_NAME = "Opensearch"

    trigger_should_wrap = True

    def __init__(
        self,
        base_log_folder: str,
        end_of_log_mark: str,
        write_stdout: bool,
        json_format: bool,
        json_fields: str,
        host: str,
        port: int | None,
        username: str,
        password: str,
        write_to_opensearch: bool = False,
        target_index: str = "airflow-logs",
        host_field: str = "host",
        offset_field: str = "offset",
        index_patterns: str = conf.get("opensearch", "index_patterns", fallback="_all"),
        index_patterns_callable: str = conf.get("opensearch", "index_patterns_callable", fallback=""),
        log_id_template: str = conf.get("opensearch", "log_id_template", fallback="")
        or "{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}",
        os_kwargs: dict | None | Literal["default_os_kwargs"] = "default_os_kwargs",
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        **kwargs,
    ) -> None:
        os_kwargs = os_kwargs or {}
        if os_kwargs == "default_os_kwargs":
            os_kwargs = get_os_kwargs_from_config()
        # support log file size handling of FileTaskHandler
        super().__init__(
            base_log_folder=base_log_folder, max_bytes=max_bytes, backup_count=backup_count, delay=delay
        )
        self.closed = False
        self.mark_end_on_close = True
        self.end_of_log_mark = end_of_log_mark.strip()
        self.write_stdout = write_stdout
        self.write_to_opensearch = write_to_opensearch
        self.json_format = json_format
        self.json_fields = [label.strip() for label in json_fields.split(",")]
        self.host = self.format_url(host)
        self.host_field = host_field
        self.offset_field = offset_field
        self.target_index = target_index
        self.index_patterns = index_patterns
        self.index_patterns_callable = index_patterns_callable
        self.context_set = False
        self.client = _create_opensearch_client(
            self.host,
            port,
            username,
            password,
            cast("dict[str, Any]", os_kwargs),
        )
        self.delete_local_copy = kwargs.get(
            "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
        )
        self.log_id_template = log_id_template
        self.formatter: logging.Formatter
        self.handler: logging.FileHandler | logging.StreamHandler | None = None
        self._doc_type_map: dict[Any, Any] = {}
        self._doc_type: list[Any] = []
        self.io = OpensearchRemoteLogIO(
            host=self.host,
            port=port,
            username=username,
            password=password,
            write_to_opensearch=self.write_to_opensearch,
            target_index=self.target_index,
            write_stdout=self.write_stdout,
            offset_field=self.offset_field,
            host_field=self.host_field,
            base_log_folder=base_log_folder,
            delete_local_copy=self.delete_local_copy,
            json_format=self.json_format,
            log_id_template=self.log_id_template,
        )
        if AIRFLOW_V_3_0_PLUS:
            if AIRFLOW_V_3_2_PLUS:
                from airflow.logging_config import _ActiveLoggingConfig, get_remote_task_log

                if get_remote_task_log() is None:
                    # stacklevel=1 keeps the warning attributed to this airflow.providers
                    # module so module-based deprecation filters still match; dictConfig
                    # is in stdlib and would otherwise hide the warning at stacklevel=2.
                    warnings.warn(
                        "Implicit REMOTE_TASK_LOG registration by OpensearchTaskHandler during "
                        "dictConfig is deprecated and will be removed in a future provider "
                        "release. Set ``REMOTE_TASK_LOG = OpensearchRemoteLogIO(...)`` at "
                        "module scope in your ``[logging] logging_config_class`` module. See "
                        "the OpenSearch provider logging documentation for the updated "
                        "override example.",
                        AirflowProviderDeprecationWarning,
                        stacklevel=1,
                    )
                    _ActiveLoggingConfig.set(self.io, None)
            elif alc.REMOTE_TASK_LOG is None:  # type: ignore[attr-defined]
                warnings.warn(
                    "Implicit REMOTE_TASK_LOG registration by OpensearchTaskHandler during "
                    "dictConfig is deprecated and will be removed in a future provider "
                    "release. Set ``REMOTE_TASK_LOG = OpensearchRemoteLogIO(...)`` at "
                    "module scope in your ``[logging] logging_config_class`` module. See "
                    "the OpenSearch provider logging documentation for the updated "
                    "override example.",
                    AirflowProviderDeprecationWarning,
                    stacklevel=1,
                )
                alc.REMOTE_TASK_LOG = self.io  # type: ignore[attr-defined]

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        """
        Provide task_instance context to airflow task handler.

        :param ti: task instance object
        :param identifier: if set, identifies the Airflow component which is relaying logs from
            exceptional scenarios related to the task instance
        """
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", None)
        is_ti_raw = getattr(ti, "raw", None)
        self.mark_end_on_close = not is_ti_raw and not is_trigger_log_context
        date_key = "logical_date" if AIRFLOW_V_3_0_PLUS else "execution_date"
        if self.json_format:
            self.formatter = OpensearchJSONFormatter(
                fmt=self.formatter._fmt,
                json_fields=[*self.json_fields, self.offset_field],
                extras={
                    "dag_id": str(ti.dag_id),
                    "task_id": str(ti.task_id),
                    date_key: (
                        self._clean_date(ti.logical_date)
                        if AIRFLOW_V_3_0_PLUS
                        else self._clean_date(ti.execution_date)
                    ),
                    "try_number": str(ti.try_number),
                    "log_id": self._render_log_id(ti, ti.try_number),
                },
            )

        if self.write_stdout:
            if self.context_set:
                # We don't want to re-set up the handler if this logger has
                # already been initialized
                return

            self.handler = logging.StreamHandler(stream=sys.__stdout__)
            self.handler.setLevel(self.level)
            self.handler.setFormatter(self.formatter)
        else:
            super().set_context(ti, identifier=identifier)
        self.context_set = True

    def emit(self, record):
        if self.handler:
            setattr(record, self.offset_field, int(time.time() * (10**9)))
            self.handler.emit(record)

    def close(self) -> None:
        # When application exit, system shuts down all handlers by
        # calling close method. Here we check if logger is already
        # closed to prevent uploading the log to remote storage multiple
        # times when `logging.shutdown` is called.
        if self.closed:
            return

        if not self.mark_end_on_close:
            # when we're closing due to task deferral, don't mark end of log
            self.closed = True
            return

        # Case which context of the handler was not set.
        if self.handler is None:
            self.closed = True
            return

        # Reopen the file stream, because FileHandler.close() would be called
        # first in logging.shutdown() and the stream in it would be set to None.
        if self.handler.stream is None or self.handler.stream.closed:
            self.handler.stream = self.handler._open()  # type: ignore[union-attr]

        # Mark the end of file using end of log mark,
        # so we know where to stop while auto-tailing.
        self.emit(logging.makeLogRecord({"msg": self.end_of_log_mark}))

        if self.write_stdout:
            self.handler.close()
            sys.stdout = sys.__stdout__

        super().close()

        self.closed = True

    def _read_grouped_logs(self):
        return True

    @staticmethod
    def _clean_date(value: datetime | None) -> str:
        """
        Clean up a date value so that it is safe to query in elasticsearch by removing reserved characters.

        https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-query-string-query.html#_reserved_characters
        """
        if value is None:
            return ""
        return value.strftime("%Y_%m_%dT%H_%M_%S_%f")

    def _render_log_id(self, ti: TaskInstance | TaskInstanceKey, try_number: int) -> str:
        from airflow.models.taskinstance import TaskInstanceKey

        log_id_template = self.log_id_template
        with create_session() as session:
            if isinstance(ti, TaskInstanceKey):
                ti = _ensure_ti(ti, session)
            dag_run = ti.get_dagrun(session=session)
            if USE_PER_RUN_LOG_ID:
                log_id_template = dag_run.get_log_template(session=session).elasticsearch_id

        if self.json_format:
            data_interval_start = self._clean_date(dag_run.data_interval_start)
            data_interval_end = self._clean_date(dag_run.data_interval_end)
            logical_date = self._clean_date(dag_run.logical_date)
        else:
            data_interval_start = (
                dag_run.data_interval_start.isoformat() if dag_run.data_interval_start else ""
            )
            data_interval_end = dag_run.data_interval_end.isoformat() if dag_run.data_interval_end else ""
            logical_date = dag_run.logical_date.isoformat() if dag_run.logical_date else ""
        return log_id_template.format(
            dag_id=ti.dag_id,
            task_id=ti.task_id,
            run_id=getattr(ti, "run_id", ""),
            data_interval_start=data_interval_start,
            data_interval_end=data_interval_end,
            logical_date=logical_date,
            execution_date=logical_date,
            try_number=try_number,
            map_index=getattr(ti, "map_index", ""),
        )

    def _read(
        self, ti: TaskInstance, try_number: int, metadata: LogMetadata | None = None
    ) -> tuple[OsLogMsgType, LogMetadata]:
        """
        Endpoint for streaming log.

        :param ti: task instance object
        :param try_number: try_number of the task instance
        :param metadata: log metadata,
                         can be used for steaming log reading and auto-tailing.
        :return: a list of tuple with host and log documents, metadata.
        """
        # In Airflow 3 logs reach OpenSearch only after the task finishes, so a running task has
        # nothing to read there yet. Defer to the base handler for live worker/executor logs, as
        # S3/GCS do.
        if (
            AIRFLOW_V_3_0_PLUS
            and ti.try_number == try_number
            and ti.state in (TaskInstanceState.RUNNING, TaskInstanceState.DEFERRED)
        ):
            return super()._read(ti, try_number, metadata)  # type: ignore[return-value]

        if not metadata:
            # LogMetadata(TypedDict) is used as type annotation for log_reader; added ignore to suppress mypy error
            metadata = {"offset": 0}  # type: ignore[assignment]
        metadata = cast("LogMetadata", metadata)

        if "offset" not in metadata:
            metadata["offset"] = 0

        offset = metadata["offset"]
        log_id = self._render_log_id(ti, try_number)
        response = self.io._os_read(log_id, offset, ti)
        if response is not None and response.hits:
            logs_by_host = self.io._group_logs_by_host(response)
            next_offset = attrgetter(self.offset_field)(response[-1])
        else:
            logs_by_host = None
            next_offset = offset

        # Ensure a string here. Large offset numbers will get JSON.parsed incorrectly
        # on the client. Sending as a string prevents this issue.
        # https://developer.mozilla.org/en-US/docs/Web/JavaScript/Reference/Global_Objects/Number/MAX_SAFE_INTEGER
        metadata["offset"] = str(next_offset)

        # end_of_log_mark may contain characters like '\n' which is needed to
        # have the log uploaded but will not be stored in elasticsearch.
        metadata["end_of_log"] = False
        if logs_by_host:
            if any(self._get_log_message(x[-1]) == self.end_of_log_mark for x in logs_by_host.values()):
                metadata["end_of_log"] = True

        cur_ts = pendulum.now()
        if "last_log_timestamp" in metadata:
            last_log_ts = timezone.parse(metadata["last_log_timestamp"])

            # if we are not getting any logs at all after more than N seconds of trying,
            # assume logs do not exist
            if int(next_offset) == 0 and cur_ts.diff(last_log_ts).in_seconds() > 5:
                metadata["end_of_log"] = True
                missing_log_message = (
                    f"*** Log {log_id} not found in Opensearch. "
                    "If your task started recently, please wait a moment and reload this page. "
                    "Otherwise, the logs for this task instance may have been removed."
                )
                if AIRFLOW_V_3_0_PLUS:
                    from airflow.utils.log.file_task_handler import StructuredLogMessage

                    # return list of StructuredLogMessage for Airflow 3.0+
                    return [StructuredLogMessage(event=missing_log_message)], metadata

                return [("", missing_log_message)], metadata  # type: ignore[list-item]
            if (
                # Assume end of log after not receiving new log for N min,
                cur_ts.diff(last_log_ts).in_minutes() >= 5
                # if max_offset specified, respect it
                or ("max_offset" in metadata and int(offset) >= int(metadata["max_offset"]))
            ):
                metadata["end_of_log"] = True

        if int(offset) != int(next_offset) or "last_log_timestamp" not in metadata:
            metadata["last_log_timestamp"] = str(cur_ts)

        # If we hit the end of the log, remove the actual end_of_log message
        # to prevent it from showing in the UI.
        if logs_by_host:
            if AIRFLOW_V_3_0_PLUS:
                from airflow.utils.log.file_task_handler import StructuredLogMessage

                header = [
                    StructuredLogMessage(event="::group::Log message source details"),
                    *[StructuredLogMessage(event=host) for host in logs_by_host.keys()],
                    StructuredLogMessage(event="::endgroup::"),
                ]

                # Flatten all hits, filter to only desired fields, and construct StructuredLogMessage objects
                message = header + [
                    _safe_build_structured_log_message(hit.to_dict())
                    for hits in logs_by_host.values()
                    for hit in hits
                ]
            else:
                message = [(host, self.concat_logs(hits)) for host, hits in logs_by_host.items()]  # type: ignore[misc]
        else:
            message = []
            metadata["end_of_log"] = True
        return message, metadata

    def _os_read(self, log_id: str, offset: int | str, ti: TaskInstance) -> OpensearchResponse | None:
        """
        Return the logs matching log_id in Elasticsearch and next offset or ''.

        :param log_id: the log_id of the log to read.
        :param offset: the offset start to read log from.
        :param ti: the task instance object

        :meta private:
        """
        query: dict[Any, Any] = {
            "query": {
                "bool": {
                    "filter": [{"range": {self.offset_field: {"gt": int(offset)}}}],
                    "must": _build_log_query(log_id, ti),
                }
            }
        }
        index_patterns = self._get_index_patterns(ti)
        try:
            max_log_line = self.client.count(index=index_patterns, body=query)["count"]
        except NotFoundError as e:
            self.log.exception("The target index pattern %s does not exist", index_patterns)
            raise e

        if max_log_line != 0:
            try:
                res = self.client.search(
                    index=index_patterns,
                    body=query,
                    sort=[self.offset_field],
                    size=self.MAX_LINE_PER_PAGE,
                    from_=self.MAX_LINE_PER_PAGE * self.PAGE,
                )
                return OpensearchResponse(self, res)
            except Exception as err:
                self.log.exception("Could not read log with log_id: %s. Exception: %s", log_id, err)

        return None

    def _get_index_patterns(self, ti: TaskInstance | None) -> str:
        """
        Get index patterns by calling index_patterns_callable, if provided, or the configured index_patterns.

        :param ti: A TaskInstance object or None.
        """
        if self.index_patterns_callable:
            self.log.debug("Using index_patterns_callable: %s", self.index_patterns_callable)
            index_pattern_callable_obj = import_string(self.index_patterns_callable)
            return index_pattern_callable_obj(ti)
        self.log.debug("Using index_patterns: %s", self.index_patterns)
        return self.index_patterns

    def _get_result(self, hit: dict[Any, Any], parent_class=None) -> Hit:
        """
        Process a hit (i.e., a result) from an Elasticsearch response and transform it into a class instance.

        The transformation depends on the contents of the hit. If the document in hit contains a nested field,
        the '_resolve_nested' method is used to determine the appropriate class (based on the nested path).
        If the hit has a document type that is present in the '_doc_type_map', the corresponding class is
        used. If not, the method iterates over the '_doc_type' classes and uses the first one whose '_matches'
        method returns True for the hit.

        If the hit contains any 'inner_hits', these are also processed into 'ElasticSearchResponse' instances
        using the determined class.

        Finally, the transformed hit is returned. If the determined class has a 'from_es' method, this is
        used to transform the hit

        An example of the hit argument:

        {'_id': 'jdeZT4kBjAZqZnexVUxk',
         '_index': '.ds-filebeat-8.8.2-2023.07.09-000001',
         '_score': 2.482621,
         '_source': {'@timestamp': '2023-07-13T14:13:15.140Z',
                     'asctime': '2023-07-09T07:47:43.907+0000',
                     'container': {'id': 'airflow'},
                     'dag_id': 'example_bash_operator',
                     'ecs': {'version': '8.0.0'},
                     'logical_date': '2023_07_09T07_47_32_000000',
                     'filename': 'taskinstance.py',
                     'input': {'type': 'log'},
                     'levelname': 'INFO',
                     'lineno': 1144,
                     'log': {'file': {'path': "/opt/airflow/Documents/GitHub/airflow/logs/
                     dag_id=example_bash_operator'/run_id=owen_run_run/
                     task_id=run_after_loop/attempt=1.log"},
                             'offset': 0},
                     'log.offset': 1688888863907337472,
                     'log_id': 'example_bash_operator-run_after_loop-owen_run_run--1-1',
                     'message': 'Dependencies all met for dep_context=non-requeueable '
                                'deps ti=<TaskInstance: '
                                'example_bash_operator.run_after_loop owen_run_run '
                                '[queued]>',
                     'task_id': 'run_after_loop',
                     'try_number': '1'},
         '_type': '_doc'}
        """
        doc_class = Hit
        dt = hit.get("_type")

        if "_nested" in hit:
            doc_class = _resolve_nested(hit, parent_class)

        elif dt in self._doc_type_map:
            doc_class = self._doc_type_map[dt]

        else:
            for doc_type in self._doc_type:
                if hasattr(doc_type, "_matches") and doc_type._matches(hit):
                    doc_class = doc_type
                    break

        for t in hit.get("inner_hits", ()):
            hit["inner_hits"][t] = OpensearchResponse(self, hit["inner_hits"][t], doc_class=doc_class)

        # callback should get the Hit class if "from_es" is not defined
        callback: type[Hit] | Callable[..., Any] = getattr(doc_class, "from_es", doc_class)
        return callback(hit)

    def _group_logs_by_host(self, response: OpensearchResponse) -> dict[str, list[Hit]]:
        grouped_logs = defaultdict(list)
        host_fallback = _strip_userinfo(self.host)
        for hit in response:
            key = getattr_nested(hit, self.host_field, None) or host_fallback
            grouped_logs[key].append(hit)
        return grouped_logs

    def _format_msg(self, hit: Hit):
        """Format ES Record to match settings.LOG_FORMAT when used with json_format."""
        # Using formatter._style.format makes it future proof i.e.
        # if we change the formatter style from '%' to '{' or '$', this will still work
        if self.json_format:
            with contextlib.suppress(Exception):
                return self.formatter._style.format(
                    logging.makeLogRecord({**LOG_LINE_DEFAULTS, **hit.to_dict()})
                )

        # Just a safe-guard to preserve backwards-compatibility
        return self._get_log_message(hit)

    def _get_log_message(self, hit: Hit) -> str:
        if hasattr(hit, "event"):
            return hit.event
        if hasattr(hit, "message"):
            return hit.message
        return ""

    def concat_logs(self, hits: list[Hit]) -> str:
        log_range = (len(hits) - 1) if self._get_log_message(hits[-1]) == self.end_of_log_mark else len(hits)
        return "\n".join(self._format_msg(hits[i]) for i in range(log_range))

    @property
    def supports_external_link(self) -> bool:
        """
        Whether we can support external links.

        TODO: It should support frontend just like ElasticSearchTaskhandler.
        """
        return False

    def get_external_log_url(self, task_instance, try_number) -> str:
        """
        Create an address for an external log collecting service.

        TODO: It should support frontend just like ElasticSearchTaskhandler.
        """
        return ""

    @property
    def log_name(self) -> str:
        """The log name."""
        return self.LOG_NAME

    @staticmethod
    def format_url(host: str) -> str:
        return _format_url(host)


@attrs.define(kw_only=True)
class OpensearchRemoteLogIO(LoggingMixin):  # noqa: D101
    json_format: bool = False
    write_stdout: bool = False
    write_to_opensearch: bool = False
    delete_local_copy: bool = False
    host: str = "localhost"
    port: int | None = 9200
    username: str = ""
    password: str = ""
    host_field: str = "host"
    target_index: str = "airflow-logs"
    offset_field: str = "offset"
    base_log_folder: Path = attrs.field(converter=Path)
    log_id_template: str = (
        conf.get("opensearch", "log_id_template", fallback="")
        or "{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}"
    )

    processors = ()

    @property
    def stores_watcher_logs(self) -> bool:
        """
        Whether an asset watcher's files are stored, by their trigger id, though this handler keys logs by task.

        Airflow core can then send a watcher's files as it does to a handler that stores files, also when the
        watcher leaves a triggerer that keeps running, and empty or remove each file once it is stored.
        """
        return self.write_to_opensearch or self.write_stdout

    @classmethod
    def from_config(cls) -> OpensearchRemoteLogIO:
        """
        Build the remote log IO from Airflow logging and ``[opensearch]`` configuration.

        The ``opensearch://`` value in ``[logging] remote_base_log_folder`` is only a routing
        marker, so every connection and behaviour parameter is read from the ``[opensearch]``
        section here.

        This does not merge ``[logging] remote_task_handler_kwargs`` IO-kwargs, matching the
        legacy behavior for OpenSearch.
        """
        remote_task_handler_kwargs = conf.getjson("logging", "remote_task_handler_kwargs", fallback={})
        if not isinstance(remote_task_handler_kwargs, dict):
            raise ValueError(
                "logging/remote_task_handler_kwargs must be a JSON object (a python dict), we got "
                f"{type(remote_task_handler_kwargs)}"
            )
        # ``[opensearch] port`` declares an empty-string default, so the key is always present and
        # ``conf.getint`` raises on ``int("")`` instead of falling back to 9200.
        port = conf.get("opensearch", "port", fallback="")
        return cls(
            base_log_folder=os.path.expanduser(conf.get_mandatory_value("logging", "base_log_folder")),
            delete_local_copy=conf.getboolean("logging", "delete_local_logs"),
            host=conf.get("opensearch", "host", fallback=""),
            port=int(port) if port else 9200,
            username=conf.get_mandatory_value("opensearch", "username"),
            password=conf.get_mandatory_value("opensearch", "password"),
            write_stdout=conf.getboolean("opensearch", "write_stdout"),
            write_to_opensearch=conf.getboolean("opensearch", "write_to_os"),
            json_format=conf.getboolean("opensearch", "json_format"),
            target_index=conf.get_mandatory_value("opensearch", "target_index"),
            host_field=conf.get_mandatory_value("opensearch", "host_field"),
            offset_field=conf.get_mandatory_value("opensearch", "offset_field"),
            log_id_template=conf.get("opensearch", "log_id_template", fallback="")
            or "{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}",
        )

    def __attrs_post_init__(self):
        self.host = _format_url(self.host)
        self.port = self.port if self.port is not None else (urlparse(self.host).port or 9200)
        self.client = _create_opensearch_client(
            self.host,
            self.port,
            self.username,
            self.password,
            get_os_kwargs_from_config(),
        )
        self.index_patterns_callable = conf.get("opensearch", "index_patterns_callable", fallback="")
        self.PAGE = 0
        self.MAX_LINE_PER_PAGE = 1000
        self.index_patterns = conf.get("opensearch", "index_patterns", fallback="_all")
        self._doc_type_map: dict[Any, Any] = {}
        self._doc_type: list[Any] = []

    def __copy__(self) -> OpensearchRemoteLogIO:
        """
        Copy the fields, and also the client and the settings read from config, which are not fields.

        Airflow core can upload an asset watcher's files through a copy with another ``base_log_folder`` and
        ``delete_local_copy``; a copy of the fields alone would have no client.
        """
        copied = object.__new__(type(self))
        copied.__dict__.update(self.__dict__)
        for field in attrs.fields(type(self)):
            object.__setattr__(copied, field.name, getattr(self, field.name))
        return copied

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Emit structured task logs to stdout and/or write them directly to OpenSearch."""
        path = Path(path)
        local_loc = path if path.is_absolute() else self.base_log_folder.joinpath(path)
        if ti is None:
            # Of the logs without a task instance, only an asset watcher's own log is stored, by its trigger id.
            if (trigger_log := self._get_trigger_log_ids(local_loc)) is not None:
                self._upload_trigger_log(local_loc, *trigger_log)
            return
        if not local_loc.is_file():
            return

        log_id = _render_log_id(self.log_id_template, ti, ti.try_number)  # type: ignore[arg-type]
        if self.write_stdout or self.write_to_opensearch:
            log_lines = self._parse_raw_log(local_loc.read_text(), log_id, _get_ti_id_fields(ti))  # type: ignore[arg-type]

            if self.write_stdout:
                for line in log_lines:
                    sys.stdout.write(json.dumps(line) + "\n")
                    sys.stdout.flush()

            if self.write_to_opensearch:
                success = self._write_to_opensearch(log_lines)
                if success and self.delete_local_copy:
                    self._delete_local_copy(local_loc)

    def _delete_local_copy(self, local_loc: Path) -> None:
        """Remove an uploaded file, and the directories above it up to ``base_log_folder`` that it leaves empty."""
        local_loc.unlink(missing_ok=True)
        base_dir = self.base_log_folder
        parent = local_loc.parent
        while parent != base_dir and parent.is_dir():
            if any(parent.iterdir()):
                break
            with contextlib.suppress(OSError):
                parent.rmdir()
            parent = parent.parent

    def _get_trigger_log_ids(self, local_loc: Path) -> tuple[int, str] | None:
        try:
            relative_path = local_loc.relative_to(self.base_log_folder).as_posix()
        except ValueError:
            return None
        return _parse_trigger_log_file(relative_path)

    def _upload_trigger_log(self, local_loc: Path, trigger_id: int, triggerer_id: str) -> None:
        """
        Write an asset watcher's log file, keyed by its trigger and triggerer instead of a task instance.

        Core can send the same lines again: it leaves a file in place after the upload when it takes the handler
        for one that keeps no copy, and the next triggerer to start on the same disk sends the files a stopped
        one left. So each line is stored under an id made from its content, and a line sent again replaces its
        earlier copy instead of being stored twice.
        """
        if not local_loc.is_file() or not (self.write_stdout or self.write_to_opensearch):
            return
        log_lines = self._parse_raw_log(
            local_loc.read_text(),
            f"triggers/trigger_id={trigger_id}/triggerer_job_id={triggerer_id}",
            {"trigger_id": trigger_id, **_get_triggerer_fields(triggerer_id)},
        )
        # Ordered by time rather than line number: a watcher's lines are spread over several files, each numbered
        # from 1, and are read back together.
        offset = 0
        for line in log_lines:
            offset = max(_get_timestamp_ns(line.get("timestamp")) or 0, offset + 1)
            line[self.offset_field] = offset
            # As name and uri pairs, as the index would make each key of a map a field: asset names would fill
            # its field limit, and a name that extends another with a dot would get every line of one of the
            # two watchers rejected.
            if isinstance(assets := line.get("watched_assets"), dict):
                line["watched_assets"] = [{"name": name, "uri": uri} for name, uri in assets.items()]

        if self.write_stdout:
            for line in log_lines:
                sys.stdout.write(json.dumps(line) + "\n")
            sys.stdout.flush()

        # Written to stdout, the lines are the log shipper's to forward, so the file counts as stored.
        stored = True
        if self.write_to_opensearch:
            stored = self._write_to_opensearch(log_lines, self._get_trigger_log_line_ids(log_lines))
        # Core tells a stored file by its removal, so the file is removed only once it is stored.
        if stored and self.delete_local_copy:
            self._delete_local_copy(local_loc)

    def _get_trigger_log_line_ids(self, log_lines: list[dict[str, Any]]) -> list[str]:
        """
        Return an id for each line made from its content, so that the same line sent again gets the same id.

        Lines with a valid timestamp drop ``offset_field`` and count repeats within the file. Lines without a
        valid timestamp keep ``offset_field`` in the hash: it comes from the lines before them, so identical
        lines across rotated parts get distinct ids while resending the same file still yields the same ids.
        """
        seen: Counter[str] = Counter()
        ids = []
        for line in log_lines:
            if _get_timestamp_ns(line.get("timestamp")) is None:
                hashed = line
            else:
                hashed = {key: value for key, value in line.items() if key != self.offset_field}
            content = json.dumps(hashed, sort_keys=True, default=str)
            seen[content] += 1
            ids.append(hashlib.sha256(f"{content}\n{seen[content]}".encode()).hexdigest())
        return ids

    def _parse_raw_log(
        self, log: str, log_id: str, extra_fields: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        parsed_logs = []
        offset = 1
        for line in log.split("\n"):
            if not line.strip():
                continue
            try:
                log_dict = json.loads(line)
            except json.JSONDecodeError:
                self.log.warning("Skipping non-JSON log line: %r", line)
                log_dict = {"event": line}
            log_dict.update({"log_id": log_id, **(extra_fields or {}), self.offset_field: offset})
            offset += 1
            parsed_logs.append(log_dict)
        return parsed_logs

    def _write_to_opensearch(
        self, log_lines: list[dict[str, Any]], doc_ids: Sequence[str] | None = None
    ) -> bool:
        """
        Write logs to OpenSearch; return `True` if stored and `False` on retryable failure.

        Per-document rejections (such as mapping conflicts) are logged and dropped so a file with a bad
        line does not fail on every retry. Every other rejection, including index-level HTTP 400s, 403 write
        blocks, 429, and 5xx, leaves the file unstored.

        :param log_lines: The parsed log lines to write to OpenSearch.
        :param doc_ids: An id for each line, replacing a document already stored with that id.
        """
        bulk_actions: list[dict[str, Any]] = [
            {"_index": self.target_index, "_source": log} for log in log_lines
        ]
        if doc_ids is not None:
            for action, doc_id in zip(bulk_actions, doc_ids, strict=True):
                action["_id"] = doc_id
        try:
            # Every chunk is sent, so a line the index rejects loses only itself, not the lines after it.
            _, errors = helpers.bulk(self.client, bulk_actions, raise_on_error=False)
        except Exception as e:
            self.log.exception("Unable to insert logs into OpenSearch. Reason: %s", str(e))
            return False
        if errors:
            self.log.error("Bulk upload failed for %d log(s)", len(errors))
            for error in errors:
                self.log.error(error)
            # Only per-document rejections (such as mapping conflicts) are logged and dropped; every other
            # failure leaves the file unstored, so its lines are not lost with the local copy.
            return not any(_is_retryable_bulk_error(error) for error in errors)
        return True

    def read(
        self, relative_path: str, ti: RuntimeTI | None, tail_lines: int | None = None
    ) -> tuple[LogSourceInfo, LogMessages]:
        """
        Read a task instance's log, or an asset watcher's newest lines.

        :param tail_lines: How many of a watcher's newest lines to read; ``MAX_LINE_PER_PAGE`` if not given.
        """
        if ti is None:
            # Of the logs without a task instance, ``upload`` stores only an asset watcher's own log.
            if (trigger_log := _parse_trigger_log_dir(relative_path)) is None:
                return [], []
            return self._read_trigger_log(
                *trigger_log, size=self.MAX_LINE_PER_PAGE if tail_lines is None else tail_lines
            )
        log_id = _render_log_id(self.log_id_template, ti, ti.try_number)  # type: ignore[arg-type]
        self.log.info("Reading log %s from Opensearch", log_id)
        responses = []
        offset = 0

        while True:
            response = self._os_read(log_id, offset, ti)
            if response is None or not response.hits:
                break

            responses.append(response)

            next_offset = attrgetter(self.offset_field)(response[-1])
            if next_offset == offset:
                break
            offset = next_offset

        if responses:
            grouped_logs = defaultdict(list)
            for response in responses:
                for host, hits in self._group_logs_by_host(response).items():
                    grouped_logs[host].extend(hits)
            logs_by_host = grouped_logs
        else:
            logs_by_host = None

        if logs_by_host is None:
            missing_log_message = (
                f"*** Log {log_id} not found in Opensearch. "
                "If your task started recently, please wait a moment and reload this page. "
                "Otherwise, the logs for this task instance may have been removed."
            )
            return [], [missing_log_message]

        header = list(logs_by_host.keys())
        message = []
        for hits in logs_by_host.values():
            for hit in hits:
                message.append(json.dumps(_build_log_fields(hit.to_dict())))
        return header, message

    def _read_trigger_log(
        self, trigger_id: int, triggerer_id: str | None, *, size: int
    ) -> tuple[LogSourceInfo, LogMessages]:
        """
        Read an asset watcher's newest ``size`` lines, from one triggerer or, without one, from all of them.

        Returns one source and log per triggerer, named after its log directory, with each triggerer's lines
        oldest first. Naming sources with ``triggerer_job_id=<id>`` lets core skip job triggerers when reading
        the whole trigger directory for triggerers without a job. Each line is returned as it was written, so
        that core sees it as the same line when it also reads it from a triggerer's disk.
        """
        if triggerer_id is None:
            # Job triggerers and triggerers without a job are read separately, each with its own ``size``:
            # core drops the job triggerers' sources when it reads for the jobless ones, so one shared
            # newest-``size`` query would let a busy job triggerer starve the jobless lines entirely. The
            # exists filters also keep out a deferred task's trigger lines, which carry a trigger_id but
            # no triggerer.
            filter_sets: list[list[dict[str, Any]]] = [
                [{"term": {"trigger_id": trigger_id}}, {"exists": {"field": field}}]
                for field in (_TRIGGERER_JOB_ID_FIELD, _TRIGGERER_SUPERVISOR_ID_FIELD)
            ]
        else:
            [(field, value)] = _get_triggerer_fields(triggerer_id).items()
            # A supervisor id is text, which an index can map as analysed text rather than as a keyword.
            filter_sets = [
                [
                    {"term": {"trigger_id": trigger_id}},
                    {"term" if field == _TRIGGERER_JOB_ID_FIELD else "match_phrase": {field: value}},
                ]
            ]
        hits: list[dict[str, Any]] = []
        seen: set[tuple[Any, Any]] = set()
        for filters in filter_sets:
            body = {
                "query": {"bool": {"filter": filters}},
                # Indexes the pattern matches that hold no line with an offset must not fail the search.
                "sort": [{self.offset_field: {"order": "desc", "unmapped_type": "long"}}],
            }
            try:
                # Core asks for at most 10,000 lines, which is also an index's default max_result_window.
                res = self.client.search(index=self._get_index_patterns(None), body=body, size=size)
            except NotFoundError:
                # No index matches the pattern yet, so no line was stored.
                continue
            for hit in res.get("hits", {}).get("hits", []):
                # A line carrying both triggerer fields would come back from both searches.
                key = (hit.get("_index"), hit.get("_id"))
                if key not in seen:
                    seen.add(key)
                    hits.append(hit)
        if not hits:
            return [], []
        # Newest first across the searches, as one search would have returned them.
        hits.sort(key=lambda hit: hit["_source"].get(self.offset_field) or 0, reverse=True)
        by_source: dict[str, list[str]] = defaultdict(list)
        for hit in reversed(hits):
            source = hit["_source"]
            log_source = self._get_trigger_log_source(source, trigger_id, triggerer_id)
            by_source[log_source].append(json.dumps(self._get_trigger_log_line(source, trigger_id)))
        return list(by_source), ["\n".join(lines) for lines in by_source.values()]

    def _get_trigger_log_source(
        self, source: dict[str, Any], trigger_id: int, triggerer_id: str | None
    ) -> str:
        if triggerer_id is None:
            if (job_id := source.get(_TRIGGERER_JOB_ID_FIELD)) is not None and job_id != "":
                triggerer_id = str(job_id)
            elif (
                supervisor_id := source.get(_TRIGGERER_SUPERVISOR_ID_FIELD)
            ) is not None and supervisor_id != "":
                triggerer_id = str(supervisor_id)
        if triggerer_id is None:
            return _strip_userinfo(self.host)
        return f"triggers/trigger_id={trigger_id}/triggerer_job_id={triggerer_id}"

    def _get_trigger_log_line(self, source: dict[str, Any], trigger_id: int) -> dict[str, Any]:
        """Return a watcher's line as it was written: without the fields ``upload`` adds, but its trigger_id."""
        if "event" not in source:
            # Not stored by ``upload``: read as a task log's line is.
            line = _build_log_fields(source)
        else:
            added = {"log_id", self.offset_field, _TRIGGERER_JOB_ID_FIELD, _TRIGGERER_SUPERVISOR_ID_FIELD}
            line = {key: value for key, value in source.items() if key not in added}
            # ``upload`` stores the watched assets as name and uri pairs; they were written as a map.
            assets = line.get("watched_assets")
            if isinstance(assets, list) and all(
                isinstance(asset, dict) and asset.keys() == {"name", "uri"} for asset in assets
            ):
                line["watched_assets"] = {asset["name"]: asset["uri"] for asset in assets}
        # Core keeps only the lines that carry the watcher's trigger_id.
        line["trigger_id"] = trigger_id
        return line

    def _os_read(self, log_id: str, offset: int | str, ti: RuntimeTI) -> OpensearchResponse | None:
        """Return the logs matching ``log_id`` in OpenSearch."""
        query: dict[Any, Any] = {
            "query": {
                "bool": {
                    "filter": [{"range": {self.offset_field: {"gt": int(offset)}}}],
                    "must": _build_log_query(log_id, ti),
                }
            }
        }
        index_patterns = self._get_index_patterns(ti)
        try:
            max_log_line = self.client.count(index=index_patterns, body=query)["count"]
        except NotFoundError as e:
            self.log.exception("The target index pattern %s does not exist", index_patterns)
            raise e

        if max_log_line != 0:
            try:
                res = self.client.search(
                    index=index_patterns,
                    body=query,
                    sort=[self.offset_field],
                    size=self.MAX_LINE_PER_PAGE,
                    from_=self.MAX_LINE_PER_PAGE * self.PAGE,
                )
                return OpensearchResponse(self, res)
            except Exception as err:
                self.log.exception("Could not read log with log_id: %s. Exception: %s", log_id, err)

        return None

    def _get_index_patterns(self, ti: RuntimeTI | None) -> str:
        if self.index_patterns_callable:
            self.log.debug("Using index_patterns_callable: %s", self.index_patterns_callable)
            index_pattern_callable_obj = import_string(self.index_patterns_callable)
            return index_pattern_callable_obj(ti)
        self.log.debug("Using index_patterns: %s", self.index_patterns)
        return self.index_patterns

    def _group_logs_by_host(self, response: OpensearchResponse) -> dict[str, list[Hit]]:
        grouped_logs = defaultdict(list)
        host_fallback = _strip_userinfo(self.host)
        for hit in response:
            key = getattr_nested(hit, self.host_field, None) or host_fallback
            grouped_logs[key].append(hit)
        return grouped_logs

    def _get_result(self, hit: dict[Any, Any], parent_class=None) -> Hit:
        doc_class = Hit
        dt = hit.get("_type")

        if "_nested" in hit:
            doc_class = _resolve_nested(hit, parent_class)
        elif dt in self._doc_type_map:
            doc_class = self._doc_type_map[dt]
        else:
            for doc_type in self._doc_type:
                if hasattr(doc_type, "_matches") and doc_type._matches(hit):
                    doc_class = doc_type
                    break

        for t in hit.get("inner_hits", ()):
            hit["inner_hits"][t] = OpensearchResponse(self, hit["inner_hits"][t], doc_class=doc_class)

        callback: type[Hit] | Callable[..., Any] = getattr(doc_class, "from_es", doc_class)
        return callback(hit)
