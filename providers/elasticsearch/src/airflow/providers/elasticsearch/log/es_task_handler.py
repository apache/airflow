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
import hashlib
import inspect
import json
import logging
import os
import re
import shutil
import sys
import time
import warnings
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, datetime, timedelta
from operator import attrgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal, cast
from urllib.parse import quote, urlparse

import attrs

# Using `from elasticsearch import *` would break elasticsearch mocking used in unit test.
import elasticsearch
import pendulum
from elasticsearch import helpers
from elasticsearch.exceptions import NotFoundError
from pydantic import ValidationError

import airflow.logging_config as alc
from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models.dagrun import DagRun
from airflow.providers.common.compat.sdk import TaskInstanceState, conf, timezone
from airflow.providers.elasticsearch._compat import apply_compat_with
from airflow.providers.elasticsearch.log.es_json_formatter import ElasticsearchJSONFormatter
from airflow.providers.elasticsearch.log.es_response import ElasticSearchResponse, Hit, resolve_nested
from airflow.providers.elasticsearch.version_compat import (
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import ExternalLoggingMixin, LoggingMixin

if AIRFLOW_V_3_2_PLUS:
    from airflow._shared.module_loading import import_string
else:
    from airflow.utils.module_loading import import_string  # type: ignore[no-redef]

if TYPE_CHECKING:
    from airflow.models.taskinstance import TaskInstance, TaskInstanceKey
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogMetadata, LogSourceInfo


if AIRFLOW_V_3_0_PLUS:
    from airflow.utils.log.file_task_handler import StructuredLogMessage

    EsLogMsgType = list[StructuredLogMessage] | str
else:
    EsLogMsgType = list[tuple[str, str]]  # type: ignore[assignment,misc]


logger = logging.getLogger(__name__)

LOG_LINE_DEFAULTS = {"exc_text": "", "stack_info": ""}
# Elasticsearch hosted log type

# Compatibility: Airflow 2.3.3 and up uses this method, which accesses the
# LogTemplate model to record the log ID template used. If this function does
# not exist, the task handler should use the log_id_template attribute instead.
USE_PER_RUN_LOG_ID = hasattr(DagRun, "get_log_template")

TASK_LOG_FIELDS = ["timestamp", "event", "level", "chan", "logger", "error_detail", "message", "levelname"]


def _deduplicate_fields(fields: Iterable[str]) -> list[str]:
    """Return non-empty field names in order without duplicates."""
    return list(dict.fromkeys(field for field in fields if field))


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
    """Filter an ES hit to ``TASK_LOG_FIELDS`` and ensure compatibility with StructuredLogMessage."""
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
    Build a StructuredLogMessage from a stored Elasticsearch hit, tolerating malformed fields.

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


VALID_ES_CONFIG_KEYS = set(inspect.signature(elasticsearch.Elasticsearch.__init__).parameters.keys())
# Remove `self` from the valid set of kwargs
VALID_ES_CONFIG_KEYS.remove("self")
ES_AUTH_CONFIG_KEYS = {"api_key", "basic_auth", "bearer_auth", "http_auth"} & VALID_ES_CONFIG_KEYS
ES_BASIC_AUTH_CONFIG_KEYS = {"basic_auth", "http_auth"}


def get_es_kwargs_from_config() -> dict[str, Any]:
    elastic_search_config = conf.getsection("elasticsearch_configs")
    kwargs_dict = (
        {key: value for key, value in elastic_search_config.items() if key in VALID_ES_CONFIG_KEYS}
        if elastic_search_config
        else {}
    )
    # ``getsection`` returns the ``_cmd`` / ``_secret`` variants of the auth options under their own
    # names, so read the auth options through ``conf.get``, which resolves those variants.
    for key in ES_AUTH_CONFIG_KEYS:
        value = conf.get("elasticsearch_configs", key, fallback=None)
        if not value:
            continue
        # The client base64-encodes only a (user, password) tuple and sends a string as written. The
        # base64 alphabet has no colon, so a value with one is a plain ``user:password``.
        if key in ES_BASIC_AUTH_CONFIG_KEYS and ":" in value:
            kwargs_dict[key] = tuple(value.split(":", 1))
        else:
            kwargs_dict[key] = value
    return kwargs_dict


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


def _strip_userinfo(url: str) -> str:
    """
    Return ``url`` with any ``user:password@`` userinfo removed.

    The Elasticsearch ``[elasticsearch] host`` config commonly embeds
    credentials (``https://user:password@elk.example.com:9200``). This
    value is reused as a display label for log-source grouping, so the
    credentials would otherwise end up in task logs. Anything that is
    not a valid URL is returned unchanged.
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


def _render_log_id(log_id_template: str, ti: TaskInstance | TaskInstanceKey, try_number: int) -> str:
    stored_index = getattr(ti, "region_index", None)
    return log_id_template.format(
        dag_id=ti.dag_id,
        task_id=ti.task_id,
        run_id=getattr(ti, "run_id", ""),
        try_number=try_number,
        map_index=stored_index if stored_index is not None else getattr(ti, "map_index", ""),
    )


def _get_ti_id_fields(ti: TaskInstance | TaskInstanceKey) -> dict[str, str]:
    # Before 3.4 a try can reuse the previous try's id, so only log_id identifies it.
    if not AIRFLOW_V_3_4_PLUS:
        return {}
    return {"ti_id": str(ti_id)} if (ti_id := getattr(ti, "id", None)) else {}


def _build_log_query(log_id: str, ti: RuntimeTI) -> list[dict[str, Any]]:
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


def _clean_date(value: datetime | None) -> str:
    """
    Clean up a date value so that it is safe to query in elasticsearch by removing reserved characters.

    https://www.elastic.co/guide/en/elasticsearch/reference/current/query-dsl-query-string-query.html#_reserved_characters
    """
    if value is None:
        return ""
    return value.strftime("%Y_%m_%dT%H_%M_%S_%f")


# An asset watcher's own log, as Airflow core names it (``airflow.utils.log.trigger_log``): one directory per
# triggerer that ran the watcher, holding its files and the older lines moved to ``rotated/``. Matched here
# rather than imported, so the provider still loads on cores without asset watcher logs.
_TRIGGER_LOG_FILE_RE = re.compile(
    r"triggers/trigger_id=(\d+)/triggerer_job_id=([^/]+)/(?:rotated/)?[^/]+\.log"
)
_TRIGGER_LOG_DIR_RE = re.compile(r"triggers/trigger_id=(\d+)/(?:triggerer_job_id=([^/]+)/)?")
# The triggerer's directory is named after its job id, or after its supervisor's id (a UUID) when it runs
# without a job. Stored in separate fields, so that an index never gets both numbers and text in one field.
_TRIGGERER_JOB_ID_FIELD = "triggerer_job_id"
_TRIGGERER_SUPERVISOR_ID_FIELD = "triggerer_supervisor_id"
# Only a watcher's own lines have it: a deferred task's trigger can log a trigger_id and a triggerer job id.
_WATCHER_TRIGGER_ID_FIELD = "watcher_trigger_id"
# The assets a watcher watches, which core adds to each of its lines as a map of name to uri.
_WATCHED_ASSETS_FIELD = "watched_assets"
_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def _parse_trigger_log_file(relative_path: str) -> tuple[int, str] | None:
    """Return the trigger id and triggerer id of an asset watcher's log file, or None for any other log."""
    if match := _TRIGGER_LOG_FILE_RE.fullmatch(relative_path):
        return int(match[1]), match[2]
    return None


def _parse_trigger_log_dir(relative_path: str) -> tuple[int, str | None] | None:
    """
    Return the trigger id, and the triggerer id if it has one, of an asset watcher's log directory.

    Core reads a watcher's log by directory: one triggerer's, or the whole trigger's when it knows no triggerer.
    """
    if match := _TRIGGER_LOG_DIR_RE.fullmatch(relative_path):
        return int(match[1]), match[2]
    return None


def _get_triggerer_fields(triggerer_id: str) -> dict[str, Any]:
    """Return the field that stores a triggerer's id: its job id as a number, or its supervisor id."""
    if triggerer_id.isdigit():
        return {_TRIGGERER_JOB_ID_FIELD: int(triggerer_id)}
    return {_TRIGGERER_SUPERVISOR_ID_FIELD: triggerer_id}


def _get_trigger_log_id(trigger_id: int, triggerer_id: str) -> str:
    """Return the ``log_id`` of a watcher's lines from one triggerer."""
    return f"triggers/trigger_id={trigger_id}/triggerer_job_id={triggerer_id}"


def _timestamp_ns(value: Any) -> int | None:
    """Return a log line's ISO 8601 ``timestamp`` in nanoseconds since the epoch, or None if it has none."""
    if not isinstance(value, str):
        return None
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    return (parsed - _EPOCH) // timedelta(microseconds=1) * 1000


class ElasticsearchTaskHandler(FileTaskHandler, ExternalLoggingMixin, LoggingMixin):
    """
    ElasticsearchTaskHandler is a python log handler that reads logs from Elasticsearch.

    Note that Airflow by default does not handle the indexing of logs into Elasticsearch. Instead,
    Airflow flushes logs into local files. Additional software setup is required to index
    the logs into Elasticsearch, such as using Filebeat and Logstash.

    Airflow can be configured to support directly writing logging to Elasticsearch. To enable this feature,
    set `json_format` and `write_to_es` to `True`.

    To efficiently query and sort Elasticsearch results, this handler assumes each
    log message has a field `log_id` consists of ti primary keys:
    `log_id = {dag_id}-{task_id}-{logical_date}-{try_number}`
    Log messages with specific log_id are sorted based on `offset`,
    which is a unique integer indicates log message's order.
    Timestamps here are unreliable because multiple log messages
    might have the same timestamp.

    :param base_log_folder: base folder to store logs locally
    :param log_id_template: log id template
    :param host: Elasticsearch host name
    """

    PAGE = 0
    LOG_NAME = "Elasticsearch"

    trigger_should_wrap = True

    def __init__(
        self,
        base_log_folder: str,
        end_of_log_mark: str,
        write_stdout: bool,
        json_fields: str,
        json_format: bool = False,
        write_to_es: bool = False,
        target_index: str = "airflow-logs",
        host_field: str = "host",
        offset_field: str = "offset",
        host: str = "http://localhost:9200",
        frontend: str = "localhost:5601",
        index_patterns: str = conf.get("elasticsearch", "index_patterns", fallback="_all"),
        index_patterns_callable: str = conf.get("elasticsearch", "index_patterns_callable", fallback=""),
        es_kwargs: dict | None | Literal["default_es_kwargs"] = "default_es_kwargs",
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        **kwargs,
    ) -> None:
        es_kwargs = es_kwargs or {}
        if es_kwargs == "default_es_kwargs":
            es_kwargs = get_es_kwargs_from_config()
        self.host = self.format_url(host)
        # support log file size handling of FileTaskHandler
        super().__init__(
            base_log_folder=base_log_folder, max_bytes=max_bytes, backup_count=backup_count, delay=delay
        )
        self.closed = False

        self.client = apply_compat_with(elasticsearch.Elasticsearch(self.host, **es_kwargs))
        # in airflow.cfg, host of elasticsearch has to be http://dockerhostXxxx:9200

        self.frontend = frontend
        self.mark_end_on_close = True
        self.end_of_log_mark = end_of_log_mark.strip()
        self.write_stdout = write_stdout
        self.json_format = json_format
        self.json_fields = [label.strip() for label in json_fields.split(",")]
        self.host_field = host_field
        self.offset_field = offset_field
        self.index_patterns = index_patterns
        self.index_patterns_callable = index_patterns_callable
        self.context_set = False
        self.write_to_es = write_to_es
        self.target_index = target_index
        self.delete_local_copy = kwargs.get(
            "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
        )

        self.formatter: logging.Formatter
        self.handler: logging.FileHandler | logging.StreamHandler | None = None
        self._doc_type_map: dict[Any, Any] = {}
        self._doc_type: list[Any] = []
        self.log_id_template: str = conf.get(
            "elasticsearch",
            "log_id_template",
            fallback="{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}",
        )
        self.io = ElasticsearchRemoteLogIO(
            host=self.host,
            target_index=self.target_index,
            write_stdout=self.write_stdout,
            write_to_es=self.write_to_es,
            offset_field=self.offset_field,
            host_field=self.host_field,
            base_log_folder=base_log_folder,
            delete_local_copy=self.delete_local_copy,
            log_id_template=self.log_id_template,
        )
        # Airflow 3 introduce REMOTE_TASK_LOG for handling remote logging
        # REMOTE_TASK_LOG should be explicitly set in airflow_local_settings.py when trying to use ESTaskHandler
        # Before airflow 3.1, REMOTE_TASK_LOG is not set when trying to use ES TaskHandler.
        if AIRFLOW_V_3_0_PLUS:
            if AIRFLOW_V_3_2_PLUS:
                from airflow.logging_config import _ActiveLoggingConfig, get_remote_task_log

                if get_remote_task_log() is None:
                    # stacklevel=1 keeps the warning attributed to this airflow.providers
                    # module so module-based deprecation filters still match; dictConfig
                    # is in stdlib and would otherwise hide the warning at stacklevel=2.
                    warnings.warn(
                        "Implicit REMOTE_TASK_LOG registration by ElasticsearchTaskHandler "
                        "during dictConfig is deprecated and will be removed in a future "
                        "provider release. Set ``REMOTE_TASK_LOG = ElasticsearchRemoteLogIO(...)`` "
                        "at module scope in your ``[logging] logging_config_class`` module. "
                        "See the Elasticsearch provider logging documentation for the "
                        "updated override example.",
                        AirflowProviderDeprecationWarning,
                        stacklevel=1,
                    )
                    _ActiveLoggingConfig.set(self.io, None)
            elif alc.REMOTE_TASK_LOG is None:  # type: ignore[attr-defined]
                warnings.warn(
                    "Implicit REMOTE_TASK_LOG registration by ElasticsearchTaskHandler "
                    "during dictConfig is deprecated and will be removed in a future "
                    "provider release. Set ``REMOTE_TASK_LOG = ElasticsearchRemoteLogIO(...)`` "
                    "at module scope in your ``[logging] logging_config_class`` module. "
                    "See the Elasticsearch provider logging documentation for the "
                    "updated override example.",
                    AirflowProviderDeprecationWarning,
                    stacklevel=1,
                )
                alc.REMOTE_TASK_LOG = self.io  # type: ignore[attr-defined]

    @staticmethod
    def format_url(host: str) -> str:
        """
        Format the given host string to ensure it starts with 'http' and check if it represents a valid URL.

        :params host: The host string to format and check.
        """
        parsed_url = urlparse(host)

        # Check if the scheme is either http or https
        # Handles also the Python 3.9+ case where urlparse understands "localhost:9200"
        # differently than urlparse in Python 3.8 and below (https://github.com/psf/requests/issues/6455)
        if parsed_url.scheme not in ("http", "https"):
            host = "http://" + host
            parsed_url = urlparse(host)

        # Basic validation for a valid URL
        if not parsed_url.netloc:
            raise ValueError(f"'{host}' is not a valid URL.")

        return host

    def _read_grouped_logs(self):
        return True

    def _get_es_source_includes(self) -> list[str]:
        extra_fields = self.json_fields if self.json_format and not AIRFLOW_V_3_0_PLUS else []
        return self.io._get_source_includes(extra_fields=extra_fields)

    def _read(
        self, ti: TaskInstance, try_number: int, metadata: LogMetadata | None = None
    ) -> tuple[EsLogMsgType, LogMetadata]:
        """
        Endpoint for streaming log.

        :param ti: task instance object
        :param try_number: try_number of the task instance
        :param metadata: log metadata,
                         can be used for steaming log reading and auto-tailing.
        :return: a list of tuple with host and log documents, metadata.
        """
        # In Airflow 3 logs reach Elasticsearch only after the task finishes, so a running task
        # has nothing to read there yet. Defer to the base handler for live worker/executor logs,
        # as S3/GCS do. Airflow 2 has no remote-log-IO read path, so it keeps the ES-only path below.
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
        log_id = _render_log_id(self.log_id_template, ti, try_number)
        response = self.io._es_read(log_id, offset, ti, source_includes=self._get_es_source_includes())
        # TODO: Can we skip group logs by host ?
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
            end_mark_found = any(
                self._get_log_message(x[-1]) == self.end_of_log_mark for x in logs_by_host.values()
            )
            if end_mark_found:
                metadata["end_of_log"] = True

        cur_ts = pendulum.now()
        if "last_log_timestamp" in metadata:
            last_log_ts = timezone.parse(metadata["last_log_timestamp"])

            # if we are not getting any logs at all after more than N seconds of trying,
            # assume logs do not exist
            if int(next_offset) == 0 and cur_ts.diff(last_log_ts).in_seconds() > 5:
                metadata["end_of_log"] = True
                missing_log_message = (
                    f"*** Log {log_id} not found in Elasticsearch. "
                    "If your task started recently, please wait a moment and reload this page. "
                    "Otherwise, the logs for this task instance may have been removed."
                )
                if AIRFLOW_V_3_0_PLUS:
                    from airflow.utils.log.file_task_handler import StructuredLogMessage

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
                message = [
                    (host, self.concat_logs(hits))  # type: ignore[misc]
                    for host, hits in logs_by_host.items()
                ]
        else:
            message = []
            metadata["end_of_log"] = True
        return message, metadata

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

    def emit(self, record):
        if self.handler:
            setattr(record, self.offset_field, int(time.time() * (10**9)))
            self.handler.emit(record)

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        """
        TODO: This API should be removed in airflow 3.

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
            self.formatter = ElasticsearchJSONFormatter(
                fmt=self.formatter._fmt,
                json_fields=[*self.json_fields, self.offset_field],
                extras={
                    "dag_id": str(ti.dag_id),
                    "task_id": str(ti.task_id),
                    date_key: (
                        _clean_date(ti.logical_date) if AIRFLOW_V_3_0_PLUS else _clean_date(ti.execution_date)
                    ),
                    "try_number": str(ti.try_number),
                    "log_id": _render_log_id(self.log_id_template, ti, ti.try_number),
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

    def close(self) -> None:
        # When application exit, system shuts down all handlers by
        # calling close method. Here we check if logger is already
        # closed to prevent uploading the log to remote storage multiple
        # times when `logging.shutdown` is called.
        # TODO: This API should be simplified since Airflow 3 no longer requires this API for writing log to ES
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

        if self.io.write_stdout:
            self.handler.close()
            sys.stdout = sys.__stdout__

        super().close()

        self.closed = True

    @property
    def log_name(self) -> str:
        """The log name."""
        return self.LOG_NAME

    def get_external_log_url(self, task_instance: TaskInstance, try_number: int) -> str:
        """
        Create an address for an external log collecting service.

        :param task_instance: task instance object
        :param try_number: task instance try_number to read logs from.
        :return: URL to the external log collection service
        """
        log_id = _render_log_id(self.log_id_template, task_instance, try_number)
        scheme = "" if "://" in self.frontend else "https://"
        return scheme + self.frontend.format(log_id=quote(log_id))

    @property
    def supports_external_link(self) -> bool:
        """Whether we can support external links."""
        return bool(self.frontend)

    def _get_result(self, hit: dict[Any, Any], parent_class=None) -> Hit:
        """
        Process a hit (i.e., a result) from an Elasticsearch response and transform it into a class instance.

        The transformation depends on the contents of the hit. If the document in hit contains a nested field,
        the 'resolve_nested' method is used to determine the appropriate class (based on the nested path).
        If the hit has a document type that is present in the '_doc_type_map', the corresponding class is
        used. If not, the method iterates over the '_doc_type' classes and uses the first one whose '_matches'
        method returns True for the hit.

        If the hit contains any 'inner_hits', these are also processed into 'ElasticSearchResponse' instances
        using the determined class.

        Finally, the transformed hit is returned. If the determined class has a 'from_es' method, this is
        used to transform the hit
        """
        doc_class = Hit
        dt = hit.get("_type")

        if "_nested" in hit:
            doc_class = resolve_nested(hit, parent_class)

        elif dt in self._doc_type_map:
            doc_class = self._doc_type_map[dt]

        else:
            for doc_type in self._doc_type:
                if hasattr(doc_type, "_matches") and doc_type._matches(hit):
                    doc_class = doc_type
                    break

        for t in hit.get("inner_hits", ()):
            hit["inner_hits"][t] = ElasticSearchResponse(self, hit["inner_hits"][t], doc_class=doc_class)

        # callback should get the Hit class if "from_es" is not defined
        callback: type[Hit] | Callable[..., Any] = getattr(doc_class, "from_es", doc_class)
        return callback(hit)

    def _get_log_message(self, hit: Hit) -> str:
        """
        Get log message from hit, supporting both Airflow 2.x and 3.x formats.

        In Airflow 2.x, the log record JSON has a "message" key, e.g.:
        {
          "message": "Dag name:dataset_consumes_1 queued_at:2025-08-12 15:05:57.703493+00:00",
          "offset": 1755011166339518208,
          "log_id": "dataset_consumes_1-consuming_1-manual__2025-08-12T15:05:57.691303+00:00--1-1"
        }

        In Airflow 3.x, the "message" field is renamed to "event".
        We check the correct attribute depending on the Airflow major version.
        """
        if hasattr(hit, "event"):
            return hit.event
        if hasattr(hit, "message"):
            return hit.message
        return ""

    def concat_logs(self, hits: list[Hit]) -> str:
        log_range = (len(hits) - 1) if self._get_log_message(hits[-1]) == self.end_of_log_mark else len(hits)
        return "\n".join(self._format_msg(hits[i]) for i in range(log_range))


@attrs.define(kw_only=True)
class ElasticsearchRemoteLogIO(LoggingMixin):  # noqa: D101
    json_format: bool = False
    write_stdout: bool = False
    delete_local_copy: bool = False
    host: str = "http://localhost:9200"
    host_field: str = "host"
    target_index: str = "airflow-logs"
    offset_field: str = "offset"
    write_to_es: bool = False
    base_log_folder: Path = attrs.field(converter=Path)
    log_id_template: str = conf.get(
        "elasticsearch",
        "log_id_template",
        fallback="{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}",
    )

    processors = ()

    @property
    def stores_watcher_logs(self) -> bool:
        """
        Whether an asset watcher's files are stored, by their trigger id, though this handler keys logs by task.

        Airflow core then sends a watcher's files as it does to a handler that stores files, also when the watcher
        leaves a triggerer that keeps running, and empties or removes each file once it is stored.
        """
        return self.write_to_es or self.write_stdout

    @classmethod
    def from_config(cls) -> ElasticsearchRemoteLogIO:
        """
        Build the remote log IO from Airflow logging and ``[elasticsearch]`` configuration.

        Mirrors the legacy branch in ``airflow_local_settings.py``. Unlike the object-storage
        backends, this does not merge ``[logging] remote_task_handler_kwargs`` IO-kwargs, matching
        the legacy behavior for Elasticsearch.
        """
        return cls(
            base_log_folder=os.path.expanduser(conf.get_mandatory_value("logging", "base_log_folder")),
            delete_local_copy=conf.getboolean("logging", "delete_local_logs"),
            host=conf.get("elasticsearch", "host") or "http://localhost:9200",
            target_index=conf.get_mandatory_value("elasticsearch", "target_index"),
            write_stdout=conf.getboolean("elasticsearch", "write_stdout"),
            write_to_es=conf.getboolean("elasticsearch", "write_to_es"),
            json_format=conf.getboolean("elasticsearch", "json_format"),
            host_field=conf.get_mandatory_value("elasticsearch", "host_field"),
            offset_field=conf.get_mandatory_value("elasticsearch", "offset_field"),
            log_id_template=conf.get_mandatory_value("elasticsearch", "log_id_template"),
        )

    def __attrs_post_init__(self):
        es_kwargs = get_es_kwargs_from_config()
        self.client = apply_compat_with(elasticsearch.Elasticsearch(self.host, **es_kwargs))
        self.index_patterns_callable = conf.get("elasticsearch", "index_patterns_callable", fallback="")
        self.PAGE = 0
        self.MAX_LINE_PER_PAGE = conf.getint("elasticsearch", "max_lines_per_page", fallback=1000)
        self.index_patterns: str = conf.get("elasticsearch", "index_patterns")
        self._doc_type_map: dict[Any, Any] = {}
        self._doc_type: list[Any] = []

    def __copy__(self) -> ElasticsearchRemoteLogIO:
        """
        Copy the fields and also the client and the settings read from config, which are not fields.

        Airflow core uploads an asset watcher's files through a copy with another ``base_log_folder`` and
        ``delete_local_copy``; a copy of the fields alone would have no client.
        """
        copied = object.__new__(type(self))
        copied.__dict__.update(self.__dict__)
        for field in attrs.fields(type(self)):
            object.__setattr__(copied, field.name, getattr(self, field.name))
        return copied

    def _get_source_includes(self, extra_fields: Iterable[str] = ()) -> list[str]:
        """Return the Elasticsearch source fields to include when reading task logs."""
        return _deduplicate_fields(
            ["@timestamp", *TASK_LOG_FIELDS, self.host_field, self.offset_field, *extra_fields]
        )

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Write the log to ElasticSearch."""
        path = Path(path)

        if path.is_absolute():
            local_loc = path
        else:
            local_loc = self.base_log_folder.joinpath(path)

        if ti is None:
            # Of the logs without a task instance, only an asset watcher's own log is stored, by its trigger id.
            if (trigger_log := self._get_trigger_log_ids(local_loc)) is not None:
                self._upload_trigger_log(local_loc, *trigger_log)
            return

        log_id = _render_log_id(self.log_id_template, ti, ti.try_number)  # type: ignore[arg-type]
        ti_id_fields = _get_ti_id_fields(ti)  # type: ignore[arg-type]
        if local_loc.is_file() and self.write_stdout:
            # Intentionally construct the log_id and offset field

            log_lines = self._parse_raw_log(local_loc.read_text(), log_id, ti_id_fields)
            for line in log_lines:
                sys.stdout.write(json.dumps(line) + "\n")
                sys.stdout.flush()

        if local_loc.is_file() and self.write_to_es:
            log_lines = self._parse_raw_log(local_loc.read_text(), log_id, ti_id_fields)
            success = self._write_to_es(log_lines)
            if success and self.delete_local_copy:
                shutil.rmtree(os.path.dirname(local_loc))

    def _get_trigger_log_ids(self, local_loc: Path) -> tuple[int, str] | None:
        try:
            relative_path = local_loc.relative_to(self.base_log_folder).as_posix()
        except ValueError:
            return None
        return _parse_trigger_log_file(relative_path)

    def _upload_trigger_log(self, local_loc: Path, trigger_id: int, triggerer_id: str) -> None:
        """
        Write an asset watcher's log file, keyed by its trigger and triggerer instead of a task instance.

        Core leaves the file in place after the upload and can send its lines again: the live file when the
        watcher leaves the triggerer, and a file a stopped triggerer left from the next triggerer to start on
        the same disk. So each line is stored under an id made from its content, and a line sent again replaces
        its earlier copy instead of being stored twice.
        """
        if not local_loc.is_file() or not (self.write_stdout or self.write_to_es):
            return
        log_lines = self._parse_raw_log(
            local_loc.read_text(),
            _get_trigger_log_id(trigger_id, triggerer_id),
            {
                "trigger_id": trigger_id,
                _WATCHER_TRIGGER_ID_FIELD: trigger_id,
                **_get_triggerer_fields(triggerer_id),
            },
        )
        # Ordered by time, not by line number: a watcher's lines are spread over several files (rotated ones, one
        # directory per triggerer), each numbered from 1, and read back together.
        offset = 0
        for line in log_lines:
            offset = max(_timestamp_ns(line.get("timestamp")) or 0, offset + 1)
            line[self.offset_field] = offset
            # As a map, each asset name would become a field of the index: names where one extends another with a
            # dot (``orders`` and ``orders.daily``) can't both be mapped, and many names use up its field limit.
            if isinstance(assets := line.get(_WATCHED_ASSETS_FIELD), dict):
                line[_WATCHED_ASSETS_FIELD] = [{"name": name, "uri": uri} for name, uri in assets.items()]

        if self.write_stdout:
            for line in log_lines:
                sys.stdout.write(json.dumps(line) + "\n")
                sys.stdout.flush()

        # Written to standard output, the lines are the log shipper's: the file is as good as stored.
        success = True
        if self.write_to_es:
            success = self._write_to_es(log_lines, self._get_trigger_log_line_ids(log_lines))
        # Core tells a stored file by its removal, so it empties or removes a file only once it is stored.
        if success and self.delete_local_copy:
            shutil.rmtree(os.path.dirname(local_loc))

    def _get_trigger_log_line_ids(self, log_lines: list[dict[str, Any]]) -> list[str]:
        """
        Return an id for each line made from its content, so the same line sent again gets the same id.

        Lines are only alike if their time is too, but a line without one (output that is not JSON) is counted,
        so a repeated one is kept as many times as it was written.
        """
        seen: Counter[str] = Counter()
        ids = []
        for line in log_lines:
            content = json.dumps(
                {key: value for key, value in line.items() if key != self.offset_field},
                sort_keys=True,
                default=str,
            )
            seen[content] += 1
            ids.append(hashlib.sha256(f"{content}\n{seen[content]}".encode()).hexdigest())
        return ids

    def _parse_raw_log(
        self, log: str, log_id: str, extra_fields: dict[str, Any] | None = None
    ) -> list[dict[str, Any]]:
        logs = log.split("\n")
        parsed_logs = []
        offset = 1
        for line in logs:
            # Make sure line is not empty
            if not line.strip():
                continue

            try:
                log_dict = json.loads(line)
            except json.JSONDecodeError:
                # Best-effort fallback: preserve the raw line
                self.log.debug("Failed to parse log line as JSON", exc_info=True)
                log_dict = {
                    "message": line,
                    "unparsed": True,
                }

            # Ensure minimal compatibility with Airflow log expectations
            if "event" not in log_dict and "message" not in log_dict:
                log_dict["message"] = str(line)

            log_dict.update(
                {
                    "log_id": log_id,
                    **(extra_fields or {}),
                    self.offset_field: offset,
                }
            )
            offset += 1
            parsed_logs.append(log_dict)

        return parsed_logs

    def _write_to_es(self, log_lines: list[dict[str, Any]], doc_ids: Sequence[str] | None = None) -> bool:
        """
        Write the log to ElasticSearch; return `True` or fails silently and return `False`.

        :param log_lines: the log_lines to write to the ElasticSearch.
        :param doc_ids: an id for each line, replacing a document already stored with that id.
        """
        # Prepare the bulk request for Elasticsearch
        bulk_actions: list[dict[str, Any]] = [
            {"_index": self.target_index, "_source": log} for log in log_lines
        ]
        if doc_ids is not None:
            for action, doc_id in zip(bulk_actions, doc_ids, strict=True):
                action["_id"] = doc_id
        try:
            _ = helpers.bulk(self.client, bulk_actions)
            return True
        except helpers.BulkIndexError as bie:
            self.log.exception("Bulk upload failed for %d log(s)", len(bie.errors))
            for error in bie.errors:
                self.log.exception(error)
            return False
        except Exception as e:
            self.log.exception("Unable to insert logs into Elasticsearch. Reason: %s", str(e))
            return False

    def read(
        self, relative_path: str, ti: RuntimeTI | None, tail_lines: int | None = None
    ) -> tuple[LogSourceInfo, LogMessages]:
        """
        Read a task instance's log, or an asset watcher's newest lines.

        :param tail_lines: how many of a watcher's newest lines to read; ``max_lines_per_page`` if not given.
        """
        if ti is None:
            # Of the logs without a task instance, ``upload`` stores only an asset watcher's own log.
            if (trigger_log := _parse_trigger_log_dir(relative_path)) is None:
                return [], []
            return self._read_trigger_log(
                *trigger_log, size=self.MAX_LINE_PER_PAGE if tail_lines is None else tail_lines
            )
        log_id = _render_log_id(self.log_id_template, ti, ti.try_number)  # type: ignore[arg-type]
        self.log.info("Reading log %s from Elasticsearch", log_id)
        offset = 0
        response = self._es_read(log_id, offset, ti, source_includes=self._get_source_includes())
        if response is not None and response.hits:
            logs_by_host = self._group_logs_by_host(response)
        else:
            logs_by_host = None

        if logs_by_host is None:
            missing_log_message = (
                f"*** Log {log_id} not found in Elasticsearch. "
                "If your task started recently, please wait a moment and reload this page. "
                "Otherwise, the logs for this task instance may have been removed."
            )
            return [], [missing_log_message]

        header = []
        # Start log group
        header.append("".join([host for host in logs_by_host.keys()]))

        message = []
        # Structured log messages
        for hits in logs_by_host.values():
            for hit in hits:
                filtered = _build_log_fields(hit.to_dict())
                message.append(json.dumps(filtered))

        return header, message

    def _read_trigger_log(
        self, trigger_id: int, triggerer_id: str | None, *, size: int
    ) -> tuple[LogSourceInfo, LogMessages]:
        """
        Read an asset watcher's newest ``size`` lines, from one triggerer or, without one, from all of them.

        Returned as one log, oldest line first, which core reads as one file in time order. Each line is returned
        as it was written, so that core sees it as the same line when it also reads it from a triggerer's disk.
        """
        filters: list[dict[str, Any]]
        if triggerer_id is None:
            # Not by the start of log_id: a prefix query is refused where search.allow_expensive_queries is off.
            filters = [{"term": {_WATCHER_TRIGGER_ID_FIELD: trigger_id}}]
        else:
            [(field, value)] = _get_triggerer_fields(triggerer_id).items()
            # A deferred task's trigger can log these fields too, but its lines have the task's log_id.
            filters = [
                {"term": {"trigger_id": trigger_id}},
                # A supervisor id is text, which an index can map as analysed text, not only as a keyword.
                {"term" if field == _TRIGGERER_JOB_ID_FIELD else "match_phrase": {field: value}},
                {"match_phrase": {"log_id": _get_trigger_log_id(trigger_id, triggerer_id)}},
            ]
        index_patterns = self._get_index_patterns(None)
        try:
            res = self.client.search(
                index=index_patterns,
                query={"bool": {"filter": filters}},
                # Indexes matched by the pattern that hold no line with an offset must not fail the search.
                sort=[{self.offset_field: {"order": "desc", "unmapped_type": "long"}}],
                # Core asks for at most 10,000 lines, which is also an index's default max_result_window.
                size=size,
            )
        except NotFoundError:
            # No index matches the pattern yet, so no line was stored.
            return [], []
        hits = res.get("hits", {}).get("hits", [])
        if not hits:
            return [], []
        lines = [json.dumps(self._get_trigger_log_line(hit["_source"], trigger_id)) for hit in reversed(hits)]
        return [_strip_userinfo(self.host)], ["\n".join(lines)]

    def _get_trigger_log_line(self, source: dict[str, Any], trigger_id: int) -> dict[str, Any]:
        """Return a watcher's line as it was written: without the fields ``upload`` adds, but its trigger_id."""
        if source.get("unparsed") or "event" not in source:
            # Not a structured line, or not stored by ``upload``: read as a task log's line.
            line = _build_log_fields(source)
        else:
            added = {
                "log_id",
                self.offset_field,
                _WATCHER_TRIGGER_ID_FIELD,
                _TRIGGERER_JOB_ID_FIELD,
                _TRIGGERER_SUPERVISOR_ID_FIELD,
            }
            line = {key: value for key, value in source.items() if key not in added}
            # Stored as name and uri pairs, written as a map of name to uri.
            if isinstance(pairs := line.get(_WATCHED_ASSETS_FIELD), list):
                line[_WATCHED_ASSETS_FIELD] = {
                    pair["name"]: pair.get("uri")
                    for pair in pairs
                    if isinstance(pair, dict) and "name" in pair
                }
        # Core keeps the lines that carry the watcher's trigger_id.
        line["trigger_id"] = trigger_id
        return line

    def _es_read(
        self,
        log_id: str,
        offset: int | str,
        ti: RuntimeTI,
        *,
        source_includes: Iterable[str] | None = None,
    ) -> ElasticSearchResponse | None:
        """
        Return the logs matching log_id in Elasticsearch and next offset or ''.

        :param log_id: the log_id of the log to read.
        :param offset: the offset start to read log from.
        :param ti: the task instance object

        :meta private:
        """
        source_includes = _deduplicate_fields(
            self._get_source_includes() if source_includes is None else source_includes
        )
        query: dict[Any, Any] = {
            "bool": {
                "filter": [{"range": {self.offset_field: {"gt": int(offset)}}}],
                "must": _build_log_query(log_id, ti),
            }
        }

        index_patterns = self._get_index_patterns(ti)
        try:
            res = self.client.search(
                index=index_patterns,
                query=query,
                sort=[self.offset_field],
                size=self.MAX_LINE_PER_PAGE,
                from_=self.MAX_LINE_PER_PAGE * self.PAGE,
                source_includes=source_includes,
            )
        except NotFoundError:
            self.log.exception("The target index pattern %s does not exist", index_patterns)
            raise
        except Exception:
            self.log.exception("Could not read log with log_id: %s", log_id)
            return None

        # Short-circuit on empty hits to avoid constructing ElasticSearchResponse unnecessarily.
        if not res.get("hits", {}).get("hits"):
            return None

        return ElasticSearchResponse(self, res)

    def _get_index_patterns(self, ti: RuntimeTI | None) -> str:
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

    def _group_logs_by_host(self, response: ElasticSearchResponse) -> dict[str, list[Hit]]:
        grouped_logs = defaultdict(list)
        host_fallback = _strip_userinfo(self.host)
        for hit in response:
            key = getattr_nested(hit, self.host_field, None) or host_fallback
            grouped_logs[key].append(hit)
        return grouped_logs

    def _get_result(self, hit: dict[Any, Any], parent_class=None) -> Hit:
        """
        Process a hit (i.e., a result) from an Elasticsearch response and transform it into a class instance.

        The transformation depends on the contents of the hit. If the document in hit contains a nested field,
        the 'resolve_nested' method is used to determine the appropriate class (based on the nested path).
        If the hit has a document type that is present in the '_doc_type_map', the corresponding class is
        used. If not, the method iterates over the '_doc_type' classes and uses the first one whose '_matches'
        method returns True for the hit.

        If the hit contains any 'inner_hits', these are also processed into 'ElasticSearchResponse' instances
        using the determined class.

        Finally, the transformed hit is returned. If the determined class has a 'from_es' method, this is
        used to transform the hit
        """
        doc_class = Hit
        dt = hit.get("_type")

        if "_nested" in hit:
            doc_class = resolve_nested(hit, parent_class)

        elif dt in self._doc_type_map:
            doc_class = self._doc_type_map[dt]

        else:
            for doc_type in self._doc_type:
                if hasattr(doc_type, "_matches") and doc_type._matches(hit):
                    doc_class = doc_type
                    break

        for t in hit.get("inner_hits", ()):
            hit["inner_hits"][t] = ElasticSearchResponse(self, hit["inner_hits"][t], doc_class=doc_class)

        # callback should get the Hit class if "from_es" is not defined
        callback: type[Hit] | Callable[..., Any] = getattr(doc_class, "from_es", doc_class)
        return callback(hit)
