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

import abc
import contextlib
import json
import logging
import os
import re
import sys
import time
import warnings
from collections import defaultdict
from collections.abc import Collection, Iterable
from operator import attrgetter
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast
from urllib.parse import quote

import attrs
import pendulum

import airflow.logging_config as alc
from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.module_loading import import_string
from airflow.providers.common.compat.sdk import conf, timezone
from airflow.providers.common.search.log.client import (
    SearchBulkWriteError,
    SearchHttpClient,
    SearchNotFoundError,
    format_url,
    strip_userinfo,
)
from airflow.providers.common.search.log.json_formatter import SearchJSONFormatter
from airflow.providers.common.search.log.response import Hit, SearchResponse
from airflow.providers.common.search.version_compat import (
    AIRFLOW_V_3_0_4_PLUS,
    AIRFLOW_V_3_0_PLUS,
    AIRFLOW_V_3_2_PLUS,
    AIRFLOW_V_3_4_PLUS,
)
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import ExternalLoggingMixin, LoggingMixin

if TYPE_CHECKING:
    from datetime import datetime

    from airflow._shared.logging.remote import (
        RawLogStream,
        RemoteLogStreamIO,
        StreamingLogResponse,
    )
    from airflow.models.taskinstance import TaskInstance, TaskInstanceKey
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogMetadata, LogSourceInfo

logger = logging.getLogger(__name__)

LOG_LINE_DEFAULTS = {"exc_text": "", "stack_info": ""}
TASK_LOG_FIELDS = ["timestamp", "event", "level", "chan", "logger", "error_detail", "message", "levelname"]
DEFAULT_LOG_ID_TEMPLATE = "{dag_id}-{task_id}-{run_id}-{map_index}-{try_number}"

_ATTEMPT_TRY_RE = re.compile(r"(?:^|/)attempt=(\d+)\.log(?:\.|$)")
_NUMERIC_TRY_RE = re.compile(r"(?:^|/)(\d+)\.log(?:\.|$)")
_DATE_PLACEHOLDERS = ("{logical_date}", "{execution_date}", "{data_interval_start}", "{data_interval_end}")


def _deduplicate_fields(fields: Iterable[str]) -> list[str]:
    """Return non-empty field names in order without duplicates."""
    return list(dict.fromkeys(field for field in fields if field))


def _build_log_fields(hit_dict: dict[str, Any]) -> dict[str, Any]:
    """Filter a search hit to ``TASK_LOG_FIELDS`` and normalize fields for structured log parsing."""
    fields = {k: v for k, v in hit_dict.items() if k.lower() in TASK_LOG_FIELDS}

    if "@timestamp" in hit_dict and "timestamp" not in fields:
        fields["timestamp"] = hit_dict["@timestamp"]

    if "levelname" in fields and "level" not in fields:
        fields["level"] = fields.pop("levelname")

    if "event" not in fields:
        fields["event"] = fields.pop("message", "")

    if "error_detail" in fields and not fields["error_detail"]:
        fields.pop("error_detail")
    return fields


def getattr_nested(obj: Any, item: str, default: Any = None) -> Any:
    """Read a dotted attribute path from ``obj`` (or a flat dotted key from ``to_dict()``)."""
    try:
        return attrgetter(item)(obj)
    except AttributeError:
        if hasattr(obj, "to_dict"):
            raw = obj.to_dict()
            if isinstance(raw, dict) and item in raw:
                return raw[item]
        return default


def _clean_date(value: datetime | None) -> str:
    """Format a datetime without query-string reserved characters."""
    if value is None:
        return ""
    return value.strftime("%Y_%m_%dT%H_%M_%S_%f")


def _extract_date_field(ti: Any, attr: str, *, json_format: bool) -> str:
    value = getattr(ti, attr, None)
    if value is None:
        dag_run = getattr(ti, "dag_run", None)
        if dag_run is not None:
            value = getattr(dag_run, attr, None)
    if value is None:
        return ""
    if json_format:
        return _clean_date(value)
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _resolve_try_number(relative_path: str, ti: Any) -> int:
    """Extract the requested attempt number from ``relative_path`` before falling back to ``ti.try_number``."""
    for pattern in (_ATTEMPT_TRY_RE, _NUMERIC_TRY_RE):
        match = pattern.search(relative_path)
        if match:
            return int(match.group(1))
    return int(getattr(ti, "try_number", 1))


def _render_log_id(
    log_id_template: str,
    ti: TaskInstance | TaskInstanceKey | RuntimeTI,
    try_number: int,
    *,
    json_format: bool = False,
) -> str:
    template = getattr(ti, "log_id_template", None) or log_id_template
    stored_index = getattr(ti, "region_index", None)
    map_index = stored_index if stored_index is not None else getattr(ti, "map_index", "")
    logical_date = _extract_date_field(ti, "logical_date", json_format=json_format)
    if not logical_date:
        logical_date = _extract_date_field(ti, "execution_date", json_format=json_format)
    data_interval_start = _extract_date_field(ti, "data_interval_start", json_format=json_format)
    data_interval_end = _extract_date_field(ti, "data_interval_end", json_format=json_format)

    values = {
        "dag_id": ti.dag_id,
        "task_id": ti.task_id,
        "run_id": getattr(ti, "run_id", ""),
        "try_number": try_number,
        "map_index": map_index,
        "logical_date": logical_date,
        "execution_date": logical_date,
        "data_interval_start": data_interval_start,
        "data_interval_end": data_interval_end,
    }
    if any(ph in template and not values[ph[1:-1]] for ph in _DATE_PLACEHOLDERS):
        logger.warning(
            "log_id_template %r references a date placeholder unavailable on this task instance; "
            "prefer {run_id} in Airflow 3 to avoid upload/read log_id mismatches.",
            template,
        )
    return template.format(**values)


def _get_ti_id_fields(ti: Any) -> dict[str, str]:
    # Before 3.4 a retry can reuse the previous try's id, so only log_id identifies an attempt.
    if not AIRFLOW_V_3_4_PLUS:
        return {}
    return {"ti_id": str(ti_id)} if (ti_id := getattr(ti, "id", None)) else {}


def _build_log_query(log_id: str, ti: Any, *, try_number: int | None = None) -> list[dict[str, Any]]:
    log_id_match = {"match_phrase": {"log_id": log_id}}
    if not AIRFLOW_V_3_4_PLUS:
        return [log_id_match]
    ti_id = getattr(ti, "id", None)
    if not ti_id:
        return [log_id_match]
    # When reading a historical try_number against a newer TI row, ti.id belongs to the newer attempt.
    if try_number is not None and getattr(ti, "try_number", try_number) != try_number:
        return [log_id_match]
    return [
        {
            "bool": {
                "should": [
                    {"match_phrase": {"ti_id": str(ti_id)}},
                    {"bool": {"must": [log_id_match], "must_not": {"exists": {"field": "ti_id"}}}},
                ],
                "minimum_should_match": 1,
            }
        }
    ]


def load_client_kwargs_from_config(
    section: str,
    *,
    auth_keys: Collection[str] = ("api_key", "basic_auth", "bearer_auth", "http_auth"),
    basic_auth_keys: Collection[str] = ("basic_auth", "http_auth"),
) -> dict[str, Any]:
    """Read search client options from ``section``, resolving ``_cmd`` / ``_secret`` auth variants."""
    section_config = conf.getsection(section)
    kwargs_dict: dict[str, Any] = dict(section_config) if section_config else {}

    for key in auth_keys:
        kwargs_dict.pop(f"{key}_cmd", None)
        kwargs_dict.pop(f"{key}_secret", None)
        value = conf.get(section, key, fallback=None)
        if not value:
            kwargs_dict.pop(key, None)
            continue
        if key in basic_auth_keys and ":" in value:
            kwargs_dict[key] = tuple(value.split(":", 1))
        else:
            kwargs_dict[key] = value

    if not kwargs_dict.get("ca_certs"):
        kwargs_dict.pop("ca_certs", None)

    return kwargs_dict


@attrs.define(kw_only=True)
class SearchRemoteLogIO(LoggingMixin):
    """Shared HTTP remote log IO for Elasticsearch- and OpenSearch-compatible backends."""

    base_log_folder: Path = attrs.field(converter=Path)
    host: str = attrs.field(default="http://localhost:9200", repr=False)
    port: int | None = None
    username: str = ""
    password: str = attrs.field(default="", repr=False)
    target_index: str = "airflow-logs"
    write_stdout: bool = False
    write_to_search: bool = False
    delete_local_copy: bool = False
    json_format: bool = False
    host_field: str = "host"
    offset_field: str = "offset"
    log_id_template: str = DEFAULT_LOG_ID_TEMPLATE
    index_patterns: str = "_all"
    index_patterns_callable: str = ""
    max_lines_per_page: int = 1000
    backend_name: str = "Search"
    default_verify_certs: bool = True
    es_compat_with: str | None = None
    client_kwargs: dict[str, Any] = attrs.field(factory=dict, repr=False)
    client: SearchHttpClient = attrs.field(default=None)

    processors = ()

    def __attrs_post_init__(self) -> None:
        self.host = format_url(self.host)
        if self.client is None:
            self.client = SearchHttpClient(
                self.host,
                port=self.port,
                username=self.username or None,
                password=self.password or None,
                client_kwargs=self.client_kwargs,
                default_verify_certs=self.default_verify_certs,
                es_compat_with=self.es_compat_with,
            )

    def _get_source_includes(self, extra_fields: Iterable[str] = ()) -> list[str]:
        return _deduplicate_fields(
            ["@timestamp", *TASK_LOG_FIELDS, self.host_field, self.offset_field, *extra_fields]
        )

    def _format_missing_log_message(self, log_id: str) -> str:
        return (
            f"*** Log {log_id} not found in {self.backend_name}. "
            "If your task started recently, please wait a moment and reload this page. "
            "Otherwise, the logs for this task instance may have been removed."
        )

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Emit structured task logs to stdout and/or bulk-index them into the search backend."""
        if ti is None:
            return

        path_obj = Path(path)
        local_loc = path_obj if path_obj.is_absolute() else self.base_log_folder.joinpath(path_obj)
        base_dir = self.base_log_folder.resolve()
        try:
            resolved_loc = local_loc.resolve()
            resolved_loc.relative_to(base_dir)
            local_parent = local_loc.parent.resolve()
            local_parent.relative_to(base_dir)
        except ValueError:
            self.log.warning("Skipping upload: path %s is outside base_log_folder %s", local_loc, base_dir)
            return

        if not resolved_loc.is_file():
            return

        if not (self.write_stdout or self.write_to_search):
            return

        log_id = _render_log_id(
            self.log_id_template,
            ti,
            ti.try_number,
            json_format=self.json_format,
        )
        ti_id_fields = _get_ti_id_fields(ti)
        log_lines = self._parse_raw_log(
            resolved_loc.read_text(encoding="utf-8", errors="replace"),
            log_id,
            ti_id_fields,
            base_offset=time.time_ns(),
        )

        if self.write_stdout:
            for line in log_lines:
                sys.stdout.write(json.dumps(line) + "\n")
                sys.stdout.flush()

        if self.write_to_search:
            success = self._write_to_search(log_lines)
            if success and self.delete_local_copy:
                # Unlink local_loc (not resolved_loc) so an internal symlink is removed without
                # deleting its target file or leaving a dangling link behind.
                local_loc.unlink(missing_ok=True)
                parent = local_parent
                while parent != base_dir and parent.is_dir():
                    if any(parent.iterdir()):
                        break
                    with contextlib.suppress(OSError):
                        parent.rmdir()
                    parent = parent.parent

    def _parse_raw_log(
        self,
        log: str,
        log_id: str,
        extra_fields: dict[str, str] | None = None,
        *,
        base_offset: int | None = None,
    ) -> list[dict[str, Any]]:
        parsed_logs: list[dict[str, Any]] = []
        offset = base_offset if base_offset is not None else time.time_ns()
        for line in log.split("\n"):
            if not line.strip():
                continue
            try:
                log_dict = json.loads(line)
            except json.JSONDecodeError:
                self.log.debug("Failed to parse log line as JSON", exc_info=True)
                log_dict = {
                    "event": line,
                    "message": line,
                    "unparsed": True,
                }
            if not isinstance(log_dict, dict):
                log_dict = {
                    "event": str(log_dict),
                    "message": str(log_dict),
                    "unparsed": True,
                }
            if "event" not in log_dict and "message" not in log_dict:
                log_dict["event"] = str(line)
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

    def _write_to_search(self, log_lines: list[dict[str, Any]]) -> bool:
        if not log_lines:
            return True
        try:
            self.client.bulk_index(target_index=self.target_index, documents=log_lines)
            return True
        except SearchBulkWriteError as err:
            self.log.exception("Bulk upload failed for %d log(s)", len(err.errors))
            for item_error in err.errors:
                self.log.exception("%s", item_error)
            return False
        except Exception as err:
            self.log.exception("Unable to insert logs into %s. Reason: %s", self.backend_name, err)
            return False

    def _get_index_patterns(self, ti: Any) -> str:
        if self.index_patterns_callable:
            self.log.debug("Using index_patterns_callable: %s", self.index_patterns_callable)
            index_pattern_callable_obj = import_string(self.index_patterns_callable)
            return index_pattern_callable_obj(ti)
        self.log.debug("Using index_patterns: %s", self.index_patterns)
        return self.index_patterns

    def _search_page(
        self,
        log_id: str,
        ti: Any,
        *,
        try_number: int | None = None,
        preference: str | None = None,
        offset: int | str | None = None,
        search_after: list[Any] | None = None,
        source_includes: Iterable[str] | None = None,
    ) -> SearchResponse | None:
        resolved_includes = _deduplicate_fields(
            self._get_source_includes() if source_includes is None else source_includes
        )
        bool_query: dict[str, Any] = {
            "must": _build_log_query(log_id, ti, try_number=try_number),
        }
        if offset is not None and search_after is None:
            bool_query["filter"] = [{"range": {self.offset_field: {"gt": int(offset)}}}]

        body: dict[str, Any] = {
            "size": self.max_lines_per_page,
            "query": {"bool": bool_query},
            "sort": [
                {self.offset_field: {"order": "asc", "unmapped_type": "long"}},
                {"_doc": "asc"},
            ],
        }
        if search_after is not None:
            body["search_after"] = search_after

        index_patterns = self._get_index_patterns(ti)
        try:
            res = self.client.search(
                index=index_patterns,
                body=body,
                preference=preference,
                source_includes=resolved_includes,
            )
        except SearchNotFoundError:
            self.log.exception("The target index pattern %s does not exist", index_patterns)
            raise
        except Exception:
            self.log.exception("Could not read log with log_id: %s", log_id)
            return None

        if not res.get("hits", {}).get("hits"):
            return None

        return SearchResponse(self, res)

    def _compute_preference(self, log_id: str, ti: Any, try_number: int) -> str:
        if AIRFLOW_V_3_4_PLUS and getattr(ti, "try_number", try_number) == try_number:
            ti_id = getattr(ti, "id", None)
            if ti_id:
                return str(ti_id)
        return log_id

    def _iter_stream_lines(
        self,
        first_page: SearchResponse,
        *,
        log_id: str,
        ti: Any,
        try_number: int,
        preference: str,
    ) -> RawLogStream:
        page: SearchResponse | None = first_page
        while page is not None and page.hits:
            for hit in page:
                yield json.dumps(_build_log_fields(hit.to_dict()))

            raw_hits = page.to_dict().get("hits", {}).get("hits", [])
            if len(raw_hits) < self.max_lines_per_page:
                break

            last_sort = raw_hits[-1].get("sort") if isinstance(raw_hits[-1], dict) else None
            try:
                if last_sort and all(v is not None for v in last_sort):
                    page = self._search_page(
                        log_id,
                        ti,
                        try_number=try_number,
                        preference=preference,
                        search_after=last_sort,
                    )
                else:
                    last_offset = getattr_nested(page[-1], self.offset_field, None)
                    if last_offset is None:
                        break
                    page = self._search_page(
                        log_id,
                        ti,
                        try_number=try_number,
                        preference=preference,
                        offset=last_offset,
                    )
            except SearchNotFoundError:
                break

    def stream(self, relative_path: str, ti: RuntimeTI | None) -> StreamingLogResponse:
        """Stream structured JSON log lines lazily across ``search_after`` pages."""
        if ti is None:
            return [], []

        try_number = _resolve_try_number(relative_path, ti)
        log_id = _render_log_id(
            self.log_id_template,
            ti,
            try_number,
            json_format=self.json_format,
        )
        self.log.info("Reading log %s from %s", log_id, self.backend_name)
        preference = self._compute_preference(log_id, ti, try_number)

        try:
            # Omit offset filter on page 1 so lines with offset == 0 (e.g. Filebeat) are included.
            first_page = self._search_page(
                log_id,
                ti,
                try_number=try_number,
                preference=preference,
            )
        except SearchNotFoundError:
            return [], []

        if first_page is None or not first_page.hits:
            return [], []

        host_fallback = strip_userinfo(self.host)
        hosts = list(
            dict.fromkeys(getattr_nested(hit, self.host_field, None) or host_fallback for hit in first_page)
        )
        sources = [", ".join(hosts)]
        log_stream = self._iter_stream_lines(
            first_page,
            log_id=log_id,
            ti=ti,
            try_number=try_number,
            preference=preference,
        )
        return sources, [log_stream]

    def read(self, relative_path: str, ti: RuntimeTI | None) -> tuple[LogSourceInfo, LogMessages]:
        """Read all matching task log lines as a materialized list of JSON strings."""
        if ti is None:
            return [], []

        sources, streams = self.stream(relative_path, ti)
        if not streams:
            try_number = _resolve_try_number(relative_path, ti)
            log_id = _render_log_id(
                self.log_id_template,
                ti,
                try_number,
                json_format=self.json_format,
            )
            # Report absence in sources (empty logs) so FileTaskHandler._read still falls back to local/worker logs.
            return [self._format_missing_log_message(log_id)], []

        messages = [line for log_stream in streams for line in log_stream]
        return sources, messages

    def _group_logs_by_host(self, response: SearchResponse) -> dict[str, list[Hit]]:
        grouped_logs: dict[str, list[Hit]] = defaultdict(list)
        host_fallback = strip_userinfo(self.host)
        for hit in response:
            key = getattr_nested(hit, self.host_field, None) or host_fallback
            grouped_logs[key].append(hit)
        return grouped_logs

    def _get_result(self, hit: dict[Any, Any]) -> Hit:
        return Hit(hit)


class SearchTaskHandler(FileTaskHandler, ExternalLoggingMixin, LoggingMixin, abc.ABC):
    """Abstract base task handler shared by Elasticsearch and OpenSearch providers."""

    trigger_should_wrap = True

    def __init__(
        self,
        base_log_folder: str,
        end_of_log_mark: str,
        write_stdout: bool,
        json_fields: str,
        json_format: bool = False,
        write_to_search: bool = False,
        target_index: str = "airflow-logs",
        host_field: str = "host",
        offset_field: str = "offset",
        host: str = "http://localhost:9200",
        port: int | None = None,
        username: str = "",
        password: str = "",
        frontend: str = "",
        index_patterns: str = "_all",
        index_patterns_callable: str = "",
        log_id_template: str = DEFAULT_LOG_ID_TEMPLATE,
        max_lines_per_page: int = 1000,
        default_verify_certs: bool = True,
        es_compat_with: str | None = None,
        client_kwargs: dict[str, Any] | None = None,
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        io: SearchRemoteLogIO | None = None,
        **kwargs: Any,
    ) -> None:
        super().__init__(
            base_log_folder=base_log_folder,
            max_bytes=max_bytes,
            backup_count=backup_count,
            delay=delay,
        )
        self.host = format_url(host)
        self.closed = False
        self.frontend = frontend
        self.mark_end_on_close = True
        self.end_of_log_mark = end_of_log_mark.strip()
        self.write_stdout = write_stdout
        self.json_format = json_format
        self.json_fields = [label.strip() for label in json_fields.split(",") if label.strip()]
        self.host_field = host_field
        self.offset_field = offset_field
        self.context_set = False
        self.log_id_template = log_id_template
        delete_local_copy = kwargs.get("delete_local_copy", conf.getboolean("logging", "delete_local_logs"))
        self.formatter: logging.Formatter
        self.handler: logging.FileHandler | logging.StreamHandler | None = None
        self.log_relative_path = ""
        self._ti: Any = None

        self.io = (
            io
            if io is not None
            else SearchRemoteLogIO(
                host=self.host,
                port=port,
                username=username,
                password=password,
                target_index=target_index,
                write_stdout=self.write_stdout,
                write_to_search=write_to_search,
                offset_field=self.offset_field,
                host_field=self.host_field,
                base_log_folder=base_log_folder,
                delete_local_copy=delete_local_copy,
                json_format=self.json_format,
                log_id_template=self.log_id_template,
                index_patterns=index_patterns,
                index_patterns_callable=index_patterns_callable,
                max_lines_per_page=max_lines_per_page,
                backend_name=self.log_name,
                default_verify_certs=default_verify_certs,
                es_compat_with=es_compat_with,
                client_kwargs=dict(client_kwargs or {}),
            )
        )
        self.client = self.io.client
        self._register_implicit_remote_task_log()

    def _register_implicit_remote_task_log(self) -> None:
        if not AIRFLOW_V_3_0_PLUS:
            return
        warning_msg = (
            f"Implicit REMOTE_TASK_LOG registration by {self.__class__.__name__} during "
            "dictConfig is deprecated and will be removed in a future provider release. "
            f"Set ``REMOTE_TASK_LOG = {self.io.__class__.__name__}(...)`` at module scope "
            "in your ``[logging] logging_config_class`` module."
        )
        if AIRFLOW_V_3_2_PLUS:
            from airflow.logging_config import _ActiveLoggingConfig, get_remote_task_log

            if get_remote_task_log() is None:
                warnings.warn(warning_msg, AirflowProviderDeprecationWarning, stacklevel=1)
                _ActiveLoggingConfig.set(cast("RemoteLogStreamIO", self.io), None)
        elif getattr(alc, "REMOTE_TASK_LOG", None) is None:
            warnings.warn(warning_msg, AirflowProviderDeprecationWarning, stacklevel=1)
            alc.REMOTE_TASK_LOG = self.io  # type: ignore[attr-defined]

    @staticmethod
    def format_url(host: str) -> str:
        return format_url(host)

    @property
    @abc.abstractmethod
    def log_name(self) -> str:
        """Display name of the search logging backend (e.g. ``'Elasticsearch'`` or ``'Opensearch'``)."""

    @property
    def supports_external_link(self) -> bool:
        return bool(self.frontend)

    def get_external_log_url(self, task_instance: TaskInstance, try_number: int) -> str:
        if not self.frontend:
            return ""
        log_id = _render_log_id(
            self.log_id_template,
            task_instance,
            try_number,
            json_format=self.json_format,
        )
        scheme = "" if "://" in self.frontend else "https://"
        return scheme + self.frontend.format(log_id=quote(log_id))

    def _read_grouped_logs(self) -> bool:
        return True

    def _get_source_includes(self) -> list[str]:
        extra_fields = self.json_fields if self.json_format and not AIRFLOW_V_3_0_PLUS else []
        return self.io._get_source_includes(extra_fields=extra_fields)

    def _resolve_active_remote_io(self) -> Any:
        remote_io = None
        if AIRFLOW_V_3_2_PLUS:
            with contextlib.suppress(Exception):
                from airflow.logging_config import get_remote_task_log

                remote_io = get_remote_task_log()
        else:
            remote_io = getattr(alc, "REMOTE_TASK_LOG", None)
        return remote_io if remote_io is not None else self.io

    def _read_remote_logs(self, ti: Any, try_number: int, metadata: Any = None):
        remote_io = self._resolve_active_remote_io()
        path = self._render_filename(ti, try_number)
        # Airflow 3.0.0-3.0.3 FileTaskHandler._read expects list[str]; generator streaming landed in 3.0.4.
        if AIRFLOW_V_3_0_4_PLUS and (stream_method := getattr(remote_io, "stream", None)):
            sources, logs = stream_method(path, ti)
            return sources, logs or []
        sources, logs = remote_io.read(path, ti)
        return sources, logs or []

    def _read(
        self, ti: TaskInstance, try_number: int, metadata: LogMetadata | None = None
    ) -> tuple[Any, LogMetadata]:
        # On Airflow 3+, always delegate to FileTaskHandler._read so completed tasks stream via
        # SearchRemoteLogIO and terminate cleanly instead of re-polling legacy offset loops.
        if AIRFLOW_V_3_0_PLUS:
            return super()._read(ti, try_number, metadata)

        if not metadata:
            metadata = {"offset": 0}  # type: ignore[assignment]
        metadata = cast("LogMetadata", metadata)
        if "offset" not in metadata:
            metadata["offset"] = 0

        offset = metadata["offset"]
        log_id = _render_log_id(
            self.log_id_template,
            ti,
            try_number,
            json_format=self.json_format,
        )
        response = self.io._search_page(
            log_id,
            ti,
            try_number=try_number,
            preference=self.io._compute_preference(log_id, ti, try_number),
            offset=offset,
            source_includes=self._get_source_includes(),
        )
        if response is not None and response.hits:
            logs_by_host = self.io._group_logs_by_host(response)
            next_offset = getattr_nested(response[-1], self.offset_field, offset)
        else:
            logs_by_host = None
            next_offset = offset

        # Stringify 64-bit nanosecond offsets so JavaScript JSON.parse does not truncate precision.
        metadata["offset"] = str(next_offset)
        metadata["end_of_log"] = False
        if logs_by_host:
            if any(self._get_log_message(x[-1]) == self.end_of_log_mark for x in logs_by_host.values()):
                metadata["end_of_log"] = True

        cur_ts = pendulum.now()
        if "last_log_timestamp" in metadata:
            last_log_ts = timezone.parse(metadata["last_log_timestamp"])
            if int(next_offset) == 0 and cur_ts.diff(last_log_ts).in_seconds() > 5:
                metadata["end_of_log"] = True
                return [("", self.io._format_missing_log_message(log_id))], metadata
            if cur_ts.diff(last_log_ts).in_minutes() >= 5 or (
                "max_offset" in metadata and int(offset) >= int(metadata["max_offset"])
            ):
                metadata["end_of_log"] = True

        if int(offset) != int(next_offset) or "last_log_timestamp" not in metadata:
            metadata["last_log_timestamp"] = str(cur_ts)

        if logs_by_host:
            message = [(host, self.concat_logs(hits)) for host, hits in logs_by_host.items()]
        else:
            message = []
            metadata["end_of_log"] = True
        return message, metadata

    def _format_msg(self, hit: Hit) -> str:
        if self.json_format:
            with contextlib.suppress(Exception):
                return self.formatter._style.format(
                    logging.makeLogRecord({**LOG_LINE_DEFAULTS, **hit.to_dict()})
                )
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

    def emit(self, record: logging.LogRecord) -> None:
        if self.handler:
            setattr(record, self.offset_field, time.time_ns())
            self.handler.emit(record)

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", None)
        is_ti_raw = getattr(ti, "raw", None)
        self.mark_end_on_close = not is_ti_raw and not is_trigger_log_context
        self._ti = ti

        date_key = "logical_date" if AIRFLOW_V_3_0_PLUS else "execution_date"
        if self.json_format:
            self.formatter = SearchJSONFormatter(
                fmt=self.formatter._fmt if self.formatter else None,
                json_fields=[*self.json_fields, self.offset_field],
                extras={
                    "dag_id": str(ti.dag_id),
                    "task_id": str(ti.task_id),
                    date_key: (
                        _clean_date(getattr(ti, "logical_date", None))
                        if AIRFLOW_V_3_0_PLUS
                        else _clean_date(getattr(ti, "execution_date", None))
                    ),
                    "try_number": str(ti.try_number),
                    "log_id": _render_log_id(
                        self.log_id_template,
                        ti,
                        ti.try_number,
                        json_format=self.json_format,
                    ),
                },
            )

        if self.write_stdout:
            if self.context_set:
                return
            self.handler = logging.StreamHandler(stream=sys.__stdout__)
            self.handler.setLevel(self.level)
            if self.formatter:
                self.handler.setFormatter(self.formatter)
        else:
            super().set_context(ti, identifier=identifier)
            if isinstance(self.handler, logging.FileHandler):
                self.log_relative_path = (
                    Path(self.handler.baseFilename).relative_to(self.local_base).as_posix()
                )
        self.context_set = True

    def close(self) -> None:
        if self.closed:
            return

        if not self.mark_end_on_close:
            self.closed = True
            return

        if self.handler is None:
            self.closed = True
            return

        if isinstance(self.handler, logging.FileHandler) and (
            self.handler.stream is None or self.handler.stream.closed
        ):
            self.handler.stream = self.handler._open()

        self.emit(logging.makeLogRecord({"msg": self.end_of_log_mark}))

        if self.write_stdout:
            self.handler.close()
            sys.stdout = sys.__stdout__

        super().close()

        if (
            not AIRFLOW_V_3_0_PLUS
            and not self.write_stdout
            and self.io.write_to_search
            and self._ti is not None
        ):
            if self.log_relative_path:
                self.io.upload(self.log_relative_path, self._ti)

        self.closed = True
