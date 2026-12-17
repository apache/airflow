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
"""Reader for logs not tied to a TaskInstance, looked up by their path relative to the log folder."""

from __future__ import annotations

import os
import re
from collections.abc import Generator
from contextlib import suppress
from pathlib import Path
from typing import TYPE_CHECKING

from airflow.configuration import conf
from airflow.utils.log.file_task_handler import (
    FileTaskHandler,
    StructuredLogMessage,
    _get_compatible_log_stream,
    _interleave_logs,
)

if TYPE_CHECKING:
    from airflow._shared.logging.remote import LogSourceInfo, RawLogStream, StreamingLogResponse

_SAFE_PATH_COMPONENT = re.compile(r"[A-Za-z0-9._:+\-~@]+")


def validate_log_path_component(component: str) -> str:
    """Validate a single log path component, raising ValueError if it could escape the log folder."""
    if component in (".", "..") or not _SAFE_PATH_COMPONENT.fullmatch(component):
        raise ValueError(f"Invalid log path component: {component!r}")
    return component


def read_logs_at_path(relative_path: str) -> Generator[StructuredLogMessage, None, None]:
    """
    Stream logs not tied to a TaskInstance, trying remote storage first and then the local filesystem.

    The path is relative to the log folder. Callers build it and must validate any user-supplied
    parts with ``validate_log_path_component``. Deadline callbacks are the current user.
    """
    sources: LogSourceInfo = []
    log_streams: list[RawLogStream] = []

    with suppress(Exception):
        sources, log_streams = _read_remote_logs(relative_path)

    if not log_streams:
        local_sources, log_streams = read_local_logs(relative_path)
        sources = [*sources, *local_sources]

    if not log_streams:
        yield StructuredLogMessage(event="No logs found.")
        return

    yield StructuredLogMessage(event="::group::Log message source details", sources=sources)  # type: ignore[call-arg]
    yield StructuredLogMessage(event="::endgroup::")
    yield from _interleave_logs(*log_streams)


def _read_remote_logs(relative_path: str) -> StreamingLogResponse:
    from airflow.logging_config import get_remote_task_log

    remote_io = get_remote_task_log()
    if remote_io is None:
        return [], []

    # Prefer .stream(), which yields the remote log lazily, over .read(), which loads it all into memory.
    # These logs have no TaskInstance, so ti is None.
    if stream_method := getattr(remote_io, "stream", None):
        sources, logs = stream_method(relative_path, None)
        return sources, logs or []

    sources, logs = remote_io.read(relative_path, None)
    if not logs:
        return sources, []

    return sources, [_get_compatible_log_stream(logs)]


def read_local_logs(relative_path: str) -> StreamingLogResponse:
    """
    Read with the task handler's symlink-safe local reader.

    As remote handlers do, a path ending in ``/`` reads every file under that directory.
    """
    base_log_folder = os.path.realpath(conf.get("logging", "base_log_folder"))
    handler = FileTaskHandler(base_log_folder)
    if not relative_path.endswith("/"):
        return handler._read_from_local(Path(base_log_folder, relative_path))
    sources: LogSourceInfo = []
    log_streams: list[RawLogStream] = []
    for path in sorted(Path(base_log_folder, relative_path).rglob("*")):
        # A read also reads the files whose names start with this one's.
        if path.is_file() and os.fspath(path) not in sources:
            found_sources, found_streams = handler._read_from_local(path)
            sources.extend(found_sources)
            log_streams.extend(found_streams)
    return sources, log_streams
