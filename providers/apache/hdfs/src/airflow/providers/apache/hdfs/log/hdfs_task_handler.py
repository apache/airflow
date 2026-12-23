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
import inspect
import logging
import os
import re
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

import attrs
from hdfs import HdfsError

from airflow.providers.apache.hdfs.hooks.webhdfs import WebHDFSHook
from airflow.providers.common.compat.sdk import conf
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from collections.abc import Iterable

    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogSourceInfo

# The hdfs client overwrites a file by uploading ``<name>.temp-<microseconds>`` and renaming it.
_UPLOAD_TEMP_FILE = re.compile(r"(?P<name>.+)\.temp-(?P<micros>\d+)")


def _find_log_files(names: Iterable[str]) -> dict[str, str]:
    """
    Return the file to read each log from: the log itself, or the newest upload copy of one being replaced.

    The hdfs client deletes the log before renaming the copy, complete by then, into its place. A copy next
    to its log is an upload in progress or one that failed.
    """
    logs = {}
    copies: dict[str, tuple[int, str]] = {}
    for name in names:
        if match := _UPLOAD_TEMP_FILE.fullmatch(name):
            micros = int(match["micros"])
            if micros > copies.get(match["name"], (-1, ""))[0]:
                copies[match["name"]] = (micros, name)
        else:
            logs[name] = name
    return {log: copy for log, (_, copy) in copies.items() if log not in logs} | logs


@attrs.define(kw_only=True)
class HdfsRemoteLogIO(LoggingMixin):  # noqa: D101
    remote_base: str
    base_log_folder: Path = attrs.field(converter=Path)
    delete_local_copy: bool

    processors = ()

    @classmethod
    def from_config(cls) -> HdfsRemoteLogIO:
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
        return cls(
            **{
                "base_log_folder": os.path.expanduser(conf.get_mandatory_value("logging", "base_log_folder")),
                "remote_base": urlsplit(conf.get_mandatory_value("logging", "remote_base_log_folder")).path,
                "delete_local_copy": conf.getboolean("logging", "delete_local_logs"),
            }
            | io_kwargs,
        )

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        path = Path(path)
        if path.is_absolute():
            local_loc = path
            remote_loc = os.path.join(self.remote_base, path.relative_to(self.base_log_folder))
        else:
            local_loc = self.base_log_folder.joinpath(path)
            remote_loc = os.path.join(self.remote_base, path)

        if local_loc.is_file():
            self.hook.load_file(local_loc, remote_loc)
            if self.delete_local_copy:
                local_loc.unlink(missing_ok=True)
                if local_loc.parent != self.base_log_folder:
                    with contextlib.suppress(OSError):
                        local_loc.parent.rmdir()

    @cached_property
    def hook(self):
        """Returns WebHDFSHook."""
        return WebHDFSHook(webhdfs_conn_id=conf.get("logging", "REMOTE_LOG_CONN_ID"))

    def read(self, relative_path: str, ti: RuntimeTI | None) -> tuple[LogSourceInfo, LogMessages]:
        messages = []
        file_path = os.path.join(self.remote_base, relative_path)
        if relative_path.endswith("/"):
            # Every file under the directory, such as the rotated/ parts of an asset watcher's log.
            directory = file_path.rstrip("/")
            paths = sorted(self._list_files(directory)) if self.hook.check_for_path(directory) else []
        else:
            # Every file the path is a prefix of, such as ``<task log>.trigger.<triggerer job id>.log``.
            directory, name = os.path.split(file_path)
            try:
                files = _find_log_files(
                    child
                    for child, status in self.hook.get_conn().list(directory, status=True)
                    if status.get("type") != "DIRECTORY"
                )
                paths = sorted(
                    (os.path.join(directory, log), os.path.join(directory, file))
                    for log, file in files.items()
                    if log.startswith(name)
                )
            except HdfsError as e:
                if e.exception != "FileNotFoundException":
                    messages.append(f"Could not list HDFS directory {directory}: {e}")
                paths = [(file_path, file_path)] if self.hook.check_for_path(file_path) else []
        logs = []
        for log_path, path in paths:
            source = path
            try:
                log = self.hook.read_file(path).decode("utf-8")
            except HdfsError as e:
                if path == log_path:
                    raise
                source = log_path
                try:
                    # The copy was renamed into place after the listing.
                    log = self.hook.read_file(log_path).decode("utf-8")
                except HdfsError:
                    messages.append(f"Could not read {log_path}, which is being replaced: {e}")
                    continue
            messages.append(source)
            logs.append(log)
        if not logs:
            messages.append(f"No logs found on hdfs for ti={ti}")
        return messages, logs

    def _list_files(self, directory: str) -> list[tuple[str, str]]:
        """Return each log in ``directory`` and its subdirectories, with the file to read it from."""
        files = []
        names = []
        for child, status in self.hook.get_conn().list(directory, status=True):
            if status.get("type") == "DIRECTORY":
                files.extend(self._list_files(os.path.join(directory, child)))
            else:
                names.append(child)
        files.extend(
            (os.path.join(directory, log), os.path.join(directory, file))
            for log, file in _find_log_files(names).items()
        )
        return files


class HdfsTaskHandler(FileTaskHandler, LoggingMixin):
    """
    HdfsTaskHandler is a Python logging handler that handles and reads task instance logs.

    It extends airflow FileTaskHandler and uploads to and reads from HDFS.
    """

    def __init__(
        self,
        base_log_folder: str,
        hdfs_log_folder: str,
        max_bytes: int = 0,
        backup_count: int = 0,
        delay: bool = False,
        **kwargs,
    ) -> None:
        # support log file size handling of FileTaskHandler
        super().__init__(
            base_log_folder=base_log_folder, max_bytes=max_bytes, backup_count=backup_count, delay=delay
        )
        self.handler: logging.FileHandler | None = None
        self.remote_base = urlsplit(hdfs_log_folder).path
        self.log_relative_path = ""
        self._hook = None
        self.closed = False
        self.upload_on_close = True

        self.io = HdfsRemoteLogIO(
            remote_base=self.remote_base,
            base_log_folder=base_log_folder,
            delete_local_copy=kwargs.get(
                "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
            ),
        )

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        super().set_context(ti)
        # Local location and remote location is needed to open and
        # upload local log file to HDFS storage.
        if TYPE_CHECKING:
            assert self.handler is not None

        full_path = self.handler.baseFilename
        self.log_relative_path = Path(full_path).relative_to(self.local_base).as_posix()
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", False)
        self.upload_on_close = is_trigger_log_context or not ti.raw
        self.ti = ti
        # Clear the file first so that duplicate data is not uploaded
        # when reusing the same path (e.g. with rescheduled sensors)
        if self.upload_on_close:
            with open(self.handler.baseFilename, "w"):
                pass

    def close(self):
        """Close and upload local log file to HDFS."""
        # When application exit, system shuts down all handlers by
        # calling close method. Here we check if logger is already
        # closed to prevent uploading the log to remote storage multiple
        # times when `logging.shutdown` is called.
        if self.closed:
            return

        super().close()

        if not self.upload_on_close:
            return

        if hasattr(self, "ti"):
            self.io.upload(self.log_relative_path, self.ti)

        # Mark closed so we don't double write if close is called twice
        self.closed = True

    def _read_remote_logs(self, ti, try_number, metadata=None) -> tuple[LogSourceInfo, LogMessages]:
        # Explicitly getting log relative path is necessary as the given
        # task instance might be different from task instance passed
        # in set_context method.
        worker_log_rel_path = self._render_filename(ti, try_number)
        messages, logs = self.io.read(worker_log_rel_path, ti)
        return messages, logs
