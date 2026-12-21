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

import codecs
import inspect
import logging
import os
import pathlib
import shutil
import time
from functools import cached_property
from typing import TYPE_CHECKING

import attrs

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.providers.common.compat.sdk import conf
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

if TYPE_CHECKING:
    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import (
        LogMessages,
        LogResponse,
        LogSourceInfo,
        RawLogStream,
        StreamingLogResponse,
    )


# Mirrors ``airflow.utils.log.file_task_handler.CHUNK_SIZE`` so that remote reads are chunked the
# same way local log reads are. Not imported from core to avoid coupling the provider to a private
# constant that older Airflow versions may not expose.
CHUNK_SIZE = 1024 * 1024 * 5  # 5MB

# Attempts to read the stored log before ``S3RemoteLogIO.write`` refuses to append. The read
# gets a bounded retry with backoff because a failure is often transient (e.g. S3 throttling)
# and there is no later retry: upload only runs when the task ends.
EXISTING_LOG_READ_ATTEMPTS = 3


@attrs.define
class S3RemoteLogIO(LoggingMixin):  # noqa: D101
    remote_base: str
    base_log_folder: pathlib.Path = attrs.field(converter=pathlib.Path)
    delete_local_copy: bool
    acl_policy: str | None = None

    processors = ()

    @classmethod
    def from_config(cls) -> S3RemoteLogIO:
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
                "remote_base": conf.get_mandatory_value("logging", "remote_base_log_folder"),
                "delete_local_copy": conf.getboolean("logging", "delete_local_logs"),
                "acl_policy": conf.get("aws", "s3_task_handler_acl_policy", fallback=None) or None,
            }
            | io_kwargs,
        )

    def upload(self, path: os.PathLike | str, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        path = pathlib.Path(path)
        if path.is_absolute():
            local_loc = path
            remote_loc = os.path.join(self.remote_base, path.relative_to(self.base_log_folder))
        else:
            local_loc = self.base_log_folder.joinpath(path)
            remote_loc = os.path.join(self.remote_base, path)

        # ``joinpath``/``relative_to`` are lexical and do not normalise ``..``, so a caller-supplied
        # path can escape ``base_log_folder``. Mirrors the check in ``CloudWatchRemoteLogIO.upload``.
        base = self.base_log_folder.resolve()
        try:
            local_loc.resolve().relative_to(base)
        except ValueError:
            self.log.warning("Skipping upload: path %s is outside base_log_folder %s", local_loc, base)
            return

        if local_loc.is_file():
            # read log and remove old logs to get just the latest additions
            log = local_loc.read_text()
            has_uploaded = self.write(log, remote_loc)
            if has_uploaded and self.delete_local_copy:
                shutil.rmtree(os.path.dirname(local_loc))
            elif has_uploaded:
                local_loc.write_text("")

    @cached_property
    def hook(self):
        """Returns S3Hook."""
        return S3Hook(
            aws_conn_id=conf.get("logging", "REMOTE_LOG_CONN_ID"),
            transfer_config_args={"use_threads": False, "preferred_transfer_client": "classic"},
        )

    def s3_log_exists(self, remote_log_location: str) -> bool:
        """
        Check if remote_log_location exists in remote storage.

        :param remote_log_location: log's location in remote storage
        :return: True if location exists else False
        """
        return self.hook.check_for_key(remote_log_location)

    def s3_read(self, remote_log_location: str, return_error: bool = False) -> str:
        """
        Return the log found at the remote_log_location or '' if no logs are found or there is an error.

        :param remote_log_location: the log's location in remote storage
        :param return_error: if True, returns a string error message if an
            error occurs. Otherwise returns '' when an error occurs.
        :return: the log found at the remote_log_location
        """
        try:
            return self.hook.read_key(remote_log_location)
        except Exception as error:
            msg = f"Could not read logs from {remote_log_location} with error: {error}"
            self.log.exception(msg)
            # return error if needed
            if return_error:
                return msg
        return ""

    def _read_existing_log(self, remote_log_location: str) -> str:
        """
        Read the stored log at ``remote_log_location`` with a bounded retry and backoff.

        A failed read is often transient (e.g. S3 throttling), and this is the only chance
        to append: once :meth:`write` gives up, the local log is not uploaded again.
        Re-raises the last error once every attempt has failed.
        """
        attempt = 0
        while True:
            try:
                return self.hook.read_key(remote_log_location)
            except Exception:
                attempt += 1
                if attempt >= EXISTING_LOG_READ_ATTEMPTS:
                    raise
                time.sleep(2 ** (attempt - 1))

    def write(
        self,
        log: str,
        remote_log_location: str,
        append: bool = True,
        max_retry: int = 1,
    ) -> bool:
        """
        Write the log to the remote_log_location; return `True` or fails silently and return `False`.

        :param log: the contents to write to the remote_log_location
        :param remote_log_location: the log's location in remote storage
        :param append: if False, any existing log file is overwritten. If True,
            the new log is appended to any existing logs. Reading the existing log is
            retried a few times with backoff, since a failure is often transient; if it
            still cannot be read, nothing is written and ``False`` is returned. The local
            log is then left untouched, but it is not retried after that: upload only runs
            when the task ends, so on an ephemeral worker the un-uploaded log is lost with
            the worker rather than risk destroying the stored log history.
        :param max_retry: Maximum number of times to retry on upload failure
        :return: whether the log is successfully written to remote location or not.
        """
        try:
            if append and self.s3_log_exists(remote_log_location):
                # Not s3_read(): it returns "" on error, which is indistinguishable from an
                # empty stored log, and uploading then would replace the stored history.
                try:
                    old_log = self._read_existing_log(remote_log_location)
                except Exception as e:
                    self.log.warning(
                        "Refusing to overwrite remote log %s: could not read existing content "
                        "after %s attempts (%s). The local log is left untouched, but upload "
                        "only runs when the task ends, so on an ephemeral worker (e.g. a "
                        "Kubernetes pod) it is lost with the worker; the stored log history "
                        "is preserved.",
                        remote_log_location,
                        EXISTING_LOG_READ_ATTEMPTS,
                        e,
                        exc_info=True,
                    )
                    return False
                if old_log:
                    sep = "" if old_log.endswith("\n") else "\n"
                    log = f"{old_log}{sep}{log}"
        except Exception:
            self.log.exception("Could not verify previous log to append")
            return False

        bucket, key = self.hook.parse_s3_url(remote_log_location)
        # Upload the log via the boto3 client directly instead of S3Hook.load_string. The hook's
        # upload helpers report the object to the hook lineage collector, which would make task
        # logs show up as task outputs in OpenLineage events. Logs are not task data assets.
        extra_args = {}
        if conf.getboolean("logging", "ENCRYPT_S3_LOGS"):
            extra_args["ServerSideEncryption"] = "AES256"
        if self.acl_policy:
            extra_args["ACL"] = self.acl_policy

        # Default to a single retry attempt because s3 upload failures are
        # rare but occasionally occur.  Multiple retry attempts are unlikely
        # to help as they usually indicate non-ephemeral errors.
        for try_num in range(1 + max_retry):
            try:
                self.hook.get_conn().put_object(
                    Bucket=bucket,
                    Key=key,
                    Body=log.encode("utf-8"),
                    **extra_args,
                )
                break
            except Exception:
                if try_num < max_retry:
                    self.log.warning(
                        "Failed attempt to write logs to %s, will retry",
                        remote_log_location,
                    )
                else:
                    self.log.exception("Could not write logs to %s", remote_log_location)
                    return False
        return True

    def read(self, relative_path: str, ti: RuntimeTI | None) -> LogResponse:
        messages, log_streams = self.stream(relative_path, ti)
        if not log_streams:
            return messages, None

        # Exhaust each stream into a single string, for callers that cannot consume a stream.
        # The newline is added back per line so that the string is byte-identical to the object.
        return messages, ["".join(f"{line}\n" for line in log_stream) for log_stream in log_streams]

    def stream(self, relative_path: str, ti: RuntimeTI | None) -> StreamingLogResponse:
        messages: list[str] = []
        bucket, prefix = self.hook.parse_s3_url(s3url=os.path.join(self.remote_base, relative_path))
        keys = self.hook.list_keys(bucket_name=bucket, prefix=prefix)
        if not keys:
            return messages, []

        keys = sorted(f"s3://{bucket}/{key}" for key in keys)
        if AIRFLOW_V_3_0_PLUS:
            messages = keys
        else:
            messages.append("Found logs in s3:")
            messages.extend(f"  * {key}" for key in keys)

        # The objects are not fetched here: each generator issues its GetObject on first use.
        return messages, [self._get_log_stream(key) for key in keys]

    def _get_log_stream(self, remote_log_location: str) -> RawLogStream:
        r"""
        Yield the lines of a remote log object without holding the whole object in memory.

        Lines are split exactly like :func:`~airflow.utils.log.file_task_handler._stream_lines_by_chunk`
        does for local logs: on ``"\n"`` only, with the trailing newline stripped, so the records the
        log reader sees are the same ones it saw when this method read the object as a single string.

        :param remote_log_location: the log's location in remote storage
        :yield: Lines of the log object.
        """
        body = None
        try:
            body = self.hook.get_key(remote_log_location).get()["Body"]
            # An incremental decoder keeps multi-byte characters intact across chunk boundaries.
            decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
            buffer = ""
            for chunk in body.iter_chunks(chunk_size=CHUNK_SIZE):
                buffer += decoder.decode(chunk)
                *lines, buffer = buffer.split("\n")
                yield from lines
            buffer += decoder.decode(b"", final=True)
            if buffer:
                yield from buffer.split("\n")
        except Exception as error:
            # Surface the failure as a log line instead of raising, so that a single unreadable
            # object does not hide the logs of the other objects of the same task instance.
            msg = f"Could not read logs from {remote_log_location} with error: {error}"
            self.log.exception(msg)
            yield msg
        finally:
            if body is not None:
                body.close()


class S3TaskHandler(FileTaskHandler, LoggingMixin):
    """
    S3TaskHandler is a python log handler that handles and reads task instance logs.

    It extends airflow FileTaskHandler and uploads to and reads from S3 remote storage.
    """

    def __init__(
        self,
        base_log_folder: str,
        s3_log_folder: str,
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
        self.remote_base = s3_log_folder
        self.log_relative_path = ""
        self._hook = None
        self.closed = False
        self.upload_on_close = True
        self.io = S3RemoteLogIO(
            remote_base=s3_log_folder,
            base_log_folder=base_log_folder,
            delete_local_copy=kwargs.get(
                "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
            ),
            acl_policy=kwargs.get(
                "acl_policy", conf.get("aws", "s3_task_handler_acl_policy", fallback=None) or None
            ),
        )

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        super().set_context(ti, identifier=identifier)
        # Local location and remote location is needed to open and
        # upload local log file to S3 remote storage.
        if TYPE_CHECKING:
            assert self.handler is not None

        self.ti = ti

        full_path = self.handler.baseFilename
        self.log_relative_path = pathlib.Path(full_path).relative_to(self.local_base).as_posix()
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", False)
        self.upload_on_close = is_trigger_log_context or not getattr(ti, "raw", None)
        # Clear the file first so that duplicate data is not uploaded
        # when reusing the same path (e.g. with rescheduled sensors)
        if self.upload_on_close:
            with open(self.handler.baseFilename, "w"):
                pass

    def close(self):
        """Close and upload local log file to remote storage S3."""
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
        # task instance might be different than task instance passed in
        # in set_context method.
        worker_log_rel_path = self._render_filename(ti, try_number)

        messages, logs = self.io.read(worker_log_rel_path, ti)

        if logs is None:
            logs = []
            if not AIRFLOW_V_3_0_PLUS:
                messages.append(f"No logs found on s3 for ti={ti}")

        return messages, logs
