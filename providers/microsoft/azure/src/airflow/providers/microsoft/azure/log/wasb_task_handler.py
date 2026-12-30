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
import os
from functools import cached_property
from pathlib import Path
from typing import TYPE_CHECKING
from urllib.parse import urlsplit, urlunsplit

import attrs
from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
from azure.storage.blob import BlobType

from airflow.providers.common.compat.sdk import conf
from airflow.providers.microsoft.azure.version_compat import AIRFLOW_V_3_0_PLUS
from airflow.utils.log.file_task_handler import FileTaskHandler
from airflow.utils.log.logging_mixin import LoggingMixin

APPEND_BLOB_WRITE_MODE = "append_blob"
BLOCK_BLOB_WRITE_MODE = "block_blob"
APPEND_BLOB_MAX_BLOCK_BYTES = 4 * 1024 * 1024

if TYPE_CHECKING:
    import logging

    from airflow.models.taskinstance import TaskInstance
    from airflow.sdk.types import RuntimeTaskInstanceProtocol as RuntimeTI
    from airflow.utils.log.file_task_handler import LogMessages, LogSourceInfo


@attrs.define
class WasbRemoteLogIO(LoggingMixin):  # noqa: D101
    remote_base: str
    base_log_folder: Path = attrs.field(converter=Path)
    delete_local_copy: bool

    wasb_container: str

    log_write_mode: str = BLOCK_BLOB_WRITE_MODE

    processors = ()

    def __attrs_post_init__(self):
        if self.log_write_mode not in {BLOCK_BLOB_WRITE_MODE, APPEND_BLOB_WRITE_MODE}:
            raise ValueError(
                f"log_write_mode must be '{BLOCK_BLOB_WRITE_MODE}' or '{APPEND_BLOB_WRITE_MODE}', "
                f"got {self.log_write_mode!r}"
            )

    @classmethod
    def from_config(cls) -> WasbRemoteLogIO:
        """Build the remote log IO from Airflow logging configuration."""
        remote_task_handler_kwargs = conf.getjson("logging", "remote_task_handler_kwargs", fallback={})
        if not isinstance(remote_task_handler_kwargs, dict):
            raise ValueError(
                "logging/remote_task_handler_kwargs must be a JSON object (a python dict), we got "
                f"{type(remote_task_handler_kwargs)}"
            )
        fth_params = frozenset(inspect.signature(FileTaskHandler.__init__).parameters) - {
            "self",
            "base_log_folder",
        }
        io_kwargs = {k: v for k, v in remote_task_handler_kwargs.items() if k not in fth_params}
        return cls(
            **{
                "base_log_folder": os.path.expanduser(conf.get_mandatory_value("logging", "base_log_folder")),
                "remote_base": conf.get_mandatory_value("logging", "remote_base_log_folder").removeprefix(
                    "wasb://"
                ),
                "delete_local_copy": conf.getboolean("logging", "delete_local_logs"),
                "wasb_container": conf.get_mandatory_value(
                    "azure_remote_logging", "remote_wasb_log_container", fallback="airflow-logs"
                ),
                "log_write_mode": conf.get(
                    "azure_remote_logging", "remote_wasb_log_write_mode", fallback=BLOCK_BLOB_WRITE_MODE
                ),
            }
            | io_kwargs,
        )

    def upload(self, path: str | os.PathLike, ti: RuntimeTI | None = None) -> None:
        """Upload the given log path to the remote storage."""
        path = Path(path)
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
                local_loc.unlink(missing_ok=True)
                if local_loc.parent != self.base_log_folder:
                    with contextlib.suppress(OSError):
                        local_loc.parent.rmdir()
            elif has_uploaded:
                local_loc.write_text("")

    @cached_property
    def hook(self):
        """Return WasbHook."""
        remote_conn_id = conf.get("logging", "REMOTE_LOG_CONN_ID")
        try:
            from airflow.providers.microsoft.azure.hooks.wasb import WasbHook

            return WasbHook(remote_conn_id)
        except Exception:
            self.log.exception(
                "Could not create a WasbHook with connection id '%s'. "
                "Do you have apache-airflow[azure] installed? "
                "Does connection the connection exist, and is it "
                "configured properly?",
                remote_conn_id,
            )
            return None

    def _build_legacy_url(self, blob_name: str) -> str:
        return f"https://{self.wasb_container}.blob.core.windows.net/{blob_name}"

    def _build_log_source_url(self, blob_name: str) -> str:
        if not self.hook:
            return self._build_legacy_url(blob_name)

        blob_service_client = self.hook.blob_service_client
        account_name = getattr(blob_service_client, "account_name", None)
        endpoint = getattr(blob_service_client, "primary_endpoint", None)
        if isinstance(endpoint, str) and endpoint:
            parsed = urlsplit(endpoint)
            if parsed.scheme and parsed.netloc:
                endpoint_path = parsed.path.rstrip("/")
                # Azurite keeps the account name in the path; WASB SAS-token auth can put a token there.
                if endpoint_path:
                    first_path_segment = endpoint_path.strip("/").split("/", maxsplit=1)[0]
                    if not (isinstance(account_name, str) and first_path_segment == account_name):
                        endpoint_path = ""
                account_url = urlunsplit((parsed.scheme, parsed.netloc, endpoint_path, "", ""))
                return f"{account_url}/{self.wasb_container}/{blob_name}"

        # Best-effort fallback for clients without primary_endpoint; custom endpoints use the branch above.
        if isinstance(account_name, str) and account_name:
            return f"https://{account_name}.blob.core.windows.net/{self.wasb_container}/{blob_name}"

        return self._build_legacy_url(blob_name)

    def read(self, relative_path, ti: RuntimeTI | None) -> tuple[LogSourceInfo, LogMessages | None]:
        messages = []
        logs = []
        # TODO: fix this - "relative path" i.e currently REMOTE_BASE_LOG_FOLDER should start with "wasb"
        # unlike others with shceme in URL itself to identify the correct handler.
        # This puts limitations on ways users can name the base_path.
        prefix = os.path.join(self.remote_base, relative_path)
        blob_names = []
        try:
            if relative_path.endswith("/"):
                # Every blob under the directory, such as the rotated/ parts of an asset watcher's log.
                blob_names = self.hook.get_blobs_list_recursive(
                    container_name=self.wasb_container, prefix=prefix
                )
            else:
                blob_names = self.hook.get_blobs_list(container_name=self.wasb_container, prefix=prefix)
        except HttpResponseError as e:
            messages.append(f"tried listing blobs with prefix={prefix} and container={self.wasb_container}")
            messages.append(f"could not list blobs {e}")
            self.log.exception("can't list blobs")

        if blob_names:
            uris = (self._build_log_source_url(b) for b in blob_names)
            if AIRFLOW_V_3_0_PLUS:
                messages = list(uris)
            else:
                messages.extend(["Found remote logs:", *[f"  * {x}" for x in sorted(uris)]])
        else:
            return messages, None

        for name in sorted(blob_names):
            remote_log = ""
            try:
                remote_log = self.hook.read_file(self.wasb_container, name)
                if remote_log:
                    logs.append(remote_log)
            except Exception as e:
                messages.append(
                    f"Unable to read remote blob '{name}' in container '{self.wasb_container}'\n{e}"
                )
                self.log.exception("Could not read blob")
        return messages, logs

    def wasb_log_exists(self, remote_log_location: str) -> bool:
        """
        Check if remote_log_location exists in remote storage.

        :param remote_log_location: log's location in remote storage
        :return: True if location exists else False
        """
        try:
            return self.hook.check_for_blob(self.wasb_container, remote_log_location)

        except Exception as e:
            self.log.debug('Exception when trying to check remote location: "%s"', e)
        return False

    def wasb_read(self, remote_log_location: str, return_error: bool = False):
        """
        Return the log found at the remote_log_location. Returns '' if no logs are found or there is an error.

        :param remote_log_location: the log's location in remote storage
        :param return_error: if True, returns a string error message if an
            error occurs. Otherwise returns '' when an error occurs.
        """
        try:
            return self.hook.read_file(self.wasb_container, remote_log_location)
        except Exception:
            msg = f"Could not read logs from {remote_log_location}"
            self.log.exception(msg)
            # return error if needed
            if return_error:
                return msg
            return ""

    def _write_append_blob(self, log: str, remote_log_location: str) -> bool | None:
        """
        Append one segment to an append blob without reading the existing log back.

        Returns ``None`` when the existing object is not an append blob, so the caller can use the
        block blob path. Returns ``False`` when the segment cannot be appended and the local log
        should be kept for a later retry.
        """
        data = log.encode()
        try:
            blob_client = self.hook.blob_service_client.get_blob_client(
                container=self.wasb_container, blob=remote_log_location
            )
            try:
                properties = blob_client.get_blob_properties()
            except ResourceNotFoundError:
                properties = None
        except Exception:
            self.log.exception("Could not prepare append blob %s", remote_log_location)
            return False

        if properties is not None:
            blob_type = getattr(properties, "blob_type", None)
            if blob_type not in (BlobType.APPENDBLOB, "AppendBlob"):
                return None

        if len(data) > APPEND_BLOB_MAX_BLOCK_BYTES:
            if properties is None:
                return None
            self.log.warning(
                "Refusing to append %s bytes to append blob %s: the append block limit is %s bytes. "
                "Switch [azure_remote_logging] remote_wasb_log_write_mode to block_blob to write "
                "larger segments.",
                len(data),
                remote_log_location,
                APPEND_BLOB_MAX_BLOCK_BYTES,
            )
            return False

        if properties is None:
            try:
                blob_client.create_append_blob()
            except Exception:
                self.log.exception("Could not create append blob %s", remote_log_location)
                return False
            position = 0
        else:
            position = properties.size

        if not data:
            return True

        if position:
            try:
                last_byte = blob_client.download_blob(offset=position - 1, length=1).readall()
            except Exception:
                self.log.exception("Could not read the tail of append blob %s", remote_log_location)
                return False
            if last_byte != b"\n":
                data = b"\n" + data
                if len(data) > APPEND_BLOB_MAX_BLOCK_BYTES:
                    self.log.warning(
                        "Refusing to append %s bytes to append blob %s after adding a newline: the "
                        "append block limit is %s bytes. Switch [azure_remote_logging] "
                        "remote_wasb_log_write_mode to block_blob to write larger segments.",
                        len(data),
                        remote_log_location,
                        APPEND_BLOB_MAX_BLOCK_BYTES,
                    )
                    return False

        # A retry after a lost response would otherwise append the same segment twice. If the
        # segment is already the tail of the blob, the earlier append succeeded.
        if position >= len(data):
            try:
                tail = blob_client.download_blob(offset=position - len(data), length=len(data)).readall()
            except Exception:
                self.log.exception("Could not read the tail of append blob %s", remote_log_location)
                return False
            if tail == data:
                return True

        try:
            blob_client.append_block(data, appendpos_condition=position)
        except HttpResponseError as e:
            if e.status_code == 412:
                self.log.warning(
                    "Append position for %s changed while uploading; keeping the local log for retry.",
                    remote_log_location,
                )
            else:
                self.log.exception("Could not append to remote log %s", remote_log_location)
            return False
        except Exception:
            self.log.exception("Could not append to remote log %s", remote_log_location)
            return False
        return True

    def write(self, log: str, remote_log_location: str, append: bool = True) -> bool:
        """
        Write the log to the remote_log_location. Fails silently if no hook was created.

        :param log: the log to write to the remote_log_location
        :param remote_log_location: the log's location in remote storage
        :param append: if False, any existing log file is overwritten. If True,
            the new log is appended to any existing logs; if the existing log cannot be
            read, nothing is written and ``False`` is returned.
        """
        if append and self.log_write_mode == APPEND_BLOB_WRITE_MODE:
            append_result = self._write_append_blob(log, remote_log_location)
            if append_result is not None:
                return append_result

        if append:
            try:
                old_log = self.hook.read_file(self.wasb_container, remote_log_location)
            except ResourceNotFoundError:
                old_log = ""
            except Exception as e:
                # Uploading only the new content here would replace the existing blob and lose the
                # log history already stored in it. Keep the local log and let the next upload retry.
                self.log.warning(
                    "Refusing to overwrite remote log %s: could not read existing content (%s). "
                    "Keeping local logs for later retry.",
                    remote_log_location,
                    e,
                )
                return False
            if old_log:
                sep = "" if old_log.endswith("\n") else "\n"
                log = f"{old_log}{sep}{log}"

        try:
            self.hook.load_string(log, self.wasb_container, remote_log_location, overwrite=True)
        except Exception:
            self.log.exception("Could not write logs to %s", remote_log_location)
            return False
        return True


class WasbTaskHandler(FileTaskHandler, LoggingMixin):
    """
    WasbTaskHandler is a python log handler that handles and reads task instance logs.

    It extends airflow FileTaskHandler and uploads to and reads from Wasb remote storage.
    """

    trigger_should_wrap = True

    def __init__(
        self,
        base_log_folder: str,
        wasb_log_folder: str,
        wasb_container: str,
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
        self.log_relative_path = ""
        self.closed = False
        self.upload_on_close = True
        self.io = WasbRemoteLogIO(
            base_log_folder=base_log_folder,
            remote_base=wasb_log_folder,
            wasb_container=wasb_container,
            delete_local_copy=kwargs.get(
                "delete_local_copy", conf.getboolean("logging", "delete_local_logs")
            ),
            log_write_mode=kwargs.get(
                "log_write_mode",
                conf.get(
                    "azure_remote_logging", "remote_wasb_log_write_mode", fallback=BLOCK_BLOB_WRITE_MODE
                ),
            ),
        )

    def set_context(self, ti: TaskInstance, *, identifier: str | None = None) -> None:
        super().set_context(ti, identifier=identifier)
        # Local location and remote location is needed to open and
        # upload local log file to Wasb remote storage.
        if TYPE_CHECKING:
            assert self.handler is not None

        self.ti = ti
        full_path = self.handler.baseFilename
        self.log_relative_path = Path(full_path).relative_to(self.local_base).as_posix()
        is_trigger_log_context = getattr(ti, "is_trigger_log_context", False)
        self.upload_on_close = is_trigger_log_context or not getattr(ti, "raw", None)

    def close(self) -> None:
        """Close and upload local log file to remote storage Wasb."""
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
                messages.append(f"No logs found in WASB; ti={ti}")

        return messages, logs
