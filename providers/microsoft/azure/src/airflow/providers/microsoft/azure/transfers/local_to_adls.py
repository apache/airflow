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

import glob
import os
import posixpath
import warnings
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

from azure.core.exceptions import ResourceNotFoundError

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.common.compat.sdk import BaseOperator
from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeStorageV2Hook

if TYPE_CHECKING:
    from azure.storage.filedatalake import FileSystemClient

    from airflow.sdk import Context

_GLOB_CHARACTERS = ("*", "?", "[")


class LocalFilesystemToADLSOperator(BaseOperator):
    """
    Upload file(s) to Azure Data Lake Storage Gen2.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:LocalFilesystemToADLSOperator`

    :param file_system_name: Name of the file system (container) in ADLS Gen2.
    :param local_path: local path. Can be single file, directory (in which case,
            upload recursively) or glob pattern. Recursive glob patterns using `**`
            are not supported. An empty local folder becomes a directory in ADLS.
    :param remote_path: Remote path to upload to; if multiple files, this is the
            directory root to write within. A single file sent to an existing directory goes inside it.
    :param nthreads: Number of files to upload at once. If None, ``ThreadPoolExecutor`` picks the number.
    :param overwrite: Whether to overwrite existing files. If False and any target already exists, nothing
        is uploaded, except that an empty folder may land on an existing directory.
    :param extra_upload_options: Extra options for ``DataLakeFileClient.upload_data``, for example
        ``max_concurrency`` or ``chunk_size`` to split each file.
    :param azure_data_lake_conn_id: Reference to the :ref:`ADLS Gen2 connection <howto/connection:adls>`.
    :param buffersize: Deprecated and ignored, it only applied to ADLS Gen1.
    :param blocksize: Number of bytes sent in each request, passed to ``upload_data`` as ``chunk_size``
        unless ``extra_upload_options`` sets one.
    """

    template_fields: Sequence[str] = (
        "file_system_name",
        "local_path",
        "remote_path",
        "azure_data_lake_conn_id",
    )
    ui_color = "#e4f0e8"

    def __init__(
        self,
        *,
        file_system_name: str,
        local_path: str,
        remote_path: str,
        overwrite: bool = True,
        nthreads: int | None = 64,
        extra_upload_options: dict[str, Any] | None = None,
        azure_data_lake_conn_id: str = "azure_data_lake_default",
        buffersize: int | None = None,
        blocksize: int = 4194304,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        if buffersize is not None:
            warnings.warn(
                "buffersize only applied to ADLS Gen1 and is ignored.",
                AirflowProviderDeprecationWarning,
                stacklevel=2,
            )
        self.file_system_name = file_system_name
        self.local_path = local_path
        self.remote_path = remote_path
        self.overwrite = overwrite
        self.nthreads = nthreads
        self.blocksize = blocksize
        self.extra_upload_options = extra_upload_options or {}
        self.azure_data_lake_conn_id = azure_data_lake_conn_id

    def execute(self, context: Context) -> None:
        if "**" in self.local_path:
            raise ValueError("Recursive glob patterns using `**` are not supported")
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.azure_data_lake_conn_id)
        file_system = hook.get_file_system(self.file_system_name)
        files, empty_folders = self._get_upload_plan(file_system)
        with ThreadPoolExecutor(max_workers=self.nthreads) as executor:
            if not self.overwrite:
                self._raise_for_existing_targets(file_system, executor, files, empty_folders)
            futures = {
                executor.submit(self._upload_file, hook, local_file, remote_file): remote_file
                for local_file, remote_file in files
            }
        errors = [
            (remote_file, error) for future, remote_file in futures.items() if (error := future.exception())
        ]
        for remote_file, error in errors:
            self.log.error("Failed to upload %s: %s", remote_file, error)
        if errors:
            raise errors[0][1]
        for remote_folder in empty_folders:
            self.log.info("Creating empty folder %s", remote_folder)
            file_system.create_directory(remote_folder)
        self.log.info(
            "Uploaded %d files and created %d empty folders in file system %s",
            len(files),
            len(empty_folders),
            self.file_system_name,
        )

    @staticmethod
    def _raise_for_existing_targets(
        file_system: FileSystemClient,
        executor: ThreadPoolExecutor,
        files: list[tuple[str, str]],
        empty_folders: list[str],
    ) -> None:
        remote_files = [remote_file for _, remote_file in files]
        exists = executor.map(lambda name: file_system.get_file_client(name).exists(), remote_files)
        existing = [name for name, found in zip(remote_files, exists) if found]
        # An empty folder can be created where a directory already is, but not over a file.
        types = executor.map(lambda name: _get_resource_type(file_system, name), empty_folders)
        existing += [name for name, found in zip(empty_folders, types) if found == "file"]
        if existing:
            raise FileExistsError(
                f"overwrite is False and these targets already exist, so nothing was uploaded: {', '.join(existing)}"
            )

    def _upload_file(self, hook: AzureDataLakeStorageV2Hook, local_file: str, remote_file: str) -> None:
        self.log.info("Uploading %s to %s", local_file, remote_file)
        options = {"chunk_size": self.blocksize, **self.extra_upload_options}
        hook.load_file(self.file_system_name, remote_file, local_file, overwrite=self.overwrite, **options)

    def _get_upload_plan(self, file_system: FileSystemClient) -> tuple[list[tuple[str, str]], list[str]]:
        """Return the (local file, remote file) pairs and the remote folders to create empty."""
        if os.path.isfile(self.local_path):
            remote_file = self.remote_path
            if not remote_file.strip("/") or _get_resource_type(file_system, remote_file) == "directory":
                remote_file = posixpath.join(remote_file, os.path.basename(self.local_path))
            return [(self.local_path, remote_file)], []
        if os.path.isdir(self.local_path):
            matches = [self.local_path]
            base = self.local_path
        elif any(character in self.local_path for character in _GLOB_CHARACTERS):
            matches = sorted(glob.glob(self.local_path))
            base = _get_globless_prefix(self.local_path)
        else:
            matches = []
        if not matches:
            raise FileNotFoundError(f"No local files match {self.local_path}")
        files: list[tuple[str, str]] = []
        empty_folders: list[str] = []
        for match in matches:
            if os.path.isdir(match):
                for root, folders, names in os.walk(match, onerror=_raise_walk_error):
                    folders.sort()
                    files.extend(
                        (os.path.join(root, name), self._get_remote_path(os.path.join(root, name), base))
                        for name in sorted(names)
                    )
                    if not folders and not names:
                        empty_folders.append(self._get_remote_path(root, base))
            else:
                files.append((match, self._get_remote_path(match, base)))
        return files, empty_folders

    def _get_remote_path(self, local: str, base: str) -> str:
        relative = os.path.relpath(local, base).replace(os.sep, "/")
        return self.remote_path if relative == "." else posixpath.join(self.remote_path, relative)


def _get_resource_type(file_system: FileSystemClient, path: str) -> Literal["directory", "file"] | None:
    """Return whether the path is a directory or a file, or None when nothing is there."""
    try:
        properties = file_system.get_file_client(path).get_file_properties()
    except ResourceNotFoundError:
        return None
    # The properties carry no resource type; ADLS Gen2 marks a directory with this metadata entry.
    return "directory" if properties.metadata.get("hdi_isfolder") == "true" else "file"


def _raise_walk_error(error: OSError) -> None:
    # os.walk skips folders it cannot read unless told otherwise, which would drop their files silently.
    raise error


def _get_globless_prefix(pattern: str) -> str:
    prefix = Path()
    for part in Path(pattern).parts:
        if any(character in part for character in _GLOB_CHARACTERS):
            break
        prefix /= part
    return str(prefix)
