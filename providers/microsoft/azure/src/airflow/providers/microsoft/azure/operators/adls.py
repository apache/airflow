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

from collections.abc import Iterable, Sequence
from typing import IO, TYPE_CHECKING, Any, AnyStr

from azure.core.exceptions import ResourceNotFoundError

from airflow.providers.common.compat.sdk import BaseOperator
from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeStorageV2Hook

if TYPE_CHECKING:
    from airflow.sdk import Context

DEFAULT_AZURE_DATA_LAKE_CONN_ID = "azure_data_lake_default"


class ADLSCreateObjectOperator(BaseOperator):
    """
    Creates a new object from passed data to Azure Data Lake on specified file.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:ADLSCreateObjectOperator`

    :param file_system_name: Name of the file system or instance of FileSystemProperties.
    :param file_name: Name of the file which needs to be created in the file system.
    :param data: The data that will be uploaded.
    :param length: Size of the data in bytes (optional).
    :param replace: Whether to forcibly overwrite existing files/directories.
            If False and remote path is a directory, will quit regardless if any files
            would be overwritten or not. If True, only matching filenames are actually
            overwritten.
    :param azure_data_lake_conn_id: Reference to the :ref:`Azure Data Lake connection<howto/connection:azure_data_lake>`.
    """

    template_fields: Sequence[str] = ("file_system_name", "file_name", "data", "azure_data_lake_conn_id")
    ui_color = "#e4f0e8"

    def __init__(
        self,
        *,
        file_system_name: str,
        file_name: str,
        data: bytes | str | Iterable[AnyStr] | IO[AnyStr],
        length: int | None = None,
        replace: bool = False,
        azure_data_lake_conn_id: str = DEFAULT_AZURE_DATA_LAKE_CONN_ID,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)

        self.file_system_name = file_system_name
        self.file_name = file_name
        self.replace = replace
        self.data = data  # type: ignore[var-annotated]
        self.length = length
        self.azure_data_lake_conn_id = azure_data_lake_conn_id

    def execute(self, context: Context) -> dict[str, Any]:
        self.log.debug("Uploading %s to %s", self.data, self.file_name)
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.azure_data_lake_conn_id)
        return hook.create_file(file_system_name=self.file_system_name, file_name=self.file_name).upload_data(
            data=self.data, length=self.length, overwrite=self.replace
        )


class ADLSDeleteOperator(BaseOperator):
    """
    Delete files in the specified path.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:ADLSDeleteOperator`

    :param file_system_name: Name of the file system (container) in ADLS Gen2.
    :param path: A directory or file to remove
    :param recursive: Whether to remove a directory with everything in it. If False, only a file or an
        empty directory is removed.
    :param ignore_not_found: Whether to ignore a path that does not exist. A file system that does not
        exist always raises.
    :param azure_data_lake_conn_id: Reference to the :ref:`ADLS Gen2 connection <howto/connection:adls>`.
    """

    template_fields: Sequence[str] = (
        "file_system_name",
        "path",
        "azure_data_lake_conn_id",
    )
    ui_color = "#901dd2"

    def __init__(
        self,
        *,
        file_system_name: str,
        path: str,
        recursive: bool = False,
        ignore_not_found: bool = True,
        azure_data_lake_conn_id: str = DEFAULT_AZURE_DATA_LAKE_CONN_ID,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.file_system_name = file_system_name
        self.path = path
        self.recursive = recursive
        self.ignore_not_found = ignore_not_found
        self.azure_data_lake_conn_id = azure_data_lake_conn_id

    def execute(self, context: Context) -> None:
        file_system = AzureDataLakeStorageV2Hook(adls_conn_id=self.azure_data_lake_conn_id).get_file_system(
            self.file_system_name
        )
        try:
            if self.recursive:
                file_system.get_directory_client(self.path).delete_directory()
            else:
                file_system.get_file_client(self.path).delete_file()
        except ResourceNotFoundError as e:
            # The same exception covers a missing file system, which would hide a wrong file_system_name.
            if not self.ignore_not_found or getattr(e, "error_code", None) != "PathNotFound":
                raise
            self.log.info("%s not found in file system %s", self.path, self.file_system_name)


class ADLSListOperator(BaseOperator):
    """
    List all files from the specified path.

    This operator returns a python list with the names of files which can be used by
     `xcom` in the downstream tasks.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:ADLSListOperator`

    :param file_system_name: Name of the file system (container) in ADLS Gen2.
    :param path: The directory path within the file system to list files from (templated).
    :param azure_data_lake_conn_id: Reference to the :ref:`Azure Data Lake connection<howto/connection:azure_data_lake>`.
    """

    template_fields: Sequence[str] = (
        "path",
        "azure_data_lake_conn_id",
    )
    ui_color = "#901dd2"

    def __init__(
        self,
        *,
        file_system_name: str,
        path: str,
        azure_data_lake_conn_id: str = DEFAULT_AZURE_DATA_LAKE_CONN_ID,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.file_system_name = file_system_name
        self.path = path
        self.azure_data_lake_conn_id = azure_data_lake_conn_id

    def execute(self, context: Context) -> list:
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.azure_data_lake_conn_id)
        self.log.info(
            "Getting list of ADLS files in file system %s, path: %s", self.file_system_name, self.path
        )
        return hook.list_files_directory(
            file_system_name=self.file_system_name,
            directory_name=self.path,
        )
