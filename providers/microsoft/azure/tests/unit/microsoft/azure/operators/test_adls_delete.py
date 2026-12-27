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

from unittest import mock

import pytest
from azure.core.exceptions import ResourceNotFoundError
from azure.storage.filedatalake import FileSystemClient

from airflow.providers.microsoft.azure.operators.adls import ADLSDeleteOperator

TASK_ID = "test-adls-delete-operator"
FILE_SYSTEM = "myfilesystem"
TEST_PATH = "test"


def not_found(code):
    error = ResourceNotFoundError("missing")
    error.error_code = code
    return error


@pytest.fixture
def file_system():
    with mock.patch(
        "airflow.providers.microsoft.azure.operators.adls.AzureDataLakeStorageV2Hook", autospec=True
    ) as hook:
        fs = mock.create_autospec(FileSystemClient, instance=True)
        hook.return_value.get_file_system.return_value = fs
        fs.hook = hook
        yield fs


class TestAzureDataLakeStorageDeleteOperator:
    def test_removes_a_file_or_empty_folder(self, file_system):
        ADLSDeleteOperator(
            task_id=TASK_ID, file_system_name=FILE_SYSTEM, path=TEST_PATH, azure_data_lake_conn_id="adls"
        ).execute(None)

        file_system.hook.assert_called_once_with(adls_conn_id="adls")
        file_system.hook.return_value.get_file_system.assert_called_once_with(FILE_SYSTEM)
        file_system.get_file_client.assert_called_once_with(TEST_PATH)
        file_system.get_file_client.return_value.delete_file.assert_called_once_with()
        file_system.get_directory_client.assert_not_called()

    def test_removes_a_folder_with_everything_in_it_when_recursive(self, file_system):
        ADLSDeleteOperator(
            task_id=TASK_ID, file_system_name=FILE_SYSTEM, path=TEST_PATH, recursive=True
        ).execute(None)

        file_system.get_directory_client.assert_called_once_with(TEST_PATH)
        file_system.get_directory_client.return_value.delete_directory.assert_called_once_with()
        file_system.get_file_client.assert_not_called()

    @pytest.mark.parametrize("recursive", [False, True])
    def test_missing_path_is_ignored_by_default(self, file_system, recursive):
        file_system.get_file_client.return_value.delete_file.side_effect = not_found("PathNotFound")
        file_system.get_directory_client.return_value.delete_directory.side_effect = not_found("PathNotFound")

        ADLSDeleteOperator(
            task_id=TASK_ID, file_system_name=FILE_SYSTEM, path=TEST_PATH, recursive=recursive
        ).execute(None)

    @pytest.mark.parametrize(
        ("ignore_not_found", "code"),
        [
            pytest.param(False, "PathNotFound", id="missing-path-not-ignored"),
            pytest.param(True, "FilesystemNotFound", id="missing-file-system"),
        ],
    )
    def test_raises_when_not_found_is_not_ignored(self, file_system, ignore_not_found, code):
        file_system.get_file_client.return_value.delete_file.side_effect = not_found(code)

        with pytest.raises(ResourceNotFoundError):
            ADLSDeleteOperator(
                task_id=TASK_ID,
                file_system_name=FILE_SYSTEM,
                path=TEST_PATH,
                ignore_not_found=ignore_not_found,
            ).execute(None)
