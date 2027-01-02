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

from airflow.providers.google.suite.hooks.drive import GoogleDriveHook, _escape_drive_query_value

from unit.google.cloud.utils.base_gcp_mock import GCP_CONNECTION_WITH_PROJECT_ID

try:
    import importlib.util

    if not importlib.util.find_spec("airflow.sdk.bases.hook"):
        raise ImportError

    BASEHOOK_PATCH_PATH = "airflow.sdk.bases.hook.BaseHook"
except ImportError:
    BASEHOOK_PATCH_PATH = "airflow.hooks.base.BaseHook"


@pytest.mark.db_test
class TestGoogleDriveHook:
    def setup_method(self):
        self.patcher_get_connection = mock.patch(
            f"{BASEHOOK_PATCH_PATH}.get_connection", return_value=GCP_CONNECTION_WITH_PROJECT_ID
        )
        self.patcher_get_connection.start()
        self.gdrive_hook = GoogleDriveHook(gcp_conn_id="test")

    def teardown_method(self) -> None:
        self.patcher_get_connection.stop()

    @mock.patch("airflow.providers.google.common.hooks.base_google.GoogleBaseHook.get_client_options")
    @mock.patch(
        "airflow.providers.google.common.hooks.base_google.GoogleBaseHook._authorize",
        return_value="AUTHORIZE",
    )
    @mock.patch("airflow.providers.google.suite.hooks.drive.build")
    def test_get_conn(self, mock_discovery_build, mock_authorize, mock_get_client_options):
        self.gdrive_hook.get_conn()
        mock_discovery_build.assert_called_once_with(
            "drive",
            "v3",
            cache_discovery=False,
            http="AUTHORIZE",
            client_options=mock_get_client_options.return_value,
        )

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_ensure_folders_exists_when_no_folder_exists(self, mock_get_conn):
        mock_get_conn.return_value.files.return_value.list.return_value.execute.return_value = {"files": []}
        mock_get_conn.return_value.files.return_value.create.return_value.execute.side_effect = [
            {"id": "ID_1"},
            {"id": "ID_2"},
            {"id": "ID_3"},
            {"id": "ID_4"},
        ]

        result_value = self.gdrive_hook._ensure_folders_exists(path="AAA/BBB/CCC/DDD", folder_id="root")

        mock_get_conn.assert_has_calls(
            [
                mock.call()
                .files()
                .list(
                    fields="files(id, name)",
                    includeItemsFromAllDrives=True,
                    q=(
                        "trashed=false and mimeType='application/vnd.google-apps.folder' "
                        "and name='AAA' and 'root' in parents"
                    ),
                    spaces="drive",
                    supportsAllDrives=True,
                ),
                mock.call()
                .files()
                .create(
                    body={
                        "name": "AAA",
                        "mimeType": "application/vnd.google-apps.folder",
                        "parents": ["root"],
                    },
                    fields="id",
                    supportsAllDrives=True,
                ),
                mock.call()
                .files()
                .create(
                    body={
                        "name": "BBB",
                        "mimeType": "application/vnd.google-apps.folder",
                        "parents": ["ID_1"],
                    },
                    fields="id",
                    supportsAllDrives=True,
                ),
                mock.call()
                .files()
                .create(
                    body={
                        "name": "CCC",
                        "mimeType": "application/vnd.google-apps.folder",
                        "parents": ["ID_2"],
                    },
                    fields="id",
                    supportsAllDrives=True,
                ),
                mock.call()
                .files()
                .create(
                    body={
                        "name": "DDD",
                        "mimeType": "application/vnd.google-apps.folder",
                        "parents": ["ID_3"],
                    },
                    fields="id",
                    supportsAllDrives=True,
                ),
            ],
            any_order=True,
        )

        assert result_value == "ID_4"

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_ensure_folders_exists_when_some_folders_exists(self, mock_get_conn):
        mock_get_conn.return_value.files.return_value.list.return_value.execute.side_effect = [
            {"files": [{"id": "ID_1"}]},
            {"files": [{"id": "ID_2"}]},
            {"files": []},
        ]
        mock_get_conn.return_value.files.return_value.create.return_value.execute.side_effect = [
            {"id": "ID_3"},
            {"id": "ID_4"},
        ]

        result_value = self.gdrive_hook._ensure_folders_exists(path="AAA/BBB/CCC/DDD", folder_id="root")

        mock_get_conn.assert_has_calls(
            [
                *[
                    mock.call()
                    .files()
                    .list(
                        fields="files(id, name)",
                        includeItemsFromAllDrives=True,
                        q=(
                            "trashed=false and mimeType='application/vnd.google-apps.folder' "
                            f"and name='{d}' and '{key}' in parents"
                        ),
                        spaces="drive",
                        supportsAllDrives=True,
                    )
                    for d, key in [("AAA", "root"), ("BBB", "ID_1"), ("CCC", "ID_2")]
                ],
                mock.call()
                .files()
                .create(
                    body={
                        "name": "CCC",
                        "mimeType": "application/vnd.google-apps.folder",
                        "parents": ["ID_2"],
                    },
                    fields="id",
                    supportsAllDrives=True,
                ),
                mock.call()
                .files()
                .create(
                    body={
                        "name": "DDD",
                        "mimeType": "application/vnd.google-apps.folder",
                        "parents": ["ID_3"],
                    },
                    fields="id",
                    supportsAllDrives=True,
                ),
            ],
            any_order=True,
        )

        assert result_value == "ID_4"

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_ensure_folders_exists_when_all_folders_exists(self, mock_get_conn):
        mock_get_conn.return_value.files.return_value.list.return_value.execute.side_effect = [
            {"files": [{"id": "ID_1"}]},
            {"files": [{"id": "ID_2"}]},
            {"files": [{"id": "ID_3"}]},
            {"files": [{"id": "ID_4"}]},
        ]

        result_value = self.gdrive_hook._ensure_folders_exists(path="AAA/BBB/CCC/DDD", folder_id="root")

        mock_get_conn.assert_has_calls(
            [
                *[
                    mock.call()
                    .files()
                    .list(
                        fields="files(id, name)",
                        includeItemsFromAllDrives=True,
                        q=(
                            "trashed=false and mimeType='application/vnd.google-apps.folder' "
                            f"and name='{d}' and '{key}' in parents"
                        ),
                        spaces="drive",
                        supportsAllDrives=True,
                    )
                    for d, key in [("AAA", "root"), ("BBB", "ID_1"), ("CCC", "ID_2"), ("DDD", "ID_3")]
                ],
            ],
            any_order=True,
        )

        mock_get_conn.return_value.files.return_value.create.assert_not_called()
        assert result_value == "ID_4"

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_file_id")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_exists_when_file_exists(self, mock_get_conn, mock_method):
        folder_id = "abxy1z"
        drive_id = "abc123"
        file_name = "abc123.csv"

        result_value = self.gdrive_hook.exists(folder_id=folder_id, file_name=file_name, drive_id=drive_id)
        mock_method.assert_called_once_with(
            folder_id=folder_id, file_name=file_name, drive_id=drive_id, include_trashed=True
        )
        assert result_value

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_file_id")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_exists_when_file_not_exists(self, mock_get_conn, mock_method):
        folder_id = "abxy1z"
        drive_id = "abc123"
        file_name = "abc123.csv"

        self.gdrive_hook.exists(folder_id=folder_id, file_name=file_name, drive_id=drive_id)
        mock_method.assert_called_once_with(
            folder_id=folder_id, file_name=file_name, drive_id=drive_id, include_trashed=True
        )

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_file_id")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_exists_when_trashed_is_false(self, mock_get_conn, mock_method):
        folder_id = "abxy1z"
        drive_id = "abc123"
        file_name = "abc123.csv"
        include_trashed = False

        self.gdrive_hook.exists(
            folder_id=folder_id, file_name=file_name, drive_id=drive_id, include_trashed=include_trashed
        )
        mock_method.assert_called_once_with(
            folder_id=folder_id, file_name=file_name, drive_id=drive_id, include_trashed=False
        )

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_media_request(self, mock_get_conn):
        file_id = "1eC-Ahi4t57pHcLbW3C_xHB3-YrTQLQBa"

        self.gdrive_hook.get_media_request(file_id)
        mock_get_conn.return_value.files.return_value.get_media.assert_called_once_with(
            fileId=file_id, supportsAllDrives=True
        )

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_file_id_when_one_file_exists(self, mock_get_conn):
        folder_id = "abxy1z"
        drive_id = "abc123"
        file_name = "abc123.csv"

        mock_get_conn.return_value.files.return_value.list.return_value.execute.side_effect = [
            {"files": [{"id": "ID_1", "mimeType": "text/plain"}]}
        ]

        result_value = self.gdrive_hook.get_file_id(folder_id, file_name, drive_id)
        mock_get_conn.return_value.files.return_value.list.assert_called_once_with(
            q=f"name = '{file_name}' and '{folder_id}' in parents",
            spaces="drive",
            fields="files(id, mimeType)",
            orderBy="modifiedTime desc",
            driveId=drive_id,
            includeItemsFromAllDrives=True,
            supportsAllDrives=True,
            corpora="drive",
        )
        assert result_value == {"id": "ID_1", "mime_type": "text/plain"}

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_resolve_file_path_when_file_in_root_directory(self, mock_get_conn):
        mock_get_conn.return_value.files.return_value.get.return_value.execute.side_effect = [
            {"id": "ID_1", "name": "file.csv", "parents": ["ID_2"]},
            {"id": "ID_2", "name": "root"},
        ]

        result_value = self.gdrive_hook._resolve_file_path(file_id="ID_1")
        assert result_value == "root/file.csv"

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_resolve_file_path_when_file_nested_in_2_directories(self, mock_get_conn):
        mock_get_conn.return_value.files.return_value.get.return_value.execute.side_effect = [
            {"id": "ID_1", "name": "file.csv", "parents": ["ID_2"]},
            {"id": "ID_2", "name": "folder_A", "parents": ["ID_3"]},
            {"id": "ID_3", "name": "root"},
        ]

        result_value = self.gdrive_hook._resolve_file_path(file_id="ID_1")
        assert result_value == "root/folder_A/file.csv"

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_file_id_when_multiple_files_exists(self, mock_get_conn):
        folder_id = "abxy1z"
        drive_id = "abc123"
        file_name = "abc123.csv"

        mock_get_conn.return_value.files.return_value.list.return_value.execute.side_effect = [
            {"files": [{"id": "ID_1", "mimeType": "text/plain"}, {"id": "ID_2", "mimeType": "text/plain"}]}
        ]

        result_value = self.gdrive_hook.get_file_id(folder_id, file_name, drive_id)
        mock_get_conn.return_value.files.return_value.list.assert_called_once_with(
            q=f"name = '{file_name}' and '{folder_id}' in parents",
            spaces="drive",
            fields="files(id, mimeType)",
            orderBy="modifiedTime desc",
            driveId=drive_id,
            includeItemsFromAllDrives=True,
            supportsAllDrives=True,
            corpora="drive",
        )
        assert result_value == {"id": "ID_1", "mime_type": "text/plain"}

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_file_id_when_no_file_exists(self, mock_get_conn):
        folder_id = "abxy1z"
        drive_id = "abc123"
        file_name = "abc123.csv"

        mock_get_conn.return_value.files.return_value.list.return_value.execute.side_effect = [{"files": []}]

        result_value = self.gdrive_hook.get_file_id(folder_id, file_name, drive_id)
        mock_get_conn.return_value.files.return_value.list.assert_called_once_with(
            q=f"name = '{file_name}' and '{folder_id}' in parents",
            spaces="drive",
            fields="files(id, mimeType)",
            orderBy="modifiedTime desc",
            driveId=drive_id,
            includeItemsFromAllDrives=True,
            supportsAllDrives=True,
            corpora="drive",
        )
        assert result_value == {}

    @pytest.mark.parametrize(
        ("include_trashed", "expected_query"),
        [
            (True, "name = 'abc123.csv' and 'abxy1z' in parents"),
            (False, "name = 'abc123.csv' and 'abxy1z' in parents and trashed=false"),
        ],
    )
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_file_id_uses_collection_membership_parents_query(
        self, mock_get_conn, include_trashed, expected_query
    ):
        folder_id = "abxy1z"
        drive_id = "abc123"
        file_name = "abc123.csv"
        mock_get_conn.return_value.files.return_value.list.return_value.execute.return_value = {"files": []}

        self.gdrive_hook.get_file_id(folder_id, file_name, drive_id, include_trashed=include_trashed)

        mock_get_conn.return_value.files.return_value.list.assert_called_once_with(
            q=expected_query,
            spaces="drive",
            fields="files(id, mimeType)",
            orderBy="modifiedTime desc",
            driveId=drive_id,
            includeItemsFromAllDrives=True,
            supportsAllDrives=True,
            corpora="drive",
        )

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_file_id_query_without_drive_id(self, mock_get_conn):
        folder_id = "abxy1z"
        file_name = "abc123.csv"
        mock_get_conn.return_value.files.return_value.list.return_value.execute.return_value = {"files": []}

        self.gdrive_hook.get_file_id(folder_id, file_name)

        mock_get_conn.return_value.files.return_value.list.assert_called_once_with(
            q=f"name = '{file_name}' and '{folder_id}' in parents",
            spaces="drive",
            fields="files(id, mimeType)",
            orderBy="modifiedTime desc",
        )

    @mock.patch("airflow.providers.google.suite.hooks.drive.MediaFileUpload")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook._ensure_folders_exists")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook._resolve_file_path")
    def test_upload_file_to_root_directory(
        self, mock_resolve_file_path, mock_ensure_folders_exists, mock_get_conn, mock_media_file_upload
    ):
        mock_get_conn.return_value.files.return_value.create.return_value.execute.return_value = {
            "id": "FILE_ID"
        }

        return_value = self.gdrive_hook.upload_file("local_path", "remote_path")

        mock_ensure_folders_exists.assert_not_called()
        mock_resolve_file_path.assert_not_called()
        mock_get_conn.assert_has_calls(
            [
                mock.call()
                .files()
                .create(
                    body={"name": "remote_path", "parents": ["root"]},
                    fields="id",
                    media_body=mock_media_file_upload.return_value,
                    supportsAllDrives=True,
                )
            ]
        )
        assert return_value == "FILE_ID"

    @mock.patch("airflow.providers.google.suite.hooks.drive.MediaFileUpload")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    @mock.patch(
        "airflow.providers.google.suite.hooks.drive.GoogleDriveHook._ensure_folders_exists",
        return_value="PARENT_ID",
    )
    def test_upload_file_to_subdirectory(
        self, mock_ensure_folders_exists, mock_get_conn, mock_media_file_upload
    ):
        mock_get_conn.return_value.files.return_value.create.return_value.execute.return_value = {
            "id": "FILE_ID"
        }

        return_value = self.gdrive_hook.upload_file("local_path", "AA/BB/CC/remote_path")

        mock_ensure_folders_exists.assert_called_once_with(path="AA/BB/CC", folder_id="root")
        mock_get_conn.assert_has_calls(
            [
                mock.call()
                .files()
                .create(
                    body={"name": "remote_path", "parents": ["PARENT_ID"]},
                    fields="id",
                    media_body=mock_media_file_upload.return_value,
                    supportsAllDrives=True,
                )
            ]
        )
        assert return_value == "FILE_ID"

    @mock.patch("airflow.providers.google.suite.hooks.drive.MediaFileUpload", autospec=True)
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn", autospec=True)
    @mock.patch(
        "airflow.providers.google.suite.hooks.drive.GoogleDriveHook._ensure_folders_exists",
        autospec=True,
        side_effect=["ID_A", "ID_B", "ID_A_SHARED"],
    )
    def test_upload_file_looks_up_each_folder_once(
        self, mock_ensure_folders_exists, mock_get_conn, mock_media_file_upload
    ):
        for remote_location, folder_id in [
            ("A/one", "root"),
            ("A/two", "root"),
            ("B/one", "root"),
            ("A/one", "SHARED"),
            ("A/three", "root"),
        ]:
            self.gdrive_hook.upload_file("local_path", remote_location, folder_id=folder_id)

        assert mock_ensure_folders_exists.call_args_list == [
            mock.call(self.gdrive_hook, path="A", folder_id="root"),
            mock.call(self.gdrive_hook, path="B", folder_id="root"),
            mock.call(self.gdrive_hook, path="A", folder_id="SHARED"),
        ]
        create = mock_get_conn.return_value.files.return_value.create
        assert [call.kwargs["body"]["parents"] for call in create.call_args_list] == [
            ["ID_A"],
            ["ID_A"],
            ["ID_B"],
            ["ID_A_SHARED"],
            ["ID_A"],
        ]

    @mock.patch("airflow.providers.google.suite.hooks.drive.MediaFileUpload")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook._ensure_folders_exists")
    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook._resolve_file_path")
    def test_upload_file_into_folder_id(
        self, mock_resolve_file_path, mock_ensure_folders_exists, mock_get_conn, mock_media_file_upload
    ):
        file_id = "FILE_ID"
        folder_id = "FOLDER_ID"
        mock_get_conn.return_value.files.return_value.create.return_value.execute.return_value = {
            "id": file_id
        }
        mock_resolve_file_path.return_value = "Shared_Folder_A/Folder_B"  # path for FOLDER_ID

        return_value = self.gdrive_hook.upload_file("/tmp/file.csv", "/file.csv", folder_id=folder_id)

        mock_ensure_folders_exists.assert_not_called()
        mock_get_conn.assert_has_calls(
            [
                mock.call()
                .files()
                .create(
                    body={"name": "file.csv", "parents": [folder_id]},
                    fields="id",
                    media_body=mock_media_file_upload.return_value,
                    supportsAllDrives=True,
                )
            ]
        )
        assert return_value == file_id

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_create_file(self, mock_get_conn):
        file_metadata = {
            "name": "Test File",
            "mimeType": "application/vnd.google-apps.spreadsheet",
            "parents": ["shared_drive_123"],
        }

        mock_execute = mock_get_conn.return_value.files.return_value.create.return_value.execute
        mock_execute.return_value = {"id": "NEW_FILE_ID", "webViewLink": "https://example.com/view"}

        result = self.gdrive_hook.create_file(file_metadata=file_metadata)

        mock_get_conn.return_value.files.return_value.create.assert_called_once_with(
            body=file_metadata, fields="id, webViewLink", supportsAllDrives=True
        )
        mock_execute.assert_called_once()
        assert result == {"id": "NEW_FILE_ID", "webViewLink": "https://example.com/view"}


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("plain.csv", "plain.csv"),
        ("o'brien.csv", "o\\'brien.csv"),
        ("back\\slash", "back\\\\slash"),
        ("x' or name!='", "x\\' or name!=\\'"),
    ],
)
def test_escape_drive_query_value(raw, expected):
    """Quotes and backslashes are escaped; backslashes first so the quote-escape is not doubled."""
    assert _escape_drive_query_value(raw) == expected


@pytest.mark.db_test
class TestDriveQueryQuoting:
    """Names containing quotes are carried through the ``q=`` expression intact.

    Names routinely come from a bucket listing rather than being written by hand, so a
    quote in one is ordinary input and must not change how the expression parses.
    """

    def setup_method(self):
        self.patcher_get_connection = mock.patch(
            f"{BASEHOOK_PATCH_PATH}.get_connection", return_value=GCP_CONNECTION_WITH_PROJECT_ID
        )
        self.patcher_get_connection.start()
        self.gdrive_hook = GoogleDriveHook(gcp_conn_id="test")

    def teardown_method(self) -> None:
        self.patcher_get_connection.stop()

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_file_id_escapes_quote_in_file_name(self, mock_get_conn):
        mock_list = mock_get_conn.return_value.files.return_value.list
        mock_list.return_value.execute.side_effect = [{"files": []}]

        self.gdrive_hook.get_file_id("folder1", "evil' or name!='")

        query = mock_list.call_args.kwargs["q"]
        assert query == r"name = 'evil\' or name!=\'' and 'folder1' in parents"

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_get_file_id_escapes_quote_in_folder_id(self, mock_get_conn):
        mock_list = mock_get_conn.return_value.files.return_value.list
        mock_list.return_value.execute.side_effect = [{"files": []}]

        self.gdrive_hook.get_file_id("evil' or name!='", "file1")

        query = mock_list.call_args.kwargs["q"]
        assert query == r"name = 'file1' and 'evil\' or name!=\'' in parents"

    @mock.patch("airflow.providers.google.suite.hooks.drive.GoogleDriveHook.get_conn")
    def test_ensure_folders_exists_escapes_quote_in_folder_name(self, mock_get_conn):
        mock_list = mock_get_conn.return_value.files.return_value.list
        mock_list.return_value.execute.side_effect = [
            {"files": [{"id": "ID_1", "name": "x"}]},
        ]

        self.gdrive_hook._ensure_folders_exists("evil' or name!='", "root")

        query = mock_list.call_args.kwargs["q"]
        assert query == (
            "trashed=false and mimeType='application/vnd.google-apps.folder' "
            r"and name='evil\' or name!=\'' and 'root' in parents"
        )
