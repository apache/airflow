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

import os
from unittest import mock

import pytest

from airflow.providers.common.compat.sdk import AirflowException
from airflow.providers.samba.transfers.gcs_to_samba import GCSToSambaOperator

TASK_ID = "test-gcs-to-samba-operator"
GCP_CONN_ID = "GCP_CONN_ID"
SAMBA_CONN_ID = "SAMBA_CONN_ID"
IMPERSONATION_CHAIN = ["ACCOUNT_1", "ACCOUNT_2", "ACCOUNT_3"]
TEST_BUCKET = "test-bucket"
DESTINATION_SMB = "destination_path"


class TestGoogleCloudStorageToSambaOperator:
    @pytest.mark.parametrize(
        ("source_object", "target_object", "keep_directory_structure"),
        [
            ("folder/test_object.txt", "folder/test_object.txt", True),
            ("folder/subfolder/test_object.txt", "folder/subfolder/test_object.txt", True),
            ("folder/test_object.txt", "test_object.txt", False),
            ("folder/subfolder/test_object.txt", "test_object.txt", False),
        ],
    )
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_copy_single_file(
        self, samba_hook_mock, gcs_hook_mock, source_object, target_object, keep_directory_structure
    ):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=DESTINATION_SMB,
            keep_directory_structure=keep_directory_structure,
            move_object=False,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        operator.execute({})
        gcs_hook_mock.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        samba_hook_mock.assert_called_once_with(samba_conn_id=SAMBA_CONN_ID)
        gcs_hook_mock.return_value.download.assert_called_with(
            bucket_name=TEST_BUCKET, object_name=source_object, filename=mock.ANY
        )
        samba_hook_mock.return_value.push_from_local.assert_called_with(
            os.path.join(DESTINATION_SMB, target_object), mock.ANY, buffer_size=None
        )
        gcs_hook_mock.return_value.delete.assert_not_called()

    @pytest.mark.parametrize(
        ("source_object", "target_object", "keep_directory_structure"),
        [
            ("folder/test_object.txt", "folder/test_object.txt", True),
            ("folder/subfolder/test_object.txt", "folder/subfolder/test_object.txt", True),
            ("folder/test_object.txt", "test_object.txt", False),
            ("folder/subfolder/test_object.txt", "test_object.txt", False),
        ],
    )
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_move_single_file(
        self,
        samba_hook_mock,
        gcs_hook_mock,
        source_object,
        target_object,
        keep_directory_structure,
    ):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=DESTINATION_SMB,
            keep_directory_structure=keep_directory_structure,
            move_object=True,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        operator.execute(None)
        gcs_hook_mock.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        samba_hook_mock.assert_called_once_with(samba_conn_id=SAMBA_CONN_ID)
        gcs_hook_mock.return_value.download.assert_called_with(
            bucket_name=TEST_BUCKET, object_name=source_object, filename=mock.ANY
        )
        samba_hook_mock.return_value.push_from_local.assert_called_with(
            os.path.join(DESTINATION_SMB, target_object), mock.ANY, buffer_size=None
        )
        gcs_hook_mock.return_value.delete.assert_called_once_with(TEST_BUCKET, source_object)

    @pytest.mark.parametrize(
        ("source_object", "target_object", "keep_directory_structure"),
        [
            ("folder/test_object.txt", "folder/test_object.txt", True),
            ("folder/subfolder/test_object.txt", "folder/subfolder/test_object.txt", True),
            ("folder/test_object.txt", "test_object.txt", False),
            ("folder/subfolder/test_object.txt", "test_object.txt", False),
        ],
    )
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_adjust_buffer_size(
        self,
        samba_hook_mock,
        gcs_hook_mock,
        source_object,
        target_object,
        keep_directory_structure,
    ):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=DESTINATION_SMB,
            keep_directory_structure=keep_directory_structure,
            move_object=True,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
            buffer_size=128000,
        )
        operator.execute(None)
        gcs_hook_mock.assert_called_once_with(
            gcp_conn_id=GCP_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )
        samba_hook_mock.assert_called_once_with(samba_conn_id=SAMBA_CONN_ID)
        gcs_hook_mock.return_value.download.assert_called_with(
            bucket_name=TEST_BUCKET, object_name=source_object, filename=mock.ANY
        )
        samba_hook_mock.return_value.push_from_local.assert_called_with(
            os.path.join(DESTINATION_SMB, target_object), mock.ANY, buffer_size=128000
        )
        gcs_hook_mock.return_value.delete.assert_called_once_with(TEST_BUCKET, source_object)

    @pytest.mark.parametrize(
        (
            "source_object",
            "prefix",
            "delimiter",
            "gcs_files_list",
            "target_objects",
            "keep_directory_structure",
        ),
        [
            (
                "folder/test_object*.txt",
                "folder/test_object",
                ".txt",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["test_object/file1.txt", "test_object/file2.txt"],
                False,
            ),
            (
                "folder/test_object/*",
                "folder/test_object/",
                "",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["file1.txt", "file2.txt"],
                False,
            ),
            (
                "folder/test_object*.txt",
                "folder/test_object",
                ".txt",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["folder/test_object/file1.txt", "folder/test_object/file2.txt"],
                True,
            ),
            (
                "folder/test_object/*",
                "folder/test_object/",
                "",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["folder/test_object/file1.txt", "folder/test_object/file2.txt"],
                True,
            ),
        ],
    )
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_copy_with_wildcard(
        self,
        samba_hook_mock,
        gcs_hook_mock,
        source_object,
        prefix,
        delimiter,
        gcs_files_list,
        target_objects,
        keep_directory_structure,
    ):
        gcs_hook_mock.return_value.list.return_value = gcs_files_list
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=DESTINATION_SMB,
            keep_directory_structure=keep_directory_structure,
            move_object=False,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        operator.execute(None)
        gcs_hook_mock.return_value.list.assert_called_with(TEST_BUCKET, delimiter=delimiter, prefix=prefix)
        gcs_hook_mock.return_value.download.assert_has_calls(
            [
                mock.call(bucket_name=TEST_BUCKET, object_name=gcs_file, filename=mock.ANY)
                for gcs_file in gcs_files_list
            ]
        )
        samba_hook_mock.return_value.push_from_local.assert_has_calls(
            [
                mock.call(os.path.join(DESTINATION_SMB, target_object), mock.ANY, buffer_size=None)
                for target_object in target_objects
            ]
        )
        gcs_hook_mock.return_value.delete.assert_not_called()

    @pytest.mark.parametrize(
        (
            "source_object",
            "prefix",
            "delimiter",
            "gcs_files_list",
            "target_objects",
            "keep_directory_structure",
        ),
        [
            (
                "folder/test_object*.txt",
                "folder/test_object",
                ".txt",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["test_object/file1.txt", "test_object/file2.txt"],
                False,
            ),
            (
                "folder/test_object/*",
                "folder/test_object/",
                "",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["file1.txt", "file2.txt"],
                False,
            ),
            (
                "folder/test_object*.txt",
                "folder/test_object",
                ".txt",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["folder/test_object/file1.txt", "folder/test_object/file2.txt"],
                True,
            ),
            (
                "folder/test_object/*",
                "folder/test_object/",
                "",
                [
                    "folder/test_object/file1.txt",
                    "folder/test_object/file2.txt",
                ],
                ["folder/test_object/file1.txt", "folder/test_object/file2.txt"],
                True,
            ),
        ],
    )
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_move_with_wildcard(
        self,
        samba_hook_mock,
        gcs_hook_mock,
        source_object,
        prefix,
        delimiter,
        gcs_files_list,
        target_objects,
        keep_directory_structure,
    ):
        gcs_hook_mock.return_value.list.return_value = gcs_files_list
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=DESTINATION_SMB,
            keep_directory_structure=keep_directory_structure,
            move_object=True,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        operator.execute(None)
        gcs_hook_mock.return_value.list.assert_called_with(TEST_BUCKET, delimiter=delimiter, prefix=prefix)
        gcs_hook_mock.return_value.download.assert_has_calls(
            [
                mock.call(bucket_name=TEST_BUCKET, object_name=gcs_file, filename=mock.ANY)
                for gcs_file in gcs_files_list
            ]
        )
        samba_hook_mock.return_value.push_from_local.assert_has_calls(
            [
                mock.call(os.path.join(DESTINATION_SMB, target_object), mock.ANY, buffer_size=None)
                for target_object in target_objects
            ]
        )
        gcs_hook_mock.return_value.delete.assert_has_calls(
            [mock.call(TEST_BUCKET, gcs_file) for gcs_file in gcs_files_list]
        )

    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_more_than_one_wildcard_exception(self, samba_hook_mock, gcs_hook_mock):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object="csv/*/test_*.csv",
            destination_path=DESTINATION_SMB,
            move_object=False,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        with pytest.raises(AirflowException):
            operator.execute(None)

    @pytest.mark.parametrize(
        "source_object",
        [
            "../../victim_area/payload",
            "../escape",
            "subdir/../../escape",
            "..\\..\\victim_area\\payload",
            "..\\escape",
            "subdir\\..\\..\\escape",
            "subdir/x\\..\\..\\..\\escape",
        ],
    )
    def test_resolve_destination_path_rejects_traversal(self, source_object):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=DESTINATION_SMB,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        with pytest.raises(ValueError, match="outside the configured"):
            operator._resolve_destination_path(source_object)

    def test_resolve_destination_path_allows_contained_object(self):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object="dir/file.txt",
            destination_path=DESTINATION_SMB,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        resolved = operator._resolve_destination_path("dir/file.txt")
        assert resolved == os.path.join(DESTINATION_SMB, "dir/file.txt")

    @pytest.mark.parametrize("keep_directory_structure", [True, False])
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_wildcard_rejects_backslash_parent_segments(
        self, samba_hook_mock, gcs_hook_mock, keep_directory_structure
    ):
        gcs_hook_mock.return_value.list.return_value = ["in/x\\..\\..\\..\\..\\other\\payload"]
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object="in/*",
            destination_path=DESTINATION_SMB,
            keep_directory_structure=keep_directory_structure,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        with pytest.raises(ValueError, match="outside the configured"):
            operator.execute(None)
        samba_hook_mock.return_value.makedirs.assert_not_called()
        samba_hook_mock.return_value.push_from_local.assert_not_called()

    @pytest.mark.parametrize(
        ("destination_path", "source_object"),
        [
            ("media/incoming", "dir\\file.txt"),
            ("media\\incoming", "dir/file.txt"),
            ("media\\incoming", "dir\\x\\..\\file.txt"),
        ],
    )
    def test_resolve_destination_path_allows_contained_backslash_paths(self, destination_path, source_object):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=destination_path,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        assert operator._resolve_destination_path(source_object) == "media/incoming/dir/file.txt"

    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_wildcard_with_backslash_in_prefix_flattens_relative_to_prefix(
        self, samba_hook_mock, gcs_hook_mock
    ):
        gcs_hook_mock.return_value.list.return_value = ["folder\\sub/file.txt"]
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object="folder\\sub/*",
            destination_path=DESTINATION_SMB,
            keep_directory_structure=False,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        operator.execute(None)
        gcs_hook_mock.return_value.list.assert_called_once_with(
            TEST_BUCKET, prefix="folder\\sub/", delimiter=""
        )
        samba_hook_mock.return_value.push_from_local.assert_called_once_with(
            os.path.join(DESTINATION_SMB, "file.txt"), mock.ANY, buffer_size=mock.ANY
        )

    @pytest.mark.parametrize("destination_path", ["/", "\\"])
    @pytest.mark.parametrize(
        ("source_object", "expected"),
        [
            ("file.txt", "/file.txt"),
            ("dir/file.txt", "/dir/file.txt"),
            ("dir\\file.txt", "/dir/file.txt"),
        ],
    )
    def test_resolve_destination_path_allows_share_root(self, destination_path, source_object, expected):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path=destination_path,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        assert operator._resolve_destination_path(source_object) == expected

    @pytest.mark.parametrize("source_object", ["/etc/file.txt", "\\etc\\file.txt"])
    def test_resolve_destination_path_rejects_absolute_object_with_relative_destination(self, source_object):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object=source_object,
            destination_path="media/incoming",
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        with pytest.raises(ValueError, match="outside the configured"):
            operator._resolve_destination_path(source_object)

    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.GCSHook", autospec=True)
    @mock.patch("airflow.providers.samba.transfers.gcs_to_samba.SambaHook", autospec=True)
    def test_execute_wildcard_with_backslash_before_wildcard_keeps_nested_paths(
        self, samba_hook_mock, gcs_hook_mock
    ):
        gcs_hook_mock.return_value.list.return_value = [
            "folder\\sub\\a\\file.txt",
            "folder\\sub\\b\\file.txt",
        ]
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object="folder\\sub\\*",
            destination_path=DESTINATION_SMB,
            keep_directory_structure=False,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        operator.execute(None)
        # The GCS listing still uses the prefix as given.
        gcs_hook_mock.return_value.list.assert_called_once_with(
            TEST_BUCKET, prefix="folder\\sub\\", delimiter=""
        )
        pushed = [c.args[0] for c in samba_hook_mock.return_value.push_from_local.call_args_list]
        assert pushed == [
            os.path.join(DESTINATION_SMB, "a/file.txt"),
            os.path.join(DESTINATION_SMB, "b/file.txt"),
        ]

    @pytest.mark.parametrize("destination_path", ["//incoming", "\\\\incoming", "///incoming"])
    def test_resolve_destination_path_collapses_leading_separators(self, destination_path):
        operator = GCSToSambaOperator(
            task_id=TASK_ID,
            source_bucket=TEST_BUCKET,
            source_object="dir/file.txt",
            destination_path=destination_path,
            gcp_conn_id=GCP_CONN_ID,
            samba_conn_id=SAMBA_CONN_ID,
        )
        assert operator._resolve_destination_path("dir/file.txt") == "/incoming/dir/file.txt"
        with pytest.raises(ValueError, match="outside the configured"):
            operator._resolve_destination_path("../escape")
