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

import ftplib
from unittest import mock
from unittest.mock import ANY, MagicMock, patch

import pytest

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.transfers.ftp_to_s3 import FTPToS3Operator
from airflow.providers.ftp.hooks.ftp import FTPHook

TASK_ID = "test_ftp_to_s3"
BUCKET = "test-s3-bucket"
S3_KEY = "test/test_1_file.csv"
FTP_PATH = "/tmp/remote_path.txt"
AWS_CONN_ID = "aws_default"
FTP_CONN_ID = "ftp_default"
S3_KEY_MULTIPLE = "test/"
FTP_PATH_MULTIPLE = "/tmp/"


class TestFTPToS3Operator:
    def assert_execute(
        self, mock_local_tmp_file, mock_s3_hook_load_file, mock_ftp_hook_retrieve_file, ftp_file, s3_file
    ):
        mock_local_tmp_file_value = mock_local_tmp_file.return_value.__enter__.return_value
        mock_ftp_hook_retrieve_file.assert_called_once_with(
            ANY, local_full_path_or_buffer=mock_local_tmp_file_value.name, remote_full_path=ftp_file
        )

        mock_s3_hook_load_file.assert_called_once_with(
            ANY,
            filename=mock_local_tmp_file_value.name,
            key=s3_file,
            bucket_name=BUCKET,
            acl_policy=None,
            encrypt=False,
            gzip=False,
            replace=False,
        )

    @mock.patch("airflow.providers.ftp.hooks.ftp.FTPHook.retrieve_file", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.ftp_to_s3.NamedTemporaryFile", autospec=True)
    def test_execute(self, mock_local_tmp_file, mock_s3_hook_load_file, mock_ftp_hook_retrieve_file):
        operator = FTPToS3Operator(task_id=TASK_ID, s3_bucket=BUCKET, s3_key=S3_KEY, ftp_path=FTP_PATH)
        operator.execute(None)

        self.assert_execute(
            mock_local_tmp_file,
            mock_s3_hook_load_file,
            mock_ftp_hook_retrieve_file,
            ftp_file=operator.ftp_path,
            s3_file=operator.s3_key,
        )

    @mock.patch("airflow.providers.ftp.hooks.ftp.FTPHook.retrieve_file", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.ftp_to_s3.NamedTemporaryFile", autospec=True)
    def test_execute_multiple_files_different_names(
        self, mock_local_tmp_file, mock_s3_hook_load_file, mock_ftp_hook_retrieve_file
    ):
        operator = FTPToS3Operator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key=S3_KEY_MULTIPLE,
            ftp_path=FTP_PATH_MULTIPLE,
            ftp_filenames=["test1.txt"],
            s3_filenames=["test1_s3.txt"],
        )
        operator.execute(None)

        self.assert_execute(
            mock_local_tmp_file,
            mock_s3_hook_load_file,
            mock_ftp_hook_retrieve_file,
            ftp_file=operator.ftp_path + operator.ftp_filenames[0],
            s3_file=operator.s3_key + operator.s3_filenames[0],
        )

    @mock.patch("airflow.providers.ftp.hooks.ftp.FTPHook.retrieve_file", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.load_file", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.ftp_to_s3.NamedTemporaryFile", autospec=True)
    def test_execute_multiple_files_same_names(
        self, mock_local_tmp_file, mock_s3_hook_load_file, mock_ftp_hook_retrieve_file
    ):
        operator = FTPToS3Operator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key=S3_KEY_MULTIPLE,
            ftp_path=FTP_PATH_MULTIPLE,
            ftp_filenames=["test1.txt"],
        )
        operator.execute(None)

        self.assert_execute(
            mock_local_tmp_file,
            mock_s3_hook_load_file,
            mock_ftp_hook_retrieve_file,
            ftp_file=operator.ftp_path + operator.ftp_filenames[0],
            s3_file=operator.s3_key + operator.ftp_filenames[0],
        )

    @mock.patch.object(FTPToS3Operator, "_FTPToS3Operator__upload_to_s3_from_ftp", autospec=True)
    @mock.patch(
        "airflow.providers.ftp.hooks.ftp.FTPHook.list_directory",
        return_value=["pre_one.txt", "xpre_two.txt", "pre_again_pre_.txt"],
        autospec=True,
    )
    def test_execute_multiple_files_prefix(
        self,
        mock_ftp_hook_list_directory,
        mock_upload_to_s3,
    ):
        operator = FTPToS3Operator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key=S3_KEY_MULTIPLE,
            ftp_path=FTP_PATH_MULTIPLE,
            ftp_filenames="pre_",
            s3_filenames="new_",
        )
        with mock.patch.object(operator.log, "warning", autospec=True) as mock_log_warning:
            operator.execute(None)

        mock_ftp_hook_list_directory.assert_called_once_with(ANY, path=FTP_PATH_MULTIPLE)
        assert mock_upload_to_s3.call_args_list == [
            mock.call(ANY, "pre_one.txt", "test/new_one.txt"),
            mock.call(ANY, "pre_again_pre_.txt", "test/new_again_pre_.txt"),
        ]
        mock_log_warning.assert_called_once_with(mock.ANY, 1, "pre_", ["xpre_two.txt"], "")

    @pytest.mark.parametrize(
        ("ftp_filenames", "s3_filenames", "expected"),
        [
            pytest.param(
                "pre_",
                "new_",
                [
                    ("/tmp/pre_one.txt", "test/new_one.txt"),
                    ("/tmp/pre_again_pre_.txt", "test/new_again_pre_.txt"),
                ],
                id="prefix-with-rename",
            ),
            pytest.param(
                "pre_",
                None,
                [
                    ("/tmp/pre_one.txt", "test/pre_one.txt"),
                    ("/tmp/pre_again_pre_.txt", "test/pre_again_pre_.txt"),
                ],
                id="prefix-without-rename",
            ),
            pytest.param(
                "*",
                None,
                [
                    ("/tmp/pre_one.txt", "test/pre_one.txt"),
                    ("/tmp/xpre_two.txt", "test/xpre_two.txt"),
                    ("/tmp/pre_again_pre_.txt", "test/pre_again_pre_.txt"),
                ],
                id="wildcard-without-rename",
            ),
        ],
    )
    @mock.patch.object(FTPToS3Operator, "_FTPToS3Operator__upload_to_s3_from_ftp", autospec=True)
    @mock.patch(
        "airflow.providers.ftp.hooks.ftp.FTPHook.list_directory",
        return_value=["/tmp/pre_one.txt", "/tmp/xpre_two.txt", "/tmp/pre_again_pre_.txt"],
        autospec=True,
    )
    def test_execute_builds_s3_key_from_basename_when_nlst_returns_full_paths(
        self,
        mock_ftp_hook_list_directory,
        mock_upload_to_s3,
        ftp_filenames,
        s3_filenames,
        expected,
    ):
        """Some FTP servers qualify nlst entries with the listed directory. The entry is kept for
        retrieval, but the S3 key comes from the basename so it never embeds the source directory."""
        operator = FTPToS3Operator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key=S3_KEY_MULTIPLE,
            ftp_path=FTP_PATH_MULTIPLE,
            ftp_filenames=ftp_filenames,
            s3_filenames=s3_filenames,
        )
        operator.execute(None)

        mock_ftp_hook_list_directory.assert_called_once_with(ANY, path=FTP_PATH_MULTIPLE)
        assert mock_upload_to_s3.call_args_list == [mock.call(ANY, *call) for call in expected]

    @mock.patch.object(FTPToS3Operator, "_FTPToS3Operator__upload_to_s3_from_ftp", autospec=True)
    @mock.patch(
        "airflow.providers.ftp.hooks.ftp.FTPHook.list_directory",
        return_value=["/srv/data/report.csv", "/srv/data/summary.csv"],
        autospec=True,
    )
    def test_execute_warns_when_only_the_directory_matched_the_old_substring_rule(
        self,
        mock_ftp_hook_list_directory,
        mock_upload_to_s3,
    ):
        """The old rule matched the whole nlst entry, so a prefix hitting only a directory
        component used to select every file. Those must be reported, not dropped in silence."""
        operator = FTPToS3Operator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key=S3_KEY_MULTIPLE,
            ftp_path=FTP_PATH_MULTIPLE,
            ftp_filenames="data",
        )
        with mock.patch.object(operator.log, "warning", autospec=True) as mock_log_warning:
            operator.execute(None)

        mock_upload_to_s3.assert_not_called()
        mock_log_warning.assert_called_once_with(
            mock.ANY, 2, "data", ["/srv/data/report.csv", "/srv/data/summary.csv"], ""
        )

    @mock.patch.object(FTPToS3Operator, "_FTPToS3Operator__upload_to_s3_from_ftp", autospec=True)
    def test_execute_string_names_the_single_listed_file(self, mock_upload_to_s3):
        operator = FTPToS3Operator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key=S3_KEY_MULTIPLE,
            ftp_path=FTP_PATH_MULTIPLE,
            ftp_filenames=["a.csv"],
            s3_filenames="new.csv",
        )

        operator.execute(None)

        mock_upload_to_s3.assert_called_once_with(ANY, "/tmp/a.csv", "test/new.csv")

    @pytest.mark.parametrize(
        "s3_filenames",
        [
            pytest.param("new.csv", id="string"),
            pytest.param(["x.csv"], id="shorter-list"),
            pytest.param(["x.csv", "y.csv", "z.csv"], id="longer-list"),
        ],
    )
    @mock.patch.object(FTPToS3Operator, "_FTPToS3Operator__upload_to_s3_from_ftp", autospec=True)
    def test_execute_rejects_mismatched_filenames_before_any_transfer(self, mock_upload_to_s3, s3_filenames):
        operator = FTPToS3Operator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key=S3_KEY_MULTIPLE,
            ftp_path=FTP_PATH_MULTIPLE,
            ftp_filenames=["a.csv", "b.csv"],
            s3_filenames=s3_filenames,
        )

        with pytest.raises(
            ValueError, match="s3_filenames must have one name for each file in ftp_filenames"
        ):
            operator.execute(None)

        mock_upload_to_s3.assert_not_called()


class TestFTPToS3OperatorInit:
    """Unit tests for FTPToS3Operator.__init__ that do not require an FTP server."""

    def test_fail_on_file_not_exist_default(self):
        """fail_on_file_not_exist defaults to True."""
        op = FTPToS3Operator(task_id="test_fail_default", s3_bucket=BUCKET, s3_key=S3_KEY, ftp_path=FTP_PATH)
        assert op.fail_on_file_not_exist is True

    @pytest.mark.parametrize("fail_on_file_not_exist", [True, False])
    def test_fail_on_file_not_exist_skip(self, fail_on_file_not_exist):
        """When FTP file is missing (error_perm 550): raise if True, skip if False."""
        op = FTPToS3Operator(
            task_id="test_skip",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            ftp_path=FTP_PATH,
            fail_on_file_not_exist=fail_on_file_not_exist,
        )
        op.ftp_hook = MagicMock(spec=FTPHook)
        op.s3_hook = MagicMock(spec=S3Hook)
        op.ftp_hook.retrieve_file.side_effect = ftplib.error_perm("550 No such file or directory")

        if fail_on_file_not_exist:
            with pytest.raises(ftplib.error_perm):
                op._FTPToS3Operator__upload_to_s3_from_ftp(FTP_PATH, S3_KEY)
        else:
            with patch.object(op.log, "info", autospec=True) as mock_log:
                op._FTPToS3Operator__upload_to_s3_from_ftp(FTP_PATH, S3_KEY)
            mock_log.assert_called_once()
