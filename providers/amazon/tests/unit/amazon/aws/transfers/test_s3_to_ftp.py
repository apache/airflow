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
from unittest.mock import ANY

import pytest

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.transfers.s3_to_ftp import S3ToFTPOperator
from airflow.providers.amazon.aws.utils import validate_destination_path
from airflow.providers.ftp.hooks.ftp import FTPHook

TASK_ID = "test_s3_to_ftp"
BUCKET = "test-s3-bucket"
S3_KEY = "test/test_1_file.csv"
FTP_PATH = "/tmp/remote_path.txt"
AWS_CONN_ID = "aws_default"
FTP_CONN_ID = "ftp_default"


class TestS3ToFTPOperator:
    @mock.patch("airflow.providers.ftp.hooks.ftp.FTPHook.store_file", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.hooks.s3.S3Hook.get_key", autospec=True)
    @mock.patch(
        "airflow.providers.amazon.aws.hooks.s3.S3Hook.check_for_key", return_value=True, autospec=True
    )
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_ftp.NamedTemporaryFile", autospec=True)
    def test_execute(
        self, mock_local_tmp_file, mock_check_for_key, mock_s3_hook_get_key, mock_ftp_hook_store_file
    ):
        operator = S3ToFTPOperator(task_id=TASK_ID, s3_bucket=BUCKET, s3_key=S3_KEY, ftp_path=FTP_PATH)
        operator.execute(None)

        mock_s3_hook_get_key.assert_called_once_with(ANY, operator.s3_key, operator.s3_bucket)

        mock_local_tmp_file_value = mock_local_tmp_file.return_value.__enter__.return_value
        mock_s3_hook_get_key.return_value.download_fileobj.assert_called_once_with(mock_local_tmp_file_value)
        mock_ftp_hook_store_file.assert_called_once_with(
            ANY, operator.ftp_path, mock_local_tmp_file_value.name
        )

    @pytest.mark.parametrize(
        ("keys", "expected", "skipped"),
        [
            pytest.param(
                ["source/pre_one.txt", "source/xpre_two.txt", "source/pre_again_pre_.txt"],
                [
                    ("source/pre_one.txt", "/destination/new_one.txt"),
                    ("source/pre_again_pre_.txt", "/destination/new_again_pre_.txt"),
                ],
                ["xpre_two.txt"],
                id="prefix-only-at-start",
            ),
            pytest.param(
                ["source/pre_one.txt", "source/pre_dir/pre_two.txt", "source/pre_dir/other.txt"],
                [
                    ("source/pre_one.txt", "/destination/new_one.txt"),
                    ("source/pre_dir/pre_two.txt", "/destination/pre_dir/new_two.txt"),
                ],
                ["pre_dir/other.txt"],
                id="nested-keys-keep-their-directory",
            ),
        ],
    )
    @mock.patch.object(S3ToFTPOperator, "_download_from_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_ftp.FTPHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_ftp.S3Hook", autospec=True)
    def test_execute_matches_the_prefix_on_the_file_name(
        self, mock_s3_hook_class, mock_ftp_hook_class, mock_download_from_s3, keys, expected, skipped
    ):
        """The prefix matches only the start of the file name, and only that leading occurrence is
        renamed. ``list_keys`` recurses, so a nested key is matched on its file name and keeps its
        directory, while the old substring rule still decides which skipped keys are reported."""
        mock_s3_hook = mock_s3_hook_class.return_value
        mock_s3_hook.list_keys.return_value = keys
        operator = S3ToFTPOperator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key="source/",
            ftp_path="/destination/",
            s3_filenames="pre_",
            ftp_filenames="new_",
        )

        with mock.patch.object(operator.log, "warning", autospec=True) as mock_log_warning:
            operator.execute(None)

        assert mock_download_from_s3.call_args_list == [
            mock.call(ANY, mock_s3_hook, mock_ftp_hook_class.return_value, *call) for call in expected
        ]
        mock_log_warning.assert_called_once_with(mock.ANY, len(skipped), "pre_", skipped, "")

    @mock.patch.object(S3ToFTPOperator, "_download_from_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_ftp.FTPHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_ftp.S3Hook", autospec=True)
    def test_execute_string_names_the_single_listed_file(
        self, mock_s3_hook_class, mock_ftp_hook_class, mock_download_from_s3
    ):
        operator = S3ToFTPOperator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key="source/",
            ftp_path="/destination/",
            s3_filenames=["a.csv"],
            ftp_filenames="new.csv",
        )

        operator.execute(None)

        mock_download_from_s3.assert_called_once_with(
            ANY,
            mock_s3_hook_class.return_value,
            mock_ftp_hook_class.return_value,
            "source/a.csv",
            "/destination/new.csv",
        )

    @pytest.mark.parametrize(
        "ftp_filenames",
        [
            pytest.param("new.csv", id="string"),
            pytest.param(["x.csv"], id="shorter-list"),
            pytest.param(["x.csv", "y.csv", "z.csv"], id="longer-list"),
        ],
    )
    @mock.patch.object(S3ToFTPOperator, "_download_from_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_ftp.FTPHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_ftp.S3Hook", autospec=True)
    def test_execute_rejects_mismatched_filenames_before_any_transfer(
        self, mock_s3_hook_class, mock_ftp_hook_class, mock_download_from_s3, ftp_filenames
    ):
        operator = S3ToFTPOperator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key="source/",
            ftp_path="/destination/",
            s3_filenames=["a.csv", "b.csv"],
            ftp_filenames=ftp_filenames,
        )

        with pytest.raises(
            ValueError, match="ftp_filenames must have one name for each file in s3_filenames"
        ):
            operator.execute(None)

        mock_download_from_s3.assert_not_called()


class TestS3ToFTPOperatorInit:
    """Unit tests for S3ToFTPOperator.__init__ that do not require an FTP server."""

    @pytest.mark.parametrize(
        ("s3_filenames", "ftp_filenames"),
        [
            (None, None),
            ("*", None),
            ("prefix_", "renamed_"),
            (["a.csv", "b.csv"], ["x.csv", "y.csv"]),
        ],
    )
    def test_multi_file_params(self, s3_filenames, ftp_filenames):
        """s3_filenames and ftp_filenames are stored correctly."""
        op = S3ToFTPOperator(
            task_id="test_multi",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            ftp_path=FTP_PATH,
            s3_filenames=s3_filenames,
            ftp_filenames=ftp_filenames,
        )
        assert op.s3_filenames == s3_filenames
        assert op.ftp_filenames == ftp_filenames

    def test_fail_on_file_not_exist_default(self):
        """fail_on_file_not_exist defaults to True."""
        op = S3ToFTPOperator(task_id="test_fail_default", s3_bucket=BUCKET, s3_key=S3_KEY, ftp_path=FTP_PATH)
        assert op.fail_on_file_not_exist is True

    @pytest.mark.parametrize("fail_on_file_not_exist", [True, False])
    def test_fail_on_file_not_exist_skip(self, fail_on_file_not_exist):
        """When key is missing: raise FileNotFoundError if True, skip if False."""
        from unittest.mock import MagicMock, patch

        op = S3ToFTPOperator(
            task_id="test_skip",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            ftp_path=FTP_PATH,
            fail_on_file_not_exist=fail_on_file_not_exist,
        )
        mock_s3_hook = MagicMock(spec=S3Hook)
        mock_s3_hook.check_for_key.return_value = False

        if fail_on_file_not_exist:
            with pytest.raises(FileNotFoundError):
                op._download_from_s3(mock_s3_hook, MagicMock(spec=FTPHook), S3_KEY, FTP_PATH)
        else:
            with patch.object(op.log, "info", autospec=True) as mock_log:
                op._download_from_s3(mock_s3_hook, MagicMock(spec=FTPHook), S3_KEY, FTP_PATH)
            mock_log.assert_called_once()

    @pytest.mark.parametrize(
        "object_suffix",
        [
            pytest.param("../../../../etc/cron.d/evil", id="dotdot-segments"),
            pytest.param("subdir/../../../escape", id="dotdot-cancels-base"),
        ],
    )
    def test_validate_destination_path_rejects_escape(self, object_suffix):
        # In multi-file mode the destination is ``ftp_path`` plus a key suffix
        # returned by ``list_keys``; a crafted object name must not place the
        # upload outside the configured ``ftp_path`` on the FTP server.
        ftp_path = "/srv/ftp/incoming/"
        with pytest.raises(ValueError, match="escapes configured ftp_path"):
            validate_destination_path(ftp_path + object_suffix, ftp_path, base_name="ftp_path")

    def test_validate_destination_path_allows_contained(self):
        ftp_path = "/srv/ftp/incoming/"
        validate_destination_path(ftp_path + "sub/dir/report.csv", ftp_path, base_name="ftp_path")
