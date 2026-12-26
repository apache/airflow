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

import errno
import stat
from unittest import mock
from unittest.mock import ANY

import boto3
import paramiko
import pytest
from moto import mock_aws
from paramiko import SFTPClient

from airflow.models import DAG
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.transfers.s3_to_sftp import S3ToSFTPOperator
from airflow.providers.amazon.aws.utils import validate_destination_path
from airflow.providers.common.compat.sdk import timezone
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator

from tests_common.test_utils.config import conf_vars

pytestmark = pytest.mark.db_test


TASK_ID = "test_s3_to_sftp"
BUCKET = "test-s3-bucket"
S3_KEY = "test/test_1_file.csv"
SFTP_PATH = "/tmp/remote_path.txt"
SFTP_CONN_ID = "ssh_default"
LOCAL_FILE_PATH = "/tmp/test_s3_upload"

SFTP_MOCK_FILE = "test_sftp_file.csv"
S3_MOCK_FILES = "test_1_file.csv"

TEST_DAG_ID = "unit_tests_s3_to_sftp"
DEFAULT_DATE = timezone.datetime(2018, 1, 1)


class TestS3ToSFTPOperator:
    @pytest.fixture(autouse=True)
    def _ssh_default_allows_unknown_host(self, monkeypatch):
        """Let the bundled ``ssh_default`` connection reach the test SSH server.

        ``no_host_key_check`` now defaults to false, and ``ssh_default`` is a bare
        ``ssh://localhost`` with no extras, so the transfer operators -- which build
        their own ``SFTPHook`` from the conn id and cannot be handed a pre-configured
        hook -- would be refused by host key verification. Setting the extra here is
        exactly what a deployment relying on the old default has to do.
        """
        monkeypatch.setenv("AIRFLOW_CONN_SSH_DEFAULT", "ssh://localhost/?no_host_key_check=true")

    def setup_method(self):
        hook = SSHHook(ssh_conn_id="ssh_default")
        hook.no_host_key_check = True
        dag = DAG(
            f"{TEST_DAG_ID}test_schedule_dag_once",
            start_date=DEFAULT_DATE,
            schedule="@once",
        )

        self.hook = hook

        self.ssh_client = self.hook.get_conn()
        self.sftp_client = self.ssh_client.open_sftp()

        self.dag = dag
        self.s3_bucket = BUCKET
        self.sftp_path = SFTP_PATH
        self.s3_key = S3_KEY

    @mock_aws
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_s3_to_sftp_operation(self):
        s3_hook = S3Hook(aws_conn_id=None)
        # Setting
        test_remote_file_content = (
            "This is remote file content \n which is also multiline "
            "another line here \n this is last line. EOF"
        )

        # Test for creation of s3 bucket
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.s3_bucket)
        assert s3_hook.check_for_bucket(self.s3_bucket)

        with open(LOCAL_FILE_PATH, "w") as file:
            file.write(test_remote_file_content)
        s3_hook.load_file(LOCAL_FILE_PATH, self.s3_key, bucket_name=BUCKET)

        # Check if object was created in s3
        objects_in_dest_bucket = conn.list_objects(Bucket=self.s3_bucket, Prefix=self.s3_key)
        # there should be object found, and there should only be one object found
        assert len(objects_in_dest_bucket["Contents"]) == 1

        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.s3_key

        # get remote file to local
        run_task = S3ToSFTPOperator(
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            task_id=TASK_ID,
            dag=self.dag,
        )
        assert run_task is not None

        run_task.execute(None)

        # Check that the file is created remotely
        check_file_task = SSHOperator(
            task_id="test_check_file",
            ssh_hook=self.hook,
            command=f"cat {self.sftp_path}",
            do_xcom_push=True,
            dag=self.dag,
        )
        assert check_file_task is not None
        result = check_file_task.execute(None)
        assert result.strip() == test_remote_file_content.encode("utf-8")

        # Clean up after finishing with test
        conn.delete_object(Bucket=self.s3_bucket, Key=self.s3_key)
        conn.delete_bucket(Bucket=self.s3_bucket)
        assert not s3_hook.check_for_bucket(self.s3_bucket)

    def delete_remote_resource(self):
        # Initiate SHH hook
        hook = SSHHook(ssh_conn_id="ssh_default")
        hook.no_host_key_check = True
        # check the remote file content
        remove_file_task = SSHOperator(
            task_id="test_rm_file",
            ssh_hook=hook,
            command=f"rm {self.sftp_path}",
            do_xcom_push=True,
            dag=self.dag,
        )
        assert remove_file_task is not None
        remove_file_task.execute(None)

    @mock_aws
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_s3_to_sftp_operation_confirm_true_default(self):
        """Test that S3ToSFTPOperator works with confirm=True by default (real SSH connection)"""
        s3_hook = S3Hook(aws_conn_id=None)
        # Setting
        test_remote_file_content = (
            "This is remote file content for confirm=True test \n which is also multiline "
            "another line here \n this is last line. EOF"
        )

        # Test for creation of s3 bucket
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.s3_bucket)
        assert s3_hook.check_for_bucket(self.s3_bucket)

        with open(LOCAL_FILE_PATH, "w") as file:
            file.write(test_remote_file_content)
        s3_hook.load_file(LOCAL_FILE_PATH, self.s3_key, bucket_name=BUCKET)

        # Check if object was created in s3
        objects_in_dest_bucket = conn.list_objects(Bucket=self.s3_bucket, Prefix=self.s3_key)
        # there should be object found, and there should only be one object found
        assert len(objects_in_dest_bucket["Contents"]) == 1

        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.s3_key

        # get remote file to local - Test with default confirm=True
        run_task = S3ToSFTPOperator(
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            task_id=TASK_ID + "_confirm_true",
            dag=self.dag,
        )
        assert run_task is not None

        run_task.execute(None)

        # Check that the file is created remotely with correct content
        check_file_task = SSHOperator(
            task_id="test_check_file_confirm_true",
            ssh_hook=self.hook,
            command=f"cat {self.sftp_path}",
            do_xcom_push=True,
            dag=self.dag,
        )
        assert check_file_task is not None
        result = check_file_task.execute(None)
        assert result.strip() == test_remote_file_content.encode("utf-8")

        # Clean up after finishing with test
        conn.delete_object(Bucket=self.s3_bucket, Key=self.s3_key)
        conn.delete_bucket(Bucket=self.s3_bucket)
        assert not s3_hook.check_for_bucket(self.s3_bucket)

    @mock_aws
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_s3_to_sftp_operation_confirm_false(self):
        """Test that S3ToSFTPOperator works with confirm=False when specified (real SSH connection)"""
        s3_hook = S3Hook(aws_conn_id=None)
        # Setting
        test_remote_file_content = (
            "This is remote file content for confirm=False test \n which is also multiline "
            "another line here \n this is last line. EOF"
        )

        # Test for creation of s3 bucket
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.s3_bucket)
        assert s3_hook.check_for_bucket(self.s3_bucket)

        with open(LOCAL_FILE_PATH, "w") as file:
            file.write(test_remote_file_content)
        s3_hook.load_file(LOCAL_FILE_PATH, self.s3_key, bucket_name=BUCKET)

        # Check if object was created in s3
        objects_in_dest_bucket = conn.list_objects(Bucket=self.s3_bucket, Prefix=self.s3_key)
        # there should be object found, and there should only be one object found
        assert len(objects_in_dest_bucket["Contents"]) == 1

        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.s3_key

        # get remote file to local - Test with explicit confirm=False
        run_task = S3ToSFTPOperator(
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            task_id=TASK_ID + "_confirm_false",
            confirm=False,  # Explicitly set to False
            dag=self.dag,
        )
        assert run_task is not None

        run_task.execute(None)

        # Check that the file is created remotely with correct content
        check_file_task = SSHOperator(
            task_id="test_check_file_confirm_false",
            ssh_hook=self.hook,
            command=f"cat {self.sftp_path}",
            do_xcom_push=True,
            dag=self.dag,
        )
        assert check_file_task is not None
        result = check_file_task.execute(None)
        assert result.strip() == test_remote_file_content.encode("utf-8")

        # Clean up after finishing with test
        conn.delete_object(Bucket=self.s3_bucket, Key=self.s3_key)
        conn.delete_bucket(Bucket=self.s3_bucket)
        assert not s3_hook.check_for_bucket(self.s3_bucket)

    @mock_aws
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_s3_to_sftp_operator_sftp_remote_host(self):
        """Test that sftp_remote_host overrides the connection host when provided."""
        s3_hook = S3Hook(aws_conn_id=None)
        test_remote_file_content = (
            "This is remote file content for sftp_remote_host test \n which is also multiline "
            "another line here \n this is last line. EOF"
        )

        # Test for creation of s3 bucket
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.s3_bucket)
        assert s3_hook.check_for_bucket(self.s3_bucket)

        with open(LOCAL_FILE_PATH, "w") as file:
            file.write(test_remote_file_content)
        s3_hook.load_file(LOCAL_FILE_PATH, self.s3_key, bucket_name=BUCKET)

        # Check if object was created in s3
        objects_in_dest_bucket = conn.list_objects(Bucket=self.s3_bucket, Prefix=self.s3_key)
        assert len(objects_in_dest_bucket["Contents"]) == 1
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.s3_key

        # Execute with sftp_remote_host overriding the connection host to the same localhost
        run_task = S3ToSFTPOperator(
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            sftp_remote_host="localhost",
            task_id=TASK_ID + "_remote_host",
            dag=self.dag,
        )
        assert run_task is not None

        run_task.execute(None)

        # Check that the file is created remotely with correct content
        check_file_task = SSHOperator(
            task_id="test_check_file_remote_host",
            ssh_hook=self.hook,
            command=f"cat {self.sftp_path}",
            do_xcom_push=True,
            dag=self.dag,
        )
        assert check_file_task is not None
        result = check_file_task.execute(None)
        assert result.strip() == test_remote_file_content.encode("utf-8")

        # Clean up after finishing with test
        conn.delete_object(Bucket=self.s3_bucket, Key=self.s3_key)
        conn.delete_bucket(Bucket=self.s3_bucket)
        assert not s3_hook.check_for_bucket(self.s3_bucket)

    def teardown_method(self):
        self.delete_remote_resource()


class TestS3ToSFTPOperatorInit:
    """Unit tests for S3ToSFTPOperator.__init__ that do not require an SSH server."""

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
            pytest.param(
                ["source/pre_dir/", "source/pre_dir/pre_two.txt", "source/pre_dir/other.txt"],
                [("source/pre_dir/pre_two.txt", "/destination/pre_dir/new_two.txt")],
                ["pre_dir/other.txt"],
                id="folder-marker-is-not-selected-or-reported",
            ),
        ],
    )
    @mock.patch.object(S3ToSFTPOperator, "_download_from_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_sftp.SSHHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_sftp.S3Hook", autospec=True)
    def test_execute_matches_the_prefix_on_the_file_name(
        self, mock_s3_hook_class, mock_ssh_hook_class, mock_download_from_s3, keys, expected, skipped
    ):
        """The prefix matches only the start of the file name, and only that leading occurrence is
        renamed. ``list_keys`` recurses, so a nested key is matched on its file name and keeps its
        directory, while the old substring rule still decides which skipped keys are reported. A
        folder marker has no file name, so it is neither selected, created nor reported."""
        mock_s3_hook = mock_s3_hook_class.return_value
        mock_s3_hook.list_keys.return_value = keys
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        operator = S3ToSFTPOperator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key="source/",
            sftp_path="/destination/",
            sftp_conn_id=SFTP_CONN_ID,
            s3_filenames="pre_",
            sftp_filenames="new_",
        )

        with mock.patch.object(operator.log, "warning", autospec=True) as mock_log_warning:
            operator.execute(None)

        assert mock_download_from_s3.call_args_list == [
            mock.call(ANY, sftp_client, mock_s3_hook, *call) for call in expected
        ]
        mock_log_warning.assert_called_once_with(mock.ANY, len(skipped), "pre_", skipped, "")
        sftp_client.mkdir.assert_not_called()

    @staticmethod
    def _fake_sftp_server(sftp_client, *, dirs, files, events):
        """Back ``stat`` and ``mkdir`` of the mocked SFTP client with in-memory paths."""

        def attributes(st_mode):
            attrs = paramiko.SFTPAttributes()
            attrs.st_mode = st_mode
            return attrs

        def fake_stat(path):
            if path in dirs:
                return attributes(stat.S_IFDIR | 0o755)
            if path in files:
                return attributes(stat.S_IFREG | 0o644)
            raise FileNotFoundError(errno.ENOENT, "No such file", path)

        def fake_mkdir(path, mode=0o777):
            dirs.add(path)
            events.append(("mkdir", path))

        sftp_client.stat.side_effect = fake_stat
        sftp_client.mkdir.side_effect = fake_mkdir

    @pytest.mark.parametrize(
        ("sftp_path", "keys", "expected"),
        [
            pytest.param(
                "/destination/",
                [
                    "source/",
                    "source/deep/nested/",
                    "source/empty/",
                    "source/one.txt",
                    "source/sub/",
                    "source/sub/two.txt",
                ],
                [
                    ("mkdir", "/destination/deep"),
                    ("mkdir", "/destination/deep/nested"),
                    ("mkdir", "/destination/empty"),
                    ("mkdir", "/destination/sub"),
                    ("put", "source/one.txt", "/destination/one.txt"),
                    ("put", "source/sub/two.txt", "/destination/sub/two.txt"),
                ],
                id="folder-markers",
            ),
            pytest.param(
                "/destination/",
                ["source/a/b/one.txt", "source/a/two.txt", "source/c/three.txt", "source/top.txt"],
                [
                    ("mkdir", "/destination/a"),
                    ("mkdir", "/destination/a/b"),
                    ("put", "source/a/b/one.txt", "/destination/a/b/one.txt"),
                    ("put", "source/a/two.txt", "/destination/a/two.txt"),
                    ("mkdir", "/destination/c"),
                    ("put", "source/c/three.txt", "/destination/c/three.txt"),
                    ("put", "source/top.txt", "/destination/top.txt"),
                ],
                id="files-without-folder-markers",
            ),
            pytest.param(
                "upload/",
                ["source/sub/", "source/sub/two.txt"],
                [
                    ("mkdir", "upload"),
                    ("mkdir", "upload/sub"),
                    ("put", "source/sub/two.txt", "upload/sub/two.txt"),
                ],
                id="missing-relative-destination",
            ),
        ],
    )
    @mock.patch.object(S3ToSFTPOperator, "_download_from_s3")
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_sftp.SSHHook")
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_sftp.S3Hook")
    def test_execute_creates_destination_directories(
        self, mock_s3_hook_class, mock_ssh_hook_class, mock_download_from_s3, sftp_path, keys, expected
    ):
        """With ``"*"`` the directory of each file is created, with any missing parents, before the
        file is stored, whether or not S3 has a folder marker for it: only the console's *Create
        folder* writes one, the CLI and ``put_object`` do not. A folder marker, a key ending in
        ``/``, is created before any file, so an empty folder is kept. A directory that exists is
        kept, and each directory is checked once. A relative destination whose first segment is
        missing is created from that segment down."""
        events: list[tuple[str, ...]] = []
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        self._fake_sftp_server(sftp_client, dirs={"/", "/destination"}, files=set(), events=events)
        mock_download_from_s3.side_effect = lambda client, hook, key, path: events.append(("put", key, path))
        mock_s3_hook_class.return_value.list_keys.return_value = keys
        operator = S3ToSFTPOperator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key="source/",
            sftp_path=sftp_path,
            sftp_conn_id=SFTP_CONN_ID,
            s3_filenames="*",
        )

        operator.execute(None)

        assert events == expected
        checked = [call.args[0] for call in sftp_client.stat.call_args_list]
        assert len(checked) == len(set(checked))

    @pytest.mark.parametrize(
        ("keys", "files", "error", "match"),
        [
            pytest.param(
                ["source/", "source/sub/"],
                {"/destination/sub"},
                FileExistsError,
                "a file exists there",
                id="file-at-marker-path",
            ),
            pytest.param(
                ["source/../../etc/"],
                set(),
                ValueError,
                "escapes configured sftp_path",
                id="marker-escapes-sftp-path",
            ),
        ],
    )
    @mock.patch.object(S3ToSFTPOperator, "_download_from_s3")
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_sftp.SSHHook")
    @mock.patch("airflow.providers.amazon.aws.transfers.s3_to_sftp.S3Hook")
    def test_execute_fails_on_folder_marker_that_cannot_be_a_directory(
        self, mock_s3_hook_class, mock_ssh_hook_class, mock_download_from_s3, keys, files, error, match
    ):
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        self._fake_sftp_server(sftp_client, dirs={"/", "/destination"}, files=files, events=[])
        mock_s3_hook_class.return_value.list_keys.return_value = keys
        operator = S3ToSFTPOperator(
            task_id=TASK_ID,
            s3_bucket=BUCKET,
            s3_key="source/",
            sftp_path="/destination/",
            sftp_conn_id=SFTP_CONN_ID,
            s3_filenames="*",
        )

        with pytest.raises(error, match=match):
            operator.execute(None)

        sftp_client.mkdir.assert_not_called()
        mock_download_from_s3.assert_not_called()

    @pytest.mark.parametrize(
        ("s3_filenames", "sftp_filenames"),
        [
            (None, None),
            ("*", None),
            ("prefix_", "renamed_"),
            (["a.csv", "b.csv"], ["x.csv", "y.csv"]),
        ],
    )
    def test_multi_file_params(self, s3_filenames, sftp_filenames):
        """s3_filenames and sftp_filenames are stored correctly."""
        op = S3ToSFTPOperator(
            task_id="test_multi",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            s3_filenames=s3_filenames,
            sftp_filenames=sftp_filenames,
        )
        assert op.s3_filenames == s3_filenames
        assert op.sftp_filenames == sftp_filenames

    def test_fail_on_file_not_exist_default(self):
        """fail_on_file_not_exist defaults to True."""
        op = S3ToSFTPOperator(
            task_id="test_fail_default",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
        )
        assert op.fail_on_file_not_exist is True

    @pytest.mark.parametrize("fail_on_file_not_exist", [True, False])
    def test_fail_on_file_not_exist_skip(self, fail_on_file_not_exist):
        """When key is missing: raise FileNotFoundError if True, skip if False."""
        from unittest.mock import MagicMock, patch

        op = S3ToSFTPOperator(
            task_id="test_skip",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            fail_on_file_not_exist=fail_on_file_not_exist,
        )
        mock_s3_hook = MagicMock(spec=S3Hook)
        mock_s3_hook.check_for_key.return_value = False

        if fail_on_file_not_exist:
            with pytest.raises(FileNotFoundError):
                op._download_from_s3(MagicMock(spec=SFTPClient), mock_s3_hook, S3_KEY, SFTP_PATH)
        else:
            with patch.object(op.log, "info", autospec=True) as mock_log:
                op._download_from_s3(MagicMock(spec=SFTPClient), mock_s3_hook, S3_KEY, SFTP_PATH)
            mock_log.assert_called_once()

    @pytest.mark.parametrize(
        "object_suffix",
        [
            pytest.param("../../../../etc/cron.d/evil", id="dotdot-segments"),
            pytest.param("subdir/../../../escape", id="dotdot-cancels-base"),
        ],
    )
    def test_validate_destination_path_rejects_escape(self, object_suffix):
        # In multi-file mode the destination is ``sftp_path`` plus a key suffix
        # returned by ``list_keys``; a crafted object name must not place the
        # upload outside the configured ``sftp_path`` on the SFTP server.
        sftp_path = "/srv/sftp/incoming/"
        with pytest.raises(ValueError, match="escapes configured sftp_path"):
            validate_destination_path(sftp_path + object_suffix, sftp_path, base_name="sftp_path")

    def test_validate_destination_path_allows_contained(self):
        sftp_path = "/srv/sftp/incoming/"
        validate_destination_path(sftp_path + "sub/dir/report.csv", sftp_path, base_name="sftp_path")
