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

import stat
import warnings
from unittest import mock
from unittest.mock import ANY

import boto3
import paramiko
import pytest
from moto import mock_aws

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.models import DAG
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.transfers.sftp_to_s3 import SKIPPED_SAMPLE_SIZE, SFTPToS3Operator
from airflow.providers.common.compat.sdk import timezone
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator

from tests_common.test_utils.config import conf_vars

pytestmark = pytest.mark.db_test

BUCKET = "test-bucket"
S3_KEY = "test/test_1_file.csv"
SFTP_PATH = "/tmp/remote_path.txt"
SFTP_CONN_ID = "ssh_default"
S3_CONN_ID = "aws_default"

SFTP_MOCK_FILE = "test_sftp_file.csv"
S3_MOCK_FILES = "test_1_file.csv"

TEST_DAG_ID = "unit_tests_sftp_tos3_op"
DEFAULT_DATE = timezone.datetime(2018, 1, 1)


class TestSFTPToS3Operator:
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
            schedule="@once",
            start_date=DEFAULT_DATE,
        )

        self.hook = hook

        self.ssh_client = self.hook.get_conn()
        self.sftp_client = self.ssh_client.open_sftp()

        self.dag = dag
        self.s3_bucket = BUCKET
        self.sftp_path = SFTP_PATH
        self.s3_key = S3_KEY

    @pytest.mark.parametrize("use_temp_file", [True, False])
    @mock_aws
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_sftp_to_s3_operation(self, use_temp_file):
        # Setting
        test_remote_file_content = (
            "This is remote file content \n which is also multiline "
            "another line here \n this is last line. EOF"
        )

        # create a test file remotely
        create_file_task = SSHOperator(
            task_id="test_create_file",
            ssh_hook=self.hook,
            command=f"echo '{test_remote_file_content}' > {self.sftp_path}",
            do_xcom_push=True,
            dag=self.dag,
        )
        assert create_file_task is not None
        create_file_task.execute(None)

        # Test for creation of s3 bucket
        s3_hook = S3Hook(aws_conn_id=None)
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.s3_bucket)
        assert s3_hook.check_for_bucket(self.s3_bucket)

        # get remote file to local
        run_task = SFTPToS3Operator(
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            aws_conn_id=S3_CONN_ID,
            use_temp_file=use_temp_file,
            task_id="test_sftp_to_s3",
            dag=self.dag,
        )
        assert run_task is not None

        run_task.execute(None)

        # Check if object was created in s3
        objects_in_dest_bucket = conn.list_objects(Bucket=self.s3_bucket, Prefix=self.s3_key)
        # there should be object found, and there should only be one object found
        assert len(objects_in_dest_bucket["Contents"]) == 1

        # the object found should be consistent with dest_key specified earlier
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.s3_key

        # Clean up after finishing with test
        conn.delete_object(Bucket=self.s3_bucket, Key=self.s3_key)
        conn.delete_bucket(Bucket=self.s3_bucket)
        assert not s3_hook.check_for_bucket(self.s3_bucket)

    @pytest.mark.parametrize("fail_on_file_not_exist", [True, False])
    @mock_aws
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_sftp_to_s3_fail_on_file_not_exist(self, fail_on_file_not_exist):
        s3_hook = S3Hook(aws_conn_id=None)
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.s3_bucket)
        assert s3_hook.check_for_bucket(self.s3_bucket)

        if fail_on_file_not_exist:
            with pytest.raises(FileNotFoundError):
                SFTPToS3Operator(
                    s3_bucket=self.s3_bucket,
                    s3_key=self.s3_key,
                    sftp_path="/tmp/wrong_path.txt",
                    sftp_conn_id=SFTP_CONN_ID,
                    aws_conn_id=S3_CONN_ID,
                    fail_on_file_not_exist=fail_on_file_not_exist,
                    task_id="test_sftp_to_s3",
                    dag=self.dag,
                ).execute(None)
        else:
            SFTPToS3Operator(
                s3_bucket=self.s3_bucket,
                s3_key=self.s3_key,
                sftp_path=self.sftp_path,
                sftp_conn_id=SFTP_CONN_ID,
                aws_conn_id=S3_CONN_ID,
                fail_on_file_not_exist=fail_on_file_not_exist,
                task_id="test_sftp_to_s3",
                dag=self.dag,
            ).execute(None)

        conn.delete_object(Bucket=self.s3_bucket, Key=self.s3_key)
        conn.delete_bucket(Bucket=self.s3_bucket)
        assert not s3_hook.check_for_bucket(self.s3_bucket)

    @mock_aws
    @conf_vars({("core", "enable_xcom_pickling"): "True"})
    def test_sftp_to_s3_sftp_remote_host(self):
        """Test that sftp_remote_host overrides the connection host when provided."""
        test_remote_file_content = (
            "This is remote file content for sftp_remote_host test \n which is also multiline "
            "another line here \n this is last line. EOF"
        )

        # Create a test file remotely
        create_file_task = SSHOperator(
            task_id="test_create_file_remote_host",
            ssh_hook=self.hook,
            command=f"echo '{test_remote_file_content}' > {self.sftp_path}",
            do_xcom_push=True,
            dag=self.dag,
        )
        assert create_file_task is not None
        create_file_task.execute(None)

        # Test for creation of s3 bucket
        s3_hook = S3Hook(aws_conn_id=None)
        conn = boto3.client("s3")
        conn.create_bucket(Bucket=self.s3_bucket)
        assert s3_hook.check_for_bucket(self.s3_bucket)

        # Execute with sftp_remote_host overriding the connection host to the same localhost
        run_task = SFTPToS3Operator(
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            sftp_remote_host="localhost",
            aws_conn_id=S3_CONN_ID,
            task_id="test_sftp_to_s3_remote_host",
            dag=self.dag,
        )
        assert run_task is not None

        run_task.execute(None)

        # Check if object was created in s3
        objects_in_dest_bucket = conn.list_objects(Bucket=self.s3_bucket, Prefix=self.s3_key)
        assert len(objects_in_dest_bucket["Contents"]) == 1
        assert objects_in_dest_bucket["Contents"][0]["Key"] == self.s3_key

        # Clean up after finishing with test
        conn.delete_object(Bucket=self.s3_bucket, Key=self.s3_key)
        conn.delete_bucket(Bucket=self.s3_bucket)
        assert not s3_hook.check_for_bucket(self.s3_bucket)


def _sftp_attr(filename: str, mode: int) -> paramiko.SFTPAttributes:
    attr = paramiko.SFTPAttributes()
    attr.filename = filename
    attr.st_mode = mode
    return attr


class TestSFTPToS3OperatorInit:
    """Unit tests for SFTPToS3Operator.__init__ that do not require an SSH server."""

    @mock.patch.object(SFTPToS3Operator, "_upload_to_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.SSHHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.S3Hook", autospec=True)
    def test_execute_prefix_matches_and_replaces_only_leading_prefix(
        self, mock_s3_hook_class, mock_ssh_hook_class, mock_upload_to_s3
    ):
        mock_s3_hook = mock_s3_hook_class.return_value
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        sftp_client.listdir_attr.return_value = [
            _sftp_attr(name, stat.S_IFREG | 0o644)
            for name in ["pre_one.txt", "xpre_two.txt", "pre_again_pre_.txt"]
        ]
        operator = SFTPToS3Operator(
            task_id="test_prefix",
            s3_bucket=BUCKET,
            s3_key="destination/",
            sftp_path="/source",
            sftp_conn_id=SFTP_CONN_ID,
            sftp_filenames="pre_",
            s3_filenames="new_",
        )

        with mock.patch.object(operator.log, "warning", autospec=True) as mock_log_warning:
            operator.execute(None)

        assert mock_upload_to_s3.call_args_list == [
            mock.call(ANY, sftp_client, mock_s3_hook, "/source/pre_one.txt", "destination/new_one.txt"),
            mock.call(
                ANY,
                sftp_client,
                mock_s3_hook,
                "/source/pre_again_pre_.txt",
                "destination/new_again_pre_.txt",
            ),
        ]
        mock_log_warning.assert_called_once_with(mock.ANY, 1, "pre_", ["xpre_two.txt"], "")

    @pytest.mark.parametrize(
        ("sftp_filenames", "expected_files"),
        [
            pytest.param("*", ["a.csv", "xa.csv"], id="wildcard"),
            pytest.param("x", ["xa.csv"], id="prefix"),
        ],
    )
    @mock.patch.object(SFTPToS3Operator, "_upload_to_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.SSHHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.S3Hook", autospec=True)
    def test_execute_wildcard_or_prefix_skips_directories(
        self, mock_s3_hook_class, mock_ssh_hook_class, mock_upload_to_s3, sftp_filenames, expected_files
    ):
        mock_s3_hook = mock_s3_hook_class.return_value
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        sftp_client.listdir_attr.return_value = [
            _sftp_attr("a.csv", stat.S_IFREG | 0o644),
            _sftp_attr("xdir", stat.S_IFDIR | 0o755),
            _sftp_attr("xa.csv", stat.S_IFREG | 0o644),
        ]
        operator = SFTPToS3Operator(
            task_id="test_skip_directories",
            s3_bucket=BUCKET,
            s3_key="destination/",
            sftp_path="/source",
            sftp_conn_id=SFTP_CONN_ID,
            sftp_filenames=sftp_filenames,
        )

        operator.execute(None)

        assert mock_upload_to_s3.call_args_list == [
            mock.call(operator, sftp_client, mock_s3_hook, f"/source/{name}", f"destination/{name}")
            for name in expected_files
        ]

    @pytest.mark.parametrize(
        ("sftp_filenames", "expected_files", "expected_skipped"),
        [
            pytest.param(
                "*",
                ["a.csv", "link_to_file", "link_broken"],
                ["dir", "link_to_dir"],
                id="wildcard",
            ),
            pytest.param("link_", ["link_to_file", "link_broken"], ["link_to_dir"], id="prefix"),
        ],
    )
    @mock.patch.object(SFTPToS3Operator, "_upload_to_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.SSHHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.S3Hook", autospec=True)
    def test_execute_wildcard_or_prefix_follows_symlinks(
        self,
        mock_s3_hook_class,
        mock_ssh_hook_class,
        mock_upload_to_s3,
        sftp_filenames,
        expected_files,
        expected_skipped,
    ):
        """A symlink to a directory is skipped, a symlink to a file is copied, a broken one is kept."""
        mock_s3_hook = mock_s3_hook_class.return_value
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        sftp_client.listdir_attr.return_value = [
            _sftp_attr("a.csv", stat.S_IFREG | 0o644),
            _sftp_attr("dir", stat.S_IFDIR | 0o755),
            _sftp_attr("link_to_file", stat.S_IFLNK | 0o777),
            _sftp_attr("link_to_dir", stat.S_IFLNK | 0o777),
            _sftp_attr("link_broken", stat.S_IFLNK | 0o777),
        ]
        targets = {
            "/source/link_to_file": _sftp_attr("a.csv", stat.S_IFREG | 0o644),
            "/source/link_to_dir": _sftp_attr("dir", stat.S_IFDIR | 0o755),
        }

        def fake_stat(path):
            if path not in targets:
                raise FileNotFoundError(path)
            return targets[path]

        sftp_client.stat.side_effect = fake_stat
        operator = SFTPToS3Operator(
            task_id="test_follow_symlinks",
            s3_bucket=BUCKET,
            s3_key="destination/",
            sftp_path="/source",
            sftp_conn_id=SFTP_CONN_ID,
            sftp_filenames=sftp_filenames,
        )

        with mock.patch.object(operator.log, "info") as mock_log_info:
            operator.execute(None)

        assert mock_upload_to_s3.call_args_list == [
            mock.call(operator, sftp_client, mock_s3_hook, f"/source/{name}", f"destination/{name}")
            for name in expected_files
        ]
        assert sorted(call.args[0] for call in sftp_client.stat.call_args_list) == [
            "/source/link_broken",
            "/source/link_to_dir",
            "/source/link_to_file",
        ]
        mock_log_info.assert_any_call(mock.ANY, len(expected_skipped), "/source", expected_skipped, "")

    @mock.patch.object(SFTPToS3Operator, "_upload_to_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.SSHHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.S3Hook", autospec=True)
    def test_execute_prefix_does_not_stat_symlinks_outside_prefix(
        self, mock_s3_hook_class, mock_ssh_hook_class, mock_upload_to_s3
    ):
        """A symlink the prefix does not select is ignored, even when its target is not readable."""
        mock_s3_hook = mock_s3_hook_class.return_value
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        sftp_client.listdir_attr.return_value = [
            _sftp_attr("pre_a.csv", stat.S_IFREG | 0o644),
            _sftp_attr("pre_link", stat.S_IFLNK | 0o777),
            _sftp_attr("other_link", stat.S_IFLNK | 0o777),
            _sftp_attr("other_pre_link", stat.S_IFLNK | 0o777),
        ]

        def fake_stat(path):
            if path != "/source/pre_link":
                raise PermissionError(path)
            return _sftp_attr("pre_a.csv", stat.S_IFREG | 0o644)

        sftp_client.stat.side_effect = fake_stat
        operator = SFTPToS3Operator(
            task_id="test_prefix_unreadable_symlink",
            s3_bucket=BUCKET,
            s3_key="destination/",
            sftp_path="/source",
            sftp_conn_id=SFTP_CONN_ID,
            sftp_filenames="pre_",
        )

        with mock.patch.object(operator.log, "warning", autospec=True) as mock_log_warning:
            operator.execute(None)

        sftp_client.stat.assert_called_once_with("/source/pre_link")
        assert mock_upload_to_s3.call_args_list == [
            mock.call(operator, sftp_client, mock_s3_hook, f"/source/{name}", f"destination/{name}")
            for name in ["pre_a.csv", "pre_link"]
        ]
        mock_log_warning.assert_called_once_with(mock.ANY, 1, "pre_", ["other_pre_link"], "")

    @mock.patch.object(SFTPToS3Operator, "_upload_to_s3", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.SSHHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.S3Hook", autospec=True)
    def test_execute_logs_skipped_directories_sample(
        self, mock_s3_hook_class, mock_ssh_hook_class, mock_upload_to_s3
    ):
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        directories = [f"dir{i:02d}" for i in range(SKIPPED_SAMPLE_SIZE + 2)]
        sftp_client.listdir_attr.return_value = [
            _sftp_attr(name, stat.S_IFDIR | 0o755) for name in directories
        ] + [_sftp_attr("a.csv", stat.S_IFREG | 0o644)]
        operator = SFTPToS3Operator(
            task_id="test_log_skipped",
            s3_bucket=BUCKET,
            s3_key="destination/",
            sftp_path="/source",
            sftp_conn_id=SFTP_CONN_ID,
            sftp_filenames="*",
        )

        with mock.patch.object(operator.log, "info") as mock_log_info:
            operator.execute(None)

        mock_log_info.assert_any_call(
            mock.ANY,
            SKIPPED_SAMPLE_SIZE + 2,
            "/source",
            directories[:SKIPPED_SAMPLE_SIZE],
            " and 2 more",
        )
        assert [call.args[3] for call in mock_upload_to_s3.call_args_list] == ["/source/a.csv"]

    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.SSHHook", autospec=True)
    @mock.patch("airflow.providers.amazon.aws.transfers.sftp_to_s3.S3Hook", autospec=True)
    def test_execute_wildcard_broken_symlink_follows_fail_on_file_not_exist(
        self, mock_s3_hook_class, mock_ssh_hook_class
    ):
        """A broken symlink is handled like any missing file: skipped when fail_on_file_not_exist is False."""
        sftp_client = mock_ssh_hook_class.return_value.get_conn.return_value.open_sftp.return_value
        sftp_client.listdir_attr.return_value = [_sftp_attr("link_broken", stat.S_IFLNK | 0o777)]
        sftp_client.stat.side_effect = FileNotFoundError("/source/link_broken")
        operator = SFTPToS3Operator(
            task_id="test_broken_symlink",
            s3_bucket=BUCKET,
            s3_key="destination/",
            sftp_path="/source",
            sftp_conn_id=SFTP_CONN_ID,
            sftp_filenames="*",
            fail_on_file_not_exist=False,
        )

        operator.execute(None)

        sftp_client.get.assert_not_called()
        mock_s3_hook_class.return_value.load_file.assert_not_called()

        operator.fail_on_file_not_exist = True
        with pytest.raises(FileNotFoundError):
            operator.execute(None)

    def test_s3_conn_id_deprecated(self):
        """s3_conn_id is a deprecated alias for aws_conn_id and must raise DeprecationWarning."""
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            op = SFTPToS3Operator(
                task_id="test_deprecated",
                s3_bucket=BUCKET,
                s3_key=S3_KEY,
                sftp_path=SFTP_PATH,
                sftp_conn_id=SFTP_CONN_ID,
                s3_conn_id="my_legacy_conn",
            )
        deprecation_warnings = [
            w for w in caught if issubclass(w.category, AirflowProviderDeprecationWarning)
        ]
        assert len(deprecation_warnings) == 1
        assert "s3_conn_id" in str(deprecation_warnings[0].message)
        assert op.aws_conn_id == "my_legacy_conn"

    def test_aws_conn_id_default(self):
        """aws_conn_id defaults to 'aws_default' and no AirflowProviderDeprecationWarning is raised."""
        with warnings.catch_warnings(record=True) as caught:
            warnings.simplefilter("always")
            op = SFTPToS3Operator(
                task_id="test_default",
                s3_bucket=BUCKET,
                s3_key=S3_KEY,
                sftp_path=SFTP_PATH,
                sftp_conn_id=SFTP_CONN_ID,
            )
        deprecation_warnings = [
            w for w in caught if issubclass(w.category, AirflowProviderDeprecationWarning)
        ]
        assert not deprecation_warnings
        assert op.aws_conn_id == "aws_default"

    @pytest.mark.parametrize(
        ("kwargs", "expected"),
        [
            ({}, {"replace": False, "encrypt": False, "gzip": False, "acl_policy": None}),
            (
                {"replace": True, "encrypt": True, "gzip": True, "acl_policy": "bucket-owner-full-control"},
                {
                    "replace": True,
                    "encrypt": True,
                    "gzip": True,
                    "acl_policy": "bucket-owner-full-control",
                },
            ),
        ],
    )
    def test_s3_upload_options(self, kwargs, expected):
        """replace/encrypt/gzip/acl_policy are stored and default to False/None."""
        op = SFTPToS3Operator(
            task_id="test_options",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            **kwargs,
        )
        assert op.replace == expected["replace"]
        assert op.encrypt == expected["encrypt"]
        assert op.gzip == expected["gzip"]
        assert op.acl_policy == expected["acl_policy"]

    @pytest.mark.parametrize(
        ("sftp_filenames", "s3_filenames"),
        [
            (None, None),
            ("*", None),
            ("prefix_", "renamed_"),
            (["a.csv", "b.csv"], ["x.csv", "y.csv"]),
        ],
    )
    def test_multi_file_params(self, sftp_filenames, s3_filenames):
        """sftp_filenames and s3_filenames are stored correctly."""
        op = SFTPToS3Operator(
            task_id="test_multi",
            s3_bucket=BUCKET,
            s3_key=S3_KEY,
            sftp_path=SFTP_PATH,
            sftp_conn_id=SFTP_CONN_ID,
            sftp_filenames=sftp_filenames,
            s3_filenames=s3_filenames,
        )
        assert op.sftp_filenames == sftp_filenames
        assert op.s3_filenames == s3_filenames
