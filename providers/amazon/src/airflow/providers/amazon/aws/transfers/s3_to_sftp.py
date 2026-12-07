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

import posixpath
import stat
from collections.abc import Sequence
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING
from urllib.parse import urlsplit

from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.utils import validate_destination_path
from airflow.providers.common.compat.sdk import BaseOperator
from airflow.providers.ssh.hooks.ssh import SSHHook

if TYPE_CHECKING:
    import paramiko

    from airflow.sdk import Context


SKIPPED_SAMPLE_SIZE = 10


class S3ToSFTPOperator(BaseOperator):
    """
    This operator enables the transferring of files from S3 to a SFTP server.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:S3ToSFTPOperator`

    :param sftp_conn_id: The sftp connection id. The name or identifier for
        establishing a connection to the SFTP server.
    :param sftp_path: The sftp remote path. For a single file it must include the
        file path. For multiple files it is the destination directory path and must
        end with ``"/"``.
    :param sftp_remote_host: The remote host of the SFTP server. Overrides host in
        Connection.
    :param aws_conn_id: The Airflow connection used for AWS credentials.
        If this is None or empty then the default boto3 behaviour is used. If
        running Airflow in a distributed manner and aws_conn_id is None or
        empty, then default boto3 configuration would be used (and must be
        maintained on each worker node).
    :param s3_bucket: The targeted s3 bucket. This is the S3 bucket from
        where the file is downloaded.
    :param s3_key: The targeted s3 key. For a single file it must include the file
        path. For multiple files it is the key prefix (directory) and must end with
        ``"/"``.
    :param s3_filenames: Only used if you want to move multiple files. You can pass
        a list with exact key suffixes present under the s3_key prefix, or a string
        prefix that all filenames must match. The prefix applies to the file name, the
        last segment of each key under s3_key. Use ``"*"`` to move all objects under
        the s3_key prefix; the directory of each file is created on the SFTP server
        with any missing parents, whether or not S3 has a folder marker for it, and so
        is each folder marker, a key ending in ``"/"`` such as the S3 console creates,
        so empty folders are kept. A string prefix does not select folder markers and
        creates no directory, so the destination directory of a nested file must exist.
    :param sftp_filenames: Only used if you want to move multiple files and name them
        differently at the destination. It can be a list of filenames or a string
        prefix that replaces the s3 prefix.
    :param confirm: specify if the SFTP operation should be confirmed, defaults to True.
        When True, a stat will be performed on the remote file after upload to verify
        the file size matches and confirm successful transfer.
    :param fail_on_file_not_exist: If True, operator fails when a source S3 key does not
        exist. If False, the operator logs a warning and skips the transfer. Default is True.
    """

    template_fields: Sequence[str] = (
        "s3_key",
        "sftp_path",
        "s3_bucket",
        "s3_filenames",
        "sftp_filenames",
        "sftp_conn_id",
        "aws_conn_id",
    )

    def __init__(
        self,
        *,
        s3_bucket: str,
        s3_key: str,
        sftp_path: str,
        sftp_conn_id: str = "ssh_default",
        sftp_remote_host: str = "",
        aws_conn_id: str | None = "aws_default",
        s3_filenames: str | list[str] | None = None,
        sftp_filenames: str | list[str] | None = None,
        confirm: bool = True,
        fail_on_file_not_exist: bool = True,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.sftp_conn_id = sftp_conn_id
        self.sftp_path = sftp_path
        self.s3_bucket = s3_bucket
        self.s3_key = s3_key
        self.sftp_remote_host = sftp_remote_host
        self.aws_conn_id = aws_conn_id
        self.s3_filenames = s3_filenames
        self.sftp_filenames = sftp_filenames
        self.confirm = confirm
        self.fail_on_file_not_exist = fail_on_file_not_exist

    @staticmethod
    def get_s3_key(s3_key: str) -> str:
        """Parse the correct format for S3 keys regardless of how the S3 url is passed."""
        parsed_s3_key = urlsplit(s3_key)
        return parsed_s3_key.path.lstrip("/")

    def _download_from_s3(
        self,
        sftp_client: paramiko.SFTPClient,
        s3_hook: S3Hook,
        s3_key: str,
        sftp_path: str,
    ) -> None:
        validate_destination_path(sftp_path, self.sftp_path, base_name="sftp_path")
        if not s3_hook.check_for_key(s3_key, self.s3_bucket):
            if self.fail_on_file_not_exist:
                raise FileNotFoundError(f"Key {s3_key!r} not found in S3 bucket {self.s3_bucket!r}")
            self.log.info("Key %s not found in S3. Skipping transfer.", s3_key)
            return
        with NamedTemporaryFile("w") as f:
            s3_hook.get_conn().download_file(self.s3_bucket, s3_key, f.name)
            sftp_client.put(f.name, sftp_path, confirm=self.confirm)

    def _create_directory(
        self, sftp_client: paramiko.SFTPClient, s3_key: str, sftp_path: str, known_dirs: set[str]
    ) -> None:
        validate_destination_path(sftp_path, self.sftp_path, base_name="sftp_path")
        self.log.info("Creating directory %s for folder marker s3://%s/%s", sftp_path, self.s3_bucket, s3_key)
        self._create_remote_dirs(sftp_client, posixpath.normpath(sftp_path), known_dirs)

    def _create_parent_directory(
        self, sftp_client: paramiko.SFTPClient, sftp_path: str, known_dirs: set[str]
    ) -> None:
        """
        Create the directory a file is stored in, as ``GCSToSFTPOperator`` does.

        A nested key then lands whether or not S3 has a folder marker for its directory.
        """
        validate_destination_path(sftp_path, self.sftp_path, base_name="sftp_path")
        parent = posixpath.dirname(posixpath.normpath(sftp_path))
        if parent:
            self._create_remote_dirs(sftp_client, parent, known_dirs)

    @classmethod
    def _create_remote_dirs(cls, sftp_client: paramiko.SFTPClient, path: str, known_dirs: set[str]) -> None:
        """
        Create ``path`` and any missing parents, accepting a directory that already exists.

        ``known_dirs`` holds the directories found or created earlier in the run, so each
        directory costs one ``stat``.
        """
        if path in known_dirs:
            return
        try:
            mode = sftp_client.stat(path).st_mode
        except FileNotFoundError:
            parent = posixpath.dirname(path)
            if parent and parent != path:
                cls._create_remote_dirs(sftp_client, parent, known_dirs)
            sftp_client.mkdir(path)
        else:
            if not stat.S_ISDIR(mode):
                raise FileExistsError(
                    f"Cannot create directory {path!r} on the SFTP server: a file exists there."
                )
        known_dirs.add(path)

    def execute(self, context: Context) -> None:
        self.s3_key = self.get_s3_key(self.s3_key)

        # SSHHook will handle a None/"" sftp_remote_host
        ssh_hook = SSHHook(ssh_conn_id=self.sftp_conn_id, remote_host=self.sftp_remote_host)
        s3_hook = S3Hook(self.aws_conn_id)
        sftp_client = ssh_hook.get_conn().open_sftp()

        if self.s3_filenames:
            if isinstance(self.s3_filenames, str):
                self.log.info("Getting files in s3://%s/%s", self.s3_bucket, self.s3_key)
                all_keys = s3_hook.list_keys(bucket_name=self.s3_bucket, prefix=self.s3_key) or []
                # A key ending in "/" is a folder marker, such as the S3 console creates for each
                # folder. It has no file name for a prefix to match, and an SFTP server cannot
                # store a file at a path ending in "/", so it is never transferred as a file.
                folder_markers = [k for k in all_keys if k.endswith("/")]
                filenames = [k[len(self.s3_key) :] for k in all_keys if not k.endswith("/")]
                s3_prefix: str = self.s3_filenames
                known_dirs: set[str] = set()
                if s3_prefix == "*":
                    # The parent of each file is created below; markers add the empty folders.
                    for marker in folder_markers:
                        self._create_directory(
                            sftp_client, marker, self.sftp_path + marker[len(self.s3_key) :], known_dirs
                        )
                    files = filenames
                else:
                    # ``list_keys`` recurses, so the prefix applies to the file name, while the
                    # substring test mirrors the old rule over the whole relative key.
                    files = [f for f in filenames if posixpath.basename(f).startswith(s3_prefix)]
                    dropped = [
                        f
                        for f in filenames
                        if s3_prefix in f and not posixpath.basename(f).startswith(s3_prefix)
                    ]
                    if dropped:
                        omitted = len(dropped) - SKIPPED_SAMPLE_SIZE
                        self.log.warning(
                            "%d file(s) contain %r but are not selected, because a string prefix "
                            "matches only at the start of the filename: %s%s",
                            len(dropped),
                            s3_prefix,
                            dropped[:SKIPPED_SAMPLE_SIZE],
                            f" and {omitted} more" if omitted > 0 else "",
                        )

                for file in files:
                    self.log.info("Moving file %s", file)
                    if self.sftp_filenames and isinstance(self.sftp_filenames, str):
                        name = posixpath.basename(file)
                        sftp_filename = posixpath.join(
                            posixpath.dirname(file), name.replace(s3_prefix, self.sftp_filenames, 1)
                        )
                    else:
                        sftp_filename = file
                    if s3_prefix == "*":
                        self._create_parent_directory(sftp_client, self.sftp_path + sftp_filename, known_dirs)
                    self._download_from_s3(
                        sftp_client,
                        s3_hook,
                        self.s3_key + file,
                        self.sftp_path + sftp_filename,
                    )
            else:
                if self.sftp_filenames:
                    for s3_file, sftp_file in zip(self.s3_filenames, self.sftp_filenames):
                        self._download_from_s3(
                            sftp_client,
                            s3_hook,
                            self.s3_key + s3_file,
                            self.sftp_path + sftp_file,
                        )
                else:
                    for s3_file in self.s3_filenames:
                        self._download_from_s3(
                            sftp_client,
                            s3_hook,
                            self.s3_key + s3_file,
                            self.sftp_path + s3_file,
                        )
        else:
            self._download_from_s3(sftp_client, s3_hook, self.s3_key, self.sftp_path)
