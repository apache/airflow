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
from concurrent.futures import ThreadPoolExecutor
from unittest import mock

import pytest
from azure.core import MatchConditions
from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
from azure.storage.filedatalake import DataLakeFileClient, FileProperties, FileSystemClient

from airflow.exceptions import AirflowProviderDeprecationWarning
from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeStorageV2Hook
from airflow.providers.microsoft.azure.transfers.local_to_adls import LocalFilesystemToADLSOperator

MODULE = "airflow.providers.microsoft.azure.transfers.local_to_adls"
TASK_ID = "test-adls-upload-operator"
FILE_SYSTEM = "myfilesystem"
CONN_ID = "adls_conn"
IF_MISSING = {"match_condition": MatchConditions.IfMissing}
CHUNK = {"chunk_size": 4194304}
# The hook uploads into the file it has just created, on condition that nobody changed it since.
CREATED_FILE = {"etag": "created", "match_condition": MatchConditions.IfNotModified}


@pytest.fixture
def file_system():
    """
    Patch the file system of the Gen2 hook and record each file created and each upload, with its options.

    Names in ``existing`` exist as files, names in ``directories`` as directories, and uploads to names in
    ``failing`` raise. As on ADLS, creating a file makes it exist, and so does ``upload_data`` with
    ``overwrite``, which creates the file before it writes the content.
    """
    fs = mock.create_autospec(FileSystemClient, instance=True)
    fs.uploaded = {}
    fs.created = {}
    fs.existing = set()
    fs.directories = set()
    fs.failing = set()
    fs.attempted = []

    def upload_data(name, data, **kwargs):
        fs.attempted.append(name)
        if kwargs.get("overwrite"):
            fs.existing.add(name)
        if name in fs.failing:
            raise HttpResponseError(f"cannot write {name}")
        fs.uploaded[name] = (data.read(), kwargs)

    def create_file(name, **kwargs):
        fs.created[name] = kwargs
        fs.existing.add(name)
        return {"etag": "created"}

    def get_file_properties(name):
        if name in fs.directories:
            return FileProperties(metadata={"hdi_isfolder": "true"})
        if name in fs.existing:
            return FileProperties(metadata={})
        raise ResourceNotFoundError("missing")

    def get_file_client(name):
        client = mock.create_autospec(DataLakeFileClient, instance=True)
        client.upload_data.side_effect = lambda data, **kwargs: upload_data(name, data, **kwargs)
        client.get_file_properties.side_effect = lambda: get_file_properties(name)
        client.create_file.side_effect = lambda **kwargs: create_file(name, **kwargs)
        client.delete_file.side_effect = lambda **kwargs: fs.existing.discard(name)
        client.exists.side_effect = lambda: name in fs.existing | fs.directories
        return client

    fs.get_file_client.side_effect = get_file_client
    with mock.patch.object(
        AzureDataLakeStorageV2Hook, "get_file_system", autospec=True, return_value=fs
    ) as mock_get_file_system:
        fs.get_file_system = mock_get_file_system
        yield fs


def make_operator(local_path, remote_path="remote", **kwargs):
    return LocalFilesystemToADLSOperator(
        task_id=TASK_ID,
        file_system_name=FILE_SYSTEM,
        local_path=str(local_path),
        remote_path=remote_path,
        azure_data_lake_conn_id=CONN_ID,
        **kwargs,
    )


def make_tree(root):
    (root / "sub").mkdir(parents=True)
    (root / "empty").mkdir()
    (root / "a.csv").write_bytes(b"a")
    (root / "b.txt").write_bytes(b"b")
    (root / "sub" / "c.csv").write_bytes(b"c")


def contents(file_system):
    return {name: content for name, (content, _) in file_system.uploaded.items()}


class TestLocalFilesystemToADLSOperator:
    def test_uploads_a_single_file_to_the_remote_path(self, file_system, tmp_path):
        local = tmp_path / "a.csv"
        local.write_bytes(b"a")

        make_operator(local, remote_path="dir/target.csv").execute(None)

        assert {
            (call.args[0].conn_id, call.args[1]) for call in file_system.get_file_system.call_args_list
        } == {(CONN_ID, FILE_SYSTEM)}
        assert contents(file_system) == {"dir/target.csv": b"a"}
        file_system.create_directory.assert_not_called()

    @pytest.mark.parametrize(
        ("remote_path", "directories", "existing", "expected"),
        [
            pytest.param("reports", {"reports"}, set(), "reports/a.csv", id="existing-directory"),
            pytest.param("reports", set(), {"reports"}, "reports", id="existing-file"),
            pytest.param("", set(), set(), "a.csv", id="file-system-root"),
        ],
    )
    def test_a_single_file_sent_to_an_existing_directory_goes_inside(
        self, file_system, tmp_path, remote_path, directories, existing, expected
    ):
        local = tmp_path / "a.csv"
        local.write_bytes(b"a")
        file_system.directories = directories
        file_system.existing = existing

        make_operator(local, remote_path=remote_path).execute(None)

        assert contents(file_system) == {expected: b"a"}

    def test_uploads_a_folder_with_its_subfolders_and_empty_folders(self, file_system, tmp_path):
        make_tree(tmp_path / "data")

        make_operator(tmp_path / "data").execute(None)

        assert contents(file_system) == {"remote/a.csv": b"a", "remote/b.txt": b"b", "remote/sub/c.csv": b"c"}
        file_system.create_directory.assert_called_once_with("remote/empty")

    def test_creates_the_remote_path_for_an_empty_local_folder(self, file_system, tmp_path):
        (tmp_path / "data").mkdir()

        make_operator(tmp_path / "data").execute(None)

        assert file_system.uploaded == {}
        file_system.create_directory.assert_called_once_with("remote")

    @pytest.mark.parametrize(
        ("pattern", "expected"),
        [
            pytest.param("*.csv", {"remote/a.csv": b"a"}, id="files"),
            pytest.param("s*", {"remote/sub/c.csv": b"c"}, id="matched-folder"),
        ],
    )
    def test_uploads_glob_matches_relative_to_the_glob_free_prefix(
        self, file_system, tmp_path, pattern, expected
    ):
        make_tree(tmp_path / "data")

        make_operator(tmp_path / "data" / pattern).execute(None)

        assert contents(file_system) == expected

    def test_an_existing_path_with_glob_characters_is_uploaded_as_is(self, file_system, tmp_path):
        (tmp_path / "report[1].csv").write_bytes(b"literal")
        (tmp_path / "report1.csv").write_bytes(b"other")

        make_operator(tmp_path / "report[1].csv").execute(None)

        assert contents(file_system) == {"remote": b"literal"}

    @pytest.mark.parametrize(
        ("overwrite", "condition"),
        [pytest.param(True, {}, id="overwrite"), pytest.param(False, IF_MISSING, id="no-overwrite")],
    )
    def test_creates_a_file_only_when_missing_unless_overwriting(
        self, file_system, tmp_path, overwrite, condition
    ):
        local = tmp_path / "a.csv"
        local.write_bytes(b"a")

        make_operator(local, overwrite=overwrite, extra_upload_options={"max_concurrency": 4}).execute(None)

        assert file_system.created == {"remote": condition}
        assert file_system.uploaded == {"remote": (b"a", {**CHUNK, "max_concurrency": 4, **CREATED_FILE})}

    @pytest.mark.parametrize(
        ("kwargs", "chunk_size"),
        [
            pytest.param({"blocksize": 1024}, 1024, id="blocksize"),
            pytest.param(
                {"blocksize": 1024, "extra_upload_options": {"chunk_size": 2048}}, 2048, id="option-wins"
            ),
        ],
    )
    def test_sends_blocksize_as_chunk_size(self, file_system, tmp_path, kwargs, chunk_size):
        local = tmp_path / "a.csv"
        local.write_bytes(b"a")

        make_operator(local, **kwargs).execute(None)

        assert file_system.uploaded["remote"][1]["chunk_size"] == chunk_size

    @pytest.mark.parametrize(
        ("overwrite", "condition"),
        [pytest.param(True, {}, id="overwrite"), pytest.param(False, IF_MISSING, id="no-overwrite")],
    )
    def test_creates_an_empty_file_explicitly(self, file_system, tmp_path, overwrite, condition):
        (tmp_path / "_SUCCESS").write_bytes(b"")
        options = {"metadata": {"source": "airflow"}, "permissions": "rwx------", "max_concurrency": 4}

        make_operator(tmp_path / "_SUCCESS", overwrite=overwrite, extra_upload_options=options).execute(None)

        assert file_system.created == {
            "remote": {**condition, "metadata": {"source": "airflow"}, "permissions": "rwx------"}
        }
        assert file_system.uploaded == {"remote": (b"", {**CHUNK, "max_concurrency": 4, **CREATED_FILE})}

    def test_tries_every_file_and_raises_the_first_failure(self, file_system, tmp_path):
        make_tree(tmp_path / "data")
        file_system.failing = {"remote/a.csv", "remote/sub/c.csv"}

        with pytest.raises(HttpResponseError, match="cannot write remote/a.csv"):
            make_operator(tmp_path / "data", nthreads=1).execute(None)

        assert file_system.attempted == ["remote/a.csv", "remote/b.txt", "remote/sub/c.csv"]
        assert contents(file_system) == {"remote/b.txt": b"b"}

    def test_a_retry_uploads_a_file_whose_upload_failed_without_overwrite(self, file_system, tmp_path):
        local = tmp_path / "a.csv"
        local.write_bytes(b"a")
        file_system.failing = {"remote"}

        with pytest.raises(HttpResponseError, match="cannot write remote"):
            make_operator(local, overwrite=False).execute(None)

        assert "remote" not in file_system.existing
        file_system.failing = set()

        make_operator(local, overwrite=False).execute(None)

        assert contents(file_system) == {"remote": b"a"}

    def test_uploads_nothing_when_a_target_exists_and_not_overwriting(self, file_system, tmp_path):
        make_tree(tmp_path / "data")
        file_system.existing = {"remote/b.txt", "remote/sub/c.csv"}

        with pytest.raises(FileExistsError, match="nothing was uploaded: remote/b.txt, remote/sub/c.csv"):
            make_operator(tmp_path / "data", overwrite=False).execute(None)

        assert file_system.uploaded == {}
        file_system.create_directory.assert_not_called()

    def test_uploads_nothing_when_an_empty_folder_target_is_a_file_and_not_overwriting(
        self, file_system, tmp_path
    ):
        make_tree(tmp_path / "data")
        file_system.existing = {"remote/empty"}

        with pytest.raises(FileExistsError, match="nothing was uploaded: remote/empty"):
            make_operator(tmp_path / "data", overwrite=False).execute(None)

        assert file_system.uploaded == {}
        file_system.create_directory.assert_not_called()

    def test_creates_an_empty_folder_over_an_existing_directory_when_not_overwriting(
        self, file_system, tmp_path
    ):
        make_tree(tmp_path / "data")
        file_system.directories = {"remote/empty"}

        make_operator(tmp_path / "data", overwrite=False).execute(None)

        assert set(contents(file_system)) == {"remote/a.csv", "remote/b.txt", "remote/sub/c.csv"}
        file_system.create_directory.assert_called_once_with("remote/empty")

    @mock.patch(f"{MODULE}.ThreadPoolExecutor", autospec=True, side_effect=ThreadPoolExecutor)
    def test_uploads_nthreads_files_at_once(self, mock_executor, file_system, tmp_path):
        make_tree(tmp_path / "data")

        make_operator(tmp_path / "data", nthreads=8).execute(None)

        mock_executor.assert_called_once_with(max_workers=8)
        assert len(file_system.uploaded) == 3

    @pytest.mark.skipif(os.geteuid() == 0, reason="root can read a folder without permissions")
    def test_raises_for_a_folder_it_cannot_read(self, file_system, tmp_path):
        make_tree(tmp_path / "data")
        locked = tmp_path / "data" / "locked"
        locked.mkdir()
        (locked / "secret.csv").write_bytes(b"s")
        locked.chmod(0)
        try:
            with pytest.raises(PermissionError):
                make_operator(tmp_path / "data").execute(None)
        finally:
            locked.chmod(0o755)

    @pytest.mark.parametrize(
        "local_path",
        [pytest.param("missing.csv", id="missing-file"), pytest.param("*.parquet", id="no-glob-match")],
    )
    def test_raises_when_nothing_matches(self, file_system, tmp_path, local_path):
        with pytest.raises(FileNotFoundError, match="No local files match"):
            make_operator(tmp_path / local_path).execute(None)

    def test_raises_for_recursive_glob(self, file_system):
        with pytest.raises(ValueError, match="Recursive glob patterns using `\\*\\*` are not supported"):
            make_operator("test/**").execute(None)

    def test_buffersize_is_deprecated(self):
        with pytest.warns(AirflowProviderDeprecationWarning, match="only applied to ADLS Gen1"):
            make_operator("a.csv", buffersize=8)
