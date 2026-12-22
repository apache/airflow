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

from typing import TYPE_CHECKING
from unittest import mock
from unittest.mock import PropertyMock

import pytest
from azure.core import MatchConditions
from azure.core.exceptions import (
    HttpResponseError,
    ResourceExistsError,
    ResourceModifiedError,
    ServiceRequestError,
)
from azure.core.pipeline.policies._universal import ProxyPolicy
from azure.identity.aio import (
    ClientSecretCredential as AsyncClientSecretCredential,
    DefaultAzureCredential as AsyncDefaultAzureCredential,
)
from azure.storage.filedatalake import DataLakeFileClient, FileSystemClient
from azure.storage.filedatalake._models import FileSystemProperties
from azure.storage.filedatalake.aio import (
    DataLakeFileClient as AsyncDataLakeFileClient,
    DataLakeServiceClient as AsyncDataLakeServiceClient,
    FileSystemClient as AsyncFileSystemClient,
)

from airflow.models import Connection
from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeStorageV2Hook

if TYPE_CHECKING:
    from azure.storage.filedatalake import DataLakeServiceClient

MODULE = "airflow.providers.microsoft.azure.hooks.data_lake"
CREATED_FILE = {"etag": "created", "match_condition": MatchConditions.IfNotModified}
STALE_FILE = {"etag": "stale", "match_condition": MatchConditions.IfNotModified}


@pytest.fixture
def connection_without_tenant(create_mock_connections):
    create_mock_connections(
        Connection(
            conn_id="adl_test_key_without_tenant",
            conn_type="azure_data_lake",
            login="client_id",
            password="client secret",
            extra={"account_name": "accountname"},
        )
    )


@pytest.fixture
def connection(create_mock_connections):
    create_mock_connections(
        Connection(
            conn_id="adl_test_key",
            conn_type="azure_data_lake",
            login="client_id",
            password="client secret",
            extra={"tenant": "tenant", "account_name": "accountname"},
        )
    )


class TestAzureDataLakeHook:
    @pytest.fixture(autouse=True)
    def setup_connections(self, create_mock_connections):
        create_mock_connections(
            Connection(
                conn_id="adl_test_key",
                conn_type="azure_data_lake",
                login="client_id",
                password="client secret",
                extra={"tenant": "tenant", "account_name": "accountname"},
            )
        )

    @mock.patch(f"{MODULE}.core.AzureDLFileSystem", autospec=True)
    @mock.patch(f"{MODULE}.ClientSecretCredential", autospec=True)
    def test_conn_with_tenant_uses_client_secret_credential(self, mock_credential, mock_filesystem):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key")

        assert hook.get_conn() is mock_filesystem.return_value
        mock_credential.assert_called_once_with(
            tenant_id="tenant", client_id="client_id", client_secret="client secret"
        )
        mock_filesystem.assert_called_once_with(mock_credential.return_value, store_name="accountname")

    @pytest.mark.usefixtures("connection_without_tenant")
    @mock.patch(f"{MODULE}.core.AzureDLFileSystem", autospec=True)
    @mock.patch(f"{MODULE}.get_sync_default_azure_credential", autospec=True)
    def test_conn_without_tenant_uses_default_azure_credential(self, mock_credential, mock_filesystem):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key_without_tenant")

        assert hook.get_conn() is mock_filesystem.return_value
        mock_credential.assert_called_once_with(
            managed_identity_client_id=None, workload_identity_tenant_id=None
        )
        mock_filesystem.assert_called_once_with(mock_credential.return_value, store_name="accountname")

    @pytest.mark.usefixtures("connection")
    @mock.patch(f"{MODULE}.core.AzureDLFileSystem", autospec=True)
    def test_check_for_blob(self, mock_filesystem):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        mocked_glob = mock_filesystem.return_value.glob
        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key")
        hook.check_for_file("file_path")
        mocked_glob.assert_called()

    @pytest.mark.usefixtures("connection")
    @mock.patch(f"{MODULE}.multithread.ADLUploader", autospec=True)
    def test_upload_file(self, mock_uploader):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key")
        hook.upload_file(
            local_path="tests/hooks/test_adl_hook.py",
            remote_path="/test_adl_hook.py",
            nthreads=64,
            overwrite=True,
            buffersize=4194304,
            blocksize=4194304,
        )
        mock_uploader.assert_called_once_with(
            hook.get_conn(),
            lpath="tests/hooks/test_adl_hook.py",
            rpath="/test_adl_hook.py",
            nthreads=64,
            overwrite=True,
            buffersize=4194304,
            blocksize=4194304,
        )

    @pytest.mark.usefixtures("connection")
    @mock.patch(f"{MODULE}.multithread.ADLDownloader", autospec=True)
    def test_download_file(self, mock_downloader):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key")
        hook.download_file(
            local_path="test_adl_hook.py",
            remote_path="/test_adl_hook.py",
            nthreads=64,
            overwrite=True,
            buffersize=4194304,
            blocksize=4194304,
        )
        mock_downloader.assert_called_once_with(
            hook.get_conn(),
            lpath="test_adl_hook.py",
            rpath="/test_adl_hook.py",
            nthreads=64,
            overwrite=True,
            buffersize=4194304,
            blocksize=4194304,
        )

    @pytest.mark.usefixtures("connection")
    @mock.patch(f"{MODULE}.core.AzureDLFileSystem", autospec=True)
    def test_list_glob(self, mock_fs):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key")
        hook.list("file_path/*")
        mock_fs.return_value.glob.assert_called_once_with("file_path/*")

    @pytest.mark.usefixtures("connection")
    @mock.patch(f"{MODULE}.core.AzureDLFileSystem", autospec=True)
    def test_list_walk(self, mock_fs):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key")
        hook.list("file_path/some_folder/")
        mock_fs.return_value.walk.assert_called_once_with("file_path/some_folder/")

    @pytest.mark.usefixtures("connection")
    @mock.patch(f"{MODULE}.core.AzureDLFileSystem", autospec=True)
    def test_remove(self, mock_fs):
        from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeHook

        hook = AzureDataLakeHook(azure_data_lake_conn_id="adl_test_key")
        hook.remove("filepath", True)
        mock_fs.return_value.remove.assert_called_once_with("filepath", recursive=True)


class TestAzureDataLakeStorageV2Hook:
    def setup_class(self) -> None:
        self.conn_id: str = "adls_conn_id1"
        self.file_system_name = "test_file_system"
        self.directory_name = "test_directory"
        self.file_name = "test_file_name"

    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_create_file_system(self, mock_conn):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.create_file_system("test_file_system")
        expected_calls = [mock.call().create_file_system(file_system=self.file_system_name)]
        mock_conn.assert_has_calls(expected_calls)

    @mock.patch(f"{MODULE}.FileSystemClient")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_get_file_system(self, mock_conn, mock_file_system):
        mock_conn.return_value.get_file_system_client.return_value = mock_file_system
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        result = hook.get_file_system(self.file_system_name)
        assert result == mock_file_system

    @mock.patch(f"{MODULE}.DataLakeDirectoryClient")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_file_system")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_create_directory(self, mock_conn, mock_get_file_system, mock_directory_client):
        mock_get_file_system.return_value.create_directory.return_value = mock_directory_client
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        result = hook.create_directory(self.file_system_name, self.directory_name)
        assert result == mock_directory_client

    @mock.patch(f"{MODULE}.DataLakeDirectoryClient")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_file_system")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_get_directory(self, mock_conn, mock_get_file_system, mock_directory_client):
        mock_get_file_system.return_value.get_directory_client.return_value = mock_directory_client
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        result = hook.get_directory_client(self.file_system_name, self.directory_name)
        assert result == mock_directory_client

    @mock.patch(f"{MODULE}.DataLakeFileClient")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_file_system")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_create_file(self, mock_conn, mock_get_file_system, mock_file_client):
        mock_get_file_system.return_value.create_file.return_value = mock_file_client
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        result = hook.create_file(self.file_system_name, self.file_name)
        assert result == mock_file_client

    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_delete_file_system(self, mock_conn):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.delete_file_system(self.file_system_name)
        expected_calls = [mock.call().delete_file_system(self.file_system_name)]
        mock_conn.assert_has_calls(expected_calls)

    @mock.patch(f"{MODULE}.DataLakeDirectoryClient")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_delete_directory(self, mock_conn, mock_directory_client):
        mock_conn.return_value.get_directory_client.return_value = mock_directory_client
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.delete_directory(self.file_system_name, self.directory_name)
        expected_calls = [
            mock.call()
            .get_file_system_client(self.file_system_name)
            .get_directory_client(self.directory_name)
            .delete_directory()
        ]
        mock_conn.assert_has_calls(expected_calls)

    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_list_file_system(self, mock_conn):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.list_file_system(prefix="prefix")
        mock_conn.return_value.list_file_systems.assert_called_once_with(
            name_starts_with="prefix", include_metadata=False
        )

    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_file_system")
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_list_files_directory(self, mock_conn, mock_get_file_system):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.list_files_directory(self.file_system_name, self.directory_name)
        mock_get_file_system.return_value.get_paths.assert_called_once_with(self.directory_name)

    @pytest.mark.parametrize(
        argnames="list_file_systems_result",
        argvalues=[iter([FileSystemProperties]), iter([])],
    )
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_connection_success(self, mock_conn, list_file_systems_result):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.get_conn().list_file_systems.return_value = list_file_systems_result
        status, msg = hook.test_connection()

        assert status is True
        assert msg == "Successfully connected to ADLS Gen2 Storage."

    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_conn")
    def test_connection_failure(self, mock_conn):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.get_conn().list_file_systems = PropertyMock(side_effect=Exception("Authentication failed."))
        status, msg = hook.test_connection()

        assert status is False
        assert msg == "Authentication failed."

    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_connection")
    def test_proxies_passed_to_credentials(self, mock_conn):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        mock_conn.return_value = Connection(
            conn_id=self.conn_id,
            login="client_id",
            password="secret",
            extra={
                "tenant_id": "tenant-id",
                "proxies": {"https": "https://proxy:80"},
                "account_url": "https://onelake.dfs.fabric.microsoft.com",
            },
        )
        conn: DataLakeServiceClient = hook.get_conn()

        assert conn is not None
        assert conn.primary_endpoint == "https://onelake.dfs.fabric.microsoft.com/"
        assert conn.primary_hostname == "onelake.dfs.fabric.microsoft.com"
        assert conn.scheme == "https"
        assert conn.url == "https://onelake.dfs.fabric.microsoft.com/"
        assert conn.credential._client_id == "client_id"
        assert conn.credential._client_credential == "secret"
        assert self.find_policy(conn, ProxyPolicy) is not None
        assert self.find_policy(conn, ProxyPolicy).proxies["https"] == "https://proxy:80"

    @pytest.fixture
    def file_client(self):
        """The file client load_bytes() gets from the hook, for a file it creates with the etag ``created``."""
        file_client = mock.create_autospec(DataLakeFileClient, instance=True)
        file_client.create_file.return_value = {"etag": "created"}
        file_system = mock.create_autospec(FileSystemClient, instance=True)
        file_system.get_file_client.return_value = file_client
        with mock.patch.object(
            AzureDataLakeStorageV2Hook, "get_file_system", autospec=True, return_value=file_system
        ) as mock_get_file_system:
            yield file_client
        mock_get_file_system.assert_called_once_with(mock.ANY, self.file_system_name)
        file_system.get_file_client.assert_called_once_with("dir/file.jsonl")

    def load_bytes(self, data=b"data", **kwargs):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.load_bytes(self.file_system_name, "dir/file.jsonl", data, **kwargs)

    @pytest.mark.parametrize("data", [b"data", b""])
    def test_load_bytes_replaces_the_file(self, file_client, data):
        self.load_bytes(data, overwrite=True)

        file_client.create_file.assert_called_once_with()
        file_client.upload_data.assert_called_once_with(data, **CREATED_FILE)

    @pytest.mark.parametrize("data", [b"data", b""])
    def test_load_bytes_creates_the_file_when_it_is_absent(self, file_client, data):
        self.load_bytes(data)

        file_client.create_file.assert_called_once_with(match_condition=MatchConditions.IfMissing)
        file_client.upload_data.assert_called_once_with(data, **CREATED_FILE)

    @pytest.mark.parametrize(
        ("error", "kwargs"),
        [
            pytest.param(ResourceExistsError, {}, id="existing file"),
            pytest.param(ResourceModifiedError, {"overwrite": True, **STALE_FILE}, id="stale etag"),
        ],
    )
    @pytest.mark.parametrize("data", [b"data", b""])
    def test_load_bytes_leaves_the_file_as_it_is(self, file_client, data, error, kwargs):
        file_client.create_file.side_effect = error("The file is not created.")

        with pytest.raises(error):
            self.load_bytes(data, **kwargs)

        file_client.upload_data.assert_not_called()
        file_client.delete_file.assert_not_called()

    @pytest.mark.parametrize("data", [b"data", b""])
    def test_load_bytes_replaces_the_file_under_the_conditions_of_the_caller(self, file_client, data):
        self.load_bytes(data, overwrite=True, lease="lease-id", **STALE_FILE)

        file_client.create_file.assert_called_once_with(lease="lease-id", **STALE_FILE)
        file_client.upload_data.assert_called_once_with(data, lease="lease-id", **CREATED_FILE)

    def test_load_bytes_rejects_conditions_without_overwrite(self):
        with pytest.raises(ValueError, match="etag, match_condition can be set only when overwrite"):
            self.load_bytes(**STALE_FILE)

    def test_load_bytes_creates_the_file_with_the_options_of_the_caller(self, file_client):
        self.load_bytes(metadata={"source": "test"}, umask="0027", max_concurrency=2, timeout=30)

        file_client.create_file.assert_called_once_with(
            metadata={"source": "test"}, umask="0027", timeout=30, match_condition=MatchConditions.IfMissing
        )
        file_client.upload_data.assert_called_once_with(
            b"data", max_concurrency=2, timeout=30, **CREATED_FILE
        )

    @pytest.mark.parametrize("delete_error", [None, HttpResponseError("The delete failed.")])
    def test_load_bytes_deletes_the_file_it_created_when_the_upload_fails(self, file_client, delete_error):
        file_client.upload_data.side_effect = ServiceRequestError("The upload failed.")
        file_client.delete_file.side_effect = delete_error

        with pytest.raises(ServiceRequestError, match="The upload failed."):
            self.load_bytes()

        file_client.delete_file.assert_called_once_with(**CREATED_FILE)

    def test_load_bytes_keeps_the_file_it_replaced_when_the_upload_fails(self, file_client):
        file_client.upload_data.side_effect = ServiceRequestError("The upload failed.")

        with pytest.raises(ServiceRequestError, match="The upload failed."):
            self.load_bytes(overwrite=True)

        file_client.delete_file.assert_not_called()

    def load_file(self, tmp_path, **kwargs):
        local_file = tmp_path / "file.jsonl"
        local_file.write_bytes(b"data")
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        hook.load_file(self.file_system_name, "dir/file.jsonl", str(local_file), **kwargs)

    def test_load_file_streams_the_local_file(self, file_client, tmp_path):
        uploaded = {}

        def upload_data(data, **kwargs):
            uploaded.update(streamed=not isinstance(data, bytes), content=data.read(), options=kwargs)

        file_client.upload_data.side_effect = upload_data

        self.load_file(tmp_path, chunk_size=2, metadata={"source": "test"})

        file_client.create_file.assert_called_once_with(
            metadata={"source": "test"}, match_condition=MatchConditions.IfMissing
        )
        assert uploaded == {
            "streamed": True,
            "content": b"data",
            "options": {"chunk_size": 2, **CREATED_FILE},
        }

    def test_load_file_deletes_the_file_it_created_when_the_upload_fails(self, file_client, tmp_path):
        file_client.upload_data.side_effect = ServiceRequestError("The upload failed.")

        with pytest.raises(ServiceRequestError, match="The upload failed."):
            self.load_file(tmp_path)

        file_client.delete_file.assert_called_once_with(**CREATED_FILE)

    @pytest.fixture(
        params=[
            pytest.param(("upload_file", "dir/file.jsonl"), id="upload_file"),
            pytest.param(("upload_file_to_directory", "dir", "file.jsonl"), id="upload_file_to_directory"),
            pytest.param(
                ("upload_file_to_directory", "/dir/", "file.jsonl"), id="upload_file_to_directory-slashes"
            ),
        ]
    )
    def upload_local_file(self, request, tmp_path):
        """Call one of the methods that write a local file, with ``dir/file.jsonl`` as the target."""
        method, *target = request.param
        local_file = tmp_path / "file.jsonl"
        local_file.write_bytes(b"data")

        def upload(**kwargs):
            hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
            getattr(hook, method)(self.file_system_name, *target, str(local_file), **kwargs)

        return upload

    def test_upload_local_file_creates_the_file_when_it_is_absent(self, file_client, upload_local_file):
        uploaded = {}

        def upload_data(data, **kwargs):
            uploaded.update(content=data.read(), options=kwargs)

        file_client.upload_data.side_effect = upload_data

        upload_local_file(metadata={"source": "test"}, chunk_size=2)

        file_client.create_file.assert_called_once_with(
            metadata={"source": "test"}, match_condition=MatchConditions.IfMissing
        )
        assert uploaded == {"content": b"data", "options": {"chunk_size": 2, **CREATED_FILE}}

    def test_upload_local_file_deletes_the_file_it_created_when_the_upload_fails(
        self, file_client, upload_local_file
    ):
        file_client.upload_data.side_effect = ServiceRequestError("The upload failed.")

        with pytest.raises(ServiceRequestError, match="The upload failed."):
            upload_local_file()

        file_client.delete_file.assert_called_once_with(**CREATED_FILE)

    @staticmethod
    def async_service_client():
        """An async DataLakeServiceClient mock whose file client records the upload."""
        client = mock.create_autospec(AsyncDataLakeServiceClient, instance=True)
        client.__aenter__.return_value = client
        client.credential = None
        file_system = mock.create_autospec(AsyncFileSystemClient, instance=True)
        file_client = mock.create_autospec(AsyncDataLakeFileClient, instance=True)
        file_client.create_file.return_value = {"etag": "created"}
        file_system.get_file_client.return_value = file_client
        client.get_file_system_client.return_value = file_system
        return client

    async def run_aload_bytes(self, connection: Connection):
        """
        Run aload_bytes() against ``connection``; return the client class, credential class and client mocks.

        The client holds the credential it was built with, so each auth mode closes what it would
        close on a real client: a token credential, or nothing for an account key or a connection string.
        """
        client = self.async_service_client()

        def build_client(account_url, credential, **kwargs):
            client.credential = credential
            return client

        client_cls = mock.create_autospec(AsyncDataLakeServiceClient, side_effect=build_client)
        client_cls.from_connection_string.return_value = client
        credential_cls = mock.create_autospec(AsyncClientSecretCredential)

        async def get_connection(conn_id):
            return connection

        async def get_extra_dejson(conn):
            return conn.extra_dejson

        with (
            mock.patch(f"{MODULE}.get_async_connection", autospec=True, side_effect=get_connection),
            mock.patch(f"{MODULE}.get_async_extra_dejson", autospec=True, side_effect=get_extra_dejson),
            mock.patch(f"{MODULE}.AsyncDataLakeServiceClient", new=client_cls),
            mock.patch(f"{MODULE}.AsyncClientSecretCredential", new=credential_cls),
            mock.patch.object(
                AzureDataLakeStorageV2Hook,
                "get_conn",
                autospec=True,
                side_effect=AssertionError("sync client"),
            ),
        ):
            hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
            await hook.aload_bytes(self.file_system_name, "dir/file.jsonl", b"data", overwrite=True)
        return client_cls, credential_cls, client

    @pytest.mark.asyncio
    async def test_aload_bytes_with_a_service_principal(self):
        connection = Connection(
            conn_id=self.conn_id,
            conn_type="adls",
            login="client_id",
            password="secret",
            extra={
                "tenant_id": "tenant-id",
                "proxies": {"https": "https://proxy:80"},
                "account_url": "https://onelake.dfs.fabric.microsoft.com",
            },
        )

        client_cls, credential_cls, client = await self.run_aload_bytes(connection)

        credential_cls.assert_called_once_with(
            tenant_id="tenant-id",
            client_id="client_id",
            client_secret="secret",
            proxies={"https": "https://proxy:80"},
        )
        assert client_cls.call_args.kwargs["account_url"] == "https://onelake.dfs.fabric.microsoft.com"
        assert client_cls.call_args.kwargs["credential"] is credential_cls.return_value
        client.get_file_system_client.assert_called_once_with(self.file_system_name)
        file_client = client.get_file_system_client.return_value.get_file_client.return_value
        client.get_file_system_client.return_value.get_file_client.assert_called_once_with("dir/file.jsonl")
        file_client.upload_data.assert_awaited_once_with(b"data", **CREATED_FILE)
        client.__aexit__.assert_awaited_once()
        credential_cls.return_value.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_aload_bytes_with_a_connection_string(self):
        connection = Connection(
            conn_id=self.conn_id,
            conn_type="adls",
            extra={"connection_string": "DefaultEndpointsProtocol=https;AccountName=account"},
        )

        client_cls, credential_cls, client = await self.run_aload_bytes(connection)

        client_cls.from_connection_string.assert_called_once()
        assert client_cls.from_connection_string.call_args.args[0].startswith("DefaultEndpointsProtocol")
        credential_cls.assert_not_called()
        assert client.credential is None
        client.__aexit__.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_aload_bytes_with_an_account_key(self):
        connection = Connection(conn_id=self.conn_id, conn_type="adls", host="account", password="key")

        client_cls, credential_cls, client = await self.run_aload_bytes(connection)

        assert client_cls.call_args.kwargs["account_url"] == "https://account.dfs.core.windows.net"
        assert client_cls.call_args.kwargs["credential"] == "key"
        credential_cls.assert_not_called()
        assert client.credential == "key"
        client.__aexit__.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch(f"{MODULE}.get_async_default_azure_credential", autospec=True)
    async def test_aload_bytes_with_the_default_credential(self, mock_get_credential):
        credential = mock.create_autospec(AsyncDefaultAzureCredential, instance=True)
        mock_get_credential.return_value = credential
        connection = Connection(
            conn_id=self.conn_id,
            conn_type="adls",
            host="account",
            extra={
                "managed_identity_client_id": "managed-identity-client-id",
                "workload_identity_tenant_id": "workload-identity-tenant-id",
            },
        )

        client_cls, credential_cls, client = await self.run_aload_bytes(connection)

        mock_get_credential.assert_called_once_with(
            managed_identity_client_id="managed-identity-client-id",
            workload_identity_tenant_id="workload-identity-tenant-id",
        )
        assert client_cls.call_args.kwargs["account_url"] == "https://account.dfs.core.windows.net"
        assert client_cls.call_args.kwargs["credential"] is credential
        credential_cls.assert_not_called()
        client.__aexit__.assert_awaited_once()
        credential.close.assert_awaited_once()

    @pytest.mark.asyncio
    @mock.patch(f"{MODULE}.AzureDataLakeStorageV2Hook.get_async_conn", autospec=True)
    async def test_aload_bytes_closes_the_client_and_credential_when_the_upload_fails(
        self, mock_get_async_conn
    ):
        client = self.async_service_client()
        client.credential = mock.create_autospec(AsyncClientSecretCredential, instance=True)
        file_client = client.get_file_system_client.return_value.get_file_client.return_value
        file_client.upload_data.side_effect = HttpResponseError("The upload failed.")
        mock_get_async_conn.return_value = client
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)

        with pytest.raises(HttpResponseError):
            await hook.aload_bytes(self.file_system_name, "dir/file.jsonl", b"data", overwrite=True)

        client.__aexit__.assert_awaited_once()
        client.credential.close.assert_awaited_once()

    @pytest.fixture
    def async_file_client(self):
        """The file client aload_bytes() gets from the hook, for a file it creates with the etag ``created``."""
        client = self.async_service_client()
        with mock.patch.object(
            AzureDataLakeStorageV2Hook, "get_async_conn", autospec=True, return_value=client
        ):
            yield client.get_file_system_client.return_value.get_file_client.return_value
        client.__aexit__.assert_awaited_once()

    async def aload_bytes(self, data=b"data", **kwargs):
        hook = AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id)
        await hook.aload_bytes(self.file_system_name, "dir/file.jsonl", data, **kwargs)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data", [b"data", b""])
    async def test_aload_bytes_replaces_the_file(self, async_file_client, data):
        await self.aload_bytes(data, overwrite=True)

        async_file_client.create_file.assert_awaited_once_with()
        async_file_client.upload_data.assert_awaited_once_with(data, **CREATED_FILE)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data", [b"data", b""])
    async def test_aload_bytes_creates_the_file_when_it_is_absent(self, async_file_client, data):
        await self.aload_bytes(data)

        async_file_client.create_file.assert_awaited_once_with(match_condition=MatchConditions.IfMissing)
        async_file_client.upload_data.assert_awaited_once_with(data, **CREATED_FILE)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("error", "kwargs"),
        [
            pytest.param(ResourceExistsError, {}, id="existing file"),
            pytest.param(ResourceModifiedError, {"overwrite": True, **STALE_FILE}, id="stale etag"),
        ],
    )
    @pytest.mark.parametrize("data", [b"data", b""])
    async def test_aload_bytes_leaves_the_file_as_it_is(self, async_file_client, data, error, kwargs):
        async_file_client.create_file.side_effect = error("The file is not created.")

        with pytest.raises(error):
            await self.aload_bytes(data, **kwargs)

        async_file_client.upload_data.assert_not_awaited()
        async_file_client.delete_file.assert_not_awaited()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("data", [b"data", b""])
    async def test_aload_bytes_replaces_the_file_under_the_conditions_of_the_caller(
        self, async_file_client, data
    ):
        await self.aload_bytes(data, overwrite=True, lease="lease-id", **STALE_FILE)

        async_file_client.create_file.assert_awaited_once_with(lease="lease-id", **STALE_FILE)
        async_file_client.upload_data.assert_awaited_once_with(data, lease="lease-id", **CREATED_FILE)

    @pytest.mark.asyncio
    async def test_aload_bytes_rejects_conditions_without_overwrite(self):
        with pytest.raises(ValueError, match="etag, match_condition can be set only when overwrite"):
            await self.aload_bytes(**STALE_FILE)

    @pytest.mark.asyncio
    async def test_aload_bytes_creates_the_file_with_the_options_of_the_caller(self, async_file_client):
        await self.aload_bytes(metadata={"source": "test"}, umask="0027", max_concurrency=2, timeout=30)

        async_file_client.create_file.assert_awaited_once_with(
            metadata={"source": "test"}, umask="0027", timeout=30, match_condition=MatchConditions.IfMissing
        )
        async_file_client.upload_data.assert_awaited_once_with(
            b"data", max_concurrency=2, timeout=30, **CREATED_FILE
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("delete_error", [None, HttpResponseError("The delete failed.")])
    async def test_aload_bytes_deletes_the_file_it_created_when_the_upload_fails(
        self, async_file_client, delete_error
    ):
        async_file_client.upload_data.side_effect = ServiceRequestError("The upload failed.")
        async_file_client.delete_file.side_effect = delete_error

        with pytest.raises(ServiceRequestError, match="The upload failed."):
            await self.aload_bytes()

        async_file_client.delete_file.assert_awaited_once_with(**CREATED_FILE)

    @pytest.mark.asyncio
    async def test_aload_bytes_keeps_the_file_it_replaced_when_the_upload_fails(self, async_file_client):
        async_file_client.upload_data.side_effect = ServiceRequestError("The upload failed.")

        with pytest.raises(ServiceRequestError, match="The upload failed."):
            await self.aload_bytes(overwrite=True)

        async_file_client.delete_file.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_get_async_conn_with_a_service_principal(self):
        connection = Connection(
            conn_id=self.conn_id,
            conn_type="adls",
            login="client_id",
            password="secret",
            extra={
                "tenant_id": "tenant-id",
                "proxies": {"https": "https://proxy:80"},
                "account_url": "https://onelake.dfs.fabric.microsoft.com",
            },
        )

        async def get_connection(conn_id):
            return connection

        async def get_extra_dejson(conn):
            return conn.extra_dejson

        with (
            mock.patch(f"{MODULE}.get_async_connection", autospec=True, side_effect=get_connection),
            mock.patch(f"{MODULE}.get_async_extra_dejson", autospec=True, side_effect=get_extra_dejson),
        ):
            client = await AzureDataLakeStorageV2Hook(adls_conn_id=self.conn_id).get_async_conn()

        async with client:
            assert isinstance(client, AsyncDataLakeServiceClient)
            assert client.url == "https://onelake.dfs.fabric.microsoft.com/"
            assert isinstance(client.credential, AsyncClientSecretCredential)
            assert client.credential._client_id == "client_id"
        await client.credential.close()

    def find_policy(self, conn, policy_type):
        policies = conn.credential._client._pipeline._impl_policies
        return next(
            map(
                lambda policy: policy._policy,
                filter(lambda policy: isinstance(policy._policy, policy_type), policies),
            )
        )
