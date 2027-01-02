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

from pathlib import Path
from unittest import mock

import pytest
from azure.storage.filedatalake import FileSystemClient, PathProperties

from airflow.providers.google.cloud.transfers.adls_to_gcs import ADLSToGCSOperator

TASK_ID = "test-adls-gcs-operator"
ADLS_PATH_1 = "test"
GCS_PATH = "gs://test/"
TEST_FILE_SYSTEM_NAME = "test-container"
MOCK_FILES = [
    "test/TEST1.csv",
    "test/TEST2.csv",
    "test/path/TEST3.csv",
    "test/path/PARQUET.parquet",
    "test/path/PIC.png",
]
MOCK_PATHS = [PathProperties(name=name, is_directory=False) for name in MOCK_FILES] + [
    PathProperties(name="test/path", is_directory=True),
    PathProperties(name="test/empty", is_directory=True),
]
EXPECTED_OBJECTS = [*MOCK_FILES, "test/empty/"]
AZURE_CONN_ID = "azure_data_lake_default"
GCS_CONN_ID = "google_cloud_default"
IMPERSONATION_CHAIN = ["ACCOUNT_1", "ACCOUNT_2", "ACCOUNT_3"]


def mock_file_system(adls_mock_hook, paths):
    """Give the mocked hook a specced file system client that lists ``paths``."""
    file_system = mock.create_autospec(FileSystemClient, instance=True)
    file_system.get_paths.return_value = paths
    adls_mock_hook.return_value.get_file_system.return_value = file_system
    return file_system


class TestAdlsToGoogleCloudStorageOperator:
    def test_init(self):
        """Test AdlsToGoogleCloudStorageOperator instance is properly initialized."""

        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls=ADLS_PATH_1,
            dest_gcs=GCS_PATH,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=False,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            gcp_conn_id=GCS_CONN_ID,
            return_gcs_uris=True,
        )

        assert operator.task_id == TASK_ID
        assert operator.src_adls == ADLS_PATH_1
        assert operator.dest_gcs == GCS_PATH
        assert operator.replace is False
        assert operator.gcp_conn_id == GCS_CONN_ID
        assert operator.azure_data_lake_conn_id == AZURE_CONN_ID

    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook")
    def test_execute(self, gcs_mock_hook, adls_mock_hook):
        """Test the execute function when the run is successful."""

        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls=ADLS_PATH_1,
            dest_gcs=GCS_PATH,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=False,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            gcp_conn_id=GCS_CONN_ID,
            google_impersonation_chain=IMPERSONATION_CHAIN,
            return_gcs_uris=True,
        )

        mock_file_system(adls_mock_hook, MOCK_PATHS)

        # gcs_mock_hook.return_value.upload.side_effect = _assert_upload
        uploaded_files = operator.execute(None)
        gcs_mock_hook.return_value.upload.assert_has_calls(
            [
                mock.call(
                    bucket_name="test", filename=mock.ANY, object_name="test/path/PARQUET.parquet", gzip=False
                ),
                mock.call(
                    bucket_name="test", filename=mock.ANY, object_name="test/path/TEST3.csv", gzip=False
                ),
                mock.call(bucket_name="test", filename=mock.ANY, object_name="test/path/PIC.png", gzip=False),
                mock.call(bucket_name="test", filename=mock.ANY, object_name="test/TEST1.csv", gzip=False),
                mock.call(bucket_name="test", filename=mock.ANY, object_name="test/TEST2.csv", gzip=False),
                mock.call(bucket_name="test", object_name="test/empty/", data=b""),
            ],
            any_order=True,
        )

        adls_mock_hook.assert_called_once_with(adls_conn_id=AZURE_CONN_ID)
        adls_mock_hook.return_value.get_file_system.assert_called_once_with(TEST_FILE_SYSTEM_NAME)
        file_system = adls_mock_hook.return_value.get_file_system.return_value
        file_system.get_paths.assert_called_once_with(ADLS_PATH_1)
        downloaded = [call.args[0] for call in file_system.get_file_client.call_args_list]
        assert sorted(downloaded) == sorted(MOCK_FILES)
        gcs_mock_hook.assert_called_once_with(
            gcp_conn_id=GCS_CONN_ID,
            impersonation_chain=IMPERSONATION_CHAIN,
        )

        # Verify that the return value is a list of destination GCS URIs
        assert isinstance(uploaded_files, list)
        assert len(uploaded_files) == len(EXPECTED_OBJECTS)
        expected_uris = sorted([f"gs://test/{f}" for f in EXPECTED_OBJECTS])
        assert sorted(uploaded_files) == expected_uris

    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook")
    def test_execute_with_gzip(self, gcs_mock_hook, adls_mock_hook):
        """Test the execute function when the run is successful."""

        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls=ADLS_PATH_1,
            dest_gcs=GCS_PATH,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=False,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            gcp_conn_id=GCS_CONN_ID,
            gzip=True,
            return_gcs_uris=True,
        )

        mock_file_system(adls_mock_hook, MOCK_PATHS)

        # gcs_mock_hook.return_value.upload.side_effect = _assert_upload
        uploaded_files = operator.execute(None)
        gcs_mock_hook.return_value.upload.assert_has_calls(
            [
                mock.call(
                    bucket_name="test", filename=mock.ANY, object_name="test/path/PARQUET.parquet", gzip=True
                ),
                mock.call(
                    bucket_name="test", filename=mock.ANY, object_name="test/path/TEST3.csv", gzip=True
                ),
                mock.call(bucket_name="test", filename=mock.ANY, object_name="test/path/PIC.png", gzip=True),
                mock.call(bucket_name="test", filename=mock.ANY, object_name="test/TEST1.csv", gzip=True),
                mock.call(bucket_name="test", filename=mock.ANY, object_name="test/TEST2.csv", gzip=True),
                mock.call(bucket_name="test", object_name="test/empty/", data=b""),
            ],
            any_order=True,
        )

        # Verify that the return value is a list of destination GCS URIs
        assert isinstance(uploaded_files, list)
        assert len(uploaded_files) == len(EXPECTED_OBJECTS)
        expected_uris = sorted([f"gs://test/{f}" for f in EXPECTED_OBJECTS])
        assert sorted(uploaded_files) == expected_uris

    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook")
    def test_execute_return_gcs_uris_false(self, gcs_mock_hook, adls_mock_hook):
        """Test that return_gcs_uris=False returns legacy ADLS file paths."""

        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls=ADLS_PATH_1,
            dest_gcs=GCS_PATH,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=False,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            gcp_conn_id=GCS_CONN_ID,
            return_gcs_uris=False,
        )

        mock_file_system(adls_mock_hook, MOCK_PATHS)

        result = operator.execute(None)

        # Legacy behavior: returns the list of ADLS file paths
        assert isinstance(result, list)
        assert sorted(result) == sorted(EXPECTED_OBJECTS)

    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook")
    def test_execute_return_gcs_uris_default_warns(self, gcs_mock_hook, adls_mock_hook):
        """Test that omitting return_gcs_uris emits FutureWarning and returns legacy file paths."""

        mock_file_system(adls_mock_hook, MOCK_PATHS)

        with pytest.warns(
            FutureWarning,
            match=r"will change to list\[str\] of GCS URIs in a future release",
        ):
            operator = ADLSToGCSOperator(
                task_id=TASK_ID,
                src_adls=ADLS_PATH_1,
                dest_gcs=GCS_PATH,
                file_system_name=TEST_FILE_SYSTEM_NAME,
                replace=False,
                azure_data_lake_conn_id=AZURE_CONN_ID,
                gcp_conn_id=GCS_CONN_ID,
            )

        result = operator.execute(None)

        # Default (None → False): returns legacy file paths
        assert isinstance(result, list)
        assert sorted(result) == sorted(EXPECTED_OBJECTS)

    @pytest.mark.parametrize(
        ("dest_gcs", "prefix"),
        [
            pytest.param("gs://test/", "", id="bucket-root"),
            pytest.param("gs://test/backup/", "backup/", id="prefix"),
            pytest.param("gs://test/backup", "backup/", id="prefix-without-slash"),
        ],
    )
    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook", autospec=True)
    def test_execute_without_replace_skips_existing_objects(
        self, gcs_mock_hook, adls_mock_hook, dest_gcs, prefix
    ):
        """Only objects missing at the destination are uploaded, with and without a destination prefix."""
        mock_file_system(adls_mock_hook, MOCK_PATHS)
        gcs_mock_hook.return_value.list.return_value = [
            f"{prefix}test/TEST1.csv",
            f"{prefix}test/path/TEST3.csv",
            f"{prefix}test/empty/",
        ]
        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls=ADLS_PATH_1,
            dest_gcs=dest_gcs,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=False,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            return_gcs_uris=True,
        )

        expected = {
            f"{prefix}test/TEST2.csv",
            f"{prefix}test/path/PARQUET.parquet",
            f"{prefix}test/path/PIC.png",
        }
        assert set(operator.execute(None)) == {f"gs://test/{name}" for name in expected}
        uploaded = [call.kwargs["object_name"] for call in gcs_mock_hook.return_value.upload.call_args_list]
        assert sorted(uploaded) == sorted(expected)

    @pytest.mark.parametrize(
        ("src_adls", "expected"),
        [
            pytest.param("test/empty", ["gs://test/test/empty/"], id="empty-folder"),
            pytest.param("/test/empty/", ["gs://test/test/empty/"], id="empty-folder-with-slashes"),
            pytest.param("", [], id="empty-file-system"),
        ],
    )
    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook")
    def test_execute_keeps_an_empty_source_folder(self, gcs_mock_hook, adls_mock_hook, src_adls, expected):
        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls=src_adls,
            dest_gcs=GCS_PATH,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=True,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            return_gcs_uris=True,
        )
        mock_file_system(adls_mock_hook, [])

        assert operator.execute(None) == expected
        assert gcs_mock_hook.return_value.upload.call_count == len(expected)

    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook")
    def test_execute_uploads_the_downloaded_content(self, gcs_mock_hook, adls_mock_hook):
        file_system = mock_file_system(adls_mock_hook, MOCK_PATHS)
        download = file_system.get_file_client.return_value.download_file.return_value
        download.readinto.side_effect = lambda f: f.write(b"payload")
        uploaded = {}

        def record_upload(bucket_name, object_name, filename=None, data=None, gzip=False):
            uploaded[object_name] = Path(filename).read_bytes() if filename else data

        gcs_mock_hook.return_value.upload.side_effect = record_upload
        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls=ADLS_PATH_1,
            dest_gcs=GCS_PATH,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=True,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            return_gcs_uris=True,
        )

        operator.execute(None)

        assert uploaded == {**dict.fromkeys(MOCK_FILES, b"payload"), "test/empty/": b""}

    @mock.patch(
        "airflow.providers.google.cloud.transfers.adls_to_gcs.AzureDataLakeStorageV2Hook", autospec=True
    )
    @mock.patch("airflow.providers.google.cloud.transfers.adls_to_gcs.GCSHook")
    def test_execute_lists_the_rendered_source_path(self, gcs_mock_hook, adls_mock_hook):
        file_system = mock_file_system(adls_mock_hook, [])
        operator = ADLSToGCSOperator(
            task_id=TASK_ID,
            src_adls="data/{{ ds }}",
            dest_gcs=GCS_PATH,
            file_system_name=TEST_FILE_SYSTEM_NAME,
            replace=True,
            azure_data_lake_conn_id=AZURE_CONN_ID,
            return_gcs_uris=True,
        )
        operator.render_template_fields({"ds": "2026-12-01"})

        assert operator.execute(None) == ["gs://test/data/2026-12-01/"]
        file_system.get_paths.assert_called_once_with("data/2026-12-01")
