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
"""This module contains Azure Data Lake Storage to Google Cloud Storage operator."""

from __future__ import annotations

import posixpath
import warnings
from collections.abc import Sequence
from tempfile import NamedTemporaryFile
from typing import TYPE_CHECKING

from airflow.providers.google.cloud.hooks.gcs import GCSHook, _parse_gcs_url

try:
    from airflow.providers.microsoft.azure.hooks.data_lake import AzureDataLakeStorageV2Hook
    from airflow.providers.microsoft.azure.operators.adls import ADLSListOperator
except ModuleNotFoundError as e:
    from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException

    raise AirflowOptionalProviderFeatureException(e)

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import Context


class ADLSToGCSOperator(ADLSListOperator):
    """
    Synchronizes an Azure Data Lake Storage path with a GCS bucket.

    :param src_adls: The file or folder to copy, relative to the file system. A folder is copied
        with its subfolders, and an empty folder becomes a ``name/`` marker object in GCS. Glob
        patterns are not supported. (templated)
    :param dest_gcs: The Google Cloud Storage bucket and prefix to
        store the objects. (templated)
    :param file_system_name: Name of the file system (container) in ADLS Gen2.
        This is passed via ``**kwargs`` to the parent ``ADLSListOperator``.
    :param replace: If true, replaces same-named files in GCS
    :param gzip: Option to compress file for upload
    :param azure_data_lake_conn_id: The ID of an Azure Data Lake Storage Gen2 (``adls``) connection.
    :param gcp_conn_id: (Optional) The connection ID used to connect to Google Cloud.
    :param google_impersonation_chain: Optional Google service account to impersonate using
        short-term credentials, or chained list of accounts required to get the access_token
        of the last account in the list, which will be impersonated in the request.
        If set as a string, the account must grant the originating account
        the Service Account Token Creator IAM role.
        If set as a sequence, the identities from the list must grant
        Service Account Token Creator IAM role to the directly preceding identity, with first
        account from the list granting this role to the originating account (templated).
    :param return_gcs_uris: If True, returns a list of GCS URIs (e.g., ``gs://bucket/path/file.csv``).
        If False, returns the legacy list of copied ADLS paths, with an empty folder as ``name/``.
        Default (None) is equivalent to False but emits a ``FutureWarning`` because the default will
        change to True in a future release.

    **Examples**:
        The following Operator would copy a single file named
        ``hello/world.avro`` from the ADLS file system ``myfilesystem`` to the GCS bucket
        ``mybucket``. Its full resulting gcs path will be ``gs://mybucket/hello/world.avro`` ::

            copy_single_file = ADLSToGCSOperator(
                task_id="copy_single_file",
                file_system_name="myfilesystem",
                src_adls="hello/world.avro",
                dest_gcs="gs://mybucket",
                replace=False,
                azure_data_lake_conn_id="adls_default",
                gcp_conn_id="google_cloud_default",
            )

        The following Operator would copy every file under the ADLS folder ``hello/world``,
        subfolders included, to the GCS bucket ``mybucket``. ::

            copy_world_files = ADLSToGCSOperator(
                task_id="copy_world_files",
                file_system_name="myfilesystem",
                src_adls="hello/world",
                dest_gcs="gs://mybucket",
                replace=False,
                azure_data_lake_conn_id="adls_default",
                gcp_conn_id="google_cloud_default",
            )
    """

    template_fields: Sequence[str] = (
        "src_adls",
        "dest_gcs",
        "google_impersonation_chain",
        "gcp_conn_id",
        "azure_data_lake_conn_id",
    )
    ui_color = "#f0eee4"

    def __init__(
        self,
        *,
        src_adls: str,
        dest_gcs: str,
        azure_data_lake_conn_id: str,
        gcp_conn_id: str = "google_cloud_default",
        replace: bool = False,
        gzip: bool = False,
        google_impersonation_chain: str | Sequence[str] | None = None,
        return_gcs_uris: bool | None = None,
        **kwargs,
    ) -> None:
        super().__init__(
            path=src_adls,
            azure_data_lake_conn_id=azure_data_lake_conn_id,
            **self._validate_kwargs(kwargs),
        )

        self.src_adls = src_adls
        self.dest_gcs = dest_gcs
        self.replace = replace
        self.gcp_conn_id = gcp_conn_id
        self.gzip = gzip
        self.google_impersonation_chain = google_impersonation_chain
        if return_gcs_uris is None:
            self.return_gcs_uris = False
            warnings.warn(
                "Returning a list of ADLS file paths from ADLSToGCSOperator is deprecated and will "
                "change to list[str] of GCS URIs in a future release. Set return_gcs_uris=True to opt in.",
                FutureWarning,
                stacklevel=2,
            )
        else:
            self.return_gcs_uris = return_gcs_uris

    @staticmethod
    def _validate_kwargs(kwargs: dict) -> dict:
        file_system_name = kwargs.pop("file_system_name", None)
        if file_system_name is None:
            raise TypeError(
                "The 'file_system_name' parameter is required. "
                "ADLSListOperator has been migrated from Azure Data Lake Storage Gen1 (retired) "
                "to Gen2, which requires specifying a file system name. "
                "Please add file_system_name='your-container-name' to your operator instantiation."
            )
        return {"file_system_name": file_system_name, **kwargs}

    def execute(self, context: Context) -> list[str]:
        file_system = AzureDataLakeStorageV2Hook(adls_conn_id=self.azure_data_lake_conn_id).get_file_system(
            self.file_system_name
        )
        self.log.info(
            "Getting list of ADLS files in file system %s, path: %s", self.file_system_name, self.src_adls
        )
        paths = list(file_system.get_paths(self.src_adls))
        # A Gen2 listing names folders too. A folder with nothing in it becomes a "name/" marker, the only
        # way GCS keeps an empty folder, while other folders show through the files in them.
        parents = {posixpath.dirname(path.name) for path in paths}
        files = [
            f"{path.name}/" if path.is_directory else path.name
            for path in paths
            if not path.is_directory or path.name not in parents
        ]
        if not paths and self.src_adls.strip("/"):
            # An empty listing for a path means the path itself is an empty folder.
            files = [f"{self.src_adls.strip('/')}/"]
        g_hook = GCSHook(
            gcp_conn_id=self.gcp_conn_id,
            impersonation_chain=self.google_impersonation_chain,
        )

        if not self.replace:
            # if we are not replacing -> list all files in the ADLS path
            # and only keep those files which are present in
            # ADLS and not in Google Cloud Storage, where their names start with the destination prefix
            bucket_name, prefix = _parse_gcs_url(self.dest_gcs)
            existing_files = set(g_hook.list(bucket_name=bucket_name, prefix=prefix))
            files = [file for file in files if posixpath.join(prefix, file) not in existing_files]

        destination_uris = []
        if files:
            dest_gcs_bucket, dest_gcs_prefix = _parse_gcs_url(self.dest_gcs)

            for obj in files:
                dest_path = posixpath.join(dest_gcs_prefix, obj)
                self.log.info("Saving file to %s", dest_path)
                if obj.endswith("/"):
                    g_hook.upload(bucket_name=dest_gcs_bucket, object_name=dest_path, data=b"")
                else:
                    with NamedTemporaryFile(mode="wb", delete=True) as f:
                        file_system.get_file_client(obj).download_file().readinto(f)
                        f.flush()
                        g_hook.upload(
                            bucket_name=dest_gcs_bucket,
                            object_name=dest_path,
                            filename=f.name,
                            gzip=self.gzip,
                        )
                destination_uris.append(f"gs://{dest_gcs_bucket}/{dest_path}")

            self.log.info("All done, uploaded %d objects to GCS", len(files))
        else:
            self.log.info("In sync, no files needed to be uploaded to GCS")

        if self.return_gcs_uris:
            return destination_uris
        return files
