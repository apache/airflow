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

import json
from unittest import mock

import alibabacloud_oss_v2 as oss
import pytest

from airflow.providers.alibaba.cloud.hooks.oss import OSSHook
from airflow.providers.common.compat.sdk import Connection

from unit.alibaba.cloud.utils.oss_mock import mock_oss_hook_default_project_id

OSS_STRING = "airflow.providers.alibaba.cloud.hooks.oss.{}"
MOCK_OSS_CONN_ID = "mock_id"
MOCK_BUCKET_NAME = "mock_bucket_name"
MOCK_KEY = "mock_key"
MOCK_KEYS = ["mock_key1", "mock_key2", "mock_key3"]
MOCK_CONTENT = "mock_content"
MOCK_FILE_PATH = "mock_file_path"


class TestOSSHook:
    def setup_method(self):
        with mock.patch(
            OSS_STRING.format("OSSHook.__init__"),
            new=mock_oss_hook_default_project_id,
        ):
            self.hook = OSSHook(oss_conn_id=MOCK_OSS_CONN_ID)

    def test_parse_oss_url(self):
        parsed = self.hook.parse_oss_url(f"oss://{MOCK_BUCKET_NAME}/this/is/not/a-real-key.txt")
        assert parsed == (MOCK_BUCKET_NAME, "this/is/not/a-real-key.txt"), "Incorrect parsing of the oss url"

    def test_parse_oss_object_directory(self):
        parsed = self.hook.parse_oss_url(f"oss://{MOCK_BUCKET_NAME}/this/is/not/a-real-oss-directory/")
        assert parsed == (
            MOCK_BUCKET_NAME,
            "this/is/not/a-real-oss-directory/",
        ), "Incorrect parsing of the oss url"

    @pytest.mark.parametrize(
        ("url", "key"),
        [
            (f"oss://{MOCK_BUCKET_NAME}/reports/invoice#42.csv", "reports/invoice#42.csv"),
            (f"oss://{MOCK_BUCKET_NAME}/what?.csv", "what?.csv"),
            (f"oss://{MOCK_BUCKET_NAME}/trailing?", "trailing?"),
            (f"oss://{MOCK_BUCKET_NAME}/folder#1/", "folder#1/"),
            (f"oss://{MOCK_BUCKET_NAME}/path/to/key\n", "path/to/key"),
        ],
    )
    def test_parse_oss_url_keeps_special_characters(self, url, key):
        assert self.hook.parse_oss_url(url) == (MOCK_BUCKET_NAME, key)

    @mock.patch(OSS_STRING.format("oss.credentials.StaticCredentialsProvider"), autospec=True)
    def test_get_credential(self, mock_provider):
        self.hook.get_credential()
        mock_provider.assert_called_once_with("mock_access_key_id", "mock_access_key_secret")

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_get_bucket(self, mock_get_client):
        self.hook.get_bucket("mock_bucket_name")
        mock_get_client.assert_called_once_with(mock.ANY)

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_object_exist(self, mock_get_client):
        # Given
        mock_get_client.return_value.is_object_exist.return_value = True

        # When
        res = self.hook.object_exists(MOCK_KEY, MOCK_BUCKET_NAME)

        # Then
        assert res is True
        mock_get_client.assert_called_once_with(mock.ANY)
        mock_get_client.return_value.is_object_exist.assert_called_once_with(
            bucket=MOCK_BUCKET_NAME, key=MOCK_KEY
        )

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_load_string(self, mock_get_client):
        self.hook.load_string(MOCK_KEY, MOCK_CONTENT, MOCK_BUCKET_NAME)
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.put_object.call_args.args[0]
        assert isinstance(request, oss.PutObjectRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == MOCK_KEY
        assert request.body == MOCK_CONTENT.encode("utf-8")

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_upload_local_file(self, mock_get_client):
        self.hook.upload_local_file(MOCK_KEY, MOCK_FILE_PATH, MOCK_BUCKET_NAME)
        mock_get_client.assert_called_once_with(mock.ANY)
        request, file_path = mock_get_client.return_value.uploader.return_value.upload_file.call_args.args
        assert isinstance(request, oss.PutObjectRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == MOCK_KEY
        assert file_path == MOCK_FILE_PATH

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_download_file(self, mock_get_client):
        self.hook.download_file(MOCK_KEY, MOCK_FILE_PATH, MOCK_BUCKET_NAME)
        mock_get_client.assert_called_once_with(mock.ANY)
        request, file_path = mock_get_client.return_value.downloader.return_value.download_file.call_args.args
        assert isinstance(request, oss.GetObjectRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == MOCK_KEY
        assert file_path == MOCK_FILE_PATH

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_delete_object(self, mock_get_client):
        self.hook.delete_object(MOCK_KEY, MOCK_BUCKET_NAME)
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.delete_object.call_args.args[0]
        assert isinstance(request, oss.DeleteObjectRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == MOCK_KEY

    @mock.patch(
        OSS_STRING.format("OSSHook.get_connection"),
        autospec=True,
        return_value=Connection(conn_id="oss", conn_type="oss"),
    )
    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_delete_object_by_url_keeps_special_characters(self, mock_get_client, _):
        self.hook.delete_object(f"oss://{MOCK_BUCKET_NAME}/reports/invoice#42.csv")
        request = mock_get_client.return_value.delete_object.call_args.args[0]
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == "reports/invoice#42.csv"

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_delete_objects(self, mock_get_client):
        self.hook.delete_objects(MOCK_KEYS, MOCK_BUCKET_NAME)
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.delete_multiple_objects.call_args.args[0]
        assert isinstance(request, oss.DeleteMultipleObjectsRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert [obj.key for obj in request.objects] == MOCK_KEYS

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_delete_bucket(self, mock_get_client):
        self.hook.delete_bucket(MOCK_BUCKET_NAME)
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.delete_bucket.call_args.args[0]
        assert isinstance(request, oss.DeleteBucketRequest)
        assert request.bucket == MOCK_BUCKET_NAME

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_create_bucket(self, mock_get_client):
        self.hook.create_bucket(MOCK_BUCKET_NAME)
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.put_bucket.call_args.args[0]
        assert isinstance(request, oss.PutBucketRequest)
        assert request.bucket == MOCK_BUCKET_NAME

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_append_string(self, mock_get_client):
        self.hook.append_string(MOCK_BUCKET_NAME, MOCK_CONTENT, MOCK_KEY, 0)
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.append_object.call_args.args[0]
        assert isinstance(request, oss.AppendObjectRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == MOCK_KEY
        assert request.position == 0
        assert request.body == MOCK_CONTENT.encode("utf-8")

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_read_key(self, mock_get_client):
        # Given
        mock_get_client.return_value.get_object.return_value.body.read.return_value = MOCK_CONTENT.encode(
            "utf-8"
        )

        # When
        res = self.hook.read_key(MOCK_BUCKET_NAME, MOCK_KEY)

        # Then
        assert res == MOCK_CONTENT
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.get_object.call_args.args[0]
        assert isinstance(request, oss.GetObjectRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == MOCK_KEY
        mock_get_client.return_value.get_object.return_value.body.read.assert_called_once_with()

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_head_key(self, mock_get_client):
        self.hook.head_key(MOCK_BUCKET_NAME, MOCK_KEY)
        mock_get_client.assert_called_once_with(mock.ANY)
        request = mock_get_client.return_value.head_object.call_args.args[0]
        assert isinstance(request, oss.HeadObjectRequest)
        assert request.bucket == MOCK_BUCKET_NAME
        assert request.key == MOCK_KEY

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_key_exists(self, mock_get_client):
        # When
        mock_get_client.return_value.is_object_exist.return_value = True

        # Given
        res = self.hook.key_exist(MOCK_BUCKET_NAME, MOCK_KEY)

        # Then
        assert res is True
        mock_get_client.assert_called_once_with(mock.ANY)
        mock_get_client.return_value.is_object_exist.assert_called_once_with(
            bucket=MOCK_BUCKET_NAME, key=MOCK_KEY
        )

    @mock.patch(OSS_STRING.format("OSSHook._get_client"), autospec=True)
    def test_list_keys(self, mock_get_client):
        pages = [
            mock.Mock(
                spec=oss.ListObjectsV2Result,
                contents=[
                    mock.Mock(spec=oss.ObjectProperties, key="a/1.log"),
                    mock.Mock(spec=oss.ObjectProperties, key="a/1.log.trigger.4.log"),
                ],
            ),
            mock.Mock(spec=oss.ListObjectsV2Result, contents=None),
        ]
        iter_page = mock_get_client.return_value.list_objects_v2_paginator.return_value.iter_page
        iter_page.return_value = pages

        res = self.hook.list_keys(MOCK_BUCKET_NAME, "a/1.log")

        assert res == ["a/1.log", "a/1.log.trigger.4.log"]
        request = iter_page.call_args.args[0]
        assert (request.bucket, request.prefix) == (MOCK_BUCKET_NAME, "a/1.log")

    def test_get_default_region(self):
        assert self.hook.get_default_region() == "mock_region"

    @mock.patch(OSS_STRING.format("oss.config.load_default"), autospec=True)
    def test_get_client_uses_default_endpoint(self, mock_load_default):
        mock_config = oss.config.Config()
        mock_load_default.return_value = mock_config

        self.hook._get_client()

        assert mock_config.endpoint == f"oss-{self.hook.region}.aliyuncs.com"

    @mock.patch(OSS_STRING.format("oss.config.load_default"), autospec=True)
    def test_get_client_uses_custom_endpoint_from_connection(self, mock_load_default):
        mock_config = oss.config.Config()
        mock_load_default.return_value = mock_config

        custom_ep = "oss-eu-central-1-internal.aliyuncs.com"

        mock_conn = Connection(
            conn_id=MOCK_OSS_CONN_ID, conn_type="oss", extra=json.dumps({"endpoint": custom_ep})
        )

        self.hook.oss_conn = mock_conn
        self.hook.get_credential = mock.create_autospec(self.hook.get_credential)

        self.hook._get_client()

        assert mock_config.endpoint == custom_ep
