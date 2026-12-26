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
from typing import TYPE_CHECKING, cast
from unittest.mock import patch

import pytest
import responses
from botocore.awsrequest import AWSRequest
from responses import matchers

if TYPE_CHECKING:
    import s3fs

pytest.importorskip("s3fs")

TEST_CONN = "aws_test_conn"
TEST_SIGNER_CONN = "aws_signer_conn"
TEST_SIGNER_URL = "https://nowhere.to.be.found"
TEST_SIGNER_TOKEN = "TOKEN1234"
TEST_SIGNER_RESP_URL = "https://where.are.you"
TEST_HEADER_KEY = "x-airflow"
TEST_HEADER_VALUE = "payload"
TEST_REQ_URI = "s3://bucket/key"


@pytest.fixture(scope="module", autouse=True)
def _setup_connections():
    with pytest.MonkeyPatch.context() as mp_ctx:
        mp_ctx.setenv(f"AIRFLOW_CONN_{TEST_CONN}".upper(), "aws://")
        yield


class TestFilesystem:
    def test_get_s3fs(self):
        from airflow.providers.amazon.aws.fs.s3 import get_fs

        fs = get_fs(conn_id=TEST_CONN, storage_options={"key": "value"})
        fs = cast("s3fs.S3FileSystem", fs)

        assert "s3" in fs.protocol
        assert fs.config_kwargs["key"] == "value"

    @pytest.mark.parametrize(
        ("storage_options", "expected_additional", "expected_client", "expected_config"),
        [
            pytest.param(
                {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": "key-id", "ACL": "private"},
                {"ServerSideEncryption": "aws:kms", "SSEKMSKeyId": "key-id", "ACL": "private"},
                {},
                {},
                id="request-parameters",
            ),
            pytest.param(
                {"StorageClass": "GLACIER", "Metadata": {"team": "data"}, "MetadataDirective": "REPLACE"},
                {"StorageClass": "GLACIER", "Metadata": {"team": "data"}, "MetadataDirective": "REPLACE"},
                {},
                {},
                id="upload-and-copy-arguments",
            ),
            pytest.param(
                {"s3_additional_kwargs": {"VersionId": "v1"}, "ServerSideEncryption": "AES256"},
                {"VersionId": "v1", "ServerSideEncryption": "AES256"},
                {},
                {},
                id="explicit-mapping",
            ),
            pytest.param(
                {"verify": "/certs/ca.pem", "connect_timeout": 5},
                {},
                {"verify": "/certs/ca.pem"},
                {"connect_timeout": 5},
                id="verify-and-client-config",
            ),
        ],
    )
    def test_get_s3fs_splits_storage_options(
        self, storage_options, expected_additional, expected_client, expected_config
    ):
        from airflow.providers.amazon.aws.fs.s3 import get_fs

        fs = cast("s3fs.S3FileSystem", get_fs(conn_id=TEST_CONN, storage_options=storage_options))

        assert fs.s3_additional_kwargs == expected_additional
        assert fs.client_kwargs == expected_client
        assert fs.config_kwargs == expected_config

    @pytest.mark.parametrize(
        ("storage_options", "expected_client"),
        [
            pytest.param({}, {"verify": False}, id="connection-verify"),
            pytest.param({"verify": "/certs/ca.pem"}, {"verify": "/certs/ca.pem"}, id="storage-option-wins"),
        ],
    )
    def test_get_s3fs_verify_defaults_to_connection(self, storage_options, expected_client, monkeypatch):
        from airflow.providers.amazon.aws.fs.s3 import get_fs

        conn = {"conn_type": "aws", "extra": {"verify": False}}
        monkeypatch.setenv(f"AIRFLOW_CONN_{TEST_CONN}".upper(), json.dumps(conn))

        fs = cast("s3fs.S3FileSystem", get_fs(conn_id=TEST_CONN, storage_options=storage_options))

        assert fs.client_kwargs == expected_client

    @pytest.mark.parametrize("name", ["ServersideEncryption", "Prefix"])
    def test_get_s3fs_rejects_unknown_request_parameter(self, name):
        from airflow.providers.amazon.aws.fs.s3 import get_fs

        with pytest.raises(ValueError, match=f"Storage options {name} are not upload or copy arguments"):
            get_fs(conn_id=TEST_CONN, storage_options={name: "value"})

    @patch("s3fs.S3FileSystem", autospec=True)
    def test_get_s3fs_anonymous(self, s3fs, monkeypatch):
        from airflow.providers.amazon.aws.fs.s3 import get_fs

        # Drop only the credentials: the autouse fixture's empty AWS_CONFIG_FILE /
        # AWS_SHARED_CREDENTIALS_FILE must stay so the chain cannot fall back to ~/.aws, and
        # on an EC2 host it would otherwise reach the instance role via IMDS.
        for env_name in (
            "AWS_ACCESS_KEY_ID",
            "AWS_SECRET_ACCESS_KEY",
            "AWS_SESSION_TOKEN",
            "AWS_SECURITY_TOKEN",
        ):
            monkeypatch.delenv(env_name, raising=False)
        monkeypatch.setenv("AWS_EC2_METADATA_DISABLED", "true")

        get_fs(conn_id=None, storage_options=None)

        assert s3fs.call_args.kwargs["anon"] is True

    @responses.activate
    @patch("s3fs.S3FileSystem", autospec=True)
    def test_get_s3fs_signer_sends_signer_token(self, s3fs, monkeypatch):
        from airflow.providers.amazon.aws.fs.s3 import get_fs

        monkeypatch.setenv(
            f"AIRFLOW_CONN_{TEST_SIGNER_CONN}".upper(),
            json.dumps(
                {
                    "conn_type": "aws",
                    "extra": {
                        "service_config": {
                            "s3": {
                                "signer": "S3V4RestSigner",
                                "signer_uri": TEST_SIGNER_URL,
                                "signer_token": TEST_SIGNER_TOKEN,
                            }
                        }
                    },
                }
            ),
        )
        responses.add(
            responses.POST,
            f"{TEST_SIGNER_URL}/v1/aws/s3/sign",
            json={"uri": TEST_SIGNER_RESP_URL, "headers": {}},
            match=[matchers.header_matcher({"Authorization": f"Bearer {TEST_SIGNER_TOKEN}"})],
        )

        get_fs(conn_id=TEST_SIGNER_CONN, storage_options=None)

        event_name, registered_signer = s3fs.return_value.s3.meta.events.register_last.call_args.args
        assert event_name == "before-sign.s3"
        req = AWSRequest(method="GET", url=TEST_REQ_URI)
        req.context = {"client_region": "antarctica"}
        registered_signer(req)
        assert req.url == TEST_SIGNER_RESP_URL

    @responses.activate
    def test_signer(self):
        from airflow.providers.amazon.aws.fs.s3 import s3v4_rest_signer

        req = AWSRequest(
            method="GET",
            url=TEST_REQ_URI,
            headers={"x": "y"},
        )
        req.context = {"client_region": "antarctica"}

        responses.add(
            responses.POST,
            f"{TEST_SIGNER_URL}/v1/aws/s3/sign",
            json={
                "uri": TEST_SIGNER_RESP_URL,
                "headers": {
                    TEST_HEADER_KEY: [TEST_HEADER_VALUE],
                },
            },
        )

        req = s3v4_rest_signer(
            {
                "uri": TEST_SIGNER_URL,
                "token": TEST_SIGNER_TOKEN,
            },
            req,
        )

        assert req.url == TEST_SIGNER_RESP_URL
        assert req.headers[TEST_HEADER_KEY] == TEST_HEADER_VALUE
