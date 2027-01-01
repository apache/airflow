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
"""Tests for connection-aware Hugging Face Bucket reads."""

from __future__ import annotations

from io import BytesIO
from unittest.mock import patch

import huggingface_hub
import pytest
from huggingface_hub import HfFileSystem
from packaging.version import Version

from airflow.exceptions import AirflowNotFoundException, AirflowOptionalProviderFeatureException
from airflow.providers.common.compat.sdk import BaseHook, ObjectStoragePath
from airflow.providers.huggingface.fs.hf import get_fs


def test_storage_options_cannot_override_connection():
    with pytest.raises(ValueError, match="Hugging Face connection"):
        get_fs("hf_bucket_test", {"token": "other-token"})


def test_older_hub_reports_required_version(monkeypatch):
    monkeypatch.setattr(huggingface_hub, "__version__", "1.5.0")
    with pytest.raises(AirflowOptionalProviderFeatureException, match=r"huggingface-hub >= 1\.6\.0"):
        get_fs(None)


@pytest.mark.skipif(Version(huggingface_hub.__version__) < Version("1.6.0"), reason="requires Hub Buckets")
class TestHuggingFaceFileSystem:
    @patch.dict("airflow.sdk.io.store._STORE_CACHE", clear=True)
    @patch.object(HfFileSystem, "open", autospec=True)
    def test_open_bucket_object(self, opened, monkeypatch):
        monkeypatch.setenv(
            "AIRFLOW_CONN_HF_BUCKET_TEST",
            '{"conn_type":"huggingface","password":"bucket-test-token"}',
        )
        path = ObjectStoragePath("hf://buckets/my-org/checkpoints/metrics.json", conn_id="hf_bucket_test")
        assert isinstance(path.fs, HfFileSystem)
        assert path.fs.token == "bucket-test-token"
        assert "bucket-test-token" not in str(path.serialize())

        opened.return_value = BytesIO(b'{"loss": 0.1}')
        with path.open("rb") as stream:
            assert stream.read() == b'{"loss": 0.1}'
        assert opened.call_args.args == (path.fs, "buckets/my-org/checkpoints/metrics.json")
        assert opened.call_args.kwargs["mode"] == "rb"

    def test_no_connection_uses_hub_credentials(self):
        assert get_fs(None).token is None

    def test_empty_connection_disables_hub_credentials(self, monkeypatch):
        monkeypatch.setenv("AIRFLOW_CONN_HF_ANONYMOUS", '{"conn_type":"huggingface"}')
        assert get_fs("hf_anonymous").token is False

    @patch.object(BaseHook, "get_connection", autospec=True, side_effect=AirflowNotFoundException("missing"))
    def test_missing_default_connection_uses_hub_credentials(self, mock_get_connection):
        assert get_fs("huggingface_default").token is None

    @patch.object(BaseHook, "get_connection", autospec=True, side_effect=AirflowNotFoundException("missing"))
    def test_missing_named_connection_propagates_error(self, mock_get_connection):
        with pytest.raises(AirflowNotFoundException, match="missing"):
            get_fs("hf_missing")
