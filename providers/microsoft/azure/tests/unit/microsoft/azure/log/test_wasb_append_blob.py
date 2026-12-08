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

from unittest import mock

from azure.core.exceptions import HttpResponseError, ResourceNotFoundError
from azure.storage.blob import BlobType

from airflow.providers.microsoft.azure.log.wasb_task_handler import (
    APPEND_BLOB_MAX_BLOCK_BYTES,
    WasbRemoteLogIO,
)


class _BlobProperties:
    def __init__(self, blob_type, size):
        self.blob_type = blob_type
        self.size = size


class _Download:
    def __init__(self, data):
        self._data = data

    def readall(self):
        return self._data


class _FakeBlobStore:
    def __init__(self):
        self.blobs: dict[str, dict] = {}
        self.append_error: Exception | None = None
        self.append_position_conflict = False
        self.create_error: Exception | None = None
        self.download_error: Exception | None = None
        self.properties_error: Exception | None = None

    def get_blob_client(self, container, blob):
        return _FakeBlobClient(self, blob)


class _FakeBlobClient:
    def __init__(self, store, name):
        self.store = store
        self.name = name

    def get_blob_properties(self):
        if self.store.properties_error:
            raise self.store.properties_error
        blob = self.store.blobs.get(self.name)
        if blob is None:
            raise ResourceNotFoundError("The specified blob does not exist.")
        return _BlobProperties(blob["type"], len(blob["data"]))

    def create_append_blob(self):
        if self.store.create_error:
            raise self.store.create_error
        self.store.blobs[self.name] = {"type": BlobType.APPENDBLOB, "data": b""}

    def append_block(self, data, appendpos_condition=None):
        if self.store.append_error:
            raise self.store.append_error
        blob = self.store.blobs[self.name]
        if self.store.append_position_conflict or (
            appendpos_condition is not None and appendpos_condition != len(blob["data"])
        ):
            raise HttpResponseError(
                message="AppendPositionConditionNotMet",
                response=mock.MagicMock(status_code=412),
            )
        blob["data"] += data

    def download_blob(self, offset=0, length=None):
        if self.store.download_error:
            raise self.store.download_error
        blob = self.store.blobs[self.name]
        end = None if length is None else offset + length
        return _Download(blob["data"][offset:end])


class _FakeWasbHook:
    def __init__(self, store):
        self.store = store
        self.blob_service_client = mock.MagicMock()
        self.blob_service_client.get_blob_client.side_effect = store.get_blob_client

    def read_file(self, container, blob_name):
        blob = self.store.blobs.get(blob_name)
        if blob is None:
            raise ResourceNotFoundError("The specified blob does not exist.")
        if blob["type"] != BlobType.BLOCKBLOB:
            raise ValueError("Not a block blob")
        return blob["data"].decode()

    def load_string(self, data, container, blob_name, **kwargs):
        self.store.blobs[blob_name] = {"type": BlobType.BLOCKBLOB, "data": data.encode()}


class TestWasbAppendBlobWrite:
    def setup_method(self):
        self.store = _FakeBlobStore()
        self.io = WasbRemoteLogIO(
            remote_base="remote/log/location",
            base_log_folder="/tmp/airflow/logs",
            delete_local_copy=False,
            wasb_container="container",
            log_write_mode="append_blob",
        )
        self.io.hook = _FakeWasbHook(self.store)

    def test_writes_a_new_append_blob(self):
        assert self.io.write("first\n", "log") is True

        assert self.store.blobs["log"] == {"type": BlobType.APPENDBLOB, "data": b"first\n"}

    def test_appends_only_the_new_segment(self):
        assert self.io.write("first\n", "log") is True
        assert self.io.write("second\n", "log") is True

        assert self.store.blobs["log"]["data"] == b"first\nsecond\n"

    def test_falls_back_to_the_block_blob_path(self):
        self.store.blobs["log"] = {"type": BlobType.BLOCKBLOB, "data": b"old\n"}

        assert self.io.write("new\n", "log") is True

        assert self.store.blobs["log"] == {"type": BlobType.BLOCKBLOB, "data": b"old\nnew\n"}

    def test_skips_a_segment_that_is_already_the_tail(self):
        assert self.io.write("first\n", "log") is True
        assert self.io.write("first\n", "log") is True

        assert self.store.blobs["log"]["data"] == b"first\n"

    def test_returns_false_on_append_position_conflict(self):
        assert self.io.write("first\n", "log") is True
        self.store.append_position_conflict = True

        assert self.io.write("second\n", "log") is False

        assert self.store.blobs["log"]["data"] == b"first\n"

    def test_refuses_a_segment_larger_than_the_append_block_limit(self):
        assert self.io.write("first\n", "log") is True
        too_large = "x" * (APPEND_BLOB_MAX_BLOCK_BYTES + 1)

        assert self.io.write(too_large, "log") is False

        assert self.store.blobs["log"]["data"] == b"first\n"

    def test_overwrite_uses_the_block_blob_path(self):
        assert self.io.write("first\n", "log") is True

        assert self.io.write("replacement\n", "log", append=False) is True

        assert self.store.blobs["log"] == {"type": BlobType.BLOCKBLOB, "data": b"replacement\n"}

    def test_empty_segment_creates_an_empty_append_blob(self):
        assert self.io.write("", "log") is True

        assert self.store.blobs["log"] == {"type": BlobType.APPENDBLOB, "data": b""}

    def test_appends_after_a_different_tail(self):
        self.store.blobs["log"] = {"type": BlobType.APPENDBLOB, "data": b"other\n"}

        assert self.io.write("first\n", "log") is True

        assert self.store.blobs["log"]["data"] == b"other\nfirst\n"

    def test_inserts_a_newline_between_segments(self):
        self.store.blobs["log"] = {"type": BlobType.APPENDBLOB, "data": b"first"}

        assert self.io.write("second\n", "log") is True

        assert self.store.blobs["log"]["data"] == b"first\nsecond\n"

    def test_newline_retry_is_idempotent(self):
        self.store.blobs["log"] = {"type": BlobType.APPENDBLOB, "data": b"first"}
        assert self.io.write("second\n", "log") is True

        assert self.io.write("second\n", "log") is True

        assert self.store.blobs["log"]["data"] == b"first\nsecond\n"

    def test_returns_false_when_properties_cannot_be_read(self):
        self.store.properties_error = HttpResponseError(message="Forbidden")

        assert self.io.write("first\n", "log") is False

    def test_returns_false_when_the_append_blob_cannot_be_created(self):
        self.store.create_error = HttpResponseError(message="Forbidden")

        assert self.io.write("first\n", "log") is False

    def test_returns_false_when_the_append_fails(self):
        self.store.append_error = HttpResponseError(message="ServerBusy")

        assert self.io.write("first\n", "log") is False

    def test_returns_false_when_the_tail_cannot_be_read(self):
        assert self.io.write("first\n", "log") is True
        self.store.download_error = HttpResponseError(message="ServerBusy")

        assert self.io.write("first\n", "log") is False

    def test_large_segment_without_an_existing_blob_uses_the_block_path(self):
        too_large = "x" * (APPEND_BLOB_MAX_BLOCK_BYTES + 1)

        assert self.io.write(too_large, "log") is True

        assert self.store.blobs["log"] == {"type": BlobType.BLOCKBLOB, "data": too_large.encode()}
