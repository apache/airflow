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
"""Run the shared storage behaviour suite on the backends available without an emulator."""

from __future__ import annotations

import uuid

import fsspec
import pytest

from tests_common.test_utils.storage_behaviour import StorageBehaviourSuite
from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.io import attach
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]
    from airflow.io.store import attach  # type: ignore[no-redef]


def _root(kind: str, tmp_path, name: str) -> ObjectStoragePath:
    if kind == "file":
        path = tmp_path / name
        path.mkdir()
        return ObjectStoragePath(f"file://{path}/")
    attach(protocol="memory", conn_id=None, fs=fsspec.filesystem("memory"))
    return ObjectStoragePath(f"memory://behaviour-{uuid.uuid4().hex}/{name}/")


@pytest.fixture
def memory_cleanup():
    yield
    fs = fsspec.filesystem("memory")
    for key in [key for key in fs.store if key.startswith("/behaviour-")]:
        fs.store.pop(key, None)
    fs.pseudo_dirs[:] = [d for d in fs.pseudo_dirs if not d.startswith("/behaviour-")]


@pytest.mark.usefixtures("memory_cleanup")
@pytest.mark.parametrize(
    ("source_kind", "destination_kind"),
    [("memory", "memory"), ("memory", "file"), ("file", "memory"), ("file", "file")],
)
class TestLocalStorageBehaviour(StorageBehaviourSuite):
    @pytest.fixture
    def source_root(self, source_kind, tmp_path):
        return _root(source_kind, tmp_path, "src")

    @pytest.fixture
    def destination_root(self, destination_kind, tmp_path):
        return _root(destination_kind, tmp_path, "dst")
