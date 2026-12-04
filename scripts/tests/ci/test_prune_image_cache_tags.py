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

import subprocess
from unittest import mock

import pytest

from ci.prune_image_cache_tags import delete_version, get_package_path, select_versions_to_delete


def make_version(version_id: int, day: int, *tags: str) -> dict:
    return {
        "id": version_id,
        "updated_at": f"2026-12-{day:02d}T00:00:00Z",
        "metadata": {"container": {"tags": list(tags)}},
    }


def test_keeps_the_newest_keyed_tags_per_platform():
    versions = [
        make_version(1, 1, "cache-linux-amd64-aaaaaaaaaaaa"),
        make_version(2, 2, "cache-linux-amd64-bbbbbbbbbbbb"),
        make_version(3, 3, "cache-linux-amd64-cccccccccccc"),
        make_version(4, 1, "cache-linux-arm64-aaaaaaaaaaaa"),
        make_version(5, 3, "cache-linux-arm64-cccccccccccc"),
    ]
    assert [v["id"] for v in select_versions_to_delete(versions, keep=2)] == [1]


def test_never_deletes_a_version_with_another_tag():
    versions = [
        make_version(1, 1, "cache-linux-amd64-aaaaaaaaaaaa", "cache-linux-amd64"),
        make_version(2, 2, "cache-linux-amd64-bbbbbbbbbbbb"),
        make_version(3, 3, "latest"),
        make_version(4, 4),
    ]
    assert select_versions_to_delete(versions, keep=0) == [versions[1]]


def test_quotes_the_package_name():
    assert (
        get_package_path("apache", "airflow/main/ci/python3.12")
        == "/orgs/apache/packages/container/airflow%2Fmain%2Fci%2Fpython3.12"
    )


@pytest.mark.parametrize(
    ("returncode", "stderr", "deleted"),
    [
        pytest.param(0, "", True, id="deleted"),
        pytest.param(1, "gh: Not Found (HTTP 404)", True, id="already-deleted"),
        pytest.param(1, "gh: Forbidden (HTTP 403)", False, id="forbidden"),
    ],
)
@mock.patch("ci.prune_image_cache_tags.subprocess.run", autospec=True)
def test_delete_version_tolerates_a_concurrent_deletion(mock_run, returncode, stderr, deleted):
    mock_run.return_value = subprocess.CompletedProcess([], returncode, stdout="", stderr=stderr)
    assert delete_version("apache", "airflow/main/ci/python3.12", 42) is deleted
