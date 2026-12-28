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

import pytest
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem

from airflow.providers.common.ai.utils.local_paths import is_inside_local_root


@pytest.fixture
def root(tmp_path):
    """A local root holding links that stay inside it and links that leave it."""
    root = tmp_path / "root"
    (root / "dir").mkdir(parents=True)
    (root / "dir" / "file").write_bytes(b"x")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "file").write_bytes(b"x")
    (tmp_path / "root-sibling").mkdir()
    (root / "inward-link").symlink_to(root / "dir" / "file")
    (root / "outward-link").symlink_to(outside / "file")
    (root / "outward-dir").symlink_to(outside)
    (root / "dangling-outward-link").symlink_to(tmp_path / "missing")
    (tmp_path / "root-link").symlink_to(root)
    return root


@pytest.mark.parametrize(
    ("root_name", "path", "expected"),
    [
        pytest.param("root", "root", True, id="the-root"),
        pytest.param("root", "root/dir/file", True, id="inside"),
        pytest.param("root", "root/inward-link", True, id="link-that-stays-inside"),
        pytest.param("root", "root/outward-link", False, id="link-that-leads-outside"),
        pytest.param("root", "root/outward-dir/file", False, id="through-a-linked-directory"),
        pytest.param("root", "root/dangling-outward-link", False, id="outward-link-without-a-target"),
        pytest.param("root", "root-sibling", False, id="sibling-whose-name-starts-with-the-root"),
        pytest.param("root-link", "root-link/dir/file", True, id="inside-a-linked-root"),
        pytest.param("root-link", "root/dir/file", True, id="target-of-a-linked-root"),
        pytest.param("root-link", "root-link/outward-link", False, id="outside-a-linked-root"),
    ],
)
def test_local_root(root, root_name, path, expected):
    tmp_path = root.parent

    assert (
        is_inside_local_root(LocalFileSystem(), str(tmp_path / root_name), str(tmp_path / path)) is expected
    )


def test_other_filesystems_are_not_checked():
    fs = mock.create_autospec(MemoryFileSystem, instance=True)

    assert is_inside_local_root(fs, "/bucket/root", "/bucket/elsewhere")
