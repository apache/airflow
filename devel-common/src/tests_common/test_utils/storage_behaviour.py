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
"""
Shared behaviour suite for copying objects between storage backends.

Subclass :class:`StorageBehaviourSuite` in a provider's tests and implement the
``source_root`` and ``destination_root`` fixtures. Each must return an empty,
writable ``ObjectStoragePath`` that is unique to the test, for example a fresh
prefix on an emulator (moto for S3, a fake GCS server, Azurite) or a temporary
local directory. The same tests then run against every pair of backends, so a
difference between filesystems shows up as a failing test instead of a bug in one
transfer operator.

The suite exercises the common.io prefix-copy helpers, which every transfer path
(operator, ``@task`` code, triggers) is meant to share.

.. code-block:: python

    class TestS3ToLocalBehaviour(StorageBehaviourSuite):
        @pytest.fixture
        def source_root(self, s3_bucket):
            return ObjectStoragePath(f"s3://{s3_bucket}/src/", conn_id="aws_default")

        @pytest.fixture
        def destination_root(self, tmp_path):
            return ObjectStoragePath(f"file://{tmp_path}/dst/")
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from airflow.sdk import ObjectStoragePath

#: Keys a backend must round-trip, including nesting, spaces and non-ASCII names.
SAMPLE_FILES: dict[str, bytes] = {
    "a.csv": b"id,value\n1,one\n",
    "b.json": b'{"id": 2}\n',
    "nested/c.csv": b"id,value\n3,three\n",
    "nested/deeper/d.csv": b"id,value\n4,four\n",
    "with space/e f.txt": b"spaces in keys",
    "unicode/\u00e9t\u00e9.txt": "\u00e9t\u00e9".encode(),
    "empty.txt": b"",
}


def write_files(root: ObjectStoragePath, files: dict[str, bytes]) -> None:
    """Write ``files`` (relative key to bytes) under ``root``."""
    for key, data in files.items():
        path = root / key
        if path.protocol in ("file", "local"):
            path.parent.mkdir(parents=True, exist_ok=True)
        with path.open("wb") as handle:
            handle.write(data)


def read_files(root: ObjectStoragePath) -> dict[str, bytes]:
    """Return every object under ``root`` as relative key to bytes, using one listing."""
    from airflow.providers.common.io.path_copy import list_prefix

    prefix = str(root.path).rstrip("/").lstrip("/")
    result = {}
    for row in list_prefix(root):
        name = str(row["name"]).lstrip("/")
        rel = name[len(prefix) + 1 :] if prefix else name
        with (root / rel).open("rb") as handle:
            result[rel] = handle.read()
    return result


def interrupt_copies(
    monkeypatch: pytest.MonkeyPatch, source_root: ObjectStoragePath, destination_root: ObjectStoragePath
) -> None:
    """
    Make every copy fail part-way, the way each kind of backend fails.

    A stream writes its first chunk and then fails. A same-store copy on a filesystem that
    writes in place (local disk, memory) writes part of its target and then fails; a
    server-side copy on an object store fails without touching the key.
    """
    from airflow.providers.common.io import path_copy

    def copyfileobj(reader, writer, length=0):
        writer.write(reader.read(length or 16))
        raise OSError("interrupted copy")

    in_place = path_copy._writes_in_place(destination_root)
    fs = source_root.fs

    def fs_copy(path1, path2, *args, **kwargs):
        if in_place:
            with fs.open(path2, "wb") as target:
                target.write(b"partial")
        raise OSError("interrupted copy")

    monkeypatch.setattr(path_copy.shutil, "copyfileobj", copyfileobj)
    # On the instance: async filesystems (s3fs, gcsfs) bind their sync methods per instance.
    monkeypatch.setattr(fs, "copy", fs_copy)


class StorageBehaviourSuite:
    """
    Behaviour every pair of storage backends must share when a prefix is copied.

    Subclasses provide two fixtures, ``source_root`` and ``destination_root``.
    Set ``chunk_size`` to force several chunks per object on cross-store copies.
    """

    chunk_size = 5

    @pytest.fixture
    def source_root(self) -> ObjectStoragePath:
        raise NotImplementedError("Provide a source_root fixture")

    @pytest.fixture
    def destination_root(self) -> ObjectStoragePath:
        raise NotImplementedError("Provide a destination_root fixture")

    def _copy(self, src: ObjectStoragePath, dst: ObjectStoragePath, **kwargs):
        from airflow.providers.common.io.path_copy import copy_prefix

        kwargs.setdefault("chunk_size", self.chunk_size)
        return copy_prefix(src, dst, **kwargs)

    def test_prefix_round_trips_bytes_and_keys(self, source_root, destination_root):
        write_files(source_root, SAMPLE_FILES)
        copied = self._copy(source_root, destination_root)
        assert sorted(item.relative_key for item in copied) == sorted(SAMPLE_FILES)
        assert read_files(destination_root) == SAMPLE_FILES

    def test_binary_content_across_chunk_boundaries(self, source_root, destination_root):
        payload = bytes(range(256)) * 3 + b"tail"
        write_files(source_root, {"blob.bin": payload})
        self._copy(source_root, destination_root)
        assert read_files(destination_root) == {"blob.bin": payload}

    def test_zero_byte_object_without_children_is_copied(self, source_root, destination_root):
        write_files(source_root, {"empty.txt": b""})
        self._copy(source_root, destination_root)
        assert read_files(destination_root) == {"empty.txt": b""}

    def test_glob_star_stays_in_one_path_component(self, source_root, destination_root):
        write_files(source_root, SAMPLE_FILES)
        self._copy(source_root, destination_root, match_glob="*.csv")
        assert sorted(read_files(destination_root)) == ["a.csv"]

    def test_glob_double_star_crosses_directories(self, source_root, destination_root):
        write_files(source_root, SAMPLE_FILES)
        self._copy(source_root, destination_root, match_glob="**/*.csv")
        assert sorted(read_files(destination_root)) == ["a.csv", "nested/c.csv", "nested/deeper/d.csv"]

    def test_flatten_writes_basenames(self, source_root, destination_root):
        write_files(source_root, {"x/a.csv": b"1", "y/z/b.csv": b"2"})
        self._copy(source_root, destination_root, keep_structure=False)
        assert read_files(destination_root) == {"a.csv": b"1", "b.csv": b"2"}

    def test_flatten_collision_copies_nothing(self, source_root, destination_root):
        write_files(source_root, {"x/a.csv": b"1", "y/a.csv": b"2"})
        with pytest.raises(ValueError, match="would both be written"):
            self._copy(source_root, destination_root, keep_structure=False)
        assert read_files(destination_root) == {}

    def test_existing_keys_are_skipped_by_default(self, source_root, destination_root):
        write_files(source_root, {"a.txt": b"new", "b.txt": b"new"})
        write_files(destination_root, {"a.txt": b"old"})
        copied = self._copy(source_root, destination_root)
        assert [item.relative_key for item in copied] == ["b.txt"]
        assert read_files(destination_root) == {"a.txt": b"old", "b.txt": b"new"}

    def test_overwrite_replaces_existing_keys(self, source_root, destination_root):
        write_files(source_root, {"a.txt": b"new"})
        write_files(destination_root, {"a.txt": b"old"})
        self._copy(source_root, destination_root, if_exists="overwrite")
        assert read_files(destination_root) == {"a.txt": b"new"}

    def test_fail_on_existing_keys_copies_nothing(self, source_root, destination_root):
        write_files(source_root, {"a.txt": b"new", "b.txt": b"new"})
        write_files(destination_root, {"a.txt": b"old"})
        with pytest.raises(FileExistsError):
            self._copy(source_root, destination_root, if_exists="fail")
        assert read_files(destination_root) == {"a.txt": b"old"}

    def test_second_run_is_a_no_op(self, source_root, destination_root):
        write_files(source_root, SAMPLE_FILES)
        self._copy(source_root, destination_root)
        assert self._copy(source_root, destination_root) == []
        assert read_files(destination_root) == SAMPLE_FILES

    def test_missing_source_prefix_fails_and_copies_nothing(self, source_root, destination_root):
        with pytest.raises(FileNotFoundError, match="does not exist"):
            self._copy(source_root / "missing", destination_root)
        assert read_files(destination_root) == {}

    def test_source_is_left_unchanged(self, source_root, destination_root):
        write_files(source_root, SAMPLE_FILES)
        self._copy(source_root, destination_root)
        assert read_files(source_root) == SAMPLE_FILES

    def test_interrupted_copy_leaves_nothing_and_a_retry_copies_it(
        self, source_root, destination_root, monkeypatch
    ):
        payload = bytes(range(256)) * 4
        write_files(source_root, {"big.bin": payload})
        with monkeypatch.context() as patched:
            interrupt_copies(patched, source_root, destination_root)
            with pytest.raises(OSError, match="interrupted copy"):
                self._copy(source_root, destination_root)
        # No partial object and no temporary object is left behind.
        assert read_files(destination_root) == {}
        copied = self._copy(source_root, destination_root)
        assert [item.relative_key for item in copied] == ["big.bin"]
        assert read_files(destination_root) == {"big.bin": payload}

    def test_interrupted_overwrite_keeps_the_previous_object(
        self, source_root, destination_root, monkeypatch
    ):
        write_files(source_root, {"big.bin": bytes(range(256)) * 4})
        write_files(destination_root, {"big.bin": b"previous"})
        with monkeypatch.context() as patched:
            interrupt_copies(patched, source_root, destination_root)
            with pytest.raises(OSError, match="interrupted copy"):
                self._copy(source_root, destination_root, if_exists="overwrite")
        assert read_files(destination_root) == {"big.bin": b"previous"}
