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

import ast
import uuid
from pathlib import Path
from unittest import mock

import fsspec
import pytest
from fsspec.implementations.memory import MemoryFile, MemoryFileSystem
from fsspec.spec import AbstractBufferedFile

from airflow.providers.common.io import path_copy
from airflow.providers.common.io.path_copy import (
    CopyItem,
    copy_object,
    copy_prefix,
    list_prefix,
    plan_prefix_copy,
    resolve_filesystems,
)

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.io import attach
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]
    from airflow.io.store import attach  # type: ignore[no-redef]


@pytest.fixture
def memory_root():
    attach(protocol="memory", conn_id=None, fs=fsspec.filesystem("memory"))
    root = ObjectStoragePath(f"memory://bucket-{uuid.uuid4().hex}/")
    yield root
    fs = fsspec.filesystem("memory")
    if fs.exists(root.path):
        fs.rm(root.path, recursive=True)


def _write(root: ObjectStoragePath, files: dict[str, bytes]) -> None:
    for key, data in files.items():
        path = root / key
        if path.protocol == "file":
            path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)


def _read_all(root: ObjectStoragePath) -> dict[str, bytes]:
    prefix = str(root.path).rstrip("/")
    return {
        path_copy._relative(row["name"], prefix): (
            root / path_copy._relative(row["name"], prefix)
        ).read_bytes()
        for row in list_prefix(root)
    }


class TestListPrefix:
    def test_lists_once_without_stat(self, memory_root):
        _write(memory_root / "src", {"a.csv": b"1", "nested/b.csv": b"22"})
        src = memory_root / "src"
        with mock.patch.object(
            type(src.fs), "info", autospec=True, side_effect=AssertionError("no per-key stat")
        ):
            rows = list_prefix(src)
        assert [row["name"].rsplit("/src/", 1)[-1] for row in rows] == ["a.csv", "nested/b.csv"]
        assert [row["size"] for row in rows] == [1, 2]

    def test_missing_prefix_is_empty(self, memory_root):
        assert list_prefix(memory_root / "does-not-exist") == []


class TestPlanPrefixCopy:
    def test_keep_structure_and_glob(self, memory_root):
        _write(memory_root / "src", {"a.csv": b"1", "b.json": b"2", "x/c.csv": b"3"})
        plan = plan_prefix_copy(memory_root / "src", memory_root / "dst", match_glob="**/*.csv")
        assert [item.relative_key for item in plan] == ["a.csv", "x/c.csv"]
        assert all(isinstance(item, CopyItem) for item in plan)
        assert plan[1].destination == memory_root / "dst" / "x/c.csv"

    @pytest.mark.parametrize(
        ("pattern", "expected"),
        [
            ("*.csv", ["a.csv"]),
            ("**/*.csv", ["a.csv", "x/c.csv", "x/y/d.csv"]),
            ("x/*.csv", ["x/c.csv"]),
            ("x/**", ["x/c.csv", "x/y/d.csv"]),
            ("x/**/*.csv", ["x/c.csv", "x/y/d.csv"]),
            ("?.csv", ["a.csv"]),
            ("[ab].*", ["a.csv", "b.json"]),
        ],
    )
    def test_glob_star_stays_in_one_component_double_star_crosses(self, memory_root, pattern, expected):
        _write(memory_root / "src", {"a.csv": b"1", "b.json": b"2", "x/c.csv": b"3", "x/y/d.csv": b"4"})
        plan = plan_prefix_copy(memory_root / "src", memory_root / "dst", match_glob=pattern)
        assert [item.relative_key for item in plan] == expected

    def test_glob_double_star_must_be_a_whole_component(self, memory_root):
        with pytest.raises(ValueError, match="entire path component"):
            plan_prefix_copy(memory_root / "src", memory_root / "dst", match_glob="**.csv")

    def test_destination_inside_source_is_left_out(self, memory_root):
        _write(memory_root / "data", {"x.csv": b"1", "backup/old.csv": b"2", "backup.csv": b"3"})
        plan = plan_prefix_copy(memory_root / "data", memory_root / "data" / "backup")
        assert [item.relative_key for item in plan] == ["backup.csv", "x.csv"]

    def test_sibling_with_a_longer_name_is_not_left_out(self, memory_root):
        _write(memory_root / "data", {"x.csv": b"1"})
        _write(memory_root / "data-backup", {"old.csv": b"2"})
        plan = plan_prefix_copy(memory_root, memory_root / "data")
        assert [item.relative_key for item in plan] == ["data-backup/old.csv"]

    def test_flatten(self, memory_root):
        _write(memory_root / "src", {"x/a.csv": b"1", "y/b.csv": b"2"})
        plan = plan_prefix_copy(memory_root / "src", memory_root / "dst", keep_structure=False)
        assert [item.relative_key for item in plan] == ["a.csv", "b.csv"]

    def test_flatten_collision_raises_before_copy(self, memory_root):
        _write(memory_root / "src", {"x/a.csv": b"1", "y/a.csv": b"2"})
        with pytest.raises(ValueError, match="would both be written to 'a.csv'"):
            copy_prefix(memory_root / "src", memory_root / "dst", keep_structure=False)
        assert list_prefix(memory_root / "dst") == []

    @pytest.mark.parametrize("key", ["../../escaped.txt", "sub/../../escaped.txt", "./escaped.txt"])
    def test_dot_segment_key_raises_before_copy(self, memory_root, tmp_path, key):
        _write(memory_root / "src", {"ok.txt": b"ok"})
        # Written to the store directly: going through a path would normalise the key.
        raw = f"/{str(memory_root.path).strip('/')}/src/{key}"
        memory_root.fs.store[raw] = MemoryFile(memory_root.fs, raw, b"evil")
        dst = tmp_path / "out" / "dst"
        dst.mkdir(parents=True)
        with pytest.raises(ValueError, match="has a '.' or '..' segment"):
            copy_prefix(memory_root / "src", ObjectStoragePath(f"file://{dst}/"))
        assert [p for p in tmp_path.rglob("*") if p.is_file()] == []

    def test_default_filter_drops_directories_and_slash_keys(self, memory_root):
        rows = [
            {"name": "/b/src/dir", "size": 0, "type": "directory"},
            {"name": "/b/src/marker/", "size": 0, "type": "file"},
            {"name": "/b/src/empty.txt", "size": 0, "type": "file"},
        ]
        src = ObjectStoragePath("memory://b/src")
        plan = plan_prefix_copy(src, memory_root, entries=rows)
        assert [item.relative_key for item in plan] == ["empty.txt"]

    def test_entries_filter_is_called_once_with_the_listing(self, memory_root):
        _write(memory_root / "src", {"keep.txt": b"1", "drop.txt": b"2"})
        calls = []

        def only_keep(rows):
            calls.append(list(rows))
            return [row for row in rows if row["name"].endswith("keep.txt")]

        plan = plan_prefix_copy(memory_root / "src", memory_root / "dst", entries_filter=only_keep)
        assert len(calls) == 1
        assert len(calls[0]) == 2
        assert [item.relative_key for item in plan] == ["keep.txt"]

    def test_each_item_carries_the_listed_size(self, memory_root):
        _write(memory_root / "src", {"a.csv": b"12", "x/b.csv": b"345"})
        plan = plan_prefix_copy(memory_root / "src", memory_root / "dst")
        assert [item.size for item in plan] == [2, 3]

    @pytest.mark.parametrize("size", [None, "12", -1, 1.5], ids=["missing", "str", "negative", "float"])
    def test_a_size_the_listing_does_not_give_as_bytes_is_unknown(self, memory_root, size):
        row = {"name": "b/src/a.csv", "type": "file"}
        if size is not None:
            row["size"] = size
        plan = plan_prefix_copy(ObjectStoragePath("memory://b/src"), memory_root, entries=[row])
        assert plan[0].size is None


class TestCopyPrefix:
    def test_memory_to_local_and_back(self, memory_root, tmp_path):
        files = {"a.bin": bytes(range(256)) * 10, "n/b.txt": b"hello"}
        _write(memory_root / "src", files)
        local = ObjectStoragePath(f"file://{tmp_path}/out")
        copied = copy_prefix(memory_root / "src", local, chunk_size=7)
        assert sorted(item.relative_key for item in copied) == ["a.bin", "n/b.txt"]
        assert _read_all(local) == files

        back = copy_prefix(local, memory_root / "back")
        assert len(back) == 2
        assert _read_all(memory_root / "back") == files

    def test_same_store_uses_fs_copy(self, memory_root):
        _write(memory_root / "src", {"a.txt": b"1"})
        src = memory_root / "src"
        fs_type = type(src.fs)
        with mock.patch.object(fs_type, "copy", autospec=True, side_effect=fs_type.copy) as fs_copy:
            copy_prefix(src, memory_root / "dst")
        # The object is copied once by the filesystem (memory's ``mv`` of the temporary
        # sibling is itself a copy plus a delete, hence the second call).
        first = fs_copy.call_args_list[0].args
        assert first[1].endswith("/src/a.txt")
        assert first[2].endswith(".tmp")
        assert (memory_root / "dst" / "a.txt").read_bytes() == b"1"

    def test_skip_existing_by_default(self, memory_root):
        _write(memory_root / "src", {"a.txt": b"new", "b.txt": b"new"})
        _write(memory_root / "dst", {"a.txt": b"old"})
        copied = copy_prefix(memory_root / "src", memory_root / "dst")
        assert [item.relative_key for item in copied] == ["b.txt"]
        assert (memory_root / "dst" / "a.txt").read_bytes() == b"old"

    def test_overwrite(self, memory_root):
        _write(memory_root / "src", {"a.txt": b"new"})
        _write(memory_root / "dst", {"a.txt": b"old"})
        copied = copy_prefix(memory_root / "src", memory_root / "dst", if_exists="overwrite")
        assert [item.relative_key for item in copied] == ["a.txt"]
        assert (memory_root / "dst" / "a.txt").read_bytes() == b"new"

    def test_fail_raises_before_copying_anything(self, memory_root):
        _write(memory_root / "src", {"a.txt": b"new", "b.txt": b"new"})
        _write(memory_root / "dst", {"b.txt": b"old"})
        with pytest.raises(FileExistsError, match=r"already has: b\.txt"):
            copy_prefix(memory_root / "src", memory_root / "dst", if_exists="fail")
        assert _read_all(memory_root / "dst") == {"b.txt": b"old"}

    def test_fail_copies_when_nothing_exists(self, memory_root):
        _write(memory_root / "src", {"a.txt": b"1"})
        copied = copy_prefix(memory_root / "src", memory_root / "dst", if_exists="fail")
        assert [item.relative_key for item in copied] == ["a.txt"]

    def test_overwrite_does_not_list_destination(self, memory_root):
        _write(memory_root / "src", {"a.txt": b"1"})
        with mock.patch.object(
            path_copy, "_existing_keys", autospec=True, side_effect=AssertionError("listed")
        ):
            copy_prefix(memory_root / "src", memory_root / "dst", if_exists="overwrite")

    def test_rejects_unknown_if_exists(self, memory_root):
        with pytest.raises(ValueError, match="if_exists must be one of skip, overwrite, fail"):
            copy_prefix(memory_root / "src", memory_root / "dst", if_exists="replace")  # type: ignore[arg-type]

    def test_empty_prefix_copies_nothing(self, memory_root, tmp_path):
        (tmp_path / "empty").mkdir()
        assert copy_prefix(ObjectStoragePath(f"file://{tmp_path}/empty/"), memory_root / "dst") == []

    def test_missing_prefix_raises(self, memory_root, tmp_path):
        with pytest.raises(FileNotFoundError, match="does not exist"):
            copy_prefix(memory_root / "nothing", ObjectStoragePath(f"file://{tmp_path}"))
        assert list(tmp_path.iterdir()) == []

    @pytest.mark.parametrize("kind", ["memory", "file"])
    def test_destination_inside_source_is_not_copied_again(self, kind, memory_root, tmp_path):
        root = memory_root if kind == "memory" else ObjectStoragePath(f"file://{tmp_path}")
        _write(root / "data", {"x.csv": b"1", "sub/y.csv": b"2"})
        for _ in range(3):
            copy_prefix(root / "data", root / "data" / "backup", if_exists="overwrite")
        assert _read_all(root / "data") == {
            "x.csv": b"1",
            "sub/y.csv": b"2",
            "backup/x.csv": b"1",
            "backup/sub/y.csv": b"2",
        }

    def test_same_source_and_destination_raises(self, memory_root):
        _write(memory_root / "data", {"x.csv": b"1"})
        with pytest.raises(ValueError, match="same prefix"):
            copy_prefix(memory_root / "data", memory_root / "data/")

    @pytest.mark.parametrize("chunk_size", [0, -1])
    def test_rejects_bad_chunk_size(self, memory_root, chunk_size):
        with pytest.raises(ValueError, match="chunk_size must be positive"):
            copy_prefix(memory_root / "src", memory_root / "dst", chunk_size=chunk_size)


class TestCopyObject:
    def test_failed_stream_removes_partial_destination(self, memory_root, tmp_path):
        _write(memory_root, {"src.bin": b"x" * 100})
        dst = ObjectStoragePath(f"file://{tmp_path}/dst.bin")
        with mock.patch.object(path_copy.shutil, "copyfileobj", autospec=True, side_effect=OSError("boom")):
            with pytest.raises(OSError, match="boom"):
                copy_object(memory_root / "src.bin", dst)
        assert not dst.exists()

    def test_source_that_cannot_be_opened_leaves_the_destination(self, memory_root, tmp_path):
        _write(memory_root, {"src.bin": b"new"})
        src = memory_root / "src.bin"
        dst = ObjectStoragePath(f"file://{tmp_path}/dst.bin")
        dst.write_bytes(b"old")
        with mock.patch.object(type(src.fs), "_open", autospec=True, side_effect=PermissionError("denied")):
            with pytest.raises(PermissionError, match="denied"):
                copy_object(src, dst)
        assert dst.read_bytes() == b"old"

    def test_creates_local_parent_directories(self, memory_root, tmp_path):
        _write(memory_root, {"src.txt": b"1"})
        dst = ObjectStoragePath(f"file://{tmp_path}/a/b/c.txt")
        copy_object(memory_root / "src.txt", dst)
        assert dst.read_bytes() == b"1"


class TestStorageOptions:
    def test_no_options_keeps_shared_stores(self, memory_root):
        with mock.patch.object(path_copy, "_get_fs", autospec=True) as get_fs:
            assert resolve_filesystems(memory_root / "a", memory_root / "b") == (None, None)
        get_fs.assert_not_called()

    def test_each_side_gets_its_own_filesystem(self, memory_root, tmp_path):
        src = memory_root / "src"
        dst = ObjectStoragePath(f"file://{tmp_path}/dst")
        fs_a, fs_b = mock.sentinel.fs_a, mock.sentinel.fs_b
        with mock.patch.object(path_copy, "_get_fs", autospec=True, side_effect=[fs_a, fs_b]) as get_fs:
            assert resolve_filesystems(
                src, dst, source_storage_options={"k": "a"}, destination_storage_options={"k": "b"}
            ) == (fs_a, fs_b)
        assert get_fs.call_args_list == [
            mock.call("memory", None, {"k": "a"}),
            mock.call("file", None, {"k": "b"}),
        ]

    def test_same_store_and_equal_options_share_one_filesystem(self, memory_root):
        with mock.patch.object(path_copy, "_get_fs", autospec=True, return_value=mock.sentinel.fs) as get_fs:
            source_fs, destination_fs = resolve_filesystems(
                memory_root / "a",
                memory_root / "b",
                source_storage_options={"k": 1},
                destination_storage_options={"k": 1},
            )
        assert source_fs is destination_fs is mock.sentinel.fs
        get_fs.assert_called_once()

    def test_conn_id_from_airflow_3_and_airflow_2_paths(self, memory_root):
        assert path_copy._conn_id_of(ObjectStoragePath("memory://b/k", conn_id="c3")) == "c3"
        airflow_2_style = mock.Mock(spec=["storage_options"], storage_options={"conn_id": "c2"})
        assert path_copy._conn_id_of(airflow_2_style) == "c2"

    def test_rejects_non_mapping(self, memory_root):
        with pytest.raises(TypeError, match="source_storage_options must be a mapping"):
            resolve_filesystems(memory_root, memory_root, source_storage_options=["x"])  # type: ignore[arg-type]

    def test_real_local_filesystem_built_from_options(self, memory_root, tmp_path):
        _write(memory_root / "src", {"n/a.txt": b"1", "b.txt": b"2"})
        dst = ObjectStoragePath(f"file://{tmp_path}/out")
        copied = copy_prefix(memory_root / "src", dst, destination_storage_options={"auto_mkdir": True})
        assert sorted(item.relative_key for item in copied) == ["b.txt", "n/a.txt"]
        assert (tmp_path / "out" / "n" / "a.txt").read_bytes() == b"1"

    def test_copy_prefix_uses_option_filesystems_for_listing_and_io(self, memory_root):
        _write(memory_root / "src", {"a.txt": b"1"})
        shared = fsspec.filesystem("memory")
        source_fs = mock.MagicMock(spec=type(shared), wraps=shared)
        destination_fs = mock.MagicMock(spec=type(shared), wraps=shared)
        with mock.patch.object(path_copy, "_get_fs", autospec=True, side_effect=[source_fs, destination_fs]):
            copy_prefix(
                memory_root / "src",
                memory_root / "dst",
                source_storage_options={"side": "src"},
                destination_storage_options={"side": "dst"},
            )
        source_fs.find.assert_called_once()
        destination_fs.find.assert_called_once()
        source_fs.open.assert_called_once()
        destination_fs.open.assert_called_once()
        assert (memory_root / "dst" / "a.txt").read_bytes() == b"1"

    def test_failed_stream_with_options_removes_partial_destination(self, memory_root, tmp_path):
        _write(memory_root, {"src.bin": b"x" * 10})
        dst = ObjectStoragePath(f"file://{tmp_path}/dst.bin")
        destination_fs = fsspec.filesystem("file")
        with mock.patch.object(path_copy.shutil, "copyfileobj", autospec=True, side_effect=OSError("boom")):
            with pytest.raises(OSError, match="boom"):
                copy_object(memory_root / "src.bin", dst, destination_fs=destination_fs)
        assert not dst.exists()

    def test_failed_stream_with_options_keeps_the_previous_object(self, memory_root, tmp_path):
        _write(memory_root, {"src.bin": b"x" * 10})
        dst = ObjectStoragePath(f"file://{tmp_path}/dst.bin")
        dst.write_bytes(b"old")
        with mock.patch.object(path_copy.shutil, "copyfileobj", autospec=True, side_effect=OSError("boom")):
            with pytest.raises(OSError, match="boom"):
                copy_object(memory_root / "src.bin", dst, destination_fs=fsspec.filesystem("file"))
        assert dst.read_bytes() == b"old"
        assert sorted(p.name for p in tmp_path.iterdir()) == ["dst.bin"]

    def test_source_that_cannot_be_opened_with_options_leaves_the_destination(self, memory_root, tmp_path):
        _write(memory_root, {"src.bin": b"new"})
        src = memory_root / "src.bin"
        dst = ObjectStoragePath(f"file://{tmp_path}/dst.bin")
        dst.write_bytes(b"old")
        source_fs = mock.MagicMock(spec=type(src.fs), wraps=src.fs)
        source_fs.open.side_effect = PermissionError("denied")
        with pytest.raises(PermissionError, match="denied"):
            copy_object(src, dst, source_fs=source_fs, destination_fs=fsspec.filesystem("file"))
        assert dst.read_bytes() == b"old"

    def test_provider_without_storage_option_support_is_reported(self, memory_root):
        error = AttributeError("Filesystem memory does not support storage options")
        with mock.patch.object(path_copy, "_get_fs", autospec=True, side_effect=error):
            with pytest.raises(AttributeError, match="does not support storage options"):
                copy_prefix(memory_root / "a", memory_root / "b", source_storage_options={"k": 1})

    def test_refused_option_names_side_option_and_scheme(self, memory_root):
        error = TypeError("Got unexpected keyword argument 's3_additional_kwargs'")
        with mock.patch.object(path_copy, "_get_fs", autospec=True, side_effect=error):
            with pytest.raises(TypeError) as excinfo:
                copy_prefix(
                    memory_root / "a",
                    memory_root / "b",
                    destination_storage_options={"s3_additional_kwargs": {}},
                )
        message = str(excinfo.value)
        assert "destination_storage_options ['s3_additional_kwargs']" in message
        assert "'memory' filesystem" in message
        assert excinfo.value.__cause__ is error

    def test_option_refused_by_a_lazily_built_client_is_named(self, memory_root):
        # s3fs accepts any option when built and creates its botocore client on first use.
        error = TypeError("Got unexpected keyword argument 's3_additional_kwargs'")
        lazy_fs = mock.Mock(spec=["set_session", "connect"])
        lazy_fs.connect.side_effect = error
        with mock.patch.object(path_copy, "_get_fs", autospec=True, return_value=lazy_fs):
            with pytest.raises(TypeError) as excinfo:
                resolve_filesystems(
                    memory_root / "a",
                    memory_root / "b",
                    destination_storage_options={"s3_additional_kwargs": {}},
                )
        assert "destination_storage_options ['s3_additional_kwargs']" in str(excinfo.value)
        assert excinfo.value.__cause__ is error

    def test_filesystem_without_lazy_client_is_not_connected(self, memory_root):
        other_fs = mock.Mock(spec=["connect"])
        with mock.patch.object(path_copy, "_get_fs", autospec=True, return_value=other_fs):
            resolve_filesystems(memory_root / "a", memory_root / "b", source_storage_options={"k": 1})
        other_fs.connect.assert_not_called()


PAYLOAD = b"0123456789abcdef" * 64


def _root(kind: str, tmp_path: Path, memory_root: ObjectStoragePath, name: str) -> ObjectStoragePath:
    if kind == "file":
        (tmp_path / name).mkdir()
        return ObjectStoragePath(f"file://{tmp_path / name}")
    return memory_root / name


def _fail_mid_write(monkeypatch, src: ObjectStoragePath) -> None:
    """Write the first 32 bytes, then fail: in the stream, and in a same-store ``fs.copy``."""

    def copyfileobj(reader, writer, length=0):
        writer.write(reader.read(32))
        raise OSError("simulated mid-copy failure")

    def fs_copy(self, path1, path2, *args, **kwargs):
        with self.open(path2, "wb") as target:
            target.write(PAYLOAD[:32])
        raise OSError("simulated mid-copy failure")

    monkeypatch.setattr(path_copy.shutil, "copyfileobj", copyfileobj)
    monkeypatch.setattr(type(src.fs), "copy", fs_copy)


@pytest.mark.parametrize(
    ("source_kind", "destination_kind"),
    [("memory", "file"), ("file", "memory"), ("file", "file"), ("memory", "memory")],
)
class TestNoPartialObjects:
    """A failed copy never leaves a partial object; temporary siblings are cleaned up."""

    def test_failed_copy_leaves_no_object_and_a_retry_copies_it(
        self, source_kind, destination_kind, memory_root, tmp_path, monkeypatch
    ):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"big.bin": PAYLOAD})
        with monkeypatch.context() as patched:
            _fail_mid_write(patched, src)
            with pytest.raises(OSError, match="simulated mid-copy failure"):
                copy_prefix(src, dst)
        assert _read_all(dst) == {}
        assert [item.relative_key for item in copy_prefix(src, dst)] == ["big.bin"]
        assert _read_all(dst) == {"big.bin": PAYLOAD}

    def test_failed_overwrite_keeps_the_previous_object(
        self, source_kind, destination_kind, memory_root, tmp_path, monkeypatch
    ):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"big.bin": PAYLOAD})
        _write(dst, {"big.bin": b"previous"})
        with monkeypatch.context() as patched:
            _fail_mid_write(patched, src)
            with pytest.raises(OSError, match="simulated mid-copy failure"):
                copy_prefix(src, dst, if_exists="overwrite")
        assert _read_all(dst) == {"big.bin": b"previous"}

    @pytest.mark.parametrize("if_exists", ["skip", "overwrite"])
    def test_existing_directory_at_the_key_raises_and_is_left_alone(
        self, source_kind, destination_kind, memory_root, tmp_path, if_exists
    ):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"out": PAYLOAD})
        _write(dst, {"out/inner.txt": b"inner"})
        with pytest.raises(IsADirectoryError, match="the destination is an existing directory"):
            copy_object(src / "out", dst / "out")
        with pytest.raises(IsADirectoryError, match="the destination is an existing directory"):
            copy_prefix(src, dst, if_exists=if_exists)
        assert _read_all(dst) == {"out/inner.txt": b"inner"}

    def test_success_leaves_no_temporary_object(self, source_kind, destination_kind, memory_root, tmp_path):
        src = _root(source_kind, tmp_path, memory_root, "src")
        dst = _root(destination_kind, tmp_path, memory_root, "dst")
        _write(src, {"big.bin": PAYLOAD, "n/a.txt": b"a"})
        _write(dst, {"big.bin": b"previous"})
        copy_prefix(src, dst, if_exists="overwrite")
        assert _read_all(dst) == {"big.bin": PAYLOAD, "n/a.txt": b"a"}


class _UploadFile(AbstractBufferedFile):
    """An object-store style writer: parts are uploaded, the object is published on the final flush."""

    def _initiate_upload(self):
        self._uploaded = b""

    def _upload_chunk(self, final=False):
        self._uploaded += self.buffer.getvalue()
        self.fs.parts_uploaded += 1
        if final:
            self.fs.pipe_file(self.path, self._uploaded)
        return True

    def discard(self):
        self.fs.discarded.append(self.path)


class _ObjectStoreFileSystem(MemoryFileSystem):
    protocol = "s3"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.store = {}
        self.pseudo_dirs = [""]
        self.discarded: list[str] = []
        self.parts_uploaded = 0

    def _open(self, path, mode="rb", **kwargs):
        if "w" in mode and "data" not in kwargs:  # ``pipe_file`` (data=...) publishes directly
            return _UploadFile(self, path, mode, block_size=64)
        return super()._open(path, mode, **kwargs)

    def mv(self, *args, **kwargs):
        raise AssertionError("no rename on an object store")


class TestObjectStoreWrites:
    @pytest.fixture
    def object_store(self):
        fs = _ObjectStoreFileSystem(skip_instance_cache=True)
        conn_id = f"fake_s3_{uuid.uuid4().hex}"
        attach(protocol="s3", conn_id=conn_id, fs=fs)
        return fs, ObjectStoragePath("s3://bucket/dst/", conn_id=conn_id)

    def test_failed_stream_is_discarded_and_keeps_the_previous_object(
        self, object_store, memory_root, monkeypatch
    ):
        fs, dst = object_store
        _write(memory_root, {"big.bin": PAYLOAD})
        fs.pipe_file(str((dst / "big.bin").path), b"previous")

        def copyfileobj(reader, writer, length=0):
            writer.write(reader.read(200))  # more than one part
            raise OSError("simulated mid-copy failure")

        monkeypatch.setattr(path_copy.shutil, "copyfileobj", copyfileobj)
        with pytest.raises(OSError, match="simulated mid-copy failure"):
            copy_object(memory_root / "big.bin", dst / "big.bin")
        assert fs.parts_uploaded >= 1
        key = fs._strip_protocol(str((dst / "big.bin").path))
        assert fs.discarded == [key]
        assert fs.cat_file(key) == b"previous"
        assert sorted(fs.store) == [key]

    def test_stream_is_published_without_a_temporary_object(self, object_store, memory_root):
        fs, dst = object_store
        _write(memory_root, {"big.bin": PAYLOAD})
        copy_object(memory_root / "big.bin", dst / "big.bin")
        key = fs._strip_protocol(str((dst / "big.bin").path))
        assert fs.cat_file(key) == PAYLOAD
        assert sorted(fs.store) == [key]
        assert fs.discarded == []


def test_no_runtime_import_of_a_path_class():
    """The helpers accept a path from airflow.sdk or airflow.io.path, so neither is imported at run time."""
    tree = ast.parse(Path(path_copy.__file__).read_text())
    runtime_imports = [
        node.module
        for node in tree.body
        if isinstance(node, ast.ImportFrom) and node.module and node.module.startswith("airflow")
    ]
    assert runtime_imports == []
