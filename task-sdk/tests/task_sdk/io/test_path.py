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

import uuid
from stat import S_ISDIR, S_ISREG
from typing import Any, ClassVar
from unittest import mock

import pytest
from fsspec.callbacks import Callback
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from upath import UPath

from airflow.sdk import Asset, ObjectStoragePath
from airflow.sdk._shared.module_loading import qualname
from airflow.sdk.io import attach
from airflow.sdk.io.store import _STORE_CACHE, ObjectStore


def test_init():
    path = ObjectStoragePath("s3://bucket/key/part1/part2")
    assert path.bucket == "bucket"
    assert path.key == "key/part1/part2"
    assert path.protocol == "s3"
    assert path.path == "bucket/key/part1/part2"

    path2 = ObjectStoragePath(path / "part3")
    assert path2.bucket == "bucket"
    assert path2.key == "key/part1/part2/part3"
    assert path2.protocol == "s3"
    assert path2.path == "bucket/key/part1/part2/part3"

    path3 = ObjectStoragePath(path2 / "2023")
    assert path3.bucket == "bucket"
    assert path3.key == "key/part1/part2/part3/2023"
    assert path3.protocol == "s3"
    assert path3.path == "bucket/key/part1/part2/part3/2023"


@pytest.mark.parametrize("input_str", ("file:///tmp/foo", "s3://conn_id@bucket/test.txt"))
def test_str(input_str):
    o = ObjectStoragePath(input_str)
    assert str(o) == input_str


class TestConnIdPropagation:
    """conn_id must survive all path-producing operations."""

    @pytest.fixture
    def base(self):
        return ObjectStoragePath("s3://aws_default@bucket/prefix")

    def test_truediv(self, base):
        child = base / "x"
        assert child.conn_id == "aws_default"

    def test_joinpath(self, base):
        child = base.joinpath("a", "b")
        assert child.conn_id == "aws_default"

    def test_parent(self, base):
        assert base.parent.conn_id == "aws_default"

    def test_parents(self, base):
        for p in base.parents:
            assert p.conn_id == "aws_default"

    def test_with_name(self, base):
        assert base.with_name("other").conn_id == "aws_default"

    def test_with_suffix(self, base):
        p = ObjectStoragePath("s3://aws_default@bucket/file.txt")
        assert p.with_suffix(".csv").conn_id == "aws_default"

    def test_with_stem(self, base):
        p = ObjectStoragePath("s3://aws_default@bucket/file.txt")
        assert p.with_stem("other").conn_id == "aws_default"

    def test_nested_truediv(self, base):
        grandchild = base / "x" / "y" / "z"
        assert grandchild.conn_id == "aws_default"

    def test_no_conn_id_stays_none(self):
        p = ObjectStoragePath("s3://bucket/key")
        child = p / "x"
        assert child.conn_id is None


def test_cwd():
    assert ObjectStoragePath.cwd()


def test_home():
    assert ObjectStoragePath.home()


def test_lazy_load():
    o = ObjectStoragePath("file:///tmp/foo")
    with pytest.raises(AttributeError):
        assert o.__wrapped__._fs_cached

    # ObjectStoragePath overrides .fs and provides cached filesystems via the STORE_CACHE
    assert o.fs is not None

    with pytest.raises(AttributeError):
        assert o.__wrapped__._fs_cached
    # Clear the cache to avoid side effects in other tests below
    _STORE_CACHE.clear()


class _FakeRemoteFileSystem(MemoryFileSystem):
    protocol = ("s3", "fake", "fakefs", "ffs", "ffs2")
    root_marker = ""
    store: ClassVar[dict[str, Any]] = {}
    pseudo_dirs = [""]

    def __init__(self, *args, **kwargs):
        self.conn_id = kwargs.pop("conn_id", None)
        super().__init__(*args, **kwargs)

    @classmethod
    def _strip_protocol(cls, path):
        for protocol in cls.protocol:
            if path.startswith(f"{protocol}://"):
                return path[len(f"{protocol}://") :]
        if "::" in path or "://" in path:
            return path.rstrip("/")
        path = path.lstrip("/").rstrip("/")
        return path


@pytest.fixture(scope="module", autouse=True)
def register_fake_remote_filesystem():
    # Register the fake filesystem with fsspec so UPath can discover it
    from fsspec.registry import _registry as fsspec_implementation_registry, register_implementation

    old_registry = fsspec_implementation_registry.copy()
    try:
        for proto in _FakeRemoteFileSystem.protocol:
            register_implementation(proto, _FakeRemoteFileSystem, clobber=True)
        yield
    finally:
        fsspec_implementation_registry.clear()
        fsspec_implementation_registry.update(old_registry)


class TestAttach:
    FAKE = "ffs:///fake"
    MNT = "ffs:///mnt/warehouse"
    FOO = "ffs:///mnt/warehouse/foo"
    BAR = FOO

    @pytest.fixture(autouse=True)
    def restore_cache(self):
        cache = _STORE_CACHE.copy()
        _STORE_CACHE.clear()
        yield
        _STORE_CACHE.clear()
        _STORE_CACHE.update(cache)

    @pytest.fixture
    def fake_files(self):
        obj = _FakeRemoteFileSystem()
        obj.touch(self.FOO)
        try:
            yield
        finally:
            _FakeRemoteFileSystem.store.clear()
            _FakeRemoteFileSystem.pseudo_dirs[:] = [""]

    def test_alias(self):
        store = attach("file", alias="local")
        assert isinstance(store.fs, LocalFileSystem)
        assert {"local": store} == _STORE_CACHE

    def test_objectstoragepath_init_conn_id_in_uri(self):
        attach(protocol="fake", conn_id="fake", fs=_FakeRemoteFileSystem(conn_id="fake"))
        p = ObjectStoragePath("fake://fake@bucket/path")
        p.touch()
        fsspec_info = p.fs.info(p.path)
        assert p.stat() == {**fsspec_info, "conn_id": "fake", "protocol": "fake"}

    @pytest.mark.parametrize(
        ("fn", "args", "fn2", "path", "expected_args", "expected_kwargs"),
        [
            ("checksum", {}, "checksum", FOO, _FakeRemoteFileSystem._strip_protocol(BAR), {}),
            ("size", {}, "size", FOO, _FakeRemoteFileSystem._strip_protocol(BAR), {}),
            (
                "sign",
                {"expiration": 200, "extra": "xtra"},
                "sign",
                FOO,
                _FakeRemoteFileSystem._strip_protocol(BAR),
                {"expiration": 200, "extra": "xtra"},
            ),
            ("ukey", {}, "ukey", FOO, _FakeRemoteFileSystem._strip_protocol(BAR), {}),
            (
                "read_block",
                {"offset": 0, "length": 1},
                "read_block",
                FOO,
                _FakeRemoteFileSystem._strip_protocol(BAR),
                {"delimiter": None, "length": 1, "offset": 0},
            ),
        ],
    )
    def test_standard_extended_api(self, fake_files, fn, args, fn2, path, expected_args, expected_kwargs):
        fs = _FakeRemoteFileSystem()
        attach(protocol="ffs", conn_id="fake", fs=fs)
        with mock.patch.object(fs, fn2) as method:
            o = ObjectStoragePath(path, conn_id="fake")
            getattr(o, fn)(**args)
            method.assert_called_once_with(expected_args, **expected_kwargs)


class TestConnIdCredentialResolution:
    """
    Regression tests for https://github.com/apache/airflow/issues/64632

    When ObjectStoragePath was migrated from CloudPath to ProxyUPath (3.2.0),
    methods like exists(), mkdir(), is_dir(), is_file() were delegated to
    self.__wrapped__ which carries empty storage_options (conn_id is stored
    separately). This caused NoCredentialsError / 401 errors for remote stores
    even when a valid conn_id was provided.
    """

    @pytest.fixture(autouse=True)
    def restore_cache(self):
        cache = _STORE_CACHE.copy()
        yield
        _STORE_CACHE.clear()
        _STORE_CACHE.update(cache)

    @pytest.fixture
    def fake_fs_with_conn(self):
        fs = _FakeRemoteFileSystem(conn_id="my_conn")
        attach(protocol="ffs2", conn_id="my_conn", fs=fs)
        try:
            yield fs
        finally:
            _FakeRemoteFileSystem.store.clear()
            _FakeRemoteFileSystem.pseudo_dirs[:] = [""]

    def test_exists_uses_authenticated_fs(self, fake_fs_with_conn):
        """exists() must use self.fs (Airflow-attached) not __wrapped__.fs (unauthenticated)."""
        p = ObjectStoragePath("ffs2://my_conn@bucket/some_file.txt", conn_id="my_conn")
        # Verify the correct fs instance was injected, not merely any _FakeRemoteFileSystem
        assert p.__wrapped__._fs_cached is fake_fs_with_conn
        fake_fs_with_conn.touch("bucket/some_file.txt")

        assert p.exists() is True
        assert (
            ObjectStoragePath("ffs2://my_conn@bucket/no_such_file.txt", conn_id="my_conn").exists() is False
        )

    def test_mkdir_uses_authenticated_fs(self, fake_fs_with_conn):
        """mkdir() must use self.fs (Airflow-attached) not __wrapped__.fs (unauthenticated)."""
        p = ObjectStoragePath("ffs2://my_conn@bucket/new_dir/", conn_id="my_conn")
        p.mkdir(parents=True, exist_ok=True)
        assert fake_fs_with_conn.isdir("bucket/new_dir")

    def test_is_dir_uses_authenticated_fs(self, fake_fs_with_conn):
        """is_dir() must use self.fs (Airflow-attached) not __wrapped__.fs (unauthenticated)."""
        fake_fs_with_conn.mkdir("bucket/a_dir")
        p = ObjectStoragePath("ffs2://my_conn@bucket/a_dir", conn_id="my_conn")
        assert p.is_dir() is True

    def test_is_file_uses_authenticated_fs(self, fake_fs_with_conn):
        """is_file() must use self.fs (Airflow-attached) not __wrapped__.fs (unauthenticated)."""
        fake_fs_with_conn.touch("bucket/a_file.txt")
        p = ObjectStoragePath("ffs2://my_conn@bucket/a_file.txt", conn_id="my_conn")
        assert p.is_file() is True

    def test_touch_uses_authenticated_fs(self, fake_fs_with_conn):
        """touch() must use self.fs (Airflow-attached) not __wrapped__.fs (unauthenticated)."""
        p = ObjectStoragePath("ffs2://my_conn@bucket/touched_file.txt", conn_id="my_conn")
        p.touch()
        assert fake_fs_with_conn.exists("bucket/touched_file.txt")

    def test_unlink_uses_authenticated_fs(self, fake_fs_with_conn):
        """unlink() must use self.fs (Airflow-attached) not __wrapped__.fs (unauthenticated)."""
        fake_fs_with_conn.touch("bucket/to_delete.txt")
        p = ObjectStoragePath("ffs2://my_conn@bucket/to_delete.txt", conn_id="my_conn")
        p.unlink()
        assert not fake_fs_with_conn.exists("bucket/to_delete.txt")

    def test_rmdir_uses_authenticated_fs(self, fake_fs_with_conn):
        """rmdir() must use self.fs (Airflow-attached) not __wrapped__.fs (unauthenticated)."""
        fake_fs_with_conn.mkdir("bucket/empty_dir")
        p = ObjectStoragePath("ffs2://my_conn@bucket/empty_dir", conn_id="my_conn")
        # upath's rmdir(recursive=False) calls next(self.iterdir()) without a default,
        # which raises StopIteration on empty dirs — a upath bug. Use the default (recursive=True).
        p.rmdir()
        assert not fake_fs_with_conn.exists("bucket/empty_dir")

    def test_conn_id_in_uri_works_for_exists(self, fake_fs_with_conn):
        """conn_id embedded in URI (user@host) should also work for exists()."""
        fake_fs_with_conn.touch("bucket/target.txt")
        p = ObjectStoragePath("ffs2://my_conn@bucket/target.txt")
        assert p.conn_id == "my_conn"
        assert p.exists() is True

    def test_from_upath_injects_fs_when_no_cache(self, fake_fs_with_conn):
        """_from_upath must inject authenticated fs into a fresh UPath with no _fs_cached."""
        # Simulate _from_upath called as an instance method with a fresh UPath that has
        # no _fs_cached set (e.g. cwd() / home() or a cross-protocol _from_upath call).
        p_instance = ObjectStoragePath("ffs2://my_conn@bucket/root", conn_id="my_conn")
        fresh_upath = UPath("ffs2://bucket/other")
        assert not hasattr(fresh_upath, "_fs_cached")
        child = p_instance._from_upath(fresh_upath)
        assert child.__wrapped__._fs_cached is fake_fs_with_conn

    def test_iterdir_children_use_authenticated_fs(self, fake_fs_with_conn):
        """Children yielded by iterdir() must also carry the authenticated filesystem."""
        fake_fs_with_conn.touch("bucket/dir/file1.txt")
        fake_fs_with_conn.touch("bucket/dir/file2.txt")
        p = ObjectStoragePath("ffs2://my_conn@bucket/dir", conn_id="my_conn")
        children = list(p.iterdir())
        assert len(children) == 2
        # Each child path must use the same authenticated fs, not a fresh unauthenticated one
        assert all(c.__wrapped__._fs_cached is fake_fs_with_conn for c in children)


class TestRecursiveCopyToLocal:
    """Recursive remote->local copy must not follow ``..`` in object keys outside the destination."""

    @pytest.fixture(autouse=True)
    def restore_cache(self):
        cache = _STORE_CACHE.copy()
        yield
        _STORE_CACHE.clear()
        _STORE_CACHE.update(cache)

    @pytest.fixture
    def remote_fs(self):
        fs = _FakeRemoteFileSystem(conn_id="my_conn")
        attach(protocol="ffs2", conn_id="my_conn", fs=fs)
        try:
            yield fs
        finally:
            _FakeRemoteFileSystem.store.clear()
            _FakeRemoteFileSystem.pseudo_dirs[:] = [""]

    def test_rejects_key_escaping_destination(self, remote_fs, tmp_path):
        remote_fs.pipe_file("bucket/srcdir/normal.txt", b"ok")
        remote_fs.pipe_file("bucket/srcdir/../../escape/pwned.txt", b"pwned")
        src = ObjectStoragePath("ffs2://my_conn@bucket/srcdir", conn_id="my_conn")
        dst = ObjectStoragePath(f"file://{tmp_path.as_posix()}/dest")

        with pytest.raises(ValueError, match="resolves outside"):
            src.copy(dst, recursive=True)

        assert not (tmp_path / "escape" / "pwned.txt").exists()

    def test_allows_contained_keys(self, remote_fs, tmp_path):
        remote_fs.pipe_file("bucket/srcdir/a.txt", b"a")
        remote_fs.pipe_file("bucket/srcdir/sub/b.txt", b"b")
        src = ObjectStoragePath("ffs2://my_conn@bucket/srcdir", conn_id="my_conn")
        dst = ObjectStoragePath(f"file://{tmp_path.as_posix()}/dest")

        src.copy(dst, recursive=True)

        assert (tmp_path / "dest" / "a.txt").read_bytes() == b"a"
        assert (tmp_path / "dest" / "sub" / "b.txt").read_bytes() == b"b"

    def test_keeps_transfer_kwargs_out_of_the_listing(self, remote_fs, tmp_path):
        remote_fs.pipe_file("bucket/srcdir/a.txt", b"a")
        src = ObjectStoragePath("ffs2://my_conn@bucket/srcdir", conn_id="my_conn")
        real_find = remote_fs.find

        # Like s3fs, the listing takes no transfer-only kwargs such as ``callback``.
        def strict_find(path, maxdepth=None, withdirs=False, detail=False):
            return real_find(path, maxdepth=maxdepth, withdirs=withdirs, detail=detail)

        with mock.patch.object(remote_fs, "find", side_effect=strict_find):
            src.copy(
                ObjectStoragePath(f"file://{tmp_path.as_posix()}/dest"), recursive=True, callback=Callback()
            )

        assert (tmp_path / "dest" / "a.txt").read_bytes() == b"a"


class TestRemotePath:
    def test_bucket_key_protocol(self):
        bucket = "bkt"
        key = "yek"
        protocol = "s3"

        o = ObjectStoragePath(f"{protocol}://{bucket}/{key}")
        assert o.bucket == bucket
        assert o.container == bucket
        assert o.key == key
        assert o.protocol == protocol


class TestLocalPath:
    @pytest.fixture
    def target(self, tmp_path):
        tmp = tmp_path.joinpath(str(uuid.uuid4()))
        tmp.touch()
        return tmp.as_posix()

    @pytest.fixture
    def another(self, tmp_path):
        tmp = tmp_path.joinpath(str(uuid.uuid4()))
        tmp.touch()
        return tmp.as_posix()

    def test_ls(self, tmp_path, target):
        d = ObjectStoragePath(f"file://{tmp_path.as_posix()}")
        o = ObjectStoragePath(f"file://{target}")

        data = list(d.iterdir())
        assert len(data) == 1
        assert data[0] == o

        d.rmdir(recursive=True)
        assert not o.exists()

    def test_read_write(self, target):
        o = ObjectStoragePath(f"file://{target}")
        with o.open("wb") as f:
            f.write(b"foo")
        assert o.open("rb").read() == b"foo"
        o.unlink()

    def test_read_line_by_line(self, target):
        o = ObjectStoragePath(f"file://{target}")
        with o.open("wb") as f:
            f.write(b"foo\nbar\n")
        with o.open("rb") as f:
            lines = list(f)
        assert lines == [b"foo\n", b"bar\n"]
        o.unlink()

    def test_stat(self, target):
        o = ObjectStoragePath(f"file://{target}")
        assert o.stat().st_size == 0
        assert S_ISREG(o.stat().st_mode)
        assert S_ISDIR(o.parent.stat().st_mode)

    def test_replace(self, target, another):
        o = ObjectStoragePath(f"file://{target}")
        i = ObjectStoragePath(f"file://{another}")
        assert i.size() == 0

        txt = "foo"
        o.write_text(txt)
        e = o.replace(i)
        assert o.exists() is False
        assert i == e
        assert e.size() == len(txt)

    def test_hash(self, target, another):
        file_uri_1 = f"file://{target}"
        file_uri_2 = f"file://{another}"
        s = set()
        for _ in range(10):
            s.add(ObjectStoragePath(file_uri_1))
            s.add(ObjectStoragePath(file_uri_2))
        assert len(s) == 2

    def test_is_relative_to(self, tmp_path, target):
        o1 = ObjectStoragePath(f"file://{target}")
        o2 = ObjectStoragePath(f"file://{tmp_path.as_posix()}")
        o3 = ObjectStoragePath(f"file:///{uuid.uuid4()}")
        assert o1.is_relative_to(o2)
        assert not o1.is_relative_to(o3)

    def test_relative_to(self, tmp_path, target):
        o1 = ObjectStoragePath(f"file://{target}")
        o2 = ObjectStoragePath(f"file://{tmp_path.as_posix()}")
        o3 = ObjectStoragePath(f"file:///{uuid.uuid4()}")
        # relative_to returns the relative path from o2 to o1
        relative = o1.relative_to(o2)
        # The relative path should be the basename (uuid) of the target
        expected_relative = target.split("/")[-1]
        assert str(relative) == expected_relative
        with pytest.raises(ValueError, match="is not in the subpath of"):
            o1.relative_to(o3)

    def test_asset(self):
        p = "s3"
        f = "bucket/object"
        i = Asset(uri=f"{p}://{f}", name="test-asset", extra={"foo": "bar"})
        o = ObjectStoragePath(i)
        assert o.protocol == p
        assert o.path == f

    def test_move_local(self, hook_lineage_collector, tmp_path, target):
        o1 = ObjectStoragePath(f"file://{target}")
        o2 = ObjectStoragePath(f"file://{tmp_path}/{uuid.uuid4()}")
        assert o1.exists()
        assert not o2.exists()

        o1.move(o2)
        assert o2.exists()
        assert not o1.exists()

        collected_assets = hook_lineage_collector.collected_assets
        assert len(collected_assets.inputs) == 1
        assert len(collected_assets.outputs) == 1
        assert collected_assets.inputs[0].asset.uri == str(o1)
        assert collected_assets.outputs[0].asset.uri == str(o2)

    def test_serde_objectstoragepath(self):
        path = "file:///bucket/key/part1/part2"
        o = ObjectStoragePath(path)

        s = o.serialize()
        assert s["path"] == path
        d = ObjectStoragePath.deserialize(s, 1)
        assert o == d

        o = ObjectStoragePath(path, my_setting="foo")
        s = o.serialize()
        assert "my_setting" in s["kwargs"]
        d = ObjectStoragePath.deserialize(s, 1)
        assert o == d

        store = attach("file", conn_id="mock")
        o = ObjectStoragePath(path, store=store)
        s = o.serialize()
        assert s["kwargs"]["store"] == store

        d = ObjectStoragePath.deserialize(s, 1)
        assert o == d

    def test_serde_store(self):
        store = attach("file", conn_id="mock")
        s = store.serialize()
        d = ObjectStore.deserialize(s, 1)

        assert s["protocol"] == "file"
        assert s["conn_id"] == "mock"
        assert s["filesystem"] == qualname(LocalFileSystem)
        assert store == d

        store = attach("localfs", fs=LocalFileSystem())
        s = store.serialize()
        d = ObjectStore.deserialize(s, 1)

        assert s["protocol"] == "localfs"
        assert s["conn_id"] is None
        assert s["filesystem"] == qualname(LocalFileSystem)
        assert store == d


class TestBackwardsCompatibility:
    @pytest.fixture(autouse=True)
    def reset(self):
        from airflow.sdk.io.fs import _register_filesystems

        _register_filesystems.cache_clear()
        yield
        _register_filesystems.cache_clear()

    def test_backwards_compat(self):
        from airflow.io import _BUILTIN_SCHEME_TO_FS, get_fs

        def get_fs_no_storage_options(_: str):
            return LocalFileSystem()

        _BUILTIN_SCHEME_TO_FS["file"] = get_fs_no_storage_options  # type: ignore[call-arg]
        assert get_fs("file")
        with pytest.raises(AttributeError):
            get_fs("file", storage_options={"foo": "bar"})


class TestCopyToLocalDestination:
    @pytest.fixture(autouse=True)
    def restore_cache(self):
        cache = _STORE_CACHE.copy()
        yield
        _STORE_CACHE.clear()
        _STORE_CACHE.update(cache)

    @pytest.fixture
    def src_dir(self):
        _FakeRemoteFileSystem.store.clear()
        _FakeRemoteFileSystem.pseudo_dirs[:] = [""]
        attach("fake", fs=_FakeRemoteFileSystem())
        yield ObjectStoragePath("fake://bkt/data")
        _FakeRemoteFileSystem.store.clear()
        _FakeRemoteFileSystem.pseudo_dirs[:] = [""]

    @staticmethod
    def _put(key: str, data: bytes):
        _FakeRemoteFileSystem().pipe_file(key, data)

    @staticmethod
    def _copy_dir(src_dir, dst, keys):
        with mock.patch.object(
            _FakeRemoteFileSystem, "expand_path", autospec=True, return_value=["bkt/data", *keys]
        ):
            src_dir.copy(dst, recursive=True)

    @pytest.mark.parametrize("scheme", ["", "local://"])
    @pytest.mark.parametrize(
        ("bad_key", "outside"),
        [
            pytest.param("bkt/data/../../escaped.txt", "escaped.txt", id="parent"),
            pytest.param("bkt/data/../../out2/x.txt", "out2/x.txt", id="sibling-with-same-prefix"),
        ],
    )
    def test_copy_dir_refuses_key_outside_destination(self, tmp_path, src_dir, scheme, bad_key, outside):
        dst_dir = tmp_path / "out"
        (dst_dir / "data").mkdir(parents=True)
        (tmp_path / "out2").mkdir()
        self._put("bkt/data/ok.txt", b"ok")
        self._put(bad_key, b"bad")

        with pytest.raises(ValueError, match="resolves outside the destination directory"):
            self._copy_dir(src_dir, ObjectStoragePath(f"{scheme}{dst_dir}/"), ["bkt/data/ok.txt", bad_key])

        assert not (tmp_path / outside).exists()
        # Every key is checked before the first write, so the valid key is not copied either.
        assert not (dst_dir / "data/ok.txt").exists()

    @pytest.mark.parametrize("scheme", ["", "local://"])
    def test_copy_dir_refuses_key_through_symlink_in_destination(self, tmp_path, src_dir, scheme):
        dst_dir = tmp_path / "out"
        elsewhere = tmp_path / "elsewhere"
        (dst_dir / "data").mkdir(parents=True)
        elsewhere.mkdir()
        (dst_dir / "data/link").symlink_to(elsewhere)
        self._put("bkt/data/link/x.txt", b"bad")

        with pytest.raises(ValueError, match="resolves outside the destination directory"):
            self._copy_dir(src_dir, ObjectStoragePath(f"{scheme}{dst_dir}/"), ["bkt/data/link/x.txt"])

        assert not (elsewhere / "x.txt").exists()

    @pytest.mark.parametrize("scheme", ["", "local://"])
    @pytest.mark.parametrize(
        ("key", "expected"),
        [
            pytest.param("bkt/data/sub/ok.txt", "data/sub/ok.txt", id="nested"),
            pytest.param("bkt/data/sub/../ok.txt", "data/ok.txt", id="dotdot-staying-inside"),
        ],
    )
    def test_copy_dir_copies_keys_inside_destination(self, tmp_path, src_dir, scheme, key, expected):
        dst_dir = tmp_path / "out"
        (dst_dir / "data/sub").mkdir(parents=True)
        self._put(key, b"ok")

        self._copy_dir(src_dir, ObjectStoragePath(f"{scheme}{dst_dir}/"), [key])

        assert (dst_dir / expected).read_bytes() == b"ok"

    @pytest.mark.parametrize("operation", ["copy", "move"])
    def test_single_file_refuses_key_outside_destination(self, tmp_path, src_dir, operation):
        dst_dir = tmp_path / "out"
        dst_dir.mkdir()
        self._put("bkt/../escaped.txt", b"bad")
        src = ObjectStoragePath("fake://bkt/../escaped.txt")

        with pytest.raises(ValueError, match="resolves outside the destination directory"):
            getattr(src, operation)(ObjectStoragePath(f"{dst_dir}/"))

        assert not (tmp_path / "escaped.txt").exists()
        assert src.exists()

    def test_remote_to_remote_dir_refuses_key_outside_destination(self, src_dir):
        self._put("bkt/data/../../up.txt", b"bad")

        with pytest.raises(ValueError, match="resolves outside the destination directory"):
            self._copy_dir(src_dir, ObjectStoragePath("ffs://dst/dir/"), ["bkt/data/../../up.txt"])

        assert not _FakeRemoteFileSystem().exists("dst/up.txt")
