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

import copy
import pickle
import uuid
from unittest import mock

import pytest
from fsspec.implementations.memory import MemoryFile, MemoryFileSystem
from pydantic_ai import Agent
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.workspaces import WorkspaceRef
from pydantic_ai.workspaces.conformance import WorkspaceBackendSuite
from pydantic_ai_harness.memory import FileMemoryStore, Memory

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.workspaces import ObjectStorageWorkspaceBackend

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk.io.store import _STORE_CACHE, ObjectStore
else:
    from airflow.io.store import _STORE_CACHE, ObjectStore  # type: ignore[no-redef]

MARKER = ".airflow-workspace-dir"
_REFUSED = "not an absolute path|is outside /workspace|is reserved|wildcard"
NOTE = "The nightly export fails when the disk is full."


class _FlatObjectStore(MemoryFileSystem):
    """
    An in-memory filesystem that, like S3, has no directories of its own.

    ``mkdir`` does nothing, so a directory exists only while some key lives under it. An upload
    stores the key without looking at its parents.
    """

    def mkdir(self, path, create_parents=True, **kwargs):
        pass

    def makedirs(self, path, exist_ok=False):
        pass

    def pipe_file(self, path, value, **kwargs):
        path = self._strip_protocol(path)
        self.store[path] = MemoryFile(self, path, value)


class _BucketlessStore(_FlatObjectStore):
    """A flat store whose bucket does not exist: it must never be asked to create one."""

    def makedirs(self, path, exist_ok=False):
        raise AssertionError("makedirs would create a bucket on s3fs or gcsfs")

    def pipe_file(self, path, value, **kwargs):
        raise FileNotFoundError(path)


class _VendorError(Exception):
    """Stands in for an SDK exception that the filesystem does not translate, like adlfs's."""


class _PlainVendorErrorStore(_FlatObjectStore):
    """A flat store whose upload raises an untranslated vendor error; its protocol is ``memory``, not adlfs's."""

    def pipe_file(self, path, value, **kwargs):
        raise _VendorError(path)


class _UntranslatedErrorStore(_PlainVendorErrorStore):
    """The same, but claiming adlfs's protocols."""

    protocol = ("abfs", "az", "abfss")


class _BrokenProbeStore(_UntranslatedErrorStore):
    def exists(self, path, **kwargs):
        raise RuntimeError("the existence check failed")


class _AdlfsPermissionDeniedStore(_FlatObjectStore):
    """Claims adlfs's protocols and has no bucket, so only the ``OSError`` rule keeps the error's type."""

    protocol = ("abfs", "az", "abfss")

    def pipe_file(self, path, value, **kwargs):
        raise PermissionError(path)


class _CachingListingStore(_FlatObjectStore):
    """
    A flat store that caches listings the way adlfs does.

    ``info`` answers from the cached listing of the parent, and a change or ``invalidate_cache(path)``
    drops the listing of one directory only, leaving those above it as they were. Unlike adlfs, ``info``
    here also fills the cache, which makes a stale listing easier to hit.
    """

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.listings: dict[str, list[dict]] = {}
        self.undeletable: set[str] = set()
        self.upload_times_out = False

    def ls(self, path, detail=True, **kwargs):
        path = self._strip_protocol(path)
        if path not in self.listings:
            self.listings[path] = super().ls(path, detail=True)
        infos = self.listings[path]
        return infos if detail else [info["name"] for info in infos]

    def info(self, path, **kwargs):
        path = self._strip_protocol(path)
        try:
            listing = self.ls(self._parent(path))
        except FileNotFoundError:
            return super().info(path)
        for info in listing:
            if info["name"] == path:
                return info
        raise FileNotFoundError(path)

    def invalidate_cache(self, path=None):
        if path is None:
            self.listings.clear()
        else:
            self.listings.pop(self._strip_protocol(path), None)

    def pipe_file(self, path, value, **kwargs):
        super().pipe_file(path, value)
        self.invalidate_cache(self._parent(self._strip_protocol(path)))
        if self.upload_times_out:
            raise TimeoutError(path)

    def _rm(self, path):
        if path in self.undeletable:
            raise PermissionError(path)
        super()._rm(path)
        self.invalidate_cache(self._parent(self._strip_protocol(path)))


@pytest.fixture
def anyio_backend():
    # Without this, older anyio versions also parametrize every test with trio, which the test env lacks.
    return "asyncio"


def _register(monkeypatch, fs):
    conn_id = f"flat-{uuid.uuid4().hex}"
    monkeypatch.setitem(_STORE_CACHE, f"memory-{conn_id}", ObjectStore("memory", conn_id, fs=fs))
    fs.conn_id = conn_id
    return fs


@pytest.fixture
def flat_fs(monkeypatch):
    return _register(monkeypatch, _FlatObjectStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def caching_fs(monkeypatch):
    return _register(monkeypatch, _CachingListingStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def untranslated_fs(monkeypatch):
    return _register(monkeypatch, _UntranslatedErrorStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def plain_vendor_error_fs(monkeypatch):
    return _register(monkeypatch, _PlainVendorErrorStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def adlfs_permission_denied_fs(monkeypatch):
    return _register(monkeypatch, _AdlfsPermissionDeniedStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def broken_probe_fs(monkeypatch):
    return _register(monkeypatch, _BrokenProbeStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def existing_container_fs(monkeypatch):
    fs = _register(monkeypatch, _UntranslatedErrorStore(global_store=False, skip_instance_cache=True))
    MemoryFileSystem.pipe_file(fs, f"/bucket-{fs.conn_id}/other", b"x")
    return fs


@pytest.fixture
def bucketless_fs(monkeypatch):
    return _register(monkeypatch, _BucketlessStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def flat_backend(flat_fs):
    return _build_flat_backend(flat_fs)


def _build_flat_backend(fs, prefix: str = "memory") -> ObjectStorageWorkspaceBackend:
    return ObjectStorageWorkspaceBackend(f"memory://bucket-{fs.conn_id}/{prefix}", conn_id=fs.conn_id)


async def _run_operation(backend, operation, path):
    """Call one backend operation on ``path``; ``write_bytes`` also needs data."""
    if operation == "write_bytes":
        return await backend.write_bytes(path, b"x")
    return await getattr(backend, operation)(path)


@pytest.fixture
def local_backend(tmp_path):
    return ObjectStorageWorkspaceBackend(f"file://{tmp_path}/memory")


class TestObjectStorageWorkspaceBackendLocalConformance(WorkspaceBackendSuite):
    @pytest.fixture
    def backend(self, local_backend):
        return local_backend

    @pytest.fixture
    def has_real_posix_shell(self):
        return False


class TestObjectStorageWorkspaceBackendFlatStoreConformance(WorkspaceBackendSuite):
    @pytest.fixture
    def backend(self, flat_backend):
        return flat_backend

    @pytest.fixture
    def has_real_posix_shell(self):
        return False


class TestFlatObjectStore:
    def test_has_no_directories_of_its_own(self):
        fs = _FlatObjectStore(global_store=False, skip_instance_cache=True)

        fs.makedirs("/x")
        assert not fs.exists("/x")

        fs.pipe_file("/a/b/f", b"data")
        assert fs.isdir("/a")


class TestConstruction:
    @mock.patch("airflow.providers.common.ai.workspaces.object_storage.ObjectStoragePath", autospec=True)
    def test_does_no_io(self, object_storage_path):
        ObjectStorageWorkspaceBackend("s3://bucket/prefix", conn_id="aws_default")

        object_storage_path.assert_not_called()

    @pytest.mark.parametrize(
        ("path", "message"),
        [
            pytest.param("", "with a scheme", id="empty"),
            pytest.param("bucket/prefix", "with a scheme", id="no-scheme"),
            pytest.param("s3://", "bucket or host", id="no-bucket"),
            pytest.param("s3:///prefix", "bucket or host", id="no-bucket-with-path"),
            pytest.param("s3://user:secret@bucket/prefix", "credentials", id="credentials"),
            pytest.param("s3://aws_default@bucket/prefix", "credentials", id="connection-id"),
            pytest.param("s3://bucket/prefix?versionId=1", "query or a fragment", id="query"),
            pytest.param("s3://bucket/prefix#part", "query or a fragment", id="fragment"),
            pytest.param("file:", "absolute directory below", id="file-without-a-path"),
            pytest.param("file://", "absolute directory below", id="file-with-an-empty-path"),
            pytest.param("file:///", "absolute directory below", id="file-root"),
            pytest.param("file:////", "absolute directory below", id="file-root-with-extra-slash"),
            pytest.param("local:///", "absolute directory below", id="local-root"),
            pytest.param("file:relative", "absolute directory below", id="file-relative"),
            pytest.param("file://relative/dir", "absolute directory below", id="file-relative-after-slashes"),
            pytest.param("local://relative", "absolute directory below", id="local-relative"),
            pytest.param("file:///.", "absolute directory below", id="file-root-as-dot"),
            pytest.param("file:///x/..", "absolute directory below", id="file-root-through-parent"),
            pytest.param("local:///.", "absolute directory below", id="local-root-as-dot"),
        ],
    )
    def test_refuses_an_unusable_path(self, path, message):
        with pytest.raises(ValueError, match=message):
            ObjectStorageWorkspaceBackend(path)

    @pytest.mark.parametrize(
        "path",
        [
            pytest.param("file:///var/./agent-memory", id="dot-part"),
            pytest.param("file:///var/x/../agent-memory", id="parent-part"),
            pytest.param("file:///.agent-memory", id="hidden-directory"),
        ],
    )
    def test_accepts_a_local_path_with_dots_that_is_not_the_root(self, path):
        assert ObjectStorageWorkspaceBackend(path).ref.id == path

    @pytest.mark.anyio
    async def test_ref_and_working_dir(self):
        backend = ObjectStorageWorkspaceBackend("s3://team-bucket/agent-memory/", conn_id="aws_default")

        assert backend.ref == WorkspaceRef(
            provider="airflow-object-storage", id="s3://aws_default@team-bucket/agent-memory"
        )
        assert await backend.working_dir() == "/workspace"

    def test_ref_without_a_connection(self):
        backend = ObjectStorageWorkspaceBackend("s3://team-bucket/agent-memory")

        assert backend.ref.id == "s3://team-bucket/agent-memory"

    def test_empty_conn_id_means_the_default_credentials(self):
        backend = ObjectStorageWorkspaceBackend("s3://team-bucket/agent-memory", conn_id="")

        assert backend.ref.id == "s3://team-bucket/agent-memory"
        assert repr(backend) == "ObjectStorageWorkspaceBackend('s3://team-bucket/agent-memory')"
        assert backend._conn_id is None

    def test_repr(self):
        assert (
            repr(ObjectStorageWorkspaceBackend("s3://team-bucket/agent-memory/", conn_id="aws_default"))
            == "ObjectStorageWorkspaceBackend('s3://team-bucket/agent-memory', conn_id='aws_default')"
        )
        assert repr(ObjectStorageWorkspaceBackend("s3://b/p")) == "ObjectStorageWorkspaceBackend('s3://b/p')"

    def test_survives_copy_and_pickle(self):
        backend = ObjectStorageWorkspaceBackend("s3://team-bucket/agent-memory", conn_id="aws_default")

        for clone in (copy.deepcopy(backend), pickle.loads(pickle.dumps(backend))):
            assert repr(clone) == repr(backend)
            assert clone.ref == backend.ref

    def test_agent_operator_with_memory_can_be_deep_copied(self):
        backend = ObjectStorageWorkspaceBackend("s3://team-bucket/agent-memory", conn_id="aws_default")
        operator = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            capabilities=[Memory(FileMemoryStore(".", workspace=backend))],
        )

        assert copy.deepcopy(operator).task_id == "t"


@pytest.mark.anyio
class TestPathRules:
    @pytest.mark.parametrize(
        "path",
        [
            pytest.param("relative/file", id="relative"),
            pytest.param("/", id="slash"),
            pytest.param("/workspace2/file", id="sibling-prefix"),
            pytest.param("//workspace/file", id="double-slash"),
            pytest.param("/workspace/../outside", id="climbs-out"),
            pytest.param("/workspace/a/.airflow-workspace-dir", id="marker"),
            pytest.param("/workspace/.airflow-workspace-dir/x", id="marker-as-directory"),
            pytest.param("/workspace/.airflow-workspace-dir/x/y", id="marker-in-the-middle"),
            pytest.param("/workspace/a*", id="star"),
            pytest.param("/workspace/a?/b", id="question-mark"),
            pytest.param("/workspace/data[1]/x", id="bracket"),
        ],
    )
    @pytest.mark.parametrize(
        "operation", ["read_bytes", "write_bytes", "stat", "list_dir", "make_dir", "remove", "exists"]
    )
    async def test_refuses_paths_outside_the_root(self, local_backend, operation, path):
        with pytest.raises(ValueError, match=_REFUSED):
            await _run_operation(local_backend, operation, path)


@pytest.fixture
def linked_dir(tmp_path):
    """A directory outside the root of ``local_backend``, with links into it and one that stays inside."""
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"keep")
    root = tmp_path / "memory"
    root.mkdir()
    (root / "note").write_bytes(b"x")
    (root / "inward-link").symlink_to(root / "note")
    (root / "file-link").symlink_to(outside / "secret")
    (root / "dir-link").symlink_to(outside)
    return outside


@pytest.mark.anyio
class TestLocalSymlinks:
    @pytest.mark.parametrize(
        "path",
        [
            pytest.param("/workspace/file-link", id="link-to-a-file"),
            pytest.param("/workspace/dir-link", id="link-to-a-directory"),
            pytest.param("/workspace/dir-link/secret", id="through-a-linked-directory"),
        ],
    )
    @pytest.mark.parametrize(
        "operation", ["read_bytes", "write_bytes", "stat", "list_dir", "make_dir", "remove", "exists"]
    )
    async def test_link_out_of_the_root_is_refused(self, local_backend, linked_dir, operation, path):
        with pytest.raises(ValueError, match="resolves outside /workspace"):
            await _run_operation(local_backend, operation, path)

        assert [entry.name for entry in linked_dir.iterdir()] == ["secret"]
        assert (linked_dir / "secret").read_bytes() == b"keep"

    async def test_list_dir_leaves_out_links_that_lead_outside(self, local_backend, linked_dir):
        entries = await local_backend.list_dir("/workspace")

        assert [entry.name for entry in entries] == ["inward-link", "note"]


@pytest.mark.anyio
class TestWorkingDirectoryRoot:
    async def test_unwritten_root_is_an_empty_directory(self, flat_backend):
        assert await flat_backend.list_dir("/workspace") == []

    async def test_stat_of_the_root_is_a_directory(self, flat_backend):
        entry = await flat_backend.stat("/workspace")

        assert entry.is_dir
        assert entry.path == "/workspace"


@pytest.mark.anyio
class TestMarker:
    async def test_object_store_keeps_an_empty_directory_with_a_hidden_marker(self, flat_fs, flat_backend):
        await flat_backend.make_dir("/workspace/topics")

        assert flat_fs.exists(f"/bucket-{flat_fs.conn_id}/memory/topics/{MARKER}")
        assert (await flat_backend.stat("/workspace/topics")).is_dir
        assert await flat_backend.list_dir("/workspace/topics") == []
        assert [entry.name for entry in await flat_backend.list_dir("/workspace")] == ["topics"]

    async def test_marker_is_gone_when_the_directory_is_removed(self, flat_fs, flat_backend):
        await flat_backend.make_dir("/workspace/topics")
        await flat_backend.remove("/workspace/topics")

        assert not await flat_backend.exists("/workspace/topics")
        assert flat_fs.find(f"/bucket-{flat_fs.conn_id}") == []

    async def test_local_directory_needs_no_marker(self, tmp_path, local_backend):
        await local_backend.make_dir("/workspace/topics")

        assert (tmp_path / "memory" / "topics").is_dir()
        assert list((tmp_path / "memory" / "topics").iterdir()) == []


@pytest.fixture(params=["flat", "local"])
def make_backend(request, flat_fs, tmp_path):
    """Build a backend at a named prefix of a flat store or of a local directory."""
    if request.param == "flat":
        return lambda prefix="memory": _build_flat_backend(flat_fs, prefix)
    return lambda prefix="memory": ObjectStorageWorkspaceBackend(f"file://{tmp_path}/{prefix}")


@pytest.mark.anyio
class TestFileSize:
    async def test_stat_and_list_dir_report_the_bytes_written(self, make_backend):
        backend = make_backend()
        await backend.write_bytes("/workspace/f", b"12345")

        assert (await backend.stat("/workspace/f")).size == 5
        assert [entry.size for entry in await backend.list_dir("/workspace")] == [5]


@pytest.mark.anyio
class TestRemoveStaysInsideTheRoot:
    async def test_adjacent_prefix_is_untouched(self, make_backend):
        mine, other = make_backend("mem"), make_backend("memory-other")
        for backend in (mine, other):
            await backend.write_bytes("/workspace/d/f", b"x")
            await backend.write_bytes("/workspace/d2/f", b"x")

        await mine.remove("/workspace/d")

        assert not await mine.exists("/workspace/d")
        assert await mine.exists("/workspace/d2/f")
        assert await other.exists("/workspace/d/f")
        assert await other.exists("/workspace/d2/f")

    async def test_wildcard_in_a_flat_store_root_is_literal(self, flat_fs):
        backend = ObjectStorageWorkspaceBackend(
            f"memory://bucket-{flat_fs.conn_id}/data[1]", conn_id=flat_fs.conn_id
        )
        sibling = f"/bucket-{flat_fs.conn_id}/data1/d/x"
        flat_fs.pipe_file(sibling, b"keep")
        await backend.write_bytes("/workspace/d/x", b"mine")

        await backend.remove("/workspace/d")

        assert flat_fs.exists(sibling)
        assert not await backend.exists("/workspace/d")

    async def test_wildcard_in_a_local_root_is_literal(self, tmp_path):
        sibling = tmp_path / "data1" / "d" / "x"
        sibling.parent.mkdir(parents=True)
        sibling.write_bytes(b"keep")
        backend = ObjectStorageWorkspaceBackend(f"file://{tmp_path}/data[1]")
        await backend.write_bytes("/workspace/d/x", b"mine")

        await backend.remove("/workspace/d")

        assert sibling.exists()
        assert not (tmp_path / "data[1]" / "d").exists()

    async def test_removing_a_directory_deletes_its_marker_and_files(self, flat_fs, flat_backend):
        await flat_backend.make_dir("/workspace/d/empty")
        await flat_backend.write_bytes("/workspace/d/f", b"x")

        await flat_backend.remove("/workspace/d")

        assert flat_fs.find(f"/bucket-{flat_fs.conn_id}") == []


@pytest.mark.anyio
class TestRemoveKeepsTheParentDirectory:
    @pytest.mark.parametrize(
        ("written", "removed"),
        [
            pytest.param("d/f", "d/f", id="its-only-file"),
            pytest.param("d/e/f", "d/e", id="its-only-directory"),
        ],
    )
    async def test_parent_stays_as_an_empty_directory(self, make_backend, written, removed):
        backend = make_backend()
        await backend.write_bytes(f"/workspace/{written}", b"x")

        await backend.remove(f"/workspace/{removed}")

        assert (await backend.stat("/workspace/d")).is_dir
        assert await backend.list_dir("/workspace/d") == []


@pytest.mark.anyio
class TestCachedListings:
    @pytest.mark.parametrize(
        ("operation", "children"),
        [
            pytest.param("write_bytes", ["x.md"], id="write"),
            pytest.param("make_dir", [], id="make-dir"),
        ],
    )
    async def test_new_directory_is_seen_after_the_root_was_listed(self, caching_fs, operation, children):
        backend = _build_flat_backend(caching_fs)
        await backend.write_bytes("/workspace/first.md", b"x")
        await backend.list_dir("/workspace")

        await _run_operation(backend, operation, "/workspace/sub" + ("/x.md" if children else ""))

        assert await backend.exists("/workspace/sub")
        assert [entry.name for entry in await backend.list_dir("/workspace/sub")] == children

    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_listing_is_fresh_after_an_upload_that_failed(self, caching_fs, operation):
        backend = _build_flat_backend(caching_fs)
        await backend.write_bytes("/workspace/first.md", b"x")
        await backend.list_dir("/workspace")
        caching_fs.upload_times_out = True

        with pytest.raises(TimeoutError):
            await _run_operation(backend, operation, "/workspace/sub/x")

        assert await backend.exists("/workspace/sub")

    async def test_removed_directory_is_gone_after_the_root_was_listed(self, caching_fs):
        backend = _build_flat_backend(caching_fs)
        await backend.write_bytes("/workspace/sub/x.md", b"x")
        await backend.list_dir("/workspace")

        await backend.remove("/workspace/sub")

        assert not await backend.exists("/workspace/sub")

    async def test_listing_is_fresh_after_a_remove_that_failed_part_way(self, caching_fs):
        backend = _build_flat_backend(caching_fs)
        await backend.write_bytes("/workspace/sub/a/f", b"x")
        await backend.write_bytes("/workspace/sub/b/f", b"x")
        caching_fs.undeletable.add(f"/bucket-{caching_fs.conn_id}/memory/sub/b/f")
        await backend.list_dir("/workspace/sub")

        with pytest.raises(PermissionError):
            await backend.remove("/workspace/sub")

        assert [entry.name for entry in await backend.list_dir("/workspace/sub")] == ["b"]

    async def test_emptied_parent_is_kept_after_the_root_was_listed(self, caching_fs):
        backend = _build_flat_backend(caching_fs)
        # A sibling, so that the root still has a listing to cache once ``d`` is emptied.
        await backend.write_bytes("/workspace/first.md", b"x")
        await backend.write_bytes("/workspace/d/f", b"x")
        await backend.list_dir("/workspace")

        await backend.remove("/workspace/d/f")

        assert await backend.list_dir("/workspace/d") == []

    async def test_listing_is_fresh_after_a_marker_upload_that_failed(self, caching_fs):
        backend = _build_flat_backend(caching_fs)
        await backend.write_bytes("/workspace/first.md", b"x")
        await backend.write_bytes("/workspace/d/f", b"x")
        await backend.list_dir("/workspace")
        caching_fs.upload_times_out = True

        with pytest.raises(TimeoutError):
            await backend.remove("/workspace/d/f")

        assert await backend.exists("/workspace/d")


@pytest.mark.anyio
class TestNoBucketCreation:
    async def test_write_does_not_create_the_bucket(self, bucketless_fs):
        backend = _build_flat_backend(bucketless_fs)

        with pytest.raises(FileNotFoundError):
            await backend.write_bytes("/workspace/a/b", b"x")

    async def test_make_dir_does_not_create_the_bucket(self, bucketless_fs):
        backend = _build_flat_backend(bucketless_fs)

        with pytest.raises(FileNotFoundError):
            await backend.make_dir("/workspace/a")


@pytest.mark.anyio
class TestUploadErrors:
    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_missing_container_is_file_not_found(self, untranslated_fs, operation):
        backend = _build_flat_backend(untranslated_fs)

        with pytest.raises(FileNotFoundError, match=f"bucket-{untranslated_fs.conn_id}") as raised:
            await _run_operation(backend, operation, "/workspace/a/b")

        assert isinstance(raised.value.__cause__, _VendorError)

    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    @pytest.mark.parametrize(
        ("fixture_name", "expected"),
        [
            pytest.param("existing_container_fs", _VendorError, id="container-exists"),
            pytest.param("plain_vendor_error_fs", _VendorError, id="not-adlfs"),
            pytest.param("adlfs_permission_denied_fs", PermissionError, id="os-error-on-adlfs"),
            pytest.param("broken_probe_fs", _VendorError, id="container-check-fails"),
        ],
    )
    async def test_error_keeps_its_type(self, request, fixture_name, expected, operation):
        backend = _build_flat_backend(request.getfixturevalue(fixture_name))

        with pytest.raises(expected):
            await _run_operation(backend, operation, "/workspace/a/b")


@pytest.mark.anyio
class TestFileMemoryStoreIgnoresTheMarker:
    async def test_marker_is_not_in_the_memory_listing(self, flat_fs, flat_backend):
        await flat_backend.make_dir("/workspace/topics")
        store = FileMemoryStore(".", workspace=flat_backend)
        await store.write("MEMORY.md", NOTE, expected_version=None)

        assert flat_fs.exists(f"/bucket-{flat_fs.conn_id}/memory/topics/{MARKER}")
        assert await store.list_paths("", limit=10) == ["MEMORY.md"]


@pytest.mark.anyio
class TestMemoryAcrossInstances:
    async def test_file_store_reads_back_through_a_new_backend(self, make_backend):
        first = FileMemoryStore(".", workspace=make_backend())
        await first.write("MEMORY.md", NOTE, expected_version=None)

        second = FileMemoryStore(".", workspace=make_backend())
        found = await second.read("MEMORY.md", max_chars=1000)

        assert found is not None
        assert found.content == NOTE
        assert await second.list_paths("", limit=10) == ["MEMORY.md"]

    async def test_agent_sees_the_note_a_previous_agent_wrote(self, make_backend):
        def write_note(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            returned = any(isinstance(part, ToolReturnPart) for message in messages for part in message.parts)
            if returned:
                return ModelResponse(parts=[TextPart("noted")])
            return ModelResponse(parts=[ToolCallPart("write_memory", {"content": NOTE})])

        first = Agent(
            FunctionModel(write_note),
            capabilities=[Memory(FileMemoryStore(".", workspace=make_backend()))],
        )
        await first.run("remember this")

        seen: list[str] = []

        def capture(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            seen.append(str(messages))
            return ModelResponse(parts=[TextPart("ok")])

        second = Agent(
            FunctionModel(capture),
            capabilities=[Memory(FileMemoryStore(".", workspace=make_backend()))],
        )
        await second.run("what do you remember?")

        assert NOTE in seen[0]
