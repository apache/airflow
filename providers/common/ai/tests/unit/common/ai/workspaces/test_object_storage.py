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
from fsspec.implementations.local import LocalFileSystem
from fsspec.implementations.memory import MemoryFileSystem
from pydantic_ai import Agent
from pydantic_ai.messages import ModelMessage, ModelResponse, TextPart, ToolCallPart, ToolReturnPart
from pydantic_ai.models.function import AgentInfo, FunctionModel
from pydantic_ai.workspaces import WorkspaceRef
from pydantic_ai.workspaces.conformance import WorkspaceBackendSuite

from airflow.providers.common.ai.operators.agent import AgentOperator
from airflow.providers.common.ai.workspaces import ObjectStorageWorkspace

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk.io.store import _STORE_CACHE, ObjectStore
else:
    from airflow.io.store import _STORE_CACHE, ObjectStore  # type: ignore[no-redef]

try:
    from pydantic_ai_harness.memory import FileStore, Memory
except ImportError:
    FileStore = Memory = None  # type: ignore[assignment,misc]

requires_harness = pytest.mark.skipif(FileStore is None, reason="pydantic-ai-harness is not installed")

MARKER = ".airflow-workspace-dir"
_REFUSED = "not an absolute path|is outside /workspace|is reserved|wildcard"
NOTE = "The nightly export fails when the disk is full."


class _FlatObjectStore(MemoryFileSystem):
    """
    An in-memory filesystem that, like S3, has no directories of its own.

    ``mkdir`` does nothing, so a directory exists only while some key lives under it.
    """

    def mkdir(self, path, create_parents=True, **kwargs):
        pass

    def makedirs(self, path, exist_ok=False):
        pass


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


class _PermissionDeniedStore(_FlatObjectStore):
    def pipe_file(self, path, value, **kwargs):
        raise PermissionError(path)


class _AdlfsPermissionDeniedStore(_PermissionDeniedStore):
    """Claims adlfs's protocols and has no bucket, so only the ``OSError`` rule keeps the error's type."""

    protocol = ("abfs", "az", "abfss")


@pytest.fixture
def anyio_backend():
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
def permission_denied_fs(monkeypatch):
    return _register(monkeypatch, _PermissionDeniedStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def bucketless_fs(monkeypatch):
    return _register(monkeypatch, _BucketlessStore(global_store=False, skip_instance_cache=True))


@pytest.fixture
def flat_backend(flat_fs):
    return _new_flat_backend(flat_fs)


def _new_flat_backend(fs, prefix: str = "memory") -> ObjectStorageWorkspace:
    return ObjectStorageWorkspace(f"memory://bucket-{fs.conn_id}/{prefix}", conn_id=fs.conn_id)


@pytest.fixture
def local_backend(tmp_path):
    return ObjectStorageWorkspace(f"file://{tmp_path}/memory")


class TestObjectStorageWorkspaceLocalConformance(WorkspaceBackendSuite):
    @pytest.fixture
    def backend(self, local_backend):
        return local_backend

    @pytest.fixture
    def has_real_posix_shell(self):
        return False


class TestObjectStorageWorkspaceFlatStoreConformance(WorkspaceBackendSuite):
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
        ObjectStorageWorkspace("s3://bucket/prefix", conn_id="aws_default")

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
        ],
    )
    def test_refuses_an_unusable_path(self, path, message):
        with pytest.raises(ValueError, match=message):
            ObjectStorageWorkspace(path)

    @pytest.mark.anyio
    async def test_ref_and_working_dir(self):
        backend = ObjectStorageWorkspace("s3://team-bucket/agent-memory/", conn_id="aws_default")

        assert backend.ref == WorkspaceRef(
            provider="airflow-object-storage", id="s3://aws_default@team-bucket/agent-memory"
        )
        assert await backend.working_dir() == "/workspace"

    def test_ref_without_a_connection(self):
        backend = ObjectStorageWorkspace("s3://team-bucket/agent-memory")

        assert backend.ref.id == "s3://team-bucket/agent-memory"

    def test_empty_conn_id_means_the_default_credentials(self):
        backend = ObjectStorageWorkspace("s3://team-bucket/agent-memory", conn_id="")

        assert backend.ref.id == "s3://team-bucket/agent-memory"
        assert repr(backend) == "ObjectStorageWorkspace('s3://team-bucket/agent-memory')"
        assert backend._conn_id is None

    def test_repr(self):
        assert (
            repr(ObjectStorageWorkspace("s3://team-bucket/agent-memory/", conn_id="aws_default"))
            == "ObjectStorageWorkspace('s3://team-bucket/agent-memory', conn_id='aws_default')"
        )
        assert repr(ObjectStorageWorkspace("s3://b/p")) == "ObjectStorageWorkspace('s3://b/p')"

    def test_survives_copy_and_pickle(self):
        backend = ObjectStorageWorkspace("s3://team-bucket/agent-memory", conn_id="aws_default")

        for clone in (copy.deepcopy(backend), pickle.loads(pickle.dumps(backend))):
            assert repr(clone) == repr(backend)
            assert clone.ref == backend.ref

    @requires_harness
    def test_agent_operator_with_memory_can_be_deep_copied(self):
        backend = ObjectStorageWorkspace("s3://team-bucket/agent-memory", conn_id="aws_default")
        operator = AgentOperator(
            task_id="t",
            prompt="p",
            llm_conn_id="llm",
            capabilities=[Memory(FileStore(".", workspace=backend))],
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
    @pytest.mark.parametrize("operation", ["read_bytes", "stat", "list_dir", "make_dir", "remove", "exists"])
    async def test_refuses_paths_outside_the_root(self, local_backend, operation, path):
        with pytest.raises(ValueError, match=_REFUSED):
            await getattr(local_backend, operation)(path)

    @pytest.mark.parametrize(
        "path",
        [
            pytest.param("/workspace2/file", id="sibling-prefix"),
            pytest.param("/workspace/a/.airflow-workspace-dir", id="marker"),
            pytest.param("/workspace/.airflow-workspace-dir/x", id="marker-as-directory"),
            pytest.param("/workspace/data[1]/x", id="bracket"),
        ],
    )
    async def test_write_refuses_paths_outside_the_root(self, local_backend, path):
        with pytest.raises(ValueError, match=_REFUSED):
            await local_backend.write_bytes(path, b"x")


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
        return lambda prefix="memory": _new_flat_backend(flat_fs, prefix)
    return lambda prefix="memory": ObjectStorageWorkspace(f"file://{tmp_path}/{prefix}")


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
        backend = ObjectStorageWorkspace(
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
        backend = ObjectStorageWorkspace(f"file://{tmp_path}/data[1]")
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
class TestNoBucketCreation:
    async def test_write_does_not_create_the_bucket(self, bucketless_fs):
        backend = _new_flat_backend(bucketless_fs)

        with pytest.raises(FileNotFoundError):
            await backend.write_bytes("/workspace/a/b", b"x")

    async def test_make_dir_does_not_create_the_bucket(self, bucketless_fs):
        backend = _new_flat_backend(bucketless_fs)

        with pytest.raises(FileNotFoundError):
            await backend.make_dir("/workspace/a")


@pytest.mark.anyio
class TestUntranslatedUploadErrors:
    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_missing_bucket_is_file_not_found(self, untranslated_fs, operation):
        backend = _new_flat_backend(untranslated_fs)
        args = ("/workspace/a/b", b"x") if operation == "write_bytes" else ("/workspace/a",)

        with pytest.raises(FileNotFoundError):
            await getattr(backend, operation)(*args)

    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_other_errors_pass_through_when_the_bucket_exists(self, untranslated_fs, operation):
        MemoryFileSystem.pipe_file(untranslated_fs, f"/bucket-{untranslated_fs.conn_id}/other", b"x")
        backend = _new_flat_backend(untranslated_fs)
        args = ("/workspace/a/b", b"x") if operation == "write_bytes" else ("/workspace/a",)

        with pytest.raises(_VendorError):
            await getattr(backend, operation)(*args)


@pytest.mark.anyio
class TestUploadErrorsKeepTheirType:
    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_other_filesystems_keep_their_exception_even_if_the_bucket_is_missing(
        self, plain_vendor_error_fs, operation
    ):
        backend = _new_flat_backend(plain_vendor_error_fs)
        args = ("/workspace/a/b", b"x") if operation == "write_bytes" else ("/workspace/a",)

        with pytest.raises(_VendorError):
            await getattr(backend, operation)(*args)

    async def test_permission_error_on_a_local_root_passes_through(self, tmp_path):
        backend = ObjectStorageWorkspace(f"file://{tmp_path}/memory")

        with mock.patch.object(LocalFileSystem, "pipe_file", autospec=True, side_effect=PermissionError):
            with pytest.raises(PermissionError):
                await backend.write_bytes("/workspace/a/b", b"x")

    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_permission_error_passes_through_even_if_the_bucket_is_missing(
        self, permission_denied_fs, operation
    ):
        backend = _new_flat_backend(permission_denied_fs)
        args = ("/workspace/a/b", b"x") if operation == "write_bytes" else ("/workspace/a",)

        with pytest.raises(PermissionError):
            await getattr(backend, operation)(*args)

    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_os_error_passes_through_on_adlfs_even_if_the_container_is_missing(
        self, adlfs_permission_denied_fs, operation
    ):
        backend = _new_flat_backend(adlfs_permission_denied_fs)
        args = ("/workspace/a/b", b"x") if operation == "write_bytes" else ("/workspace/a",)

        with pytest.raises(PermissionError):
            await getattr(backend, operation)(*args)

    @pytest.mark.parametrize("operation", ["write_bytes", "make_dir"])
    async def test_original_error_wins_when_the_bucket_check_fails(self, broken_probe_fs, operation):
        backend = _new_flat_backend(broken_probe_fs)
        args = ("/workspace/a/b", b"x") if operation == "write_bytes" else ("/workspace/a",)

        with pytest.raises(_VendorError):
            await getattr(backend, operation)(*args)


@requires_harness
@pytest.mark.anyio
class TestFileStoreIgnoresTheMarker:
    async def test_marker_is_not_in_the_memory_listing(self, flat_fs, flat_backend):
        await flat_backend.make_dir("/workspace/topics")
        store = FileStore(".", workspace=flat_backend)
        await store.write("MEMORY.md", NOTE, expected_version=None)

        assert flat_fs.exists(f"/bucket-{flat_fs.conn_id}/memory/topics/{MARKER}")
        assert await store.list_paths("", limit=10) == ["MEMORY.md"]


@requires_harness
@pytest.mark.anyio
class TestMemoryAcrossInstances:
    async def test_file_store_reads_back_through_a_new_backend(self, make_backend):
        first = FileStore(".", workspace=make_backend())
        await first.write("MEMORY.md", NOTE, expected_version=None)

        second = FileStore(".", workspace=make_backend())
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
            capabilities=[Memory(FileStore(".", workspace=make_backend()))],
        )
        await first.run("remember this")

        seen: list[str] = []

        def capture(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
            seen.append(str(messages))
            return ModelResponse(parts=[TextPart("ok")])

        second = Agent(
            FunctionModel(capture),
            capabilities=[Memory(FileStore(".", workspace=make_backend()))],
        )
        await second.run("what do you remember?")

        assert NOTE in seen[0]
