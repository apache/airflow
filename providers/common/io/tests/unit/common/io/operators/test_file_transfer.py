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
from collections.abc import Sequence
from typing import TYPE_CHECKING
from unittest import mock

import fsspec
import pytest

from airflow.exceptions import (
    AirflowProviderDeprecationWarning,
    AirflowTaskTerminated,
    AirflowTaskTimeout,
)
from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.io import path_copy
from airflow.providers.common.io.operators.file_transfer import FileTransferOperator
from airflow.providers.common.io.path_copy import DEFAULT_CHUNK_SIZE, CopyItem

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.providers.common.io.transfer_stats import TransferStats

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.io import attach
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]
    from airflow.io.store import attach  # type: ignore[no-redef]


def test_file_transfer_copy():
    with mock.patch(
        "airflow.providers.common.io.operators.file_transfer.ObjectStoragePath", autospec=True
    ) as mock_object_storage_path:
        source_path = mock.MagicMock(spec=ObjectStoragePath)
        target_path = mock.MagicMock(spec=ObjectStoragePath)
        mock_object_storage_path.side_effect = [source_path, target_path]
        source_path.exists.return_value = True
        source_path.is_dir.return_value = False
        target_path.exists.return_value = False
        target_path.key = "test_target"
        target_path.sep = "/"
        target_path.fs.isdir.return_value = False
        operator = FileTransferOperator(
            task_id="test_common_io_file_transfer_task",
            src="test_source",
            dst="test_target",
        )
        with mock.patch(
            "airflow.providers.common.io.operators.file_transfer.copy_object", autospec=True
        ) as copy_object:
            operator.execute(context={})
        mock_object_storage_path.assert_has_calls(
            [
                mock.call("test_source", conn_id=None),
                mock.call("test_target", conn_id=None),
            ],
        )
        copy_object.assert_called_once_with(
            source_path, target_path, chunk_size=DEFAULT_CHUNK_SIZE, source_fs=None, destination_fs=None
        )
        source_path.copy.assert_not_called()


def test_get_openlineage_facets_on_start():
    src_bucket = "src-bucket"
    src_key = "src-key"
    dst_bucket = "dst-bucket"
    dst_key = "dst-key"

    expected_input = Dataset(namespace=f"s3://{src_bucket}", name=src_key)
    expected_output = Dataset(namespace=f"s3://{dst_bucket}", name=dst_key)
    op = FileTransferOperator(
        task_id="test",
        src=f"s3://{src_bucket}/{src_key}",
        dst=f"s3://{dst_bucket}/{dst_key}",
    )

    lineage = op.get_openlineage_facets_on_start()
    assert len(lineage.inputs) == 1
    assert len(lineage.outputs) == 1
    assert lineage.inputs[0] == expected_input
    assert lineage.outputs[0] == expected_output


def test_get_openlineage_facets_on_start_without_namespace():
    mock_src = mock.MagicMock(
        spec=ObjectStoragePath, key="/src_key", protocol="s3", bucket="src_bucket", sep="/"
    )
    mock_dst = mock.MagicMock(spec=ObjectStoragePath, key="dst_key", protocol="gcs", bucket="", sep="/")

    # Ensure the `namespace` attribute does not exist
    if hasattr(mock_src, "namespace"):
        delattr(mock_src, "namespace")
    if hasattr(mock_dst, "namespace"):
        delattr(mock_dst, "namespace")

    operator = FileTransferOperator(
        task_id="task",
        src=mock_src,
        dst=mock_dst,
        source_conn_id="source_conn_id",
        dest_conn_id="dest_conn_id",
    )

    lineage = operator.get_openlineage_facets_on_start()
    assert len(lineage.inputs) == 1
    assert len(lineage.outputs) == 1
    assert lineage.inputs[0] == Dataset(namespace="s3://src_bucket", name="src_key")
    assert lineage.outputs[0] == Dataset(namespace="gs", name="dst_key")


@pytest.mark.parametrize(
    ("path", "namespace", "name"),
    [
        ("gs://bucket/dir/file.csv", "gs://bucket", "dir/file.csv"),
        ("gcs://bucket/dir/file.csv", "gs://bucket", "dir/file.csv"),
        ("gs://bucket/dir/", "gs://bucket", "dir"),
        ("gcs://bucket/dir/", "gs://bucket", "dir"),
        ("gs://bucket/", "gs://bucket", "/"),
        ("s3://bucket/dir/file.csv", "s3://bucket", "dir/file.csv"),
        ("s3://bucket/dir/", "s3://bucket", "dir"),
        ("s3://bucket", "s3://bucket", "/"),
        ("s3a://bucket/dir/file.csv", "s3://bucket", "dir/file.csv"),
        ("abfs://container/dir/file.csv", "abfs://container", "dir/file.csv"),
        ("file:///tmp/dir/file.csv", "file", "/tmp/dir/file.csv"),
        ("file:///tmp/dir/", "file", "/tmp/dir"),
        ("/tmp/dir/file.csv", "file", "/tmp/dir/file.csv"),
    ],
)
def test_openlineage_datasets_follow_the_naming_spec(path, namespace, name):
    op = FileTransferOperator(task_id="t", src=path, dst=path)
    lineage = op.get_openlineage_facets_on_start()
    assert lineage.inputs == [Dataset(namespace=namespace, name=name)]
    assert lineage.outputs == [Dataset(namespace=namespace, name=name)]


def test_openlineage_local_file_matches_the_file_asset_converter():
    from airflow.providers.common.io.assets.file import convert_asset_to_openlineage, create_asset

    op = FileTransferOperator(task_id="t", src="/tmp/dir/a.csv", dst="file:///tmp/out/a.csv")
    lineage = op.get_openlineage_facets_on_start()
    assert lineage.inputs[0] == convert_asset_to_openlineage(create_asset(path="/tmp/dir/a.csv"), None)
    assert lineage.outputs[0] == convert_asset_to_openlineage(create_asset(path="/tmp/out/a.csv"), None)


@pytest.fixture
def memory_prefix():
    attach(protocol="memory", conn_id=None, fs=fsspec.filesystem("memory"))
    root = f"memory://ftop-{uuid.uuid4().hex}"
    yield root
    fs = fsspec.filesystem("memory")
    if fs.exists(root):
        fs.rm(root, recursive=True)


def _write(root: str, files: dict[str, bytes]) -> None:
    for key, data in files.items():
        ObjectStoragePath(f"{root}/{key}").write_bytes(data)


class TestFileTransferOperatorPrefix:
    def test_copies_prefix_to_local(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"a.csv": b"1", "nested/b.csv": b"2", "c.json": b"3"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/", dst=f"file://{tmp_path}/out/")
        result = op.execute(context={})
        assert isinstance(result, list)
        assert all(isinstance(uri, str) for uri in result)
        assert sorted(uri.rsplit("/out/", 1)[-1] for uri in result) == ["a.csv", "c.json", "nested/b.csv"]
        assert (tmp_path / "out" / "a.csv").read_bytes() == b"1"
        assert (tmp_path / "out" / "nested" / "b.csv").read_bytes() == b"2"
        assert (tmp_path / "out" / "c.json").read_bytes() == b"3"

    def test_directory_path_without_trailing_slash_is_a_prefix(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"dir/a.csv": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/dir", dst=f"file://{tmp_path}/out")
        op.execute(context={})
        assert (tmp_path / "out" / "a.csv").read_bytes() == b"1"

    def test_glob_flatten_and_chunk_size_are_forwarded(self, memory_prefix):
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/src/",
            dst=f"{memory_prefix}/dst/",
            match_glob="**/*.csv",
            keep_structure=False,
            overwrite=True,
            chunk_size=7,
        )
        with mock.patch(
            "airflow.providers.common.io.operators.file_transfer.copy_prefix", autospec=True, return_value=[]
        ) as copy_prefix:
            op.execute(context={})
        kwargs = copy_prefix.call_args.kwargs
        assert kwargs == {
            "match_glob": "**/*.csv",
            "if_exists": "overwrite",
            "keep_structure": False,
            "chunk_size": 7,
            "source_storage_options": None,
            "destination_storage_options": None,
        }

    def test_existing_keys_are_skipped_without_overwrite(self, memory_prefix):
        _write(memory_prefix, {"src/a.txt": b"new", "src/b.txt": b"new", "dst/a.txt": b"old"})
        result = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/src/", dst=f"{memory_prefix}/dst/"
        ).execute(context={})
        assert result == [str(ObjectStoragePath(f"{memory_prefix}/dst/b.txt"))]
        assert ObjectStoragePath(f"{memory_prefix}/dst/a.txt").read_bytes() == b"old"
        assert ObjectStoragePath(f"{memory_prefix}/dst/b.txt").read_bytes() == b"new"

    def test_empty_prefix_copies_nothing(self, memory_prefix, tmp_path):
        (tmp_path / "empty").mkdir()
        op = FileTransferOperator(task_id="t", src=f"file://{tmp_path}/empty/", dst=f"{memory_prefix}/out/")
        assert op.execute(context={}) == []

    def test_missing_prefix_fails(self, memory_prefix, tmp_path):
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/missing/", dst=f"file://{tmp_path}/out/")
        with pytest.raises(FileNotFoundError, match="does not exist"):
            op.execute(context={})

    def test_destination_inside_source_is_not_copied_again(self, memory_prefix):
        _write(memory_prefix, {"data/x.csv": b"1"})
        op = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/data/", dst=f"{memory_prefix}/data/backup/"
        )
        assert op.execute(context={}) == [str(ObjectStoragePath(f"{memory_prefix}/data/backup/x.csv"))]
        assert op.execute(context={}) == []
        assert not ObjectStoragePath(f"{memory_prefix}/data/backup/backup/x.csv").exists()

    @pytest.mark.parametrize("kwargs", [{"match_glob": "*.csv"}, {"keep_structure": False}])
    def test_prefix_options_rejected_for_single_file(self, memory_prefix, kwargs):
        _write(memory_prefix, {"a.csv": b"1"})
        op = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/a.csv", dst=f"{memory_prefix}/b.csv", **kwargs
        )
        with pytest.raises(ValueError, match="only apply when src is a directory or prefix"):
            op.execute(context={})

    def test_rejects_non_positive_chunk_size(self):
        with pytest.raises(ValueError, match="chunk_size must be positive"):
            FileTransferOperator(task_id="t", src="a", dst="b", chunk_size=0)

    def test_match_glob_is_templated(self):
        assert "match_glob" in FileTransferOperator.template_fields

    def test_openlineage_on_complete_names_each_copied_object(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"a.csv": b"1", "n/b.csv": b"2"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/", dst=f"file://{tmp_path}/out/")
        op.execute(context={})
        lineage = op.get_openlineage_facets_on_complete(task_instance=mock.sentinel.task_instance)
        assert sorted(d.name.rsplit("/", 2)[-1] for d in lineage.inputs) == ["a.csv", "b.csv"]
        assert len(lineage.outputs) == 2
        assert all(d.namespace.startswith("file") for d in lineage.outputs)

    def test_openlineage_on_complete_single_file_matches_start(self):
        op = FileTransferOperator(task_id="t", src="s3://src-bucket/key", dst="s3://dst-bucket/key")
        complete = op.get_openlineage_facets_on_complete(task_instance=mock.sentinel.task_instance)
        assert complete == op.get_openlineage_facets_on_start()


class TestFileTransferOperatorIfExists:
    @pytest.mark.parametrize(
        ("overwrite", "if_exists", "expected"),
        [
            (None, None, None),
            (True, None, "overwrite"),
            (False, None, "fail"),
            (None, "skip", "skip"),
            (None, "overwrite", "overwrite"),
            (None, "fail", "fail"),
            (True, "overwrite", "overwrite"),
            (False, "fail", "fail"),
        ],
    )
    def test_resolution(self, overwrite, if_exists, expected):
        op = FileTransferOperator(task_id="t", src="a", dst="b", overwrite=overwrite, if_exists=if_exists)
        assert op.if_exists == expected
        assert op.overwrite is (expected == "overwrite")

    @pytest.mark.parametrize(("overwrite", "if_exists"), [(True, "skip"), (True, "fail"), (False, "skip")])
    def test_conflicting_overwrite_and_if_exists(self, overwrite, if_exists):
        with pytest.raises(ValueError, match="conflicts with if_exists"):
            FileTransferOperator(task_id="t", src="a", dst="b", overwrite=overwrite, if_exists=if_exists)

    def test_unknown_if_exists(self):
        with pytest.raises(ValueError, match="if_exists must be one of"):
            FileTransferOperator(task_id="t", src="a", dst="b", if_exists="replace")

    def test_single_file_default_still_fails_when_destination_exists(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"new", "b.txt": b"old"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with pytest.raises(ValueError, match="already exists"):
            op.execute(context={})

    def test_single_file_skip_leaves_destination(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"new", "b.txt": b"old"})
        op = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt", if_exists="skip"
        )
        assert op.execute(context={}) is None
        assert ObjectStoragePath(f"{memory_prefix}/b.txt").read_bytes() == b"old"

    def test_single_file_overwrite_returns_none(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"new", "b.txt": b"old"})
        op = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt", if_exists="overwrite"
        )
        assert op.execute(context={}) is None
        assert ObjectStoragePath(f"{memory_prefix}/b.txt").read_bytes() == b"new"

    def test_prefix_explicit_overwrite_false_fails(self, memory_prefix):
        _write(memory_prefix, {"src/a.txt": b"new", "dst/a.txt": b"old"})
        op = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/src/", dst=f"{memory_prefix}/dst/", overwrite=False
        )
        with pytest.raises(FileExistsError):
            op.execute(context={})
        assert ObjectStoragePath(f"{memory_prefix}/dst/a.txt").read_bytes() == b"old"

    def test_prefix_overwrite_returns_replaced_keys(self, memory_prefix):
        _write(memory_prefix, {"src/a.txt": b"new", "dst/a.txt": b"old"})
        op = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/src/", dst=f"{memory_prefix}/dst/", if_exists="overwrite"
        )
        assert op.execute(context={}) == [str(ObjectStoragePath(f"{memory_prefix}/dst/a.txt"))]
        assert ObjectStoragePath(f"{memory_prefix}/dst/a.txt").read_bytes() == b"new"


def test_prefix_glob_star_does_not_cross_directories(memory_prefix, tmp_path):
    _write(memory_prefix, {"a.csv": b"1", "n/b.csv": b"2"})
    top = FileTransferOperator(
        task_id="t", src=f"{memory_prefix}/", dst=f"file://{tmp_path}/top/", match_glob="*.csv"
    ).execute(context={})
    deep = FileTransferOperator(
        task_id="t2", src=f"{memory_prefix}/", dst=f"file://{tmp_path}/deep/", match_glob="**/*.csv"
    ).execute(context={})
    assert [uri.rsplit("/top/", 1)[-1] for uri in top] == ["a.csv"]
    assert sorted(uri.rsplit("/deep/", 1)[-1] for uri in deep) == ["a.csv", "n/b.csv"]


class TestFileTransferOperatorStorageOptions:
    def test_storage_options_are_templated(self):
        assert "source_storage_options" in FileTransferOperator.template_fields
        assert "destination_storage_options" in FileTransferOperator.template_fields

    def test_prefix_forwards_storage_options(self, memory_prefix):
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/src/",
            dst=f"{memory_prefix}/dst/",
            source_storage_options={"a": 1},
            destination_storage_options={"b": 2},
        )
        with mock.patch(
            "airflow.providers.common.io.operators.file_transfer.copy_prefix", autospec=True, return_value=[]
        ) as copy_prefix:
            op.execute(context={})
        assert copy_prefix.call_args.kwargs["source_storage_options"] == {"a": 1}
        assert copy_prefix.call_args.kwargs["destination_storage_options"] == {"b": 2}

    def test_single_file_with_destination_options_uses_its_own_filesystem(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"a.txt": b"payload"})
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/a.txt",
            dst=f"file://{tmp_path}/deep/er/a.txt",
            destination_storage_options={"auto_mkdir": True},
        )
        assert op.execute(context={}) is None
        assert (tmp_path / "deep" / "er" / "a.txt").read_bytes() == b"payload"

    def test_single_file_with_options_still_fails_on_existing_destination(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"a.txt": b"new"})
        (tmp_path / "a.txt").write_bytes(b"old")
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/a.txt",
            dst=f"file://{tmp_path}/a.txt",
            destination_storage_options={"auto_mkdir": True},
        )
        with pytest.raises(ValueError, match="already exists"):
            op.execute(context={})
        assert (tmp_path / "a.txt").read_bytes() == b"old"

    @pytest.mark.parametrize("trailing_slash", [True, False])
    def test_single_file_with_options_into_an_existing_directory(
        self, memory_prefix, tmp_path, trailing_slash
    ):
        _write(memory_prefix, {"a.txt": b"payload"})
        (tmp_path / "out").mkdir()
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/a.txt",
            dst=f"file://{tmp_path}/out" + ("/" if trailing_slash else ""),
            destination_storage_options={"auto_mkdir": True},
        )
        assert op.execute(context={}) is None
        assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["a.txt"]
        assert (tmp_path / "out" / "a.txt").read_bytes() == b"payload"

    def test_single_file_with_options_into_a_new_directory(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"a.txt": b"payload"})
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/a.txt",
            dst=f"file://{tmp_path}/out/",
            destination_storage_options={"auto_mkdir": True},
        )
        op.execute(context={})
        assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["a.txt"]

    def test_single_file_with_options_into_a_directory_checks_the_file_inside_it(
        self, memory_prefix, tmp_path
    ):
        _write(memory_prefix, {"a.txt": b"new"})
        (tmp_path / "out").mkdir()
        (tmp_path / "out" / "a.txt").write_bytes(b"old")
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/a.txt",
            dst=f"file://{tmp_path}/out",
            destination_storage_options={"auto_mkdir": True},
        )
        with pytest.raises(ValueError, match="already exists"):
            op.execute(context={})
        assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["a.txt"]
        assert (tmp_path / "out" / "a.txt").read_bytes() == b"old"

    def test_rejects_non_mapping_options(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(
            task_id="t",
            src=f"{memory_prefix}/a.txt",
            dst=f"{memory_prefix}/b.txt",
            destination_storage_options="sse",  # type: ignore[arg-type]
        )
        with pytest.raises(TypeError, match="destination_storage_options must be a mapping"):
            op.execute(context={})


@pytest.fixture
def roots(request, memory_prefix, tmp_path):
    """A source and a destination root of the requested kinds (``memory`` or ``file``)."""

    def root(kind: str, name: str) -> ObjectStoragePath:
        if kind == "memory":
            return ObjectStoragePath(f"{memory_prefix}/{name}/")
        (tmp_path / name).mkdir()
        return ObjectStoragePath(f"file://{tmp_path / name}/")

    source_kind, destination_kind = request.param
    return root(source_kind, "src"), root(destination_kind, "dst")


def _interrupt_copies(
    monkeypatch, source_root: ObjectStoragePath, destination_root: ObjectStoragePath
) -> None:
    """
    Make every copy fail part-way, the way each kind of backend fails.

    A stream writes its first chunk and then fails. A same-store copy on a filesystem that
    writes in place (local disk, memory) writes part of its target and then fails.
    """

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
    monkeypatch.setattr(fs, "copy", fs_copy)


PAIRS = [("memory", "file"), ("file", "memory"), ("file", "file"), ("memory", "memory")]


class TestFileTransferOperatorSingleFileAtomic:
    def test_exact_key_goes_through_copy_object(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with mock.patch(
            "airflow.providers.common.io.operators.file_transfer.copy_object", autospec=True
        ) as copy_object:
            assert op.execute(context={}) is None
        copy_object.assert_called_once_with(
            ObjectStoragePath(f"{memory_prefix}/a.txt"),
            ObjectStoragePath(f"{memory_prefix}/b.txt"),
            chunk_size=DEFAULT_CHUNK_SIZE,
            source_fs=None,
            destination_fs=None,
        )

    def test_exact_key_is_copied(self, memory_prefix, tmp_path):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"file://{tmp_path}/x/b.txt")
        assert op.execute(context={}) is None
        assert (tmp_path / "x" / "b.txt").read_bytes() == b"1"
        assert sorted(p.name for p in (tmp_path / "x").iterdir()) == ["b.txt"]

    def test_exact_key_is_reported_to_hook_lineage(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with mock.patch(
            "airflow.providers.common.compat.lineage.hook.get_hook_lineage_collector", autospec=True
        ) as get_collector:
            op.execute(context={})
        collector = get_collector.return_value
        src, dst = ObjectStoragePath(f"{memory_prefix}/a.txt"), ObjectStoragePath(f"{memory_prefix}/b.txt")
        collector.add_input_asset.assert_called_once_with(context=src, uri=str(src))
        collector.add_output_asset.assert_called_once_with(context=dst, uri=str(dst))

    def test_existing_destination_still_fails_without_overwrite(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1", "b.txt": b"old"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with pytest.raises(ValueError, match="already exists"):
            op.execute(context={})
        assert ObjectStoragePath(f"{memory_prefix}/b.txt").read_bytes() == b"old"

    @pytest.mark.parametrize("trailing_slash", [True, False])
    def test_directory_destination_keeps_path_copy(self, memory_prefix, tmp_path, trailing_slash):
        _write(memory_prefix, {"a.txt": b"1"})
        (tmp_path / "out").mkdir()
        dst = f"file://{tmp_path}/out" + ("/" if trailing_slash else "")
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=dst)
        with mock.patch(
            "airflow.providers.common.io.operators.file_transfer.copy_object", autospec=True
        ) as copy_object:
            op.execute(context={})
        copy_object.assert_not_called()
        assert sorted(p.name for p in (tmp_path / "out").iterdir()) == ["a.txt"]
        assert (tmp_path / "out" / "a.txt").read_bytes() == b"1"

    @pytest.mark.parametrize("roots", PAIRS, indirect=True, ids=lambda pair: "-".join(pair))
    def test_interrupted_overwrite_keeps_the_previous_object(self, roots, monkeypatch):
        source_root, destination_root = roots
        (source_root / "a.bin").write_bytes(b"new payload " * 64)
        (destination_root / "a.bin").write_bytes(b"previous")
        op = FileTransferOperator(
            task_id="t", src=str(source_root / "a.bin"), dst=str(destination_root / "a.bin"), overwrite=True
        )
        with monkeypatch.context() as patched:
            _interrupt_copies(patched, source_root, destination_root)
            with pytest.raises(OSError, match="interrupted copy"):
                op.execute(context={})
        assert (destination_root / "a.bin").read_bytes() == b"previous"
        assert sorted(p.name for p in destination_root.iterdir()) == ["a.bin"]

    @pytest.mark.parametrize("roots", PAIRS, indirect=True, ids=lambda pair: "-".join(pair))
    def test_interrupted_copy_leaves_nothing_and_a_retry_copies_it(self, roots, monkeypatch):
        source_root, destination_root = roots
        payload = b"new payload " * 64
        (source_root / "a.bin").write_bytes(payload)
        (destination_root / "keep.txt").write_bytes(b"keep")
        op = FileTransferOperator(
            task_id="t", src=str(source_root / "a.bin"), dst=str(destination_root / "a.bin")
        )
        with monkeypatch.context() as patched:
            _interrupt_copies(patched, source_root, destination_root)
            with pytest.raises(OSError, match="interrupted copy"):
                op.execute(context={})
        assert sorted(p.name for p in destination_root.iterdir()) == ["keep.txt"]
        assert op.execute(context={}) is None
        assert (destination_root / "a.bin").read_bytes() == payload


class _LegacyLocalCopy(FileTransferOperator):
    """A wrapper in the shape the deprecated pair operators take: own fields, mapped after rendering."""

    template_fields: Sequence[str] = (*FileTransferOperator.template_fields, "folder", "filename")

    def __init__(self, *, folder: str, filename: str, replace: bool = False, **kwargs):
        super().__init__(src="unset", dst="unset", **kwargs)
        self.folder = folder
        self.filename = filename
        self.replace = replace
        self.mapped = 0

    def prepare_transfer(self) -> None:
        self.mapped += 1
        self.src = f"{self.folder}/{self.filename}"
        self.dst = f"{self.folder}/copy-{self.filename}"
        self.if_exists = "overwrite" if self.replace else "fail"


class TestFileTransferOperatorPrepareTransfer:
    def test_execute_is_final(self):
        assert getattr(FileTransferOperator.execute, "__final__", False)

    def test_default_does_nothing(self, memory_prefix):
        _write(memory_prefix, {"a.csv": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.csv", dst=f"{memory_prefix}/b.csv")
        op.prepare_transfer()
        assert op.src == f"{memory_prefix}/a.csv"
        assert op.dst == f"{memory_prefix}/b.csv"

    def test_execute_copies_the_mapped_paths(self, memory_prefix):
        _write(memory_prefix, {"a.csv": b"1"})
        op = _LegacyLocalCopy(task_id="t", folder=memory_prefix, filename="a.csv")
        assert op.execute(context={}) is None
        assert ObjectStoragePath(f"{memory_prefix}/copy-a.csv").read_bytes() == b"1"

    def test_mapped_if_exists_applies(self, memory_prefix):
        _write(memory_prefix, {"a.csv": b"new", "copy-a.csv": b"old"})
        with pytest.raises(ValueError, match="already exists"):
            _LegacyLocalCopy(task_id="t", folder=memory_prefix, filename="a.csv").execute(context={})
        _LegacyLocalCopy(task_id="t", folder=memory_prefix, filename="a.csv", replace=True).execute(
            context={}
        )
        assert ObjectStoragePath(f"{memory_prefix}/copy-a.csv").read_bytes() == b"new"

    def test_openlineage_start_names_the_mapped_paths(self):
        op = _LegacyLocalCopy(task_id="t", folder="s3://bucket/in", filename="a.csv")
        lineage = op.get_openlineage_facets_on_start()
        assert lineage.inputs == [Dataset(namespace="s3://bucket", name="in/a.csv")]
        assert lineage.outputs == [Dataset(namespace="s3://bucket", name="in/copy-a.csv")]

    def test_execute_maps_again_after_the_start_facets(self, memory_prefix):
        # The OpenLineage start event may run in a forked process, so execute cannot rely on its mapping.
        _write(memory_prefix, {"a.csv": b"1", "b.csv": b"2"})
        op = _LegacyLocalCopy(task_id="t", folder=memory_prefix, filename="a.csv")
        op.get_openlineage_facets_on_start()
        op.filename = "b.csv"

        op.execute(context={})

        assert op.mapped == 2
        assert ObjectStoragePath(f"{memory_prefix}/copy-b.csv").read_bytes() == b"2"
        assert not ObjectStoragePath(f"{memory_prefix}/copy-a.csv").exists()


class _WrapperWithPreviousTransfer(FileTransferOperator):
    def __init__(self, *, legacy: bool, **kwargs):
        super().__init__(**kwargs)
        self.legacy = legacy
        self.previous_runs: list = []

    def prepare_transfer(self) -> None:
        if self.legacy:
            self.keep_previous_transfer(
                self.previous_runs.append,
                reason="Argument legacy has no FileTransferOperator equivalent",
                removal_release="provider 99.0.0",
            )


class TestKeepPreviousTransfer:
    def test_runs_the_previous_transfer_with_a_named_warning(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = _WrapperWithPreviousTransfer(
            task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt", legacy=True
        )

        with pytest.warns(AirflowProviderDeprecationWarning) as records:
            assert op.execute(context={"k": "v"}) is None

        assert op.previous_runs == [{"k": "v"}]
        assert not ObjectStoragePath(f"{memory_prefix}/b.txt").exists()
        assert str(records[0].message) == (
            "Argument legacy has no FileTransferOperator equivalent, so _WrapperWithPreviousTransfer "
            "runs its previous transfer. That code path is removed in provider 99.0.0."
        )

    def test_choice_is_made_again_on_every_run(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = _WrapperWithPreviousTransfer(
            task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt", legacy=True
        )
        with pytest.warns(AirflowProviderDeprecationWarning):
            op.execute(context={})
        op.legacy = False

        op.execute(context={})

        assert ObjectStoragePath(f"{memory_prefix}/b.txt").read_bytes() == b"1"
        assert len(op.previous_runs) == 1

    def test_openlineage_start_facets_are_empty(self):
        op = _WrapperWithPreviousTransfer(task_id="t", src="s3://a/x", dst="gs://b/x", legacy=True)

        lineage = op.get_openlineage_facets_on_start()

        assert (lineage.inputs, lineage.outputs) == ([], [])

    @pytest.mark.parametrize(
        ("reason", "removal_release"), [("", "provider 99.0.0"), ("Argument legacy is gone", "")]
    )
    def test_reason_and_removal_release_are_required(self, reason, removal_release):
        op = FileTransferOperator(task_id="t", src="s3://a/x", dst="gs://b/x")

        with pytest.raises(ValueError, match="needs a reason and a removal release"):
            op.keep_previous_transfer(print, reason=reason, removal_release=removal_release)


COPY_OBJECT = "airflow.providers.common.io.operators.file_transfer.copy_object"
PUBLISH = "airflow.providers.common.io.operators.file_transfer.publish_transfer_stats"


def _published(publish: mock.MagicMock) -> TransferStats:
    publish.assert_called_once()
    context, streams = publish.call_args.args
    assert context == {"ti": mock.sentinel.ti}
    (stats,) = streams
    return stats


class TestFileTransferOperatorTransferStats:
    @mock.patch(PUBLISH, autospec=True)
    def test_prefix_reports_the_copied_files_and_bytes(self, publish, memory_prefix):
        _write(memory_prefix, {"src/a.csv": b"12", "src/n/b.csv": b"345", "src/c.csv": b"6789"})
        _write(memory_prefix, {"dst/c.csv": b"old"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/src/", dst=f"{memory_prefix}/dst/")

        op.execute(context={"ti": mock.sentinel.ti})

        stats = _published(publish)
        assert (stats.files_read, stats.files_written) == (2, 2)
        assert (stats.bytes_read, stats.bytes_written) == (5, 5)
        assert (stats.source_uri, stats.destination_uri) == (f"{memory_prefix}/src/", f"{memory_prefix}/dst/")
        assert stats.status == "success"
        assert stats.started_at <= stats.ended_at
        assert stats.duration_s >= 0
        assert stats.rows_read is None

    @mock.patch(PUBLISH, autospec=True)
    def test_prefix_bytes_are_unknown_when_a_listed_size_is(self, publish, memory_prefix):
        items = [
            CopyItem(source=mock.sentinel.a, destination=mock.sentinel.a, relative_key="a", size=1),
            CopyItem(source=mock.sentinel.b, destination=mock.sentinel.b, relative_key="b", size=None),
        ]
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/src/", dst=f"{memory_prefix}/dst/")
        with mock.patch(
            "airflow.providers.common.io.operators.file_transfer.copy_prefix",
            autospec=True,
            return_value=items,
        ):
            op.execute(context={"ti": mock.sentinel.ti})

        stats = _published(publish)
        assert stats.files_written == 2
        assert stats.bytes_written is None

    @pytest.mark.parametrize("dst", ["out.txt", "out/"], ids=["exact-key", "into-directory"])
    @mock.patch(PUBLISH, autospec=True)
    def test_single_file_reports_one_file_and_its_bytes(self, publish, memory_prefix, dst):
        _write(memory_prefix, {"a.txt": b"hello"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/{dst}")

        op.execute(context={"ti": mock.sentinel.ti})

        stats = _published(publish)
        assert (stats.files_read, stats.files_written, stats.bytes_read, stats.bytes_written) == (1, 1, 5, 5)
        assert stats.status == "success"

    @mock.patch(PUBLISH, autospec=True)
    def test_skipped_single_file_reports_nothing_moved(self, publish, memory_prefix):
        _write(memory_prefix, {"a.txt": b"new", "b.txt": b"old"})
        op = FileTransferOperator(
            task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt", if_exists="skip"
        )

        op.execute(context={"ti": mock.sentinel.ti})

        stats = _published(publish)
        assert (stats.files_written, stats.bytes_written) == (0, 0)
        assert stats.status == "success"

    @mock.patch(PUBLISH, autospec=True)
    def test_a_size_that_cannot_be_read_leaves_bytes_unknown(self, publish, memory_prefix):
        _write(memory_prefix, {"a.txt": b"hello"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with mock.patch.object(
            fsspec.filesystem("memory"), "size", autospec=True, side_effect=OSError("HEAD refused")
        ):
            op.execute(context={"ti": mock.sentinel.ti})

        assert ObjectStoragePath(f"{memory_prefix}/b.txt").read_bytes() == b"hello"
        stats = _published(publish)
        assert (stats.files_written, stats.bytes_written) == (1, None)

    @mock.patch(PUBLISH, autospec=True)
    def test_failed_copy_reports_failed_without_counts(self, publish, memory_prefix):
        _write(memory_prefix, {"a.txt": b"new", "b.txt": b"old"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")

        with pytest.raises(ValueError, match="already exists"):
            op.execute(context={"ti": mock.sentinel.ti})

        stats = _published(publish)
        assert stats.status == "failed"
        assert (stats.files_written, stats.bytes_written) == (None, None)
        assert stats.destination_uri == f"{memory_prefix}/b.txt"

    @pytest.mark.parametrize("error", [AirflowTaskTimeout, AirflowTaskTerminated])
    @mock.patch(COPY_OBJECT, autospec=True)
    @mock.patch(PUBLISH, autospec=True)
    def test_interrupted_task_reports_failed(self, publish, copy_object, memory_prefix, error):
        _write(memory_prefix, {"a.txt": b"hello"})
        copy_object.side_effect = error("stopped")
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")

        with pytest.raises(error, match="stopped"):
            op.execute(context={"ti": mock.sentinel.ti})

        stats = _published(publish)
        assert stats.status == "failed"
        assert (stats.files_written, stats.bytes_written) == (None, None)

    @mock.patch(PUBLISH, autospec=True)
    def test_previous_transfer_publishes_nothing(self, publish, memory_prefix):
        op = _WrapperWithPreviousTransfer(
            task_id="t", legacy=True, src=f"{memory_prefix}/a", dst=f"{memory_prefix}/b"
        )
        with pytest.warns(AirflowProviderDeprecationWarning):
            op.execute(context={"ti": mock.sentinel.ti})

        publish.assert_not_called()

    def test_openlineage_on_complete_carries_the_statistics(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"hello"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        op.execute(context={})

        lineage = op.get_openlineage_facets_on_complete(task_instance=mock.sentinel.task_instance)

        assert lineage.inputs[0].inputFacets["inputStatistics"].size == 5
        assert lineage.inputs[0].inputFacets["inputStatistics"].fileCount == 1
        assert lineage.outputs[0].outputFacets["outputStatistics"].size == 5
        assert lineage.outputs[0].outputFacets["outputStatistics"].fileCount == 1
