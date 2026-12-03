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
from unittest import mock

import fsspec
import pytest

from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.io.operators.file_transfer import FileTransferOperator

from tests_common.test_utils.version_compat import AIRFLOW_V_3_0_PLUS

if AIRFLOW_V_3_0_PLUS:
    from airflow.sdk import ObjectStoragePath
    from airflow.sdk.io import attach
else:
    from airflow.io.path import ObjectStoragePath  # type: ignore[no-redef]
    from airflow.io.store import attach  # type: ignore[no-redef]


def test_file_transfer_copy():
    with mock.patch(
        "airflow.providers.common.io.operators.file_transfer.ObjectStoragePath"
    ) as mock_object_storage_path:
        source_path = mock.MagicMock()
        target_path = mock.MagicMock()
        mock_object_storage_path.side_effect = [source_path, target_path]
        source_path.exists.return_value = True
        source_path.is_dir.return_value = False
        target_path.exists.return_value = False
        operator = FileTransferOperator(
            task_id="test_common_io_file_transfer_task",
            src="test_source",
            dst="test_target",
        )
        operator.execute(context={})
        mock_object_storage_path.assert_has_calls(
            [
                mock.call("test_source", conn_id=None),
                mock.call("test_target", conn_id=None),
            ],
        )
        source_path.copy.assert_called_once_with(target_path)
        target_path.copy.assert_not_called()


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
    mock_src = mock.MagicMock(key="/src_key", protocol="s3", bucket="src_bucket", sep="/")
    mock_dst = mock.MagicMock(key="dst_key", protocol="gcs", bucket="", sep="/")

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
    # Make sure the _get_path method returns the mock objects
    operator._get_path = mock.Mock(side_effect=[mock_src, mock_dst])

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
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/missing/", dst=f"file://{tmp_path}/out/")
        assert op.execute(context={}) == []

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

    def test_single_file_without_options_keeps_path_copy(self, memory_prefix):
        _write(memory_prefix, {"a.txt": b"1"})
        op = FileTransferOperator(task_id="t", src=f"{memory_prefix}/a.txt", dst=f"{memory_prefix}/b.txt")
        with mock.patch(
            "airflow.providers.common.io.operators.file_transfer.copy_object", autospec=True
        ) as copy_object:
            op.execute(context={})
        copy_object.assert_not_called()
        assert ObjectStoragePath(f"{memory_prefix}/b.txt").read_bytes() == b"1"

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
