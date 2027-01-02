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

from airflow.providers.common.compat.openlineage.facet import Dataset
from airflow.providers.common.io.operators.file_transfer import FileTransferOperator, ObjectStoragePath


def test_file_transfer_copy():
    with mock.patch(
        "airflow.providers.common.io.operators.file_transfer.ObjectStoragePath", autospec=True
    ) as mock_object_storage_path:
        source_path = mock.MagicMock(spec=ObjectStoragePath)
        target_path = mock.MagicMock(spec=ObjectStoragePath)
        mock_object_storage_path.side_effect = [source_path, target_path]
        source_path.exists.return_value = True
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
