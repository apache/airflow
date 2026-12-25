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

import io
import shutil
import tarfile
from pathlib import Path
from unittest import mock
from unittest.mock import call, create_autospec

import boto3
import pytest
from botocore.exceptions import ClientError
from moto import mock_aws

import airflow.version
from airflow.models import Connection
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.common.compat.sdk import AirflowException

from tests_common.test_utils.config import conf_vars

AWS_CONN_ID_WITH_REGION = "s3_dags_connection"
AWS_CONN_ID_REGION = "eu-central-1"
AWS_CONN_ID_DEFAULT = "aws_default"
S3_BUCKET_NAME = "my-airflow-dags-bucket"
S3_BUCKET_PREFIX = "project1/dags"
S3_ARCHIVE_KEY = "bundle-archives/dags.tar.gz"


def _make_archive(files: dict[str, bytes]) -> bytes:
    """Build an in-memory .tar.gz with the given member name -> content mapping."""
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as tar:
        for name, data in files.items():
            tar_info = tarfile.TarInfo(name=name)
            tar_info.size = len(data)
            tar.addfile(tar_info, io.BytesIO(data))
    return buffer.getvalue()


if airflow.version.version.strip().startswith("3"):
    from airflow.providers.amazon.aws.bundles.s3 import S3ArchiveDagBundle, S3DagBundle


@pytest.fixture
def mocked_s3_resource():
    with mock_aws():
        yield boto3.resource("s3")


@pytest.fixture
def s3_client():
    with mock_aws():
        yield boto3.client("s3")


@pytest.fixture
def s3_bucket(mocked_s3_resource, s3_client):
    bucket = mocked_s3_resource.create_bucket(Bucket=S3_BUCKET_NAME)

    s3_client.put_object(Bucket=bucket.name, Key=S3_BUCKET_PREFIX + "/dag_01.py", Body=b"test data")
    s3_client.put_object(Bucket=bucket.name, Key=S3_BUCKET_PREFIX + "/dag_02.py", Body=b"test data")
    s3_client.put_object(
        Bucket=bucket.name, Key=S3_BUCKET_PREFIX + "/subproject1/dag_a.py", Body=b"test data"
    )
    s3_client.put_object(
        Bucket=bucket.name, Key=S3_BUCKET_PREFIX + "/subproject1/dag_b.py", Body=b"test data"
    )

    return bucket


@pytest.fixture(autouse=True)
def bundle_temp_dir(tmp_path):
    with conf_vars({("dag_processor", "dag_bundle_storage_path"): str(tmp_path)}):
        yield tmp_path


@pytest.fixture(autouse=True)
def setup_connections(create_connection_without_db):
    create_connection_without_db(
        Connection(
            conn_id=AWS_CONN_ID_DEFAULT,
            conn_type="aws",
            extra={
                "config_kwargs": {"s3": {"bucket_name": S3_BUCKET_NAME}},
            },
        )
    )
    create_connection_without_db(
        Connection(
            conn_id=AWS_CONN_ID_WITH_REGION,
            conn_type="aws",
            extra={
                "config_kwargs": {"s3": {"bucket_name": S3_BUCKET_NAME}},
                "region_name": AWS_CONN_ID_REGION,
            },
        )
    )


@pytest.mark.skipif(not airflow.version.version.strip().startswith("3"), reason="Airflow >=3.0.0 test")
class TestS3DagBundle:
    def test_view_url_generates_presigned_url(self):
        bundle = S3DagBundle(
            name="test", aws_conn_id=AWS_CONN_ID_DEFAULT, prefix="project1/dags", bucket_name=S3_BUCKET_NAME
        )

        url: str = bundle.view_url("test_version")
        assert url.startswith("https://my-airflow-dags-bucket.s3.amazonaws.com/project1/dags")

    def test_view_url_template_generates_presigned_url(self):
        bundle = S3DagBundle(
            name="test", aws_conn_id=AWS_CONN_ID_DEFAULT, prefix="project1/dags", bucket_name=S3_BUCKET_NAME
        )
        url: str = bundle.view_url_template()
        assert url.startswith("https://my-airflow-dags-bucket.s3.amazonaws.com/project1/dags")

    def test_supports_versioning(self):
        bundle = S3DagBundle(
            name="test", aws_conn_id=AWS_CONN_ID_DEFAULT, prefix="project1/dags", bucket_name=S3_BUCKET_NAME
        )
        assert S3DagBundle.supports_versioning is False

        # set version, it's not supported
        bundle.version = "test_version"

        with pytest.raises(AirflowException, match="Refreshing a specific version is not supported"):
            bundle.refresh()
        with pytest.raises(AirflowException, match="S3 url with version is not supported"):
            bundle.view_url("test_version")

    def test_correct_bundle_path_used(self):
        bundle = S3DagBundle(
            name="test", aws_conn_id=AWS_CONN_ID_DEFAULT, prefix="project1_dags", bucket_name="airflow_dags"
        )
        assert str(bundle.base_dir) == str(bundle.s3_dags_dir)

    def test_s3_bucket_and_prefix_validated(self, s3_bucket):
        hook = S3Hook(aws_conn_id=AWS_CONN_ID_DEFAULT)
        assert hook.check_for_bucket(s3_bucket.name) is True

        bundle = S3DagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            prefix="project1_dags",
            bucket_name="non-existing-bucket",
        )
        with pytest.raises(AirflowException, match="S3 bucket.*non-existing-bucket.*does not exist.*"):
            bundle.initialize()

        bundle = S3DagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            prefix="non-existing-prefix",
            bucket_name=S3_BUCKET_NAME,
        )
        with pytest.raises(AirflowException, match="S3 prefix.*non-existing-prefix.*does not exist.*"):
            bundle.initialize()

        bundle = S3DagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            prefix=S3_BUCKET_PREFIX,
            bucket_name=S3_BUCKET_NAME,
        )
        # initialize succeeds, with correct prefix and bucket
        bundle.initialize()
        assert bundle.s3_hook.region_name == AWS_CONN_ID_REGION

        bundle = S3DagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            prefix="",
            bucket_name=S3_BUCKET_NAME,
        )
        # initialize succeeds, with empty prefix
        bundle.initialize()
        assert bundle.s3_hook.region_name == AWS_CONN_ID_REGION

    def test_refresh(self, s3_bucket, s3_client, monkeypatch):
        bundle = S3DagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            prefix=S3_BUCKET_PREFIX,
            bucket_name=S3_BUCKET_NAME,
        )
        monkeypatch.setattr(bundle._log, "debug", create_autospec(bundle._log.debug))
        # Create a pytest Call object to compare against the call_args_list of the _log.debug mock
        download_log_call = call(
            "Downloading Dags from s3://%s/%s to %s", S3_BUCKET_NAME, S3_BUCKET_PREFIX, bundle.s3_dags_dir
        )
        bundle.initialize()
        assert bundle._log.debug.call_count == 1
        assert bundle._log.debug.call_args_list == [download_log_call]
        bundle.refresh()
        assert bundle._log.debug.call_count == 2
        assert bundle._log.debug.call_args_list == [download_log_call, download_log_call]
        bundle.refresh()
        assert bundle._log.debug.call_count == 3
        assert bundle._log.debug.call_args_list == [download_log_call, download_log_call, download_log_call]

    def test_refresh_without_prefix(self, s3_bucket, s3_client, monkeypatch):
        bundle = S3DagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            bucket_name=S3_BUCKET_NAME,
        )
        monkeypatch.setattr(bundle._log, "debug", create_autospec(bundle._log.debug))
        download_log_call = call(
            "Downloading Dags from s3://%s/%s to %s", S3_BUCKET_NAME, "", bundle.s3_dags_dir
        )
        assert bundle.prefix == ""
        bundle.initialize()
        bundle.refresh()
        assert bundle._log.debug.call_count == 2
        assert bundle._log.debug.call_args_list == [download_log_call, download_log_call]

    def test_refresh_skips_key_mapping_to_bundle_root(self, s3_client):
        s3_client.create_bucket(Bucket=S3_BUCKET_NAME)
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key="dags/old.py", Body=b"old content")
        bundle = S3DagBundle(name="test", bucket_name=S3_BUCKET_NAME, prefix="dags")
        bundle.initialize()
        assert (bundle.path / "old.py").read_bytes() == b"old content"

        s3_client.delete_object(Bucket=S3_BUCKET_NAME, Key="dags/old.py")
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key="dags/.", Body=b"directory key")
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key="dags/new.py", Body=b"new content")

        bundle.refresh()
        bundle.refresh()

        assert bundle.path.is_dir()
        assert not (bundle.path / "old.py").exists()
        assert (bundle.path / "new.py").read_bytes() == b"new content"

    @pytest.mark.parametrize("prefix", ["dags", "dags/", "project/dags", "project/dags/"])
    @pytest.mark.parametrize("extra_suffix", ["_archive/other.py", pytest.param("", id="key_equals_prefix")])
    def test_refresh_uses_directory_prefix(self, s3_client, prefix, extra_suffix):
        s3_client.create_bucket(Bucket=S3_BUCKET_NAME)
        directory = prefix.rstrip("/")
        old_key = f"{directory}/nested/old.py"
        extra_key = directory + extra_suffix
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=old_key, Body=b"old")
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=extra_key, Body=b"outside")

        bundle = S3DagBundle(name="test", bucket_name=S3_BUCKET_NAME, prefix=prefix)
        original_url = bundle.view_url_template()
        original_repr = repr(bundle)
        bundle.initialize()
        assert bundle.is_initialized
        assert (bundle.path / "nested/old.py").read_bytes() == b"old"
        assert {p.relative_to(bundle.path).as_posix() for p in bundle.path.rglob("*") if p.is_file()} == {
            "nested/old.py"
        }

        s3_client.delete_object(Bucket=S3_BUCKET_NAME, Key=old_key)
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=f"{directory}/new.py", Body=b"new-content")
        bundle.refresh()
        assert not (bundle.path / "nested").exists()
        assert (bundle.path / "new.py").read_bytes() == b"new-content"
        assert {p.relative_to(bundle.path).as_posix() for p in bundle.path.rglob("*") if p.is_file()} == {
            "new.py"
        }
        assert bundle.prefix == prefix
        assert repr(bundle) == original_repr
        assert bundle.view_url_template() == original_url
        assert s3_client.get_object(Bucket=S3_BUCKET_NAME, Key=extra_key)["Body"].read() == b"outside"


@pytest.mark.skipif(not airflow.version.version.strip().startswith("3"), reason="Airflow >=3.0.0 test")
class TestS3ArchiveDagBundle:
    def _archive_bundle(self) -> S3ArchiveDagBundle:
        return S3ArchiveDagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            archive_key=S3_ARCHIVE_KEY,
            bucket_name=S3_BUCKET_NAME,
        )

    def test_view_url_template_points_at_archive(self):
        bundle = self._archive_bundle()
        assert (
            bundle.view_url_template()
            == f"https://{S3_BUCKET_NAME}.s3.{AWS_CONN_ID_REGION}.amazonaws.com/{S3_ARCHIVE_KEY}"
        )

    def test_supports_versioning(self):
        bundle = self._archive_bundle()
        assert S3ArchiveDagBundle.supports_versioning is False
        bundle.version = "test_version"
        with pytest.raises(AirflowException, match="Refreshing a specific version is not supported"):
            bundle.refresh()
        with pytest.raises(AirflowException, match="S3 url with version is not supported"):
            bundle.view_url("test_version")

    def test_refresh_from_archive(self, s3_bucket, s3_client):
        archive = _make_archive({"dag_01.py": b"test data", "subproject1/dag_a.py": b"test data"})
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=archive)

        bundle = self._archive_bundle()
        bundle.initialize()

        assert bundle.path == bundle.base_dir / "dags"
        assert (bundle.path / "dag_01.py").is_file()
        assert (bundle.path / "subproject1" / "dag_a.py").is_file()
        assert bundle._get_archive_etag_path() == bundle.path / ".archive_etag"
        assert bundle._get_archive_etag_path().is_file()
        assert sorted(
            path.relative_to(bundle.path).as_posix()
            for path in bundle.path.rglob("*")
            if path != bundle._get_archive_etag_path()
        ) == [
            "dag_01.py",
            "subproject1",
            "subproject1/dag_a.py",
        ]
        assert not (bundle.path / S3_BUCKET_PREFIX / "dag_02.py").exists()
        assert not (bundle.path / "dag_02.py").exists()

    def test_refresh_from_archive_skips_staging_when_etag_unchanged(self, s3_bucket, s3_client):
        archive = _make_archive({"dag_01.py": b"test data"})
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=archive)

        bundle = self._archive_bundle()
        bundle.initialize()

        sentinel = bundle.path / "sentinel.txt"
        sentinel.write_text("still here")
        bundle.refresh()
        assert sentinel.is_file()

        updated = _make_archive({"dag_new.py": b"test data"})
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=updated)
        bundle.refresh()
        assert (bundle.path / "dag_new.py").is_file()
        assert not (bundle.path / "dag_01.py").exists()
        assert not sentinel.exists()

    def test_initialize_restages_when_bundle_dir_cleared_and_etag_matches(self, s3_bucket, s3_client):
        archive = _make_archive({"dag_01.py": b"test data"})
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=archive)

        bundle = self._archive_bundle()
        bundle.initialize()
        marker = bundle._get_archive_etag_path()
        etag = marker.read_text()
        assert marker == bundle.path / ".archive_etag"
        assert (bundle.path / "dag_01.py").read_bytes() == b"test data"

        shutil.rmtree(bundle.path)

        client = bundle.s3_hook.get_conn()
        recorded: list[dict] = []
        original = client.get_object

        def record_get_object(**kwargs):
            recorded.append(kwargs)
            return original(**kwargs)

        with mock.patch.object(client, "get_object", record_get_object):
            bundle.initialize()

        assert recorded
        assert (bundle.path / "dag_01.py").read_bytes() == b"test data"
        assert bundle._get_archive_etag_path().read_text() == etag

    def test_refresh_restages_when_bundle_dir_emptied(self, s3_bucket, s3_client):
        archive = _make_archive({"dag_01.py": b"test data"})
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=archive)

        bundle = self._archive_bundle()
        bundle.initialize()
        for child in bundle.path.iterdir():
            child.unlink()

        client = bundle.s3_hook.get_conn()
        recorded: list[dict] = []
        original = client.get_object

        def record_get_object(**kwargs):
            recorded.append(kwargs)
            return original(**kwargs)

        with mock.patch.object(client, "get_object", record_get_object):
            bundle.refresh()

        assert recorded
        assert (bundle.path / "dag_01.py").read_bytes() == b"test data"

    def test_prefix_refresh_drops_archive_etag_marker(self, s3_bucket, s3_client):
        archive = _make_archive({"archive_only.py": b"from archive"})
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=archive)

        archive_bundle = self._archive_bundle()
        archive_bundle.initialize()
        assert (archive_bundle.path / ".archive_etag").is_file()
        assert (archive_bundle.path / "archive_only.py").is_file()

        prefix_bundle = S3DagBundle(
            name="test",
            aws_conn_id=AWS_CONN_ID_WITH_REGION,
            prefix=S3_BUCKET_PREFIX,
            bucket_name=S3_BUCKET_NAME,
        )
        prefix_bundle.initialize()
        assert archive_bundle.path == prefix_bundle.path / "dags"
        assert not (archive_bundle.path / ".archive_etag").exists()
        assert not (prefix_bundle.path / ".archive_etag").exists()
        assert (prefix_bundle.path / "dag_01.py").is_file()
        assert not (prefix_bundle.path / "archive_only.py").exists()

        archive_bundle = self._archive_bundle()
        archive_bundle.initialize()
        assert (archive_bundle.path / "archive_only.py").read_bytes() == b"from archive"
        assert not (archive_bundle.path / "dag_01.py").exists()
        assert (archive_bundle.path / ".archive_etag").is_file()

    def test_initialize_fails_when_archive_is_missing(self, s3_bucket, s3_client):
        bundle = self._archive_bundle()
        with pytest.raises(ClientError) as exc_info:
            bundle.initialize()
        assert exc_info.value.response["Error"]["Code"] == "404"

    def test_refresh_raises_and_keeps_bundle_when_archive_is_corrupt(self, mocked_s3_resource, s3_client):
        mocked_s3_resource.create_bucket(Bucket=S3_BUCKET_NAME)
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=_make_archive({"dag_01.py": b"test data"})
        )

        bundle = self._archive_bundle()
        bundle.initialize()
        assert (bundle.path / "dag_01.py").is_file()

        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=b"this is not a tarball")
        with pytest.raises(tarfile.ReadError):
            bundle.refresh()

        assert (bundle.path / "dag_01.py").is_file()
        assert not list(bundle.base_dir.glob("archive-staging-*"))

    def test_archive_staging_restores_previous_bundle_when_swap_fails(self, mocked_s3_resource, s3_client):
        mocked_s3_resource.create_bucket(Bucket=S3_BUCKET_NAME)
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=_make_archive({"dag_01.py": b"old"})
        )

        bundle = self._archive_bundle()
        bundle.initialize()
        assert (bundle.path / "dag_01.py").read_text() == "old"

        s3_client.put_object(
            Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=_make_archive({"dag_01.py": b"new"})
        )

        real_rename = Path.rename

        def fail_swap_into_place(self: Path, target):
            if self.name == "unpacked" and Path(target) == bundle.path:
                raise OSError("swap failed")
            return real_rename(self, target)

        with (
            mock.patch.object(Path, "rename", fail_swap_into_place),
            pytest.raises(OSError, match="swap failed"),
        ):
            bundle.refresh()

        assert (bundle.path / "dag_01.py").read_text() == "old"
        assert not list(bundle.base_dir.glob("archive-staging-*"))

    def test_refresh_removes_only_this_bundles_stale_staging_dir(self, s3_bucket, s3_client):
        archive = _make_archive({"dag_01.py": b"test data"})
        s3_client.put_object(Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=archive)
        bundle = self._archive_bundle()
        bundle.initialize()

        storage_root = bundle.base_dir.parent
        stale = bundle.base_dir / "archive-staging-dead"
        stale.mkdir()
        (stale / "orphan.txt").write_text("left by a killed process")
        dotted_sibling = storage_root / f".{bundle.name}" / "archive-staging-dead"
        dotted_sibling.mkdir(parents=True)
        other = storage_root / "other" / "archive-staging-dead"
        other.mkdir(parents=True)

        bundle.refresh()

        assert not stale.exists()
        assert dotted_sibling.is_dir()
        assert other.is_dir()
        assert (bundle.path / "dag_01.py").is_file()

    def test_refresh_get_object_uses_head_etag(self, s3_bucket, s3_client):
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=_make_archive({"dag_01.py": b"test data"})
        )
        bundle = self._archive_bundle()
        bundle.initialize()
        marker = bundle._get_archive_etag_path()
        etag = marker.read_text()
        marker.unlink()

        recorded: list[dict] = []
        client = bundle.s3_hook.get_conn()
        original = client.get_object

        def record_get_object(**kwargs):
            recorded.append(kwargs)
            return original(**kwargs)

        with mock.patch.object(client, "get_object", record_get_object):
            bundle.refresh()

        assert recorded[0]["IfMatch"] == etag
        assert (bundle.path / "dag_01.py").is_file()

    def test_refresh_keeps_bundle_when_archive_etag_no_longer_matches(self, s3_bucket, s3_client):
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=_make_archive({"dag_01.py": b"test data"})
        )
        bundle = self._archive_bundle()
        bundle.initialize()
        bundle._get_archive_etag_path().unlink()

        error = ClientError(
            {"Error": {"Code": "PreconditionFailed", "Message": "precondition failed"}},
            "GetObject",
        )
        client = bundle.s3_hook.get_conn()
        with (
            mock.patch.object(client, "get_object", side_effect=error, autospec=True),
            pytest.raises(ClientError),
        ):
            bundle.refresh()

        assert (bundle.path / "dag_01.py").is_file()
        assert not list(bundle.base_dir.glob("archive-staging-*"))

    def test_refresh_rejects_archive_member_that_escapes_bundle(self, mocked_s3_resource, s3_client):
        mocked_s3_resource.create_bucket(Bucket=S3_BUCKET_NAME)
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME, Key=S3_ARCHIVE_KEY, Body=_make_archive({"dag_01.py": b"kept"})
        )
        bundle = self._archive_bundle()
        bundle.initialize()

        s3_client.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=S3_ARCHIVE_KEY,
            Body=_make_archive({"../escape.py": b"nope"}),
        )
        with pytest.raises(tarfile.TarError):
            bundle.refresh()

        assert (bundle.path / "dag_01.py").read_bytes() == b"kept"
        assert not list(bundle.base_dir.rglob("escape.py"))
        assert not list(bundle.base_dir.glob("archive-staging-*"))

    def test_archive_key_requires_tar_data_filter(self, monkeypatch):
        monkeypatch.delattr(tarfile, "data_filter", raising=False)
        with pytest.raises(RuntimeError, match="3.11.4"):
            self._archive_bundle()
