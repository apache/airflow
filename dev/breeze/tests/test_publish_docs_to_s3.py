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
import runpy
import subprocess
from contextlib import closing, nullcontext
from email.message import Message
from multiprocessing.pool import Pool
from unittest.mock import MagicMock, PropertyMock, call, create_autospec, mock_open, patch
from urllib.error import HTTPError, URLError
from urllib.response import addinfourl

import pytest
from botocore.exceptions import ClientError
from botocore.session import get_session
from packaging.version import InvalidVersion

from airflow_breeze.utils import publish_docs_to_s3
from airflow_breeze.utils.publish_docs_to_s3 import S3DocsPublish, VersionError


@patch("boto3.client", autospec=True)
def test_import_creates_no_aws_clients(mock_client):
    runpy.run_path(publish_docs_to_s3.__file__)

    mock_client.assert_not_called()


class TestPublishDocsToS3:
    def setup_method(self):
        self.publish_docs_to_s3 = S3DocsPublish(
            source_dir_path="source_dir_path",
            destination_location="destination_location",
            exclude_docs="exclude_docs",
            dry_run=False,
            overwrite=False,
            parallelism=1,
        )

    @patch("os.listdir", autospec=True)
    def test_get_all_docs(self, mock_listdir):
        mock_listdir.return_value = ["apache-airflow-providers-amazon"]
        assert self.publish_docs_to_s3.get_all_docs == ["apache-airflow-providers-amazon"]

    def test_get_all_docs_exception(self):
        with patch("os.listdir", autospec=True, side_effect=FileNotFoundError):
            with pytest.raises(SystemExit):
                self.publish_docs_to_s3.get_all_docs()

    def test_get_all_excluded_docs(self):
        self.publish_docs_to_s3.exclude_docs = "amazon google apache-airflow"
        assert self.publish_docs_to_s3.get_all_excluded_docs == ["amazon", "google", "apache-airflow"]

    @patch("os.listdir", autospec=True)
    def test_get_all_eligible_docs(self, mock_listdir):
        mock_listdir.return_value = [
            "apache-airflow-providers-amazon",
            "apache-airflow-providers-google",
            "apache-airflow",
            "docker-stack",
            "apache-airflow-providers-apache-kafka",
            "apache-airflow-providers-apache-cassandra",
            "helm-chart",
            "apache-airflow-ctl",
            "apache-airflow-mypy",
        ]

        self.publish_docs_to_s3.exclude_docs = "amazon docker-stack apache.kafka"

        assert sorted(self.publish_docs_to_s3.get_all_eligible_docs) == sorted(
            [
                "apache-airflow-providers-google",
                "apache-airflow",
                "apache-airflow-providers-apache-cassandra",
                "helm-chart",
                "apache-airflow-ctl",
                "apache-airflow-mypy",
            ]
        )

    @patch("os.listdir", autospec=True)
    def test_get_all_eligible_docs_should_raise_when_empty(self, mock_listdir):
        mock_listdir.return_value = [
            "apache-airflow-providers-amazon",
            "apache-airflow",
            "apache-airflow-providers-apache-kafka",
        ]
        self.publish_docs_to_s3.exclude_docs = "amazon apache-airflow apache.kafka"

        with pytest.raises(SystemExit):
            self.publish_docs_to_s3.get_all_eligible_docs

    @pytest.mark.parametrize(
        ("all_eligible_docs", "doc_exists", "overwrite", "expected_source_dest_mapping"),
        [
            (
                ["apache-airflow-providers-amazon", "apache-airflow-providers-google", "apache-airflow"],
                False,
                False,
                [
                    (
                        "/tmp/docs-archive/apache-airflow-providers-amazon/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-amazon/1.0.0/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-amazon/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-amazon/stable/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-google/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-google/1.0.0/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-google/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-google/stable/",
                    ),
                    ("/tmp/docs-archive/apache-airflow/1.0.0/", "s3://dummy-docs/docs/apache-airflow/1.0.0/"),
                    (
                        "/tmp/docs-archive/apache-airflow/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow/stable/",
                    ),
                ],
            ),
            (
                ["apache-airflow-providers-amazon", "apache-airflow-providers-google", "apache-airflow"],
                True,
                False,
                [],
            ),
            (
                ["apache-airflow-providers-amazon", "apache-airflow-providers-google", "apache-airflow"],
                True,
                True,
                [
                    (
                        "/tmp/docs-archive/apache-airflow-providers-amazon/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-amazon/1.0.0/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-amazon/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-amazon/stable/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-google/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-google/1.0.0/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-google/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow-providers-google/stable/",
                    ),
                    ("/tmp/docs-archive/apache-airflow/1.0.0/", "s3://dummy-docs/docs/apache-airflow/1.0.0/"),
                    (
                        "/tmp/docs-archive/apache-airflow/1.0.0/",
                        "s3://dummy-docs/docs/apache-airflow/stable/",
                    ),
                ],
            ),
            (
                [],
                True,
                False,
                [],
            ),
        ],
        ids=[
            "no_doc_version_exists_in_destination",
            "doc_version_exists_in_destination",
            "overwrite_existing_doc",
            "no_docs_to_publish",
        ],
    )
    @patch.object(S3DocsPublish, "run_publish", autospec=True)
    @patch("builtins.open", new_callable=mock_open, read_data="1.0.0")
    @patch.object(S3DocsPublish, "get_all_eligible_docs", spec=PropertyMock, new_callable=PropertyMock)
    @patch("os.path.exists", autospec=True)
    @patch.object(S3DocsPublish, "doc_exists", autospec=True)
    def test_publish_stable_version_docs(
        self,
        mock_doc_exists,
        mock_path_exists,
        mock_get_all_eligible_docs,
        mock_open,
        mock_run_publish,
        all_eligible_docs,
        doc_exists,
        overwrite,
        expected_source_dest_mapping,
    ):
        mock_path_exists.side_effect = lambda path: str(path).endswith("/stable.txt")
        mock_doc_exists.return_value = doc_exists
        mock_get_all_eligible_docs.return_value = all_eligible_docs
        self.publish_docs_to_s3.overwrite = overwrite
        self.publish_docs_to_s3.source_dir_path = "/tmp/docs-archive"
        self.publish_docs_to_s3.destination_location = "s3://dummy-docs/docs"
        mock_run_publish.return_value = None
        with patch.object(S3DocsPublish, "_can_update_stable", autospec=True, return_value=True):
            self.publish_docs_to_s3.publish_stable_version_docs()

        assert self.publish_docs_to_s3.source_dest_mapping == expected_source_dest_mapping

    @pytest.mark.parametrize(
        ("all_eligible_docs", "doc_exists", "overwrite", "expected_source_dest_mapping"),
        [
            (
                ["apache-airflow-providers-amazon", "apache-airflow-providers-google", "apache-airflow"],
                False,
                False,
                [
                    (
                        "/tmp/docs-archive/apache-airflow-providers-amazon/",
                        "s3://dummy-docs/docs/apache-airflow-providers-amazon/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-google/",
                        "s3://dummy-docs/docs/apache-airflow-providers-google/",
                    ),
                    ("/tmp/docs-archive/apache-airflow/", "s3://dummy-docs/docs/apache-airflow/"),
                ],
            ),
            (
                ["apache-airflow-providers-amazon", "apache-airflow-providers-google", "apache-airflow"],
                True,
                False,
                [],
            ),
            (
                ["apache-airflow-providers-amazon", "apache-airflow-providers-google", "apache-airflow"],
                True,
                True,
                [
                    (
                        "/tmp/docs-archive/apache-airflow-providers-amazon/",
                        "s3://dummy-docs/docs/apache-airflow-providers-amazon/",
                    ),
                    (
                        "/tmp/docs-archive/apache-airflow-providers-google/",
                        "s3://dummy-docs/docs/apache-airflow-providers-google/",
                    ),
                    ("/tmp/docs-archive/apache-airflow/", "s3://dummy-docs/docs/apache-airflow/"),
                ],
            ),
            (
                [],
                True,
                False,
                [],
            ),
        ],
        ids=[
            "no_doc_version_exists_in_destination",
            "doc_version_exists_in_destination",
            "overwrite_existing_doc",
            "no_docs_to_publish",
        ],
    )
    @patch.object(S3DocsPublish, "run_publish", autospec=True)
    @patch.object(S3DocsPublish, "get_all_eligible_docs", spec=PropertyMock, new_callable=PropertyMock)
    @patch.object(S3DocsPublish, "doc_exists", autospec=True)
    def test_publish_all_docs(
        self,
        mock_doc_exists,
        mock_get_all_eligible_docs,
        mock_run_publish,
        all_eligible_docs,
        doc_exists,
        overwrite,
        expected_source_dest_mapping,
    ):
        mock_doc_exists.side_effect = lambda self, path: doc_exists and not path.endswith("/stable/")
        mock_get_all_eligible_docs.return_value = all_eligible_docs

        self.publish_docs_to_s3.overwrite = overwrite
        self.publish_docs_to_s3.source_dir_path = "/tmp/docs-archive"
        self.publish_docs_to_s3.destination_location = "s3://dummy-docs/docs"
        mock_run_publish.return_value = None
        self.publish_docs_to_s3.publish_all_docs()

        assert self.publish_docs_to_s3.source_dest_mapping == expected_source_dest_mapping

    @pytest.mark.parametrize(
        ("skip_packages_metadata", "expected_calls"),
        [
            pytest.param(False, 1, id="generates_metadata"),
            pytest.param(True, 0, id="skips_metadata"),
        ],
    )
    @patch.object(S3DocsPublish, "generate_packages_metadata", autospec=True)
    @patch("airflow_breeze.utils.publish_docs_to_s3.check_async_run_results", autospec=True)
    @patch("airflow_breeze.utils.publish_docs_to_s3.run_with_pool", autospec=True)
    def test_run_publish_packages_metadata(
        self,
        mock_run_with_pool,
        mock_check_async_run_results,
        mock_generate_packages_metadata,
        skip_packages_metadata,
        expected_calls,
    ):
        mock_run_with_pool.return_value = nullcontext((create_autospec(Pool, instance=True), []))
        self.publish_docs_to_s3.skip_packages_metadata = skip_packages_metadata

        self.publish_docs_to_s3.run_publish()

        assert mock_generate_packages_metadata.call_count == expected_calls

    @patch.dict(
        "airflow_breeze.utils.publish_docs_to_s3.PACKAGES_METADATA_EXCLUDE_VERSIONS",
        {"java-sdk": ["1.0.0-SNAPSHOT"], "snapshot-only-sdk": ["1.0.0-SNAPSHOT"]},
        clear=True,
    )
    @patch.object(VersionError, "version_error", False)
    def test_dump_docs_package_metadata_skips_excluded_versions(self):
        metadata = self.publish_docs_to_s3.dump_docs_package_metadata(
            {
                "java-sdk": ["1.0.0-SNAPSHOT", "1.0.0-beta1"],
                "snapshot-only-sdk": ["1.0.0-SNAPSHOT"],
            }
        )

        assert metadata == [
            {"package-name": "java-sdk", "all-versions": ["1.0.0b1"], "stable-version": "1.0.0b1"},
        ]
        assert not VersionError.has_any_error()

    @patch.dict(
        "airflow_breeze.utils.publish_docs_to_s3.PACKAGES_METADATA_EXCLUDE_VERSIONS",
        {"java-sdk": ["1.0.0-SNAPSHOT"]},
        clear=True,
    )
    @pytest.mark.parametrize(
        ("package_name", "invalid_version"),
        [
            pytest.param("java-sdk", "1.1.0-SNAPSHOT", id="version_not_excluded"),
            pytest.param("ts-sdk", "1.0.0-SNAPSHOT", id="version_excluded_for_another_package"),
        ],
    )
    @patch.object(VersionError, "version_error", False)
    def test_get_latest_minor_versions_flags_versions_not_excluded(self, package_name, invalid_version):
        versions = S3DocsPublish.get_latest_minor_versions(package_name, [invalid_version, "1.0.0-beta1"])

        assert versions == ["1.0.0b1"]
        assert VersionError.has_any_error()


def test_get_latest_minor_versions_still_fails_on_other_invalid_versions():
    VersionError.set_version_error(False)
    try:
        assert S3DocsPublish.get_latest_minor_versions("java-sdk", ["not-a-version", "1.0.0"]) == ["1.0.0"]
        assert VersionError.has_any_error() is True
    finally:
        VersionError.set_version_error(False)


def test_dump_docs_package_metadata_leaves_out_packages_with_only_development_builds():
    publish = S3DocsPublish(
        source_dir_path="source_dir_path",
        destination_location="destination_location",
        exclude_docs="",
        dry_run=False,
        overwrite=False,
        parallelism=1,
    )

    assert publish.dump_docs_package_metadata(
        {"java-sdk": ["1.0.0-SNAPSHOT"], "apache-airflow": ["3.3.0", "3.4.0"]}
    ) == [{"package-name": "apache-airflow", "all-versions": ["3.3.0", "3.4.0"], "stable-version": "3.4.0"}]


@pytest.fixture
def publisher(tmp_path):
    return S3DocsPublish(str(tmp_path), "s3://dummy-docs/docs", "")


@pytest.fixture
def s3_client():
    # Construct the real client type with dummy credentials; no AWS request is made.
    with closing(
        get_session().create_client(
            "s3",
            region_name="us-east-1",
            endpoint_url="http://127.0.0.1:5000",
            aws_access_key_id="testing",
            aws_secret_access_key="testing",
        )
    ) as client:
        client_mock = create_autospec(type(client), instance=True, spec_set=True)
    with patch.object(
        publish_docs_to_s3, "get_s3_client", autospec=True, return_value=client_mock
    ) as factory:
        yield factory.return_value


@pytest.mark.parametrize(
    ("package", "incoming", "published", "allowed"),
    [
        ("apache-airflow", "3.3.0", "3.4.0", False),
        ("apache-airflow", "3.4.0", "3.4.0", True),
        ("apache-airflow", "3.5.0", "3.4.0", True),
        ("apache-airflow", "3.10.0", "3.9.0", True),
        ("apache-airflow", "3.4.0rc1", "3.4.0", False),
        ("java-sdk", "1.0.0-SNAPSHOT", "1.0.0", False),
        ("java-sdk", "1.0.0", "1.0.0-SNAPSHOT", True),
    ],
)
def test_stable_version_ordering(publisher, s3_client, package, incoming, published, allowed):
    body = MagicMock(spec=io.BytesIO, wraps=io.BytesIO(published.encode()))
    s3_client.get_object.return_value = {"Body": body}

    assert publisher._can_update_stable(package, incoming) is allowed

    s3_client.get_object.assert_called_once_with(
        Bucket="dummy-docs", Key=f"docs/{package}/stable/version.txt"
    )
    body.close.assert_called_once()


@pytest.mark.parametrize("stable_exists", [False, True], ids=["first-publication", "unmarked-stable"])
def test_missing_stable_marker(publisher, s3_client, stable_exists):
    s3_client.get_object.side_effect = ClientError({"Error": {"Code": "NoSuchKey"}}, "GetObject")
    with patch.object(publisher, "doc_exists", autospec=True, return_value=stable_exists):
        if stable_exists:
            with pytest.raises(RuntimeError, match="Cannot determine the published stable version"):
                publisher._can_update_stable("apache-airflow", "3.4.0")
        else:
            assert publisher._can_update_stable("apache-airflow", "3.4.0") is True


@pytest.mark.parametrize("code", ["AccessDenied", "SlowDown"])
def test_stable_lookup_errors_propagate(publisher, s3_client, code):
    s3_client.get_object.side_effect = ClientError({"Error": {"Code": code}}, "GetObject")
    with pytest.raises(ClientError):
        publisher._can_update_stable("apache-airflow", "3.4.0")


def test_invalid_stable_marker_fails_closed(publisher, s3_client):
    s3_client.get_object.return_value = {"Body": io.BytesIO(b"not-a-version")}

    with pytest.raises(InvalidVersion):
        publisher._can_update_stable("apache-airflow", "3.4.0")


def test_older_version_is_only_published_to_versioned_directory(publisher, tmp_path):
    package = "apache-airflow-providers-common-ai"
    staged = tmp_path / package
    staged.mkdir()
    (staged / "stable.txt").write_text("1.2.0\n", encoding="utf-8")
    publisher.overwrite = True

    with (
        patch.object(
            S3DocsPublish,
            "get_all_eligible_docs",
            spec=PropertyMock,
            new_callable=PropertyMock,
            return_value=[package],
        ),
        patch.object(publisher, "doc_exists", autospec=True, return_value=True),
        patch.object(publisher, "_can_update_stable", autospec=True, return_value=False) as guard,
        patch.object(publisher, "run_publish", autospec=True) as run,
    ):
        publisher.publish_stable_version_docs()

    assert publisher.source_dest_mapping == [(f"{staged}/1.2.0/", f"s3://dummy-docs/docs/{package}/1.2.0/")]
    guard.assert_called_once_with(package, "1.2.0")
    run.assert_called_once()


@pytest.mark.parametrize("has_markdown", [False, True])
def test_sync_sets_markdown_metadata_without_changing_other_file_types(
    publisher, s3_client, tmp_path, has_markdown
):
    source = tmp_path / "1.3.0"
    source.mkdir()
    (source / "index.html").write_text("HTML", encoding="utf-8")
    if has_markdown:
        (source / "index.html.md").write_text("# Docs", encoding="utf-8")
    destination = "s3://dummy-docs/docs/common-ai/stable/"
    with (
        patch.object(
            publish_docs_to_s3.subprocess,
            "run",
            autospec=True,
            return_value=subprocess.CompletedProcess(args=[], returncode=0, stderr=""),
        ) as run,
        patch.object(publisher, "_verify_markdown_index", autospec=True) as verify,
    ):
        assert publisher.sync_docs_to_s3(str(source), destination) == (0, "")
    commands = [c.args[0] for c in run.call_args_list]
    assert commands[0] == ["aws", "s3", "sync", "--delete", str(source), destination]
    if has_markdown:
        assert commands[1] == [
            "aws",
            "s3",
            "cp",
            str(source),
            destination,
            "--recursive",
            "--exclude",
            "*",
            "--include",
            "*.md",
            "--content-type",
            "text/markdown; charset=utf-8",
        ]
        verify.assert_called_once_with(str(source), destination)
    else:
        assert len(commands) == 1
        verify.assert_not_called()
    s3_client.put_object.assert_called_once_with(
        Bucket="dummy-docs",
        Key="docs/common-ai/stable/version.txt",
        Body=b"1.3.0\n",
        ContentType="text/plain; charset=utf-8",
    )


@pytest.mark.parametrize("failed_command", [1, 2])
def test_failed_upload_does_not_write_stable_marker(publisher, s3_client, tmp_path, failed_command):
    (tmp_path / "index.html.md").write_text("# Docs", encoding="utf-8")
    success = subprocess.CompletedProcess(args=[], returncode=0, stderr="")
    failure = subprocess.CompletedProcess(args=[], returncode=1, stderr="upload failed")
    with (
        patch.object(
            publish_docs_to_s3.subprocess,
            "run",
            autospec=True,
            side_effect=[success] * (failed_command - 1) + [failure],
        ),
        patch.object(publisher, "_verify_markdown_index", autospec=True) as verify,
    ):
        assert publisher.sync_docs_to_s3(str(tmp_path), "s3://dummy-docs/docs/pkg/stable/") == (
            1,
            "upload failed",
        )
    verify.assert_not_called()
    s3_client.put_object.assert_not_called()


def test_failed_verification_does_not_write_stable_marker(publisher, s3_client, tmp_path):
    (tmp_path / "index.html.md").write_text("# Docs", encoding="utf-8")
    with (
        patch.object(
            publish_docs_to_s3.subprocess,
            "run",
            autospec=True,
            return_value=subprocess.CompletedProcess(args=[], returncode=0, stderr=""),
        ),
        patch.object(
            publisher, "_verify_markdown_index", autospec=True, side_effect=RuntimeError("wrong metadata")
        ),
    ):
        code, error = publisher.sync_docs_to_s3(str(tmp_path), "s3://dummy-docs/docs/pkg/stable/")
    assert code == 1
    assert "wrong metadata" in error
    s3_client.put_object.assert_not_called()


def test_dry_run_does_not_upload_or_verify(publisher, s3_client, tmp_path):
    publisher.dry_run = True
    with (
        patch.object(publish_docs_to_s3.subprocess, "run", autospec=True) as run,
        patch.object(publisher, "_verify_markdown_index", autospec=True) as verify,
    ):
        assert publisher.sync_docs_to_s3(str(tmp_path), "s3://dummy-docs/docs/pkg/stable/") == (0, "")
    run.assert_not_called()
    verify.assert_not_called()
    s3_client.put_object.assert_not_called()


@pytest.mark.parametrize(
    ("status", "content_type", "body", "error"),
    [
        (200, "text/markdown; charset=utf-8", b"# Docs", None),
        (201, "text/markdown; charset=utf-8", b"# Docs", "HTTP 200"),
        (200, "application/octet-stream", b"# Docs", "content type"),
        (200, "text/markdown", b"# Docs", "content type"),
        (200, "text/markdown; charset=iso-8859-1", b"# Docs", "content type"),
        (200, "text/markdown; charset=utf-8", b"old docs", "differs"),
    ],
)
def test_verify_markdown_index(publisher, s3_client, tmp_path, status, content_type, body, error):
    (tmp_path / "index.html.md").write_bytes(b"# Docs")
    headers = Message()
    headers["Content-Type"] = content_type
    response = addinfourl(io.BytesIO(body), headers, "https://example.test/index.html.md", code=status)
    s3_client.generate_presigned_url.return_value = "https://example.test/index.html.md"
    with patch.object(publish_docs_to_s3, "urlopen", autospec=True) as request:
        request.return_value = response
        if error:
            with pytest.raises(RuntimeError, match=error):
                publisher._verify_markdown_index(str(tmp_path), "s3://dummy-docs/docs/pkg/stable/")
        else:
            publisher._verify_markdown_index(str(tmp_path), "s3://dummy-docs/docs/pkg/stable/")
        request.assert_called_once_with("https://example.test/index.html.md", timeout=30)
    s3_client.generate_presigned_url.assert_called_once_with(
        "get_object", Params={"Bucket": "dummy-docs", "Key": "docs/pkg/stable/index.html.md"}, ExpiresIn=60
    )


@pytest.mark.parametrize("error", [HTTPError("https://example.test", 404, "Missing", Message(), None)])
def test_verify_markdown_http_errors_propagate(publisher, s3_client, tmp_path, error):
    (tmp_path / "index.html.md").write_text("# Docs", encoding="utf-8")
    with patch.object(publish_docs_to_s3, "urlopen", autospec=True, side_effect=error):
        with pytest.raises(URLError):
            publisher._verify_markdown_index(str(tmp_path), "s3://dummy-docs/docs/pkg/stable/")


def test_archive_sync_verifies_nested_markdown_indexes(publisher, s3_client, tmp_path):
    source = tmp_path / "archive"
    for name in ["1.2.0", "1.3.0"]:
        page = source / name / "index.html.md"
        page.parent.mkdir(parents=True)
        page.write_text("# Docs", encoding="utf-8")
    with (
        patch.object(
            publish_docs_to_s3.subprocess,
            "run",
            autospec=True,
            return_value=subprocess.CompletedProcess(args=[], returncode=0, stderr=""),
        ),
        patch.object(publisher, "_verify_markdown_index", autospec=True) as verify,
    ):
        assert publisher.sync_docs_to_s3(str(source), "s3://dummy-docs/docs/pkg/") == (0, "")
    verify.assert_has_calls(
        [call(str(source / name), f"s3://dummy-docs/docs/pkg/{name}/") for name in ["1.2.0", "1.3.0"]],
        any_order=True,
    )
    assert verify.call_count == 2
    s3_client.put_object.assert_not_called()


@pytest.mark.parametrize("local_stable", [False, True])
def test_archive_publish_cannot_bypass_stable_guard(publisher, tmp_path, local_stable):
    package = "apache-airflow"
    (tmp_path / package).mkdir()
    if local_stable:
        (tmp_path / package / "stable").mkdir()
    publisher.overwrite = True
    with (
        patch.object(
            S3DocsPublish,
            "get_all_eligible_docs",
            spec=PropertyMock,
            new_callable=PropertyMock,
            return_value=[package],
        ),
        patch.object(publisher, "doc_exists", autospec=True, return_value=True),
        patch.object(publisher, "run_publish", autospec=True) as run,
    ):
        with pytest.raises(RuntimeError, match="stable"):
            publisher.publish_all_docs()
    run.assert_not_called()


def test_run_publish_dry_run_does_not_write_redirects(publisher):
    publisher.dry_run = True
    publisher.skip_packages_metadata = True
    publisher.source_dest_mapping = [("source", "s3://dummy-docs/docs/pkg/stable/")]
    with (
        patch.object(publish_docs_to_s3, "run_with_pool", autospec=True) as pool,
        patch.object(publish_docs_to_s3, "check_async_run_results", autospec=True),
        patch.object(publisher, "add_redirect", autospec=True) as redirect,
    ):
        pool.return_value = nullcontext((create_autospec(Pool, instance=True), []))
        publisher.run_publish()
    redirect.assert_not_called()
