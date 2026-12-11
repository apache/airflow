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

import json

import pytest
from ci.docs.validate_publish_manifest import (
    ManifestError,
    build_plan,
    check_docs_archive,
    check_registry_backfill,
    check_registry_providers,
    main,
)

SHA = "a" * 64


def write_manifest(manifests_dir, kind, manifest):
    artifact_dir = manifests_dir / f"publish-manifest-{kind}"
    artifact_dir.mkdir(parents=True)
    (artifact_dir / "manifest.json").write_text(json.dumps({"kind": kind, **manifest}))


def make_dirs(base, *paths):
    for path in paths:
        (base / path).mkdir(parents=True, exist_ok=True)


class TestBuildPlan:
    def test_no_manifests_publishes_nothing(self, tmp_path):
        assert build_plan(tmp_path / "missing") == {"docs": "false", "registry": "false", "backfill": "false"}

    def test_docs_manifest(self, tmp_path):
        write_manifest(
            tmp_path,
            "docs",
            {
                "destination": "live",
                "docs-kind": "providers",
                "exclude-docs": "amazon google",
                "skip-write-to-stable-folder": True,
                "schemas": {"execution-api": True},
            },
        )
        plan = build_plan(tmp_path)
        assert plan == {
            "docs": "true",
            "registry": "false",
            "backfill": "false",
            "docs-destination": "live",
            "docs-kind": "providers",
            "docs-destination-location": "s3://live-docs-airflow-apache-org/docs/",
            "docs-exclude": "amazon google",
            "docs-skip-write-to-stable-folder": "--skip-write-to-stable-folder",
            "docs-schema-execution-api": "true",
            "docs-schema-supervisor": "false",
            "docs-schema-dag": "false",
        }

    def test_docs_manifest_defaults(self, tmp_path):
        write_manifest(tmp_path, "docs", {"destination": "staging", "docs-kind": "airflow"})
        plan = build_plan(tmp_path)
        assert plan["docs-destination-location"] == "s3://staging-docs-airflow-apache-org/docs/"
        assert plan["docs-exclude"] == "no-docs-excluded"
        assert plan["docs-skip-write-to-stable-folder"] == ""

    def test_registry_and_docs_manifests_together(self, tmp_path):
        write_manifest(tmp_path, "docs", {"destination": "live", "docs-kind": "providers"})
        write_manifest(
            tmp_path,
            "registry",
            {
                "destination": "live",
                "providers": ["amazon", "cncf-kubernetes"],
                "existing-providers-sha256": SHA,
                "existing-modules-sha256": "",
            },
        )
        plan = build_plan(tmp_path)
        assert plan["docs"] == "true"
        assert plan["registry"] == "true"
        assert plan["registry-bucket"] == "s3://live-docs-airflow-apache-org/registry/"
        assert plan["registry-providers"] == "amazon cncf-kubernetes"
        assert plan["registry-providers-sha256"] == SHA
        assert plan["registry-modules-sha256"] == ""

    def test_backfill_manifest(self, tmp_path):
        write_manifest(
            tmp_path,
            "registry-backfill",
            {
                "destination": "staging",
                "provider-versions": [
                    {"provider": "amazon", "version": "9.24.0"},
                    {"provider": "google", "version": "21.0.0rc1"},
                ],
            },
        )
        plan = build_plan(tmp_path)
        assert plan["backfill"] == "true"
        assert plan["backfill-bucket"] == "s3://staging-docs-airflow-apache-org/registry/"
        assert plan["backfill-provider-versions"] == "amazon/9.24.0 google/21.0.0rc1"

    @pytest.mark.parametrize(
        ("kind", "manifest"),
        [
            pytest.param("docs", {"destination": "prod", "docs-kind": "airflow"}, id="unknown-destination"),
            pytest.param(
                "docs",
                {"destination": "s3://other-bucket/", "docs-kind": "airflow"},
                id="bucket-as-destination",
            ),
            pytest.param("docs", {"destination": "live", "docs-kind": "registry"}, id="unknown-docs-kind"),
            pytest.param(
                "docs",
                {"destination": "live", "docs-kind": "airflow", "exclude-docs": "../registry"},
                id="path-in-exclude-docs",
            ),
            pytest.param(
                "docs",
                {"destination": "live", "docs-kind": "airflow", "exclude-docs": "a; rm -rf /"},
                id="shell-in-exclude-docs",
            ),
            pytest.param(
                "docs",
                {"destination": "live", "docs-kind": "airflow", "skip-write-to-stable-folder": "true"},
                id="string-instead-of-bool",
            ),
            pytest.param(
                "docs",
                {"destination": "live", "docs-kind": "airflow", "schemas": {"openapi": True}},
                id="unknown-schema",
            ),
            pytest.param(
                "registry", {"destination": "live", "providers": ["amazon/../../docs"]}, id="path-in-provider"
            ),
            pytest.param("registry", {"destination": "live", "providers": "amazon"}, id="providers-not-list"),
            pytest.param(
                "registry",
                {"destination": "live", "providers": [], "existing-providers-sha256": "abc"},
                id="bad-sha256",
            ),
            pytest.param(
                "registry-backfill", {"destination": "live", "provider-versions": []}, id="no-versions"
            ),
            pytest.param(
                "registry-backfill",
                {"destination": "live", "provider-versions": [{"provider": "amazon", "version": "../9.0.0"}]},
                id="path-in-version",
            ),
        ],
    )
    def test_invalid_manifest(self, tmp_path, kind, manifest):
        write_manifest(tmp_path, kind, manifest)
        with pytest.raises(ManifestError):
            build_plan(tmp_path)

    def test_manifest_of_other_kind_is_rejected(self, tmp_path):
        artifact_dir = tmp_path / "publish-manifest-docs"
        artifact_dir.mkdir()
        (artifact_dir / "manifest.json").write_text(json.dumps({"kind": "registry", "destination": "live"}))
        with pytest.raises(ManifestError, match="does not describe"):
            build_plan(tmp_path)

    def test_unknown_artifact_is_rejected(self, tmp_path):
        (tmp_path / "publish-manifest-site").mkdir()
        with pytest.raises(ManifestError, match="Unexpected manifest artifact"):
            build_plan(tmp_path)

    def test_single_manifest_extracted_without_its_folder(self, tmp_path):
        (tmp_path / "manifest.json").write_text(
            json.dumps({"kind": "registry", "destination": "staging", "providers": []})
        )
        (tmp_path / "providers.json").write_text("{}")
        plan = build_plan(tmp_path)
        assert plan["registry"] == "true"
        assert plan["registry-bucket"] == "s3://staging-docs-airflow-apache-org/registry/"
        assert plan["docs"] == "false"

    def test_single_manifest_of_unknown_kind_is_rejected(self, tmp_path):
        (tmp_path / "manifest.json").write_text(json.dumps({"kind": "site", "destination": "live"}))
        with pytest.raises(ManifestError, match="does not describe"):
            build_plan(tmp_path)


class TestCheckDocsArchive:
    def test_valid_archive(self, tmp_path):
        make_dirs(tmp_path, "apache-airflow-providers-amazon/9.24.0", "docker-stack")
        (tmp_path / "apache-airflow-providers-amazon" / "stable.txt").write_text("9.24.0\n")
        check_docs_archive(tmp_path)

    def test_empty_archive(self, tmp_path):
        with pytest.raises(ManifestError, match="No docs found"):
            check_docs_archive(tmp_path)

    @pytest.mark.parametrize("stable_version", ["../../registry", "1.0.0/../../x", "stable version"])
    def test_stable_version_must_be_a_version(self, tmp_path, stable_version):
        make_dirs(tmp_path, "apache-airflow")
        (tmp_path / "apache-airflow" / "stable.txt").write_text(stable_version)
        with pytest.raises(ManifestError, match="stable version"):
            check_docs_archive(tmp_path)

    def test_top_level_file_is_rejected(self, tmp_path):
        (tmp_path / "index.html").write_text("")
        with pytest.raises(ManifestError, match="Not a package folder"):
            check_docs_archive(tmp_path)

    def test_symlinked_package_is_rejected(self, tmp_path):
        make_dirs(tmp_path, "real")
        (tmp_path / "apache-airflow").symlink_to(tmp_path / "real")
        with pytest.raises(ManifestError, match="Not a package folder"):
            check_docs_archive(tmp_path)


class TestCheckRegistryBackfill:
    def test_matching_pages(self, tmp_path):
        make_dirs(tmp_path, "providers/amazon/9.24.0", "api/providers/amazon/9.24.0")
        check_registry_backfill(tmp_path, "amazon/9.24.0")

    @pytest.mark.parametrize(
        "paths",
        [
            pytest.param(["providers/amazon/9.24.0"], id="api-missing"),
            pytest.param(
                ["providers/amazon/9.24.0", "api/providers/amazon/9.24.0", "providers/google/1.0.0"],
                id="unlisted-version",
            ),
            pytest.param(
                ["providers/amazon/9.24.0", "api/providers/amazon/9.24.0", "pagefind"], id="unexpected-folder"
            ),
        ],
    )
    def test_mismatched_pages(self, tmp_path, paths):
        make_dirs(tmp_path, *paths)
        with pytest.raises(ManifestError):
            check_registry_backfill(tmp_path, "amazon/9.24.0")

    def test_file_in_provider_folder_is_rejected(self, tmp_path):
        make_dirs(tmp_path, "providers/amazon/9.24.0", "api/providers/amazon/9.24.0")
        (tmp_path / "providers" / "amazon" / "index.html").write_text("")
        with pytest.raises(ManifestError, match="Unexpected file"):
            check_registry_backfill(tmp_path, "amazon/9.24.0")


class TestCheckRegistryProviders:
    def test_valid_providers(self, tmp_path):
        providers_json = tmp_path / "providers.json"
        providers_json.write_text(json.dumps({"providers": [{"id": "amazon", "version": "9.24.0"}]}))
        check_registry_providers(providers_json)

    @pytest.mark.parametrize(
        "content",
        [
            pytest.param("not json", id="not-json"),
            pytest.param(json.dumps({"providers": []}), id="no-providers"),
            pytest.param(json.dumps({"other": []}), id="no-providers-key"),
            pytest.param(
                json.dumps({"providers": [{"id": "../../docs", "version": "1.0.0"}]}), id="path-in-id"
            ),
            pytest.param(
                json.dumps({"providers": [{"id": "amazon", "version": "1.0/../x"}]}), id="path-in-version"
            ),
        ],
    )
    def test_invalid_providers(self, tmp_path, content):
        providers_json = tmp_path / "providers.json"
        providers_json.write_text(content)
        with pytest.raises(ManifestError):
            check_registry_providers(providers_json)


class TestMain:
    def test_plan_writes_github_output(self, tmp_path, monkeypatch):
        output_file = tmp_path / "output"
        monkeypatch.setenv("GITHUB_OUTPUT", str(output_file))
        write_manifest(tmp_path / "manifests", "docs", {"destination": "live", "docs-kind": "airflow"})
        assert main(["plan", "--manifests-dir", str(tmp_path / "manifests")]) == 0
        assert "docs-destination=live\n" in output_file.read_text()

    def test_invalid_manifest_fails(self, tmp_path, capsys):
        write_manifest(tmp_path, "docs", {"destination": "prod", "docs-kind": "airflow"})
        assert main(["plan", "--manifests-dir", str(tmp_path)]) == 1
        assert "::error::Invalid docs destination" in capsys.readouterr().err
