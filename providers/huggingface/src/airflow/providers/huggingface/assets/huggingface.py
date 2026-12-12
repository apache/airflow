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
"""Airflow asset URI and OpenLineage integration for Hub datasets."""

from __future__ import annotations

from functools import cache
from urllib.parse import SplitResult, urlsplit, urlunsplit

from airflow.providers.huggingface import __version__ as provider_version

HF_NAMESPACE = "https://huggingface.co"


def sanitize_uri(uri: SplitResult) -> SplitResult:
    """Normalize dataset URIs; revision lives in asset extra, not the URI."""
    if uri.scheme != "hf":
        raise ValueError(f"Invalid Hugging Face dataset asset URI: {uri}")
    if uri.netloc != "datasets":
        return uri
    if not uri.path.strip("/"):
        raise ValueError(f"Invalid Hugging Face dataset asset URI: {uri}")
    return uri._replace(path=f"/{uri.path.strip('/')}", query="", fragment="")


def _sanitize_uri_string(uri: str) -> str:
    """Return the URI string in canonical form when sanitization changes it."""
    parsed = urlsplit(uri)
    normalized = sanitize_uri(parsed)
    return uri if normalized == parsed else urlunsplit(normalized)


def create_asset(*, repo_id: str, extra: dict | None = None):
    """Create a dataset asset for a Hugging Face repository ID."""
    from airflow.sdk import Asset

    return Asset(uri=_sanitize_uri_string(f"hf://datasets/{repo_id}"), extra=extra)


@cache
def _provenance_facet_cls():
    """Build the custom facet lazily so openlineage isn't a hard import."""
    from openlineage.client.generated.base import DatasetFacet

    class HuggingFaceDatasetFacet(DatasetFacet):
        def __init__(
            self,
            repository_id: str | None = None,
            source_repository_id: str | None = None,
            source_revision: str | None = None,
            commit_sha: str | None = None,
            commit_url: str | None = None,
            fingerprint: str | None = None,
            source_config_name: str | None = None,
            source_split: str | None = None,
            row_count: int | None = None,
            file_format: str | None = None,
        ) -> None:
            self.repository_id = repository_id
            self.source_repository_id = source_repository_id
            self.source_revision = source_revision
            self.commit_sha = commit_sha
            self.commit_url = commit_url
            self.fingerprint = fingerprint
            self.source_config_name = source_config_name
            self.source_split = source_split
            self.row_count = row_count
            self.file_format = file_format

        @staticmethod
        def _get_schema() -> str:
            return (
                "https://raw.githubusercontent.com/apache/airflow/"
                f"providers-huggingface/{provider_version}/"
                "providers/huggingface/src/airflow/providers/huggingface/assets/"
                "HuggingFaceDatasetFacet.json"
            )

    return HuggingFaceDatasetFacet


def convert_asset_to_openlineage(asset, lineage_context):
    """Convert a Hugging Face dataset asset to an OpenLineage dataset."""
    from airflow.providers.common.compat.openlineage.facet import (
        Dataset,
        DatasetVersionDatasetFacet,
    )

    canonical = _sanitize_uri_string(asset.uri)
    extra = asset.extra or {}
    facets: dict = {}

    # Output assets carry commit_sha; input assets carry the pinned revision.
    source_revision = extra.get("source_revision")
    version = extra.get("commit_sha") or source_revision
    if version:
        facets["version"] = DatasetVersionDatasetFacet(datasetVersion=version)

    provenance = {
        "repository_id": extra.get("repository_id"),
        "source_repository_id": extra.get("source_repository_id"),
        "source_revision": source_revision,
        "commit_sha": extra.get("commit_sha"),
        "commit_url": extra.get("commit_url"),
        "fingerprint": extra.get("fingerprint"),
        "source_config_name": extra.get("source_config_name") or extra.get("configuration"),
        "source_split": extra.get("source_split") or extra.get("split"),
        "row_count": extra.get("row_count"),
        "file_format": extra.get("file_format"),
    }
    if any(provenance.values()):
        facets["huggingface"] = _provenance_facet_cls()(**provenance)

    return Dataset(
        namespace=HF_NAMESPACE,
        name=canonical.removeprefix("hf://"),
        facets=facets,
    )
