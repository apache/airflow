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

from unittest.mock import patch
from urllib.parse import urlsplit, urlunsplit

import pytest

from airflow.providers.huggingface import __version__ as provider_version
from airflow.providers.huggingface.assets.huggingface import (
    _provenance_facet_cls,
    _sanitize_uri_string,
    convert_asset_to_openlineage,
    create_asset,
    sanitize_uri,
)

from tests_common.test_utils.markers import skip_if_not_installed


def test_sanitize_dataset_asset_uri_string_and_airflow_split_result():
    uri = "hf://datasets/org/example/"
    assert _sanitize_uri_string(uri) == "hf://datasets/org/example"
    normalized = sanitize_uri(urlsplit(uri))
    assert urlunsplit(normalized) == "hf://datasets/org/example"
    asset = create_asset(repo_id="org/example", extra={"source": "test"})
    assert asset.uri == "hf://datasets/org/example"


@pytest.mark.parametrize("uri", ["hf://org/model", "hf://spaces/org/app"])
def test_non_dataset_hub_asset_uris_pass_through(uri):
    assert _sanitize_uri_string(uri) == uri
    normalized = sanitize_uri(urlsplit(uri))
    assert urlunsplit(normalized) == uri


def test_airflow_asset_factory_and_openlineage_converter_signatures():
    extra = {"owner": "unit-test"}
    asset_kwargs = {"repo_id": "org/example"}
    asset = create_asset(**asset_kwargs, extra=extra)
    assert asset.uri == "hf://datasets/org/example"
    assert asset.extra == extra

    lineage_context = object()
    with patch(
        "airflow.providers.common.compat.openlineage.facet.Dataset", autospec=True
    ) as openlineage_dataset:
        converted = convert_asset_to_openlineage(asset, lineage_context)
    openlineage_dataset.assert_called_once_with(
        namespace="https://huggingface.co", name="datasets/org/example", facets={}
    )
    assert converted is openlineage_dataset.return_value


@skip_if_not_installed("openlineage.client")
def test_huggingface_facet_schema_url_matches_repository_path():
    assert _provenance_facet_cls()._get_schema() == (
        "https://raw.githubusercontent.com/apache/airflow/"
        f"providers-huggingface/{provider_version}/"
        "providers/huggingface/src/airflow/providers/huggingface/assets/"
        "HuggingFaceDatasetFacet.json"
    )


@skip_if_not_installed("openlineage.client")
def test_openlineage_converter_includes_published_commit_version():
    asset = create_asset(
        repo_id="org/example",
        extra={
            "commit_sha": "abc123",
            "source_repository_id": "org/source",
            "source_revision": "rev456",
            "source_config_name": "en",
            "source_split": "train",
            "row_count": 50000,
            "file_format": "parquet",
        },
    )
    converted = convert_asset_to_openlineage(asset, object())

    assert converted.facets["version"].datasetVersion == "abc123"
    assert converted.facets["huggingface"].source_repository_id == "org/source"
    assert converted.facets["huggingface"].source_revision == "rev456"
    assert converted.facets["huggingface"].source_config_name == "en"
    assert converted.facets["huggingface"].source_split == "train"
    assert converted.facets["huggingface"].row_count == 50000
    assert converted.facets["huggingface"].file_format == "parquet"


@skip_if_not_installed("openlineage.client")
def test_openlineage_converter_facet_can_be_serialized():
    from openlineage.client.serde import Serde

    asset = create_asset(repo_id="org/example", extra={"source_revision": "rev456"})
    converted = convert_asset_to_openlineage(asset, object())

    serialized = Serde.to_json(converted)

    assert '"_producer"' in serialized
    assert '"_schemaURL"' in serialized


def test_rejects_malformed_dataset_asset_uri():
    with pytest.raises(ValueError, match="Invalid Hugging Face dataset asset URI"):
        sanitize_uri(urlsplit("hf://datasets/"))
