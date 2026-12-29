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
"""Tests for Hugging Face Bucket synchronization."""

from __future__ import annotations

from unittest.mock import patch

import pytest

from airflow.providers.huggingface.operators.buckets import HuggingFaceBucketOperator
from airflow.sdk import DAG


@pytest.mark.parametrize(
    ("source", "destination", "bucket_uri"),
    [
        ("/tmp/local", "hf://buckets/org/checkpoints/run", "hf://buckets/org/checkpoints/run"),
        ("hf://buckets/org/checkpoints/run", "/tmp/local", "hf://buckets/org/checkpoints/run"),
    ],
    ids=["upload", "download"],
)
def test_bucket_operator_syncs_both_directions(source, destination, bucket_uri):
    with patch("airflow.providers.huggingface.operators.buckets.HuggingFaceHook", autospec=True) as hook:
        with DAG(dag_id="bucket_sync", schedule=None):
            operator = HuggingFaceBucketOperator(task_id="sync", source=source, destination=destination)
            operator.render_template_fields({})

        result = operator.execute({})

    assert result == bucket_uri
    hook.return_value.sync_bucket.return_value.summary.assert_called_once_with()
    hook.return_value.sync_bucket.assert_called_once_with(
        source,
        destination,
        include=None,
        exclude=None,
        delete=False,
        dry_run=False,
        quiet=True,
    )


def test_bucket_operator_passes_filters_dry_run_and_delete():
    with patch("airflow.providers.huggingface.operators.buckets.HuggingFaceHook", autospec=True) as hook:
        operator = HuggingFaceBucketOperator(
            task_id="sync",
            source="/tmp/local",
            destination="hf://buckets/org/data",
            include=["*.parquet"],
            exclude=["*.tmp"],
            delete=True,
            dry_run=True,
            huggingface_conn_id="hf_test",
        )

        operator.execute({})

    hook.assert_called_once_with("hf_test")
    hook.return_value.sync_bucket.return_value.summary.assert_called_once_with()
    hook.return_value.sync_bucket.assert_called_once_with(
        "/tmp/local",
        "hf://buckets/org/data",
        include=["*.parquet"],
        exclude=["*.tmp"],
        delete=True,
        dry_run=True,
        quiet=True,
    )


def test_bucket_operator_rejects_delete_at_bucket_root():
    operator = HuggingFaceBucketOperator(
        task_id="sync",
        source="/tmp/local",
        destination="hf://buckets/org/bucket/",
        delete=True,
    )

    with patch("airflow.providers.huggingface.operators.buckets.HuggingFaceHook", autospec=True) as hook:
        with pytest.raises(ValueError, match="delete=True requires a bucket destination prefix"):
            operator.execute({})

    hook.assert_not_called()


def test_bucket_operator_allows_delete_at_explicit_bucket_root():
    with patch("airflow.providers.huggingface.operators.buckets.HuggingFaceHook", autospec=True) as hook:
        operator = HuggingFaceBucketOperator(
            task_id="sync",
            source="/tmp/local",
            destination="hf://buckets/org/bucket",
            delete=True,
        )

        result = operator.execute({})

    assert result == "hf://buckets/org/bucket"
    hook.return_value.sync_bucket.assert_called_once_with(
        "/tmp/local",
        "hf://buckets/org/bucket",
        include=None,
        exclude=None,
        delete=True,
        dry_run=False,
        quiet=True,
    )


@pytest.mark.parametrize(
    ("source", "destination", "message"),
    [
        ("/tmp/one", "/tmp/two", "Exactly one of source and destination must be an hf://buckets/ URI"),
        (
            "hf://buckets/org/one",
            "hf://buckets/org/two",
            "Exactly one of source and destination must be an hf://buckets/ URI",
        ),
        ("hf://buckets/one", "/tmp/local", "Bucket URIs must include a namespace and bucket name"),
        (
            "/tmp/local",
            "hf://datasets/org/data",
            "Exactly one of source and destination must be an hf://buckets/ URI",
        ),
    ],
)
def test_bucket_operator_rejects_invalid_source_destination(source, destination, message):
    with DAG(dag_id="invalid_bucket_sync", schedule=None):
        operator = HuggingFaceBucketOperator(task_id="sync", source=source, destination=destination)
        operator.render_template_fields({})

    with pytest.raises(ValueError, match=message):
        operator.execute({})


def test_bucket_operator_validates_and_returns_rendered_bucket_uri():
    with patch("airflow.providers.huggingface.operators.buckets.HuggingFaceHook", autospec=True):
        with DAG(dag_id="templated_bucket_sync", schedule=None):
            operator = HuggingFaceBucketOperator(
                task_id="sync",
                source="/tmp/checkpoints",
                destination="hf://buckets/org/ckpt/{{ ds }}",
            )
            operator.render_template_fields({"ds": "2026-12-17"})

        result = operator.execute({})

    assert result == "hf://buckets/org/ckpt/2026-12-17"
