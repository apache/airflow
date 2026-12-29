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
"""Operator to synchronize local directories with Hugging Face Buckets."""

from __future__ import annotations

from typing import Any
from urllib.parse import urlsplit

from airflow.providers.common.compat.sdk import BaseOperator, Context
from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook


class HuggingFaceBucketOperator(BaseOperator):
    """Synchronize a local directory with a Hugging Face Bucket."""

    template_fields = ("source", "destination", "huggingface_conn_id")

    def __init__(
        self,
        *,
        source: str,
        destination: str,
        huggingface_conn_id: str | None = "huggingface_default",
        include: list[str] | None = None,
        exclude: list[str] | None = None,
        delete: bool = False,
        dry_run: bool = False,
        **kwargs: Any,
    ) -> None:
        """Configure a local-to-bucket upload or bucket-to-local download."""
        super().__init__(**kwargs)
        self.source = source
        self.destination = destination
        self.huggingface_conn_id = huggingface_conn_id
        self.include = include
        self.exclude = exclude
        self.delete = delete
        self._dry_run = dry_run

    def execute(self, context: Context) -> str:
        """Sync files and return the rendered Bucket URI."""
        source_is_bucket = _is_bucket_uri(self.source)
        destination_is_bucket = _is_bucket_uri(self.destination)
        if source_is_bucket == destination_is_bucket:
            raise ValueError("Exactly one of source and destination must be an hf://buckets/ URI")
        bucket_uri = self.source if source_is_bucket else self.destination
        if len(urlsplit(bucket_uri).path.strip("/").split("/")) < 2:
            raise ValueError("Bucket URIs must include a namespace and bucket name")
        if destination_is_bucket and self.delete and self.destination.endswith("/"):
            raise ValueError("delete=True requires a bucket destination prefix after the bucket name")
        bucket_uri = bucket_uri.rstrip("/")
        source = self.source.rstrip("/") if source_is_bucket else self.source
        destination = self.destination.rstrip("/") if destination_is_bucket else self.destination

        plan = HuggingFaceHook(self.huggingface_conn_id).sync_bucket(
            source,
            destination,
            include=self.include,
            exclude=self.exclude,
            delete=self.delete,
            dry_run=self._dry_run,
            quiet=True,
        )
        self.log.info("Bucket sync plan: %s", plan.summary())
        return bucket_uri


def _is_bucket_uri(value: str) -> bool:
    parsed = urlsplit(value)
    return parsed.scheme == "hf" and parsed.netloc == "buckets"
