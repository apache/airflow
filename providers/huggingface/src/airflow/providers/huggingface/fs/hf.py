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
"""Resolve hf:// paths using the credentials of an Airflow connection."""

from __future__ import annotations

from typing import TYPE_CHECKING

from packaging.version import Version

if TYPE_CHECKING:
    from huggingface_hub import HfFileSystem

schemes = ["hf"]


def get_fs(conn_id: str | None, storage_options: dict[str, object] | None = None) -> HfFileSystem:
    """Build a Hub filesystem using the same authentication rules as HuggingFaceHook."""
    if storage_options:
        raise ValueError("The hf filesystem does not accept storage options. Use a Hugging Face connection.")

    # Filesystem discovery runs for other providers' paths too.
    from huggingface_hub import __version__ as hub_version

    if Version(hub_version) < Version("1.6.0"):
        from airflow.exceptions import AirflowOptionalProviderFeatureException

        raise AirflowOptionalProviderFeatureException(
            "Reading Hugging Face Buckets with ObjectStoragePath requires huggingface-hub >= 1.6.0."
        )

    from huggingface_hub import HfFileSystem

    from airflow.providers.huggingface.hooks.huggingface import HuggingFaceHook

    token = HuggingFaceHook(huggingface_conn_id=conn_id).get_token()
    return HfFileSystem(token=token, skip_instance_cache=True)
