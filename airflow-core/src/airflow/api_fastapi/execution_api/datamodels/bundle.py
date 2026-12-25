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

from typing import Any

from airflow.api_fastapi.core_api.base import StrictBaseModel


class BundleManifestResponse(StrictBaseModel):
    """Manifest of one published version of a Dag bundle."""

    manifest: dict[str, Any]


class BundleManifestPutBody(StrictBaseModel):
    """Request body for publishing the manifest of a bundle version."""

    manifest: dict[str, Any]


class BundleManifestPutResponse(StrictBaseModel):
    """The manifest stored for a bundle version, and whether the request created it."""

    manifest: dict[str, Any]
    created: bool


class BundleRefResponse(StrictBaseModel):
    """Release reference of a Dag bundle, with the revision a replacement must name."""

    payload: dict[str, Any]
    revision: int


class BundleRefPutBody(StrictBaseModel):
    """Request body for replacing a bundle's release reference if it is still at ``expected_revision``."""

    payload: dict[str, Any]
    expected_revision: int | None
