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
"""
Cadwyn ``VersionBundle`` for the YAML Dag format keyed by ``$schema``.

The ``cadwyn_core`` import is deferred, so importing this package does not pull
it in. Versions are newest-first. Each version's changes live in its own
``vYYYY_MM_DD`` module.
"""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from cadwyn_core import VersionBundle


@functools.cache
def get_bundle() -> VersionBundle:
    """Build the format's ``VersionBundle`` lazily (newest-to-oldest)."""
    from cadwyn_core import HeadVersion, Version, VersionBundle

    from airflow.sdk.importers.yaml_importer.versions.v2027_02_28 import (
        AddDagDocMdFile,
        AddEnvsubMarker,
        AddImportMarker,
        AddNestedImportPaths,
        AddTaskGroups,
        AddTaskMapping,
        FlattenKeyedXComReference,
    )

    return VersionBundle(
        HeadVersion(),
        Version(
            "2027-02-28",
            AddDagDocMdFile,
            AddEnvsubMarker,
            AddImportMarker,
            AddNestedImportPaths,
            AddTaskGroups,
            AddTaskMapping,
            FlattenKeyedXComReference,
        ),
        Version("2026-10-30"),
    )
