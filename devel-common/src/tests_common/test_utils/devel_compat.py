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
Access to the shared-library code of the Airflow version under test.

Production code uses the copy of each ``shared/`` distribution vendored into the release
(``airflow._shared.<name>``, ``airflow.sdk._shared.<name>``), or the module it lived in before it
was moved to ``shared/``. Test helpers must use the same copy: the standalone ``airflow_shared``
package is built from ``main``, is a different module object even on ``main``, and in
compatibility tests is a different version than the installed release.
"""

from __future__ import annotations

import importlib
from collections.abc import Callable
from typing import Any


def get_default_sensitive_fields() -> frozenset[str]:
    try:
        from airflow._shared.secrets_masker import DEFAULT_SENSITIVE_FIELDS
    except ImportError:  # Airflow 3.0
        from airflow.sdk.execution_time.secrets_masker import DEFAULT_SENSITIVE_FIELDS  # type: ignore[no-redef]
    return DEFAULT_SENSITIVE_FIELDS


def import_string(dotted_path: str) -> Any:
    try:
        from airflow._shared.module_loading import import_string as _import_string
    except ImportError:  # Airflow < 3.2
        from airflow.utils.module_loading import import_string as _import_string  # type: ignore[no-redef]
    return _import_string(dotted_path)


def get_grouped_entry_points_caches() -> list[Callable[..., Any]]:
    """Return every cached ``_get_grouped_entry_points`` the Airflow under test may call."""
    caches = []
    for module_name in ("airflow._shared.module_loading", "airflow.sdk._shared.module_loading"):
        try:
            caches.append(importlib.import_module(module_name)._get_grouped_entry_points)
        except (ImportError, AttributeError):
            continue
    if not caches:
        # Airflow < 3.2. Only reached there: from 3.2 this name is a deprecated alias.
        from airflow.utils.entry_points import _get_grouped_entry_points

        caches.append(_get_grouped_entry_points)
    return caches
