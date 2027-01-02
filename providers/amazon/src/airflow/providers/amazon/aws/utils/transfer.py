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
"""Utilities shared by Amazon transfer operators."""

from __future__ import annotations

from airflow.providers.amazon.aws.utils.deprecation import NEXT_MAJOR_VERSION, warn_deprecated
from airflow.providers.common.io import folder_markers


def strip_overlapping_folder_markers(keys: list[str]) -> tuple[list[str], list[str]]:
    """
    Drop trailing-slash keys that are strict prefixes of other listed keys.

    Deprecated, use
    :func:`airflow.providers.common.io.folder_markers.strip_overlapping_folder_markers` instead.
    """
    warn_deprecated(
        "`airflow.providers.amazon.aws.utils.transfer.strip_overlapping_folder_markers` is deprecated. "
        "Use `airflow.providers.common.io.folder_markers.strip_overlapping_folder_markers` instead.",
        removal_version=NEXT_MAJOR_VERSION,
    )
    return folder_markers.strip_overlapping_folder_markers(keys)
