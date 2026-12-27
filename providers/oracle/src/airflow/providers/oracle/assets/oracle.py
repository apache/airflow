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
"""Deprecated. Use :mod:`airflow.providers.oracle.oracledb.assets.oracle` instead."""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING

from airflow.utils.deprecation_tools import getattr_with_deprecation

if TYPE_CHECKING:
    from airflow.providers.oracle.oracledb.assets.oracle import (
        convert_asset_to_openlineage as convert_asset_to_openlineage,
        create_asset as create_asset,
        sanitize_uri as sanitize_uri,
    )

_DEPRECATED_IMPORTS = {
    "convert_asset_to_openlineage": "airflow.providers.oracle.oracledb.assets.oracle.convert_asset_to_openlineage",
    "create_asset": "airflow.providers.oracle.oracledb.assets.oracle.create_asset",
    "sanitize_uri": "airflow.providers.oracle.oracledb.assets.oracle.sanitize_uri",
}

# ``add_deprecated_classes`` can only redirect attributes of the current module since Airflow 3.1.
__getattr__ = functools.partial(getattr_with_deprecation, _DEPRECATED_IMPORTS, __name__, {}, "")
