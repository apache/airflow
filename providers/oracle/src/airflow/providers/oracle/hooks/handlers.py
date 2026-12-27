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
"""Deprecated. Use :mod:`airflow.providers.oracle.oracledb.hooks.handlers` instead."""

from __future__ import annotations

import functools
from typing import TYPE_CHECKING

from airflow.utils.deprecation_tools import getattr_with_deprecation

if TYPE_CHECKING:
    from airflow.providers.oracle.oracledb.hooks.handlers import (
        fetch_all_handler as fetch_all_handler,
        fetch_one_handler as fetch_one_handler,
    )

_DEPRECATED_IMPORTS = {
    "fetch_all_handler": "airflow.providers.oracle.oracledb.hooks.handlers.fetch_all_handler",
    "fetch_one_handler": "airflow.providers.oracle.oracledb.hooks.handlers.fetch_one_handler",
}

# ``add_deprecated_classes`` can only redirect attributes of the current module since Airflow 3.1.
__getattr__ = functools.partial(getattr_with_deprecation, _DEPRECATED_IMPORTS, __name__, {}, "")
