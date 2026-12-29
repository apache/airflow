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

import importlib

import pytest

DEPRECATED_MODULE = "airflow.providers.oracle.assets.oracle"
NEW_MODULE = "airflow.providers.oracle.oracledb.assets.oracle"


@pytest.mark.parametrize(
    "name",
    [
        "convert_asset_to_openlineage",
        "create_asset",
        "sanitize_uri",
    ],
)
def test_deprecated_import_redirects_to_oracledb(name):
    deprecated_module = importlib.import_module(DEPRECATED_MODULE)

    with pytest.warns((DeprecationWarning, FutureWarning), match=f"{NEW_MODULE}.{name}"):
        deprecated_attribute = getattr(deprecated_module, name)

    assert deprecated_attribute is getattr(importlib.import_module(NEW_MODULE), name)
