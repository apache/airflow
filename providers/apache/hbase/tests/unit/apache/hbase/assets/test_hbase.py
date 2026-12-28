#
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

import pytest

from airflow.providers.apache.hbase.assets.hbase import Asset, build_hbase_table_asset


@pytest.mark.parametrize(
    ("kwargs", "expected_uri"),
    [
        ({"host": "hbase", "table_name": "orders"}, "hbase://hbase:9090/orders"),
        (
            {"host": "hbase.example.com", "port": 9091, "table_name": "sales:orders"},
            "hbase://hbase.example.com:9091/sales:orders",
        ),
    ],
)
def test_build_hbase_table_asset(kwargs, expected_uri):
    asset = build_hbase_table_asset(**kwargs)

    assert isinstance(asset, Asset)
    assert asset.uri == expected_uri


@pytest.mark.parametrize("kwargs", [{}, {"table_name": ""}])
def test_build_hbase_table_asset_requires_table_name(kwargs):
    with pytest.raises(ValueError, match="table_name cannot be empty"):
        build_hbase_table_asset(host="hbase", **kwargs)
