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

from unittest.mock import create_autospec, patch

import pytest
from airflow_google_provider_resource_cleanup.handlers import bigtable
from google.api_core import exceptions
from google.cloud.bigtable_admin_v2 import BigtableInstanceAdminAsyncClient, BigtableTableAdminAsyncClient

pytestmark = pytest.mark.anyio

TABLE = {
    "name": "//bigtableadmin.googleapis.com/projects/p/instances/inst1/tables/tbl1",
    "assetType": "bigtableadmin.googleapis.com/Table",
}


def test_bigtable_handler_deleters_match_deletion_order():
    handler = bigtable.BigtableDeleteHandler()
    assert set(handler.DELETERS.keys()) == set(handler.DELETION_ORDER)
    assert handler.DELETION_ORDER == [
        "bigtableadmin.googleapis.com/Table",
        "bigtableadmin.googleapis.com/Cluster",
        "bigtableadmin.googleapis.com/Instance",
    ]


@pytest.mark.parametrize(
    ("client_getter", "client_class", "method_name", "deleter", "resource_name", "expected_name"),
    [
        pytest.param(
            "_get_table_admin_client",
            BigtableTableAdminAsyncClient,
            "delete_table",
            bigtable._delete_table,
            "//bigtableadmin.googleapis.com/projects/p/instances/inst1/tables/tbl1",
            "projects/p/instances/inst1/tables/tbl1",
            id="table",
        ),
        pytest.param(
            "_get_instance_admin_client",
            BigtableInstanceAdminAsyncClient,
            "delete_cluster",
            bigtable._delete_cluster,
            "//bigtableadmin.googleapis.com/projects/p/instances/inst1/clusters/cl1",
            "projects/p/instances/inst1/clusters/cl1",
            id="cluster",
        ),
        pytest.param(
            "_get_instance_admin_client",
            BigtableInstanceAdminAsyncClient,
            "delete_instance",
            bigtable._delete_instance,
            "//bigtableadmin.googleapis.com/projects/p/instances/inst1",
            "projects/p/instances/inst1",
            id="instance",
        ),
    ],
)
async def test_delete_resource_success(
    client_getter, client_class, method_name, deleter, resource_name, expected_name
):
    mock_client = create_autospec(client_class, instance=True)
    with patch.object(bigtable, client_getter, autospec=True, return_value=mock_client):
        result = await deleter({"name": resource_name}, "[1/1] ")

    assert result is True
    getattr(mock_client, method_name).assert_awaited_once_with(name=expected_name)


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        pytest.param(exceptions.NotFound("Table not found"), True, id="not-found"),
        pytest.param(exceptions.FailedPrecondition("Table in use"), False, id="failed-precondition"),
        pytest.param(RuntimeError("Connection error"), False, id="generic-error"),
    ],
)
@patch.object(bigtable, "_get_table_admin_client", autospec=True)
async def test_delete_resource_handles_errors(mock_get_client, error, expected):
    mock_client = create_autospec(BigtableTableAdminAsyncClient, instance=True)
    mock_client.delete_table.side_effect = error
    mock_get_client.return_value = mock_client

    result = await bigtable._delete_table(TABLE, "[1/1] ")

    assert result is expected
