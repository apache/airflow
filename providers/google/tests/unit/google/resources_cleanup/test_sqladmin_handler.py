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

from unittest.mock import patch

import pytest
from airflow_google_provider_resource_cleanup.handlers import sqladmin


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("asset_type", "name", "expected_cmd"),
    [
        pytest.param(
            "sqladmin.googleapis.com/Instance",
            "//cloudsql.googleapis.com/projects/my-project/instances/my-instance",
            "gcloud sql instances delete my-instance --project=my-project --quiet",
            id="instance",
        ),
        pytest.param(
            "sqladmin.googleapis.com/Backup",
            "//cloudsql.googleapis.com/projects/my-project/backups/my-backup",
            "gcloud sql backups delete projects/my-project/backups/my-backup --project=my-project --quiet",
            id="backup",
        ),
        pytest.param(
            "sqladmin.googleapis.com/BackupRun",
            "//cloudsql.googleapis.com/projects/my-project/instances/my-instance/backupRuns/789012",
            "gcloud sql backups delete 789012 --instance=my-instance --project=my-project --quiet",
            id="backup-run",
        ),
    ],
)
@patch.object(sqladmin, "run_command_async", autospec=True)
async def test_delete_resource_runs_gcloud_command(mock_run_command_async, asset_type, name, expected_cmd):
    await sqladmin.CloudSQLDeleteHandler.DELETERS[asset_type](
        {"name": name, "assetType": asset_type}, "[1/1] "
    )

    mock_run_command_async.assert_awaited_once_with(expected_cmd, "[1/1] ")
