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
from airflow_google_provider_resource_cleanup.handlers import dataform


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("asset_type", "resource_path"),
    [
        pytest.param(
            "dataform.googleapis.com/WorkflowInvocation",
            "projects/test-project/locations/us-central1/repositories/test-repo/workflowInvocations/inv1",
            id="workflow-invocation",
        ),
        pytest.param(
            "dataform.googleapis.com/Workspace",
            "projects/test-project/locations/us-central1/repositories/test-repo/workspaces/ws1",
            id="workspace",
        ),
        pytest.param(
            "dataform.googleapis.com/WorkflowConfig",
            "projects/test-project/locations/us-central1/repositories/test-repo/workflowConfigs/wc1",
            id="workflow-config",
        ),
        pytest.param(
            "dataform.googleapis.com/ReleaseConfig",
            "projects/test-project/locations/us-central1/repositories/test-repo/releaseConfigs/rc1",
            id="release-config",
        ),
        pytest.param(
            "dataform.googleapis.com/Repository",
            "projects/test-project/locations/us-central1/repositories/test-repo",
            id="repository",
        ),
    ],
)
@patch.object(dataform, "curl", autospec=True)
async def test_delete_dataform_resource_passes_log_prefix_as_keyword(mock_curl, asset_type, resource_path):
    await dataform.DataformDeleteHandler.DELETERS[asset_type](
        {"name": f"//dataform.googleapis.com/{resource_path}"}, "[1/1] "
    )

    mock_curl.assert_awaited_once_with(
        f"https://dataform.googleapis.com/v1/{resource_path}",
        log_prefix="[1/1] ",
    )
