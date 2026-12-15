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

from airflow.sdk.bases.xcom import BaseXCom
from airflow.sdk.coordinators._sidecar.context import SidecarContext
from airflow.sdk.coordinators._sidecar.jobs import assets, mapping, state_store, xcom
from airflow.sdk.coordinators._sidecar.task import build_task_sidecar_app, run_task_sidecar

from tests_common.test_utils.version_compat import AIRFLOW_V_3_3_PLUS

if not AIRFLOW_V_3_3_PLUS:
    pytest.skip("Coordinator is only compatible with Airflow >= 3.3.0", allow_module_level=True)


class _TaskXCom(BaseXCom):
    pass


def test_the_task_sidecar_runs_the_xcom_mapping_asset_and_state_store_jobs():
    assert dict(build_task_sidecar_app().handlers) == {
        **xcom.router.handlers,
        **mapping.router.handlers,
        **assets.router.handlers,
        **state_store.router.handlers,
    }


@patch("airflow.sdk.execution_time.xcom.XCom", _TaskXCom)
@patch("airflow.sdk.coordinators._sidecar.task.serve", autospec=True)
def test_the_task_sidecar_serves_with_the_task_s_xcom_backend(mock_serve):
    run_task_sidecar()

    app, ctx = mock_serve.call_args.args
    assert app == build_task_sidecar_app()
    assert ctx == SidecarContext(xcom=_TaskXCom)
