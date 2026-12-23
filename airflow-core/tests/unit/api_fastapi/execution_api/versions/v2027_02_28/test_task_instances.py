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

from datetime import timedelta
from unittest import mock

import pytest

from airflow.api_fastapi.execution_api.routes import task_instances as task_instances_route
from airflow.sdk import Param, task
from airflow.utils.state import State

from tests_common.test_utils.db import clear_db_runs

pytestmark = pytest.mark.db_test

RUN_PATCH_BODY = {
    "state": "running",
    "hostname": "h",
    "unixname": "u",
    "pid": 1,
    "start_date": "2024-09-30T12:00:00Z",
}


@pytest.fixture
def old_ver_client(client):
    """Execution API version immediately before ``execution_timeout`` was added."""
    client.headers["Airflow-API-Version"] = "2026-10-30"
    return client


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_execution_timeout_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("execution_timeout" in context) == (version == "2027-02-28")


class TestExecutionTimeoutBackwardCompat:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture
    def stub_ti(self, dag_maker):
        with dag_maker("test_execution_timeout_compat_dag", serialized=True):

            @task.stub(execution_timeout=timedelta(seconds=90))
            def sleeper(): ...

            sleeper()

        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.flush()
        return ti

    def test_old_version_strips_execution_timeout(self, old_ver_client, stub_ti):
        response = old_ver_client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert "execution_timeout" not in response.json()

    def test_head_version_includes_execution_timeout(self, client, stub_ti):
        response = client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert response.json()["execution_timeout"] == 90.0


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_mapped_stub_arg_bindings_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    schemas = response.json()["components"]["schemas"]
    has_mapped = version == "2027-02-28"
    assert ("needs_mapped_length" in schemas["TIRunContext"]["properties"]) == has_mapped
    for kind in ("XComSequenceArgBinding", "ParamArgBinding", "KwargsArgBinding"):
        assert (kind in schemas) == has_mapped
    bindings = schemas["TaskArgBinding"]["discriminator"]["mapping"]
    assert set(bindings) == (
        {"xcom", "literal", "sequence", "param", "kwargs"} if has_mapped else {"xcom", "literal"}
    )


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_params_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("params" in context) == (version == "2027-02-28")


class TestParamsBackwardCompat:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture
    def stub_ti(self, dag_maker):
        with dag_maker("test_params_compat_dag", serialized=True, params={"region": Param("us")}):

            @task.stub
            def report(): ...

            report()

        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.flush()
        return ti

    def test_old_version_strips_params(self, old_ver_client, stub_ti):
        response = old_ver_client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert "params" not in response.json()

    def test_old_version_does_not_build_params(self, old_ver_client, stub_ti):
        """A stored param the API server cannot send does not fail a client that never reads it."""
        with mock.patch.object(
            task_instances_route, "get_params", autospec=True, side_effect=TypeError("not JSON")
        ) as get_params:
            response = old_ver_client.patch(
                f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY
            )
        assert response.status_code == 200
        get_params.assert_not_called()

    def test_head_version_includes_params(self, client, stub_ti):
        response = client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert response.json()["params"] == {
            "region": {
                "value": "us",
                "required": False,
                "description": None,
                "json_schema": {},
                "source": "dag",
            },
        }
