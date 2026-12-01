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
from fastapi import Request
from sqlalchemy import update

from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.models.callback import CallbackFetchMethod, ExecutorCallback
from airflow.models.dag import DagModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.team import Team
from airflow.models.xcom import XCOM_RETURN_KEY, XComModelV2
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk.definitions.callback import SyncCallback

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_dag_bundles, clear_db_runs, clear_db_teams, clear_db_xcom

pytestmark = pytest.mark.db_test


class TestOmittedMapIndexVersioning:
    """An omitted ``map_index`` on Get XCom read -1 before the 2027-02-28 API version."""

    @pytest.fixture(autouse=True)
    def dag_run(self, dag_maker, session):
        with dag_maker(dag_id="dag", serialized=True):
            PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
        dag_run = dag_maker.create_dagrun(run_id="runid")
        for ti in dag_run.get_task_instances(session=session):
            session.add(XComModelV2(key=XCOM_RETURN_KEY, value=ti.region_index, task_instance_id=ti.id))
        session.commit()
        return dag_run

    def test_old_version_reads_minus_one(self, client):
        client.headers["Airflow-API-Version"] = "2026-10-30"

        response = client.get(f"/execution/xcoms/dag/runid/mapped/{XCOM_RETURN_KEY}")

        assert response.status_code == 404
        assert response.json()["detail"]["message"].startswith("XCom with key='return_value' map_index=-1")

    def test_head_version_redirects_to_the_slice(self, client):
        response = client.get(f"/execution/xcoms/dag/runid/mapped/{XCOM_RETURN_KEY}", follow_redirects=False)

        assert response.status_code == 307
        assert response.headers["location"] == f"{XCOM_RETURN_KEY}/slice"


@pytest.mark.parametrize(
    "version",
    [pytest.param("2026-12-01", id="previous-version"), pytest.param("2027-02-28", id="new-version")],
)
class TestCallbackTokenTeamVersioning:
    """A callback token is scoped to its bundle's team on every API version."""

    @pytest.fixture
    def clean_db(self):
        def clear():
            clear_db_xcom()
            clear_db_runs()
            clear_db_dag_bundles()
            clear_db_teams()

        clear()
        yield
        clear()

    @pytest.fixture(autouse=True)
    def callback_token(self, clean_db, exec_app, dag_maker, session):
        """Create a team Dag and a global Dag, then authenticate as a callback of the team's bundle."""
        for dag_id, teams in (("team_dag", [Team(name="team_a")]), ("global_dag", [])):
            with dag_maker(dag_id=dag_id, session=session):
                EmptyOperator(task_id="task")
            dag_run = dag_maker.create_dagrun(run_id="runid")
            bundle = DagBundleModel(name=f"bundle-{dag_id}")
            bundle.teams.extend(teams)
            session.add(bundle)
            session.flush()
            session.execute(
                update(DagModel).where(DagModel.dag_id == dag_id).values(bundle_name=f"bundle-{dag_id}")
            )
            ti = dag_run.get_task_instance("task", session=session)
            session.add(XComModelV2(key="k", value="v", task_instance_id=ti.id))
        callback = ExecutorCallback(
            callback_def=SyncCallback("os.getpid", kwargs={}),
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
        )
        callback.bundle_name = "bundle-team_dag"
        session.add(callback)
        session.commit()

        async def authenticate(request: Request) -> TIToken:
            return TIToken(id=callback.id, claims=TIClaims(scope="execution"))

        exec_app.dependency_overrides[require_auth] = authenticate

    @pytest.mark.parametrize(
        ("dag_id", "method", "expected_status"),
        [
            pytest.param("team_dag", "get", 200, id="team-read"),
            pytest.param("team_dag", "post", 201, id="team-write"),
            pytest.param("team_dag", "delete", 200, id="team-delete"),
            pytest.param("global_dag", "get", 200, id="global-read"),
            pytest.param("global_dag", "post", 403, id="global-write"),
            pytest.param("global_dag", "delete", 403, id="global-delete"),
        ],
    )
    def test_callback_xcom_access(self, client, version, dag_id, method, expected_status):
        client.headers["Airflow-API-Version"] = version
        key = "new" if method == "post" else "k"
        kwargs = {"json": "w"} if method == "post" else {}

        with conf_vars({("core", "multi_team"): "True"}):
            response = getattr(client, method)(f"/execution/xcoms/{dag_id}/runid/task/{key}", **kwargs)

        assert response.status_code == expected_status, response.json()
