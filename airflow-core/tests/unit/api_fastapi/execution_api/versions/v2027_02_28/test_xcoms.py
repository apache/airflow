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

from uuid import uuid4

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
from airflow.utils.state import TaskInstanceState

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


class TestRegionFilterParamsVersioning:
    """``region_id`` and ``region_index`` on Get XCom are part of the API from the 2027-02-28 version on."""

    @staticmethod
    def _get_xcom_query_params(client, version: str) -> set[str]:
        schema = client.get(f"/execution/openapi.json?version={version}").json()
        operation = schema["paths"]["/xcoms/{dag_id}/{run_id}/{task_id}/{key}"]["get"]
        return {parameter["name"] for parameter in operation["parameters"] if parameter["in"] == "query"}

    @pytest.mark.parametrize(
        ("version", "expected_params"),
        [
            ("2026-12-01", set()),
            ("2027-02-28", {"region_id", "region_index"}),
        ],
    )
    def test_region_params_versioning(self, client, version, expected_params):
        assert self._get_xcom_query_params(client, version) & {"region_id", "region_index"} == expected_params

    @pytest.mark.parametrize(
        ("params", "status_code"),
        [
            pytest.param({"region_id": str(uuid4()), "region_index": 1}, 404, id="region-and-pass"),
            pytest.param({"region_id": str(uuid4())}, 400, id="region-without-a-pass"),
            pytest.param({"region_index": 1}, 400, id="pass-without-a-region"),
        ],
    )
    def test_a_request_of_the_previous_version_that_names_a_region_is_still_checked(
        self, client, create_task_instance, session, params, status_code
    ):
        """
        The version change only takes the two parameters out of the previous version's schema. A
        request that sends them anyway is answered as on this version: dropping them would answer
        with the task's top-level value, which is not the value the client named.
        """
        ti = create_task_instance()
        session.add(XComModelV2(key="xcom_1", value="top-level", task_instance_id=ti.id))
        session.commit()
        client.headers["Airflow-API-Version"] = "2026-12-01"

        response = client.get(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1", params=params)

        assert response.headers["Airflow-API-Version"] == "2026-12-01"
        assert response.status_code == status_code, response.json()


class TestTryNumberFilterParamVersioning:
    """``try_number`` on Get XCom is part of the API from the 2027-02-28 version on."""

    @pytest.mark.parametrize(
        ("version", "is_try_number_expected"),
        [("2026-12-01", False), ("2027-02-28", True)],
    )
    def test_try_number_param_versioning(self, client, version, is_try_number_expected):
        query_params = TestRegionFilterParamsVersioning._get_xcom_query_params(client, version)

        assert ("try_number" in query_params) is is_try_number_expected

    def test_a_request_of_the_previous_version_that_names_a_try_number_is_still_answered_from_it(
        self, client, create_task_instance, session
    ):
        """
        The version change only takes the parameter out of the previous version's schema. A request
        that sends it anyway is answered as on this version: dropping it would answer with the value
        of the current attempt, which is not the value the client named.
        """
        failed_attempt = create_task_instance(state=TaskInstanceState.UP_FOR_RETRY)
        session.add(XComModelV2(key="xcom_1", value="first attempt", task_instance_id=failed_attempt.id))
        failed_attempt.prepare_db_for_next_try(session)
        session.commit()
        client.headers["Airflow-API-Version"] = "2026-12-01"

        response = client.get(
            f"/execution/xcoms/{failed_attempt.dag_id}/{failed_attempt.run_id}/{failed_attempt.task_id}/xcom_1",
            params={"try_number": failed_attempt.try_number},
        )

        assert response.headers["Airflow-API-Version"] == "2026-12-01"
        assert response.json() == {"key": "xcom_1", "value": "first attempt"}
