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

import pytest

from airflow._shared.timezones import timezone
from airflow.models import DagModel, DagRun
from airflow.models.backfill import Backfill, BackfillDagRun
from airflow.utils.session import provide_session
from airflow.utils.state import DagRunState

from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.db import (
    clear_db_backfills,
    clear_db_dag_bundles,
    clear_db_dags,
    clear_db_runs,
    clear_db_serialized_dags,
)

pytestmark = pytest.mark.db_test

DAG_ID = "test_dag"
TASK_ID = "op1"
DAG2_ID = "test_dag2"
DAG3_ID = "test_dag3"


def _clean_db():
    clear_db_backfills()
    clear_db_runs()
    clear_db_dags()
    clear_db_serialized_dags()
    clear_db_dag_bundles()


@pytest.fixture(autouse=True)
def clean_db():
    yield
    _clean_db()


class TestBackfillEndpoint:
    @provide_session
    def _create_dag_models(self, *, count=3, dag_id_prefix="TEST_DAG", is_paused=False, session=None):
        dags = []
        for num in range(1, count + 1):
            dag_model = DagModel(
                dag_id=f"{dag_id_prefix}_{num}",
                bundle_name="testing",
                fileloc=f"/tmp/dag_{num}.py",
                is_stale=False,
                timetable_summary="0 0 * * *",
                is_paused=is_paused,
            )
            session.add(dag_model)
            dags.append(dag_model)
        return dags


class TestGetBackfillProgress(TestBackfillEndpoint):
    def test_should_response_200(self, test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        base_date = timezone.datetime(2024, 1, 1)
        backfill = Backfill(
            dag_id=dag.dag_id,
            from_date=base_date,
            to_date=base_date + timedelta(days=5),
        )
        session.add(backfill)
        session.flush()

        states = [
            DagRunState.SUCCESS,
            DagRunState.SUCCESS,
            DagRunState.FAILED,
            DagRunState.RUNNING,
            DagRunState.QUEUED,
        ]
        dag_runs = [
            DagRun(
                dag_id=dag.dag_id,
                run_id=f"backfill__{i}",
                logical_date=base_date + timedelta(days=i),
                state=state,
                run_type="scheduled",
            )
            for i, state in enumerate(states, start=1)
        ]
        session.add_all(dag_runs)
        session.flush()

        session.add_all(
            [
                *(
                    BackfillDagRun(
                        backfill_id=backfill.id,
                        dag_run_id=dr.id,
                        logical_date=dr.logical_date,
                        sort_ordinal=i,
                    )
                    for i, dr in enumerate(dag_runs, start=1)
                ),
                # Skipped slot with no DagRun should be excluded from total.
                BackfillDagRun(
                    backfill_id=backfill.id,
                    dag_run_id=None,
                    logical_date=base_date + timedelta(days=6),
                    sort_ordinal=6,
                    exception_reason="already exists",
                ),
            ]
        )
        session.commit()

        with assert_queries_count(4):
            response = test_client.get(f"/backfills/{backfill.id}/progress")
        assert response.status_code == 200
        assert response.json() == {"success": 2, "failed": 1, "total": 5}

    def test_empty_backfill_returns_zeros(self, test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        base_date = timezone.datetime(2024, 1, 1)
        backfill = Backfill(dag_id=dag.dag_id, from_date=base_date, to_date=base_date)
        session.add(backfill)
        session.commit()

        response = test_client.get(f"/backfills/{backfill.id}/progress")
        assert response.status_code == 200
        assert response.json() == {"success": 0, "failed": 0, "total": 0}

    def test_should_response_404(self, test_client):
        response = test_client.get("/backfills/999999/progress")
        assert response.status_code == 404
        assert response.json()["detail"] == "Backfill not found"

        response = test_client.get("/backfills", params={"max_active_runs_lte": 0})
        assert response.status_code == 200
        assert response.json()["backfills"] == []

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/backfills/1/progress")
        assert response.status_code == 401

    def test_unauthorized_hides_existence_as_404(self, unauthorized_test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        base_date = timezone.datetime(2024, 1, 1)
        backfill = Backfill(dag_id=dag.dag_id, from_date=base_date, to_date=base_date)
        session.add(backfill)
        session.commit()

        existing = unauthorized_test_client.get(f"/backfills/{backfill.id}/progress")
        unknown = unauthorized_test_client.get("/backfills/999999/progress")
        assert existing.status_code == 404
        assert (existing.status_code, existing.json()) == (unknown.status_code, unknown.json())
