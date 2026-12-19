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

from airflow._shared.timezones import timezone
from airflow.models import DagModel, DagRun
from airflow.models.backfill import Backfill, BackfillDagRun, ReprocessBehavior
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
from tests_common.test_utils.format_datetime import from_datetime_to_zulu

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


class TestListBackfills(TestBackfillEndpoint):
    @pytest.mark.parametrize(
        ("test_params", "response_params", "total_entries"),
        [
            ({}, ["backfill1", "backfill2", "backfill3"], 3),
            ({"active": True}, ["backfill2", "backfill3"], 2),
            ({"active": False}, ["backfill1"], 1),
            ({"dag_id": "", "active": True}, ["backfill2", "backfill3"], 2),
            ({"dag_id": "", "active": False}, ["backfill1"], 1),
            ({"dag_id": ""}, ["backfill1", "backfill2", "backfill3"], 3),
            ({"dag_id": "TEST_DAG_1", "active": True}, [], 0),
            ({"dag_id": "TEST_DAG_1", "active": False}, ["backfill1"], 1),
            ({"dag_id": "TEST_DAG_1"}, ["backfill1"], 1),
        ],
    )
    def test_should_response_200(
        self, test_params, response_params, total_entries, test_client, session, testing_dag_bundle
    ):
        dags = self._create_dag_models()
        from_date = timezone.utcnow()
        to_date = timezone.utcnow()
        completed_at = timezone.utcnow()
        backfill0 = Backfill(
            dag_id=dags[0].dag_id, from_date=from_date, to_date=to_date, completed_at=completed_at
        )
        backfill1 = Backfill(dag_id=dags[1].dag_id, from_date=from_date, to_date=to_date)
        backfill2 = Backfill(dag_id=dags[2].dag_id, from_date=from_date, to_date=to_date, is_paused=True)
        backfills = [backfill0, backfill1, backfill2]
        session.add_all(backfills)
        session.commit()
        backfill_responses = {
            "backfill1": {
                "completed_at": from_datetime_to_zulu(completed_at),
                "created_at": mock.ANY,
                "dag_display_name": "TEST_DAG_1",
                "dag_id": "TEST_DAG_1",
                "dag_run_conf": {},
                "from_date": from_datetime_to_zulu(from_date),
                "id": backfills[0].id,
                "is_paused": False,
                "reprocess_behavior": "none",
                "max_active_runs": 10,
                "to_date": from_datetime_to_zulu(to_date),
                "updated_at": mock.ANY,
            },
            "backfill2": {
                "completed_at": None,
                "created_at": mock.ANY,
                "dag_display_name": "TEST_DAG_2",
                "dag_id": "TEST_DAG_2",
                "dag_run_conf": {},
                "from_date": from_datetime_to_zulu(from_date),
                "id": backfills[1].id,
                "is_paused": False,
                "reprocess_behavior": "none",
                "max_active_runs": 10,
                "to_date": from_datetime_to_zulu(to_date),
                "updated_at": mock.ANY,
            },
            "backfill3": {
                "completed_at": None,
                "created_at": mock.ANY,
                "dag_display_name": "TEST_DAG_3",
                "dag_id": "TEST_DAG_3",
                "dag_run_conf": {},
                "from_date": from_datetime_to_zulu(from_date),
                "id": backfills[2].id,
                "is_paused": True,
                "reprocess_behavior": "none",
                "max_active_runs": 10,
                "to_date": from_datetime_to_zulu(to_date),
                "updated_at": mock.ANY,
            },
        }
        expected_response = []
        for backfill in response_params:
            expected_response.append(backfill_responses[backfill])
        with assert_queries_count(3 if test_params.get("dag_id") is None else 4):
            response = test_client.get("/backfills", params=test_params)
        assert response.status_code == 200
        assert response.json() == {
            "backfills": expected_response,
            "total_entries": total_entries,
        }

    def test_list_backfill_by_start_end_date(self, test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        from_date = timezone.utcnow()
        b1 = Backfill(dag_id=dag.dag_id, from_date=from_date, to_date=from_date)
        other_date = from_date + timedelta(days=1)
        b2 = Backfill(dag_id=dag.dag_id, from_date=other_date, to_date=other_date)
        session.add_all([b1, b2])
        session.commit()

        response = test_client.get(
            "/backfills",
            params={
                "from_date_gte": from_datetime_to_zulu(other_date),
                "to_date_lte": from_datetime_to_zulu(other_date),
            },
        )
        assert response.status_code == 200
        assert [each["id"] for each in response.json()["backfills"]] == [b2.id]

    def test_list_backfill_by_completed_at(self, test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        from_date = timezone.utcnow()
        b1 = Backfill(dag_id=dag.dag_id, from_date=from_date, to_date=from_date)
        other_completed_at = timezone.utcnow() + timedelta(days=1)
        b2 = Backfill(
            dag_id=dag.dag_id, from_date=from_date, to_date=from_date, completed_at=other_completed_at
        )
        session.add_all([b1, b2])
        session.commit()

        # b1's completed_at is NULL, so it never matches a bound
        response = test_client.get(
            "/backfills", params={"completed_at_gte": from_datetime_to_zulu(other_completed_at)}
        )
        assert response.status_code == 200
        assert [each["id"] for each in response.json()["backfills"]] == [b2.id]

    def test_list_backfill_by_created_at(self, test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        from_date = timezone.utcnow()
        b1 = Backfill(dag_id=dag.dag_id, from_date=from_date, to_date=from_date)
        other_created_at = timezone.utcnow() - timedelta(days=1)
        b2 = Backfill(dag_id=dag.dag_id, from_date=from_date, to_date=from_date, created_at=other_created_at)
        session.add_all([b1, b2])
        session.commit()

        # b1's created_at defaults to ~now, b2's is 1 day in the past
        response = test_client.get(
            "/backfills", params={"created_at_lte": from_datetime_to_zulu(other_created_at)}
        )
        assert response.status_code == 200
        assert [each["id"] for each in response.json()["backfills"]] == [b2.id]

    def test_list_backfill_by_reprocess_behavior(self, test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        from_date = timezone.utcnow()
        b1 = Backfill(dag_id=dag.dag_id, from_date=from_date, to_date=from_date)
        b2 = Backfill(
            dag_id=dag.dag_id,
            from_date=from_date,
            to_date=from_date,
            reprocess_behavior=ReprocessBehavior.COMPLETED,
        )
        session.add_all([b1, b2])
        session.commit()

        response = test_client.get("/backfills", params={"reprocess_behavior": "completed"})
        assert response.status_code == 200
        assert [each["id"] for each in response.json()["backfills"]] == [b2.id]

    def test_list_backfill_by_max_active_runs(self, test_client, session, testing_dag_bundle):
        (dag,) = self._create_dag_models(count=1)
        from_date = timezone.utcnow()
        b1 = Backfill(dag_id=dag.dag_id, from_date=from_date, to_date=from_date)  # default max_active_runs=10
        b2 = Backfill(dag_id=dag.dag_id, from_date=from_date, to_date=from_date, max_active_runs=3)
        session.add_all([b1, b2])
        session.commit()

        response = test_client.get("/backfills", params={"max_active_runs_lte": 5})
        assert response.status_code == 200
        assert [each["id"] for each in response.json()["backfills"]] == [b2.id]

        response = test_client.get("/backfills", params={"max_active_runs_lte": 0})
        assert response.status_code == 200
        assert response.json()["backfills"] == []

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/backfills", params={})
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/backfills", params={})
        assert response.status_code == 403

    @mock.patch("airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids")
    def test_should_only_return_authorized_dag_backfills(
        self, mock_get_authorized_dag_ids, test_client, session, testing_dag_bundle
    ):
        dags = self._create_dag_models()
        from_date = timezone.utcnow()
        to_date = timezone.utcnow()
        backfills = [
            Backfill(dag_id=dags[0].dag_id, from_date=from_date, to_date=to_date),
            Backfill(dag_id=dags[1].dag_id, from_date=from_date, to_date=to_date),
            Backfill(dag_id=dags[2].dag_id, from_date=from_date, to_date=to_date),
        ]
        session.add_all(backfills)
        session.commit()

        mock_get_authorized_dag_ids.return_value = {"TEST_DAG_2", "TEST_DAG_3"}
        response = test_client.get("/backfills")

        mock_get_authorized_dag_ids.assert_called_once_with(user=mock.ANY, method="GET")
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        assert {b["dag_id"] for b in body["backfills"]} == {"TEST_DAG_2", "TEST_DAG_3"}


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
