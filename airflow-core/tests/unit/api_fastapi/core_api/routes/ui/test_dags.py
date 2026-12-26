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
from typing import TYPE_CHECKING
from unittest import mock

import pendulum
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import delete, select
from sqlalchemy.orm import Session

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity
from airflow.api_fastapi.auth.managers.simple.simple_auth_manager import SimpleAuthManager
from airflow.configuration import conf
from airflow.models import DagRun
from airflow.models.asset import AssetModel
from airflow.models.dag import DagModel, DagTag
from airflow.models.dag_favorite import DagFavorite
from airflow.models.dagbundle import DagBundleModel
from airflow.models.errors import ParseImportError
from airflow.models.hitl import HITLDetail
from airflow.models.taskinstance import TaskInstance as TI
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.timezone import utcnow
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import count_queries
from tests_common.test_utils.db import clear_db_import_errors
from unit.api_fastapi.core_api.routes.public.test_dags import (
    DAG1_ID,
    DAG2_ID,
    DAG3_ID,
    DAG4_ID,
    DAG5_ID,
    TestDagEndpoint as TestPublicDagEndpoint,
)

if TYPE_CHECKING:
    from tests_common.pytest_plugin import TaskInstance

pytestmark = pytest.mark.db_test


class TestGetDagRuns(TestPublicDagEndpoint):
    @pytest.fixture(autouse=True)
    @provide_session
    def setup_dag_runs(self, *, session: Session = NEW_SESSION) -> None:
        # Create DAG Runs
        for dag_id in [DAG1_ID, DAG2_ID, DAG3_ID, DAG4_ID, DAG5_ID]:
            dag_runs_count = 5 if dag_id in [DAG1_ID, DAG2_ID] else 2
            for i in range(dag_runs_count):
                start_date = pendulum.datetime(2021 + i, 1, 1, 0, 0, 0, tz="UTC")
                dag_run = DagRun(
                    dag_id=dag_id,
                    run_id=f"run_id_{i + 1}",
                    run_type=DagRunType.MANUAL,
                    start_date=start_date,
                    logical_date=start_date,
                    run_after=start_date,
                    state=(DagRunState.FAILED if i % 2 == 0 else DagRunState.SUCCESS),
                    triggered_by=DagRunTriggeredByType.TEST,
                )
                if dag_run.start_date is not None:
                    dag_run.end_date = dag_run.start_date + pendulum.duration(hours=1)
                session.add(dag_run)
        session.commit()

    @pytest.mark.parametrize(
        ("query_params", "expected_ids", "expected_total_dag_runs"),
        [
            # Filters
            ({}, [DAG1_ID, DAG2_ID], 11),
            ({"limit": 1}, [DAG1_ID], 2),
            ({"offset": 1}, [DAG1_ID, DAG2_ID], 11),
            ({"tags": ["example"]}, [DAG1_ID], 6),
            ({"exclude_stale": False}, [DAG1_ID, DAG2_ID, DAG3_ID], 15),
            ({"paused": True, "exclude_stale": False}, [DAG3_ID], 4),
            ({"paused": False}, [DAG1_ID, DAG2_ID], 11),
            ({"owners": ["airflow"]}, [DAG1_ID, DAG2_ID], 11),
            ({"owners": ["test_owner"], "exclude_stale": False}, [DAG3_ID], 4),
            ({"dag_ids": [DAG1_ID]}, [DAG1_ID], 6),
            ({"dag_ids": [DAG1_ID, DAG2_ID]}, [DAG1_ID, DAG2_ID], 11),
            ({"last_dag_run_state": "success", "exclude_stale": False}, [DAG1_ID, DAG2_ID, DAG3_ID], 6),
            ({"last_dag_run_state": "failed", "exclude_stale": False}, [DAG1_ID, DAG2_ID, DAG3_ID], 9),
            # Search
            ({"dag_id_pattern": "1"}, [DAG1_ID], 6),
            ({"dag_display_name_pattern": "test_dag2"}, [DAG2_ID], 5),
            ({"dag_id_prefix_pattern": "test_dag1"}, [DAG1_ID], 6),
            ({"dag_display_name_prefix_pattern": "test_dag2"}, [DAG2_ID], 5),
            # Bundle filters
            ({"bundle_name": "dag_maker"}, [DAG1_ID, DAG2_ID], 11),
            ({"bundle_name": "wrong_bundle"}, [], 0),
            ({"bundle_version": "some_commit_hash"}, [DAG1_ID, DAG2_ID], 11),
            ({"bundle_version": "wrong_version"}, [], 0),
            ({"bundle_name": "dag_maker", "bundle_version": "some_commit_hash"}, [DAG1_ID, DAG2_ID], 11),
            ({"bundle_name": "dag_maker", "bundle_version": "wrong_version"}, [], 0),
            ({"bundle_name": "wrong_bundle", "bundle_version": "some_commit_hash"}, [], 0),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_return_200(self, test_client, query_params, expected_ids, expected_total_dag_runs):
        response = test_client.get("/dags", params=query_params)
        assert response.status_code == 200
        body = response.json()
        required_dag_run_key = [
            "dag_id",
            "run_id",
            "state",
            "run_after",
            "start_date",
            "end_date",
            "logical_date",
        ]
        for recent_dag_runs in body["dags"]:
            dag_runs = recent_dag_runs["latest_dag_runs"]
            # check date ordering
            previous_run_after = None
            for dag_run in dag_runs:
                # validate the response
                for key in required_dag_run_key:
                    assert key in dag_run
                if previous_run_after:
                    assert previous_run_after > dag_run["run_after"]
                previous_run_after = dag_run["run_after"]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize(
        ("query_params", "expected_ids"),
        [
            ({"scheduling_state": "active"}, [DAG1_ID]),
            ({"scheduling_state": "draining"}, [DAG2_ID]),
            ({"scheduling_state": "paused"}, [DAG3_ID]),
            ({"paused": False}, [DAG1_ID, DAG2_ID]),
        ],
    )
    def test_scheduling_state_filter_preserves_paused_filter_semantics(
        self, test_client, session, query_params, expected_ids
    ):
        dag_model = session.get(DagModel, DAG2_ID)
        dag_model.is_draining = True
        session.commit()

        response = test_client.get(
            "/dags",
            params={
                "dag_ids": [DAG1_ID, DAG2_ID, DAG3_ID],
                "exclude_stale": False,
                **query_params,
            },
        )

        assert response.status_code == 200
        assert [dag["dag_id"] for dag in response.json()["dags"]] == expected_ids

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize("unfinished_state", [DagRunState.QUEUED, DagRunState.RUNNING])
    def test_has_unfinished_runs_ignores_recent_run_limit(self, test_client, session, unfinished_state):
        older_run_after = pendulum.datetime(2030, 1, 1, tz="UTC")
        newer_run_after = pendulum.datetime(2030, 1, 2, tz="UTC")
        session.add_all(
            [
                DagRun(
                    dag_id=DAG1_ID,
                    run_id=f"manual__older_{unfinished_state}",
                    run_type=DagRunType.MANUAL,
                    logical_date=older_run_after,
                    run_after=older_run_after,
                    state=unfinished_state,
                    triggered_by=DagRunTriggeredByType.TEST,
                ),
                DagRun(
                    dag_id=DAG1_ID,
                    run_id="manual__newer_success",
                    run_type=DagRunType.MANUAL,
                    logical_date=newer_run_after,
                    run_after=newer_run_after,
                    state=DagRunState.SUCCESS,
                    triggered_by=DagRunTriggeredByType.TEST,
                ),
            ]
        )
        session.commit()

        response = test_client.get(
            "/dags",
            params={"dag_ids": [DAG1_ID, DAG2_ID], "dag_runs_limit": 1},
        )

        assert response.status_code == 200
        dags_by_id = {dag["dag_id"]: dag for dag in response.json()["dags"]}
        assert dags_by_id[DAG1_ID]["latest_dag_runs"][0]["state"] == DagRunState.SUCCESS
        assert dags_by_id[DAG1_ID]["has_unfinished_runs"] is True
        assert dags_by_id[DAG2_ID]["has_unfinished_runs"] is False

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_recent_dag_runs_returns_exactly_n_newest_in_order(self, test_client, session):
        """A Dag with more runs than dag_runs_limit returns exactly the N newest, newest first."""
        response = test_client.get(
            "/dags",
            params={"dag_ids": [DAG1_ID], "dag_runs_limit": 3},
        )

        assert response.status_code == 200
        dag_runs = response.json()["dags"][0]["latest_dag_runs"]
        assert [run["run_id"] for run in dag_runs] == ["run_id_5", "run_id_4", "run_id_3"]
        run_afters = [run["run_after"] for run in dag_runs]
        assert run_afters == sorted(run_afters, reverse=True)

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_recent_dag_runs_tie_breaks_on_id_desc(self, test_client, session):
        """Two runs tied on run_after: the later-inserted one (higher id) wins, deterministically."""
        tie_run_after = pendulum.datetime(2030, 6, 1, tz="UTC")
        session.add_all(
            [
                DagRun(
                    dag_id=DAG1_ID,
                    run_id="tie_first_inserted",
                    run_type=DagRunType.MANUAL,
                    logical_date=tie_run_after - pendulum.duration(days=1),
                    run_after=tie_run_after,
                    state=DagRunState.SUCCESS,
                    triggered_by=DagRunTriggeredByType.TEST,
                ),
                DagRun(
                    dag_id=DAG1_ID,
                    run_id="tie_second_inserted",
                    run_type=DagRunType.MANUAL,
                    logical_date=tie_run_after - pendulum.duration(days=2),
                    run_after=tie_run_after,
                    state=DagRunState.SUCCESS,
                    triggered_by=DagRunTriggeredByType.TEST,
                ),
            ]
        )
        session.commit()

        response = test_client.get(
            "/dags",
            params={"dag_ids": [DAG1_ID], "dag_runs_limit": 1},
        )

        assert response.status_code == 200
        dag_runs = response.json()["dags"][0]["latest_dag_runs"]
        assert dag_runs[0]["run_id"] == "tie_second_inserted"

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize(
        ("query_params", "expected_ids"),
        [
            ({"timetable_type": ["CronTriggerTimetable"], "exclude_stale": False}, [DAG3_ID]),
            ({"timetable_type": ["NullTimetable"], "exclude_stale": False}, [DAG1_ID, DAG2_ID]),
        ],
    )
    def test_timetable_type_filter(self, test_client: TestClient, query_params, expected_ids):
        response = test_client.get("/dags", params=query_params)

        assert response.status_code == 200
        assert [dag["dag_id"] for dag in response.json()["dags"]] == expected_ids

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize("state", ["queued", "running", "failed", "success"])
    def test_dag_run_state_matches_any_run_not_only_latest(self, test_client, session, state):
        # Give DAG1 an older run in the probed state while its latest run ends in a
        # different state, so a latest-run filter misses it but an any-run filter finds it
        # (e.g. failure history hidden behind a green latest run).
        older_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == "run_id_1")
        )
        older_run.state = DagRunState(state)
        latest_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == "run_id_5")
        )
        latest_run.state = DagRunState.FAILED if state == "success" else DagRunState.SUCCESS
        session.commit()

        # last_dag_run_state only looks at the latest run, which is in a different state
        last_state = test_client.get("/dags", params={"last_dag_run_state": state, "dag_ids": [DAG1_ID]})
        assert last_state.status_code == 200
        assert [dag["dag_id"] for dag in last_state.json()["dags"]] == []

        # dag_run_state matches a Dag that has any run in the state
        any_state = test_client.get("/dags", params={"dag_run_state": state, "dag_ids": [DAG1_ID]})
        assert any_state.status_code == 200
        assert [dag["dag_id"] for dag in any_state.json()["dags"]] == [DAG1_ID]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_dag_run_state_within_hours_filters_out_older_runs(self, test_client, session):
        # Give DAG1 a recent failed run while DAG2 keeps only its original (years-old) failed
        # runs, so a time-bounded any-run filter can separate the two.
        recent_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == "run_id_1")
        )
        recent_run.state = DagRunState.FAILED
        recent_run.run_after = utcnow() - pendulum.duration(hours=1)
        session.commit()

        # Without a window both Dags match: each has a failed run somewhere in its history.
        any_time = test_client.get("/dags", params={"dag_run_state": "failed", "dag_ids": [DAG1_ID, DAG2_ID]})
        assert any_time.status_code == 200
        assert sorted(dag["dag_id"] for dag in any_time.json()["dags"]) == [DAG1_ID, DAG2_ID]

        # A 24h window keeps only DAG1, whose failure is recent; DAG2's failures are years old.
        within_window = test_client.get(
            "/dags",
            params={
                "dag_run_state": "failed",
                "dag_run_state_within_hours": 24,
                "dag_ids": [DAG1_ID, DAG2_ID],
            },
        )
        assert within_window.status_code == 200
        assert [dag["dag_id"] for dag in within_window.json()["dags"]] == [DAG1_ID]

        # The window is ignored unless a state is given, so on its own it never narrows results.
        window_only = test_client.get(
            "/dags",
            params={"dag_run_state_within_hours": 24, "dag_ids": [DAG1_ID, DAG2_ID]},
        )
        assert window_only.status_code == 200
        assert sorted(dag["dag_id"] for dag in window_only.json()["dags"]) == [DAG1_ID, DAG2_ID]

        # An absurd window is rejected up front instead of overflowing the timedelta arithmetic.
        overflowing = test_client.get(
            "/dags",
            params={"dag_run_state": "failed", "dag_run_state_within_hours": 10**18},
        )
        assert overflowing.status_code == 422

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_last_and_any_run_state_filters_combined(self, test_client, session):
        # Regression: combining the last-run and any-run state filters must return the
        # intersection, not raise. The any-run EXISTS subquery must not correlate to the
        # DagRun the last-run filter joins into the outer query.
        latest_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == "run_id_5")
        )
        latest_run.state = DagRunState.FAILED
        session.commit()

        response = test_client.get(
            "/dags",
            params={"last_dag_run_state": "failed", "dag_run_state": "failed", "dag_ids": [DAG1_ID]},
        )
        assert response.status_code == 200
        assert [dag["dag_id"] for dag in response.json()["dags"]] == [DAG1_ID]

    @pytest.fixture
    def setup_hitl_data(self, create_task_instance: TaskInstance, session: Session):
        """Setup HITL test data for parametrized tests."""
        # 3 Dags (test_dag0 created here and test_dag1, test_dag2 created in setup_dag_runs)
        # 5 task instances in test_dag0
        TI_COUNT = 5
        tis = [
            create_task_instance(
                dag_id="test_dag0",
                run_id=f"hitl_run_{ti_i}",
                task_id=f"test_task_{ti_i}",
                session=session,
                state=TaskInstanceState.DEFERRED,
            )
            for ti_i in range(TI_COUNT)
        ]
        session.add_all(tis)
        session.commit()

        # test_dag_0 has 3 HITL details not responded, 2 already responded
        # test_dag_0 has 3 HITL details that have not been responded to, while 2 have already received responses.
        hitl_detail_models = [
            HITLDetail(
                ti_id=tis[i].id,
                options=["Approve", "Reject"],
                subject=f"This is subject {i}",
                defaults=["Approve"],
            )
            for i in range(3)
        ] + [
            HITLDetail(
                ti_id=tis[i].id,
                options=["Approve", "Reject"],
                subject=f"This is subject {i}",
                defaults=["Approve"],
                responded_at=utcnow(),
                chosen_options=["Approve"],
                responded_by={"id": "test", "name": "test"},
            )
            for i in range(3, 5)
        ]
        session.add_all(hitl_detail_models)
        session.commit()

    @pytest.mark.parametrize(
        ("has_pending_actions", "expected_total_entries", "expected_pending_actions"),
        [
            # Without has_pending_actions param, should query all DAGs
            (None, 3, None),
            # With has_pending_actions=True, should only query DAGs with pending actions
            (
                True,
                1,
                [
                    {
                        "task_instance": mock.ANY,
                        "options": ["Approve", "Reject"],
                        "subject": f"This is subject {i}",
                        "defaults": ["Approve"],
                        "multiple": False,
                        "params": {},
                        "params_input": {},
                        "response_received": False,
                        "assigned_users": [],
                        "created_at": mock.ANY,
                    }
                    for i in range(3)
                ],
            ),
        ],
    )
    def test_should_return_200_with_hitl(
        self,
        test_client: TestClient,
        setup_hitl_data,
        has_pending_actions,
        expected_total_entries,
        expected_pending_actions,
    ):
        # Build query params
        params = {}
        if has_pending_actions is not None:
            params["has_pending_actions"] = has_pending_actions

        # Make request
        response = test_client.get("/dags", params=params)
        assert response.status_code == 200

        body = response.json()
        assert body["total_entries"] == expected_total_entries

        # Check pending_actions structure when specified
        if expected_pending_actions is not None:
            for dag_json in body["dags"]:
                pending_actions = dag_json["pending_actions"]
                pending_actions.sort(key=lambda x: x["subject"])
                assert pending_actions == expected_pending_actions

    def test_pending_actions_filter_ignores_archived_task_instances_with_stale_pending_state(
        self, test_client: TestClient, setup_hitl_data, session: Session
    ):
        pending_details = session.scalars(select(HITLDetail).where(HITLDetail.responded_at.is_(None))).all()
        assert len(pending_details) == 3
        for detail in pending_details:
            detail.task_instance.working_set = None
            detail.task_instance.archived_reason = "retry"
        session.commit()

        with_pending = test_client.get("/dags", params={"has_pending_actions": True})
        without_pending = test_client.get("/dags", params={"has_pending_actions": False})

        assert with_pending.status_code == 200
        assert with_pending.json()["total_entries"] == 0
        assert without_pending.status_code == 200
        assert without_pending.json()["total_entries"] == 3

    def test_pending_actions_count_a_running_task_only_while_it_waits(
        self, test_client: TestClient, setup_hitl_data, session: Session
    ):
        details = session.scalars(select(HITLDetail).order_by(HITLDetail.subject)).all()
        first_run, resumed_after_timeout, resumed_and_asked_again, finished, _ = (
            detail.task_instance for detail in details
        )
        details[3].responded_at = None
        finished.state = TaskInstanceState.SUCCESS
        first_run.state = TaskInstanceState.RUNNING
        # The server stamps scheduled_dttm when it resumes a task.
        resumed_after_timeout.state = TaskInstanceState.RUNNING
        resumed_after_timeout.next_method = "execute_complete"
        resumed_after_timeout.scheduled_dttm = utcnow() + timedelta(minutes=5)
        resumed_and_asked_again.state = TaskInstanceState.RUNNING
        resumed_and_asked_again.next_method = "resume_after_tool_approval"
        resumed_and_asked_again.scheduled_dttm = utcnow() - timedelta(minutes=5)
        session.commit()

        response = test_client.get("/dags", params={"has_pending_actions": True})

        assert response.status_code == 200
        assert response.json()["total_entries"] == 1
        pending_actions = [action for dag in response.json()["dags"] for action in dag["pending_actions"]]
        assert sorted(action["subject"] for action in pending_actions) == [
            "This is subject 0",
            "This is subject 2",
        ]

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dags", params={})
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dags", params={})
        assert response.status_code == 403

    @pytest.mark.parametrize(
        "denied_entity",
        [
            DagAccessEntity.RUN,
            DagAccessEntity.HITL_DETAIL,
            DagAccessEntity.TASK_INSTANCE,
        ],
    )
    def test_should_response_403_on_missing_entity_permission(self, test_client, denied_entity):
        """Users lacking any sub-entity permission should receive 403 on the DAG list."""
        original_is_authorized = SimpleAuthManager.is_authorized_dag

        def restricted_is_authorized_dag(self, *, method, user, access_entity=None, details=None):
            if access_entity == denied_entity:
                return False
            return original_is_authorized(
                self, method=method, user=user, access_entity=access_entity, details=details
            )

        with mock.patch.object(SimpleAuthManager, "is_authorized_dag", restricted_is_authorized_dag):
            response = test_client.get("/dags")
        assert response.status_code == 403

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_orders_latest_runs_by_run_after(self, test_client, session):
        running_run_after = pendulum.datetime(2026, 1, 1, tz="UTC")
        queued_run_after = pendulum.datetime(2026, 1, 2, tz="UTC")
        session.add_all(
            [
                DagRun(
                    dag_id=DAG1_ID,
                    run_id="manual__running_latest",
                    run_type=DagRunType.MANUAL,
                    logical_date=running_run_after,
                    run_after=running_run_after,
                    start_date=pendulum.datetime(2026, 1, 3, tz="UTC"),
                    state=DagRunState.RUNNING,
                    triggered_by=DagRunTriggeredByType.TEST,
                ),
                DagRun(
                    dag_id=DAG2_ID,
                    run_id="manual__queued_latest",
                    run_type=DagRunType.MANUAL,
                    logical_date=queued_run_after,
                    run_after=queued_run_after,
                    start_date=None,
                    state=DagRunState.QUEUED,
                    triggered_by=DagRunTriggeredByType.TEST,
                ),
            ]
        )
        session.commit()

        response = test_client.get(
            "/dags",
            params={
                "dag_ids": [DAG1_ID, DAG2_ID],
                "order_by": "-last_run_run_after",
            },
        )

        assert response.status_code == 200
        assert [dag["dag_id"] for dag in response.json()["dags"]] == [DAG2_ID, DAG1_ID]

    @pytest.mark.parametrize("order_by", ["state", "start_date", "-state"])
    def test_rejects_sort_by_dag_run_column_names(self, test_client, order_by):
        # #44345 moved these two behind `last_run_state` and `last_run_start_date` in `to_replace`
        # but left the DagRun column names in the allowed list, so the spec advertised them and
        # sorting by either raised AttributeError on DagModel.
        response = test_client.get("/dags", params={"order_by": order_by})
        assert response.status_code == 400
        assert response.json()["detail"] == (
            f"Ordering with '{order_by.lstrip('-')}' is disallowed or "
            f"the attribute does not exist on the model"
        )

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
    )
    def test_hides_assets_the_caller_may_not_read(self, mock_get_authorized_assets, test_client, session):
        dag_model = session.get(DagModel, DAG1_ID)
        dag_model.asset_expression = {
            "any": [
                {"asset": {"uri": "s3://bucket/visible", "name": "visible", "group": "asset", "id": 1}},
                {"asset": {"uri": "s3://bucket/secret", "name": "secret", "group": "asset", "id": 2}},
            ]
        }
        session.commit()
        mock_get_authorized_assets.return_value = {1}

        response = test_client.get("/dags", params={"dag_ids": [DAG1_ID]})

        assert response.status_code == 200
        assert response.json()["dags"][0]["asset_expression"] == {
            "any": [
                {
                    "asset": {
                        "uri": "s3://bucket/visible",
                        "name": "visible",
                        "group": "asset",
                        "id": 1,
                        "hidden": False,
                    }
                },
                # The route is served with ``response_model_exclude_none``, so the blanked fields
                # drop out of the payload entirely.
                {"asset": {"group": "asset", "hidden": True}},
            ]
        }
        assert "s3://bucket/secret" not in response.text

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
        return_value={1},
    )
    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.is_authorized_asset",
        autospec=True,
        return_value=False,
    )
    def test_hides_all_assets_without_asset_read(
        self, mock_is_authorized_asset, mock_get_authorized_assets, test_client, session
    ):
        # An auth manager without per-asset permissions may return every asset from get_authorized_assets.
        dag_model = session.get(DagModel, DAG1_ID)
        dag_model.asset_expression = {
            "any": [{"asset": {"uri": "s3://bucket/visible", "name": "visible", "group": "asset", "id": 1}}]
        }
        session.commit()

        response = test_client.get("/dags", params={"dag_ids": [DAG1_ID]})

        assert response.status_code == 200
        assert response.json()["dags"][0]["asset_expression"] == {
            "any": [{"asset": {"group": "asset", "hidden": True}}]
        }

    def test_get_dags_no_n_plus_one_queries(self, session, test_client):
        """Test that fetching DAGs with tags doesn't trigger n+1 queries."""
        num_dags = 5
        for i in range(num_dags):
            dag_id = f"test_dag_queries_ui_{i}"
            dag_model = DagModel(
                dag_id=dag_id,
                bundle_name="dag_maker",
                fileloc=f"/tmp/{dag_id}.py",
                is_stale=False,
            )
            session.add(dag_model)
            session.flush()

            for j in range(3):
                tag = DagTag(name=f"tag_ui_{i}_{j}", dag_id=dag_id)
                session.add(tag)

        session.commit()
        session.expire_all()

        with count_queries() as result:
            response = test_client.get("/dags", params={"limit": 10})

        assert response.status_code == 200
        body = response.json()
        dags_with_our_prefix = [d for d in body["dags"] if d["dag_id"].startswith("test_dag_queries_ui_")]
        assert len(dags_with_our_prefix) == num_dags
        for dag in dags_with_our_prefix:
            assert len(dag["tags"]) == 3

        first_query_count = sum(result.values())

        # Add more DAGs and verify query count doesn't scale linearly
        for i in range(num_dags, num_dags + 3):
            dag_id = f"test_dag_queries_ui_{i}"
            dag_model = DagModel(
                dag_id=dag_id,
                bundle_name="dag_maker",
                fileloc=f"/tmp/{dag_id}.py",
                is_stale=False,
            )
            session.add(dag_model)
            session.flush()

            for j in range(3):
                tag = DagTag(name=f"tag_ui_{i}_{j}", dag_id=dag_id)
                session.add(tag)

        session.commit()
        session.expire_all()

        with count_queries() as result2:
            response = test_client.get("/dags", params={"limit": 15})

        assert response.status_code == 200
        second_query_count = sum(result2.values())

        # With n+1, adding 3 DAGs would add ~3 tag queries
        # Without n+1, query count should remain nearly identical
        assert second_query_count - first_query_count < 3, (
            f"Added 3 DAGs but query count increased by {second_query_count - first_query_count} "
            f"({first_query_count} → {second_query_count}), suggesting n+1 queries for tags"
        )

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_latest_run_should_return_200(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/latest_run")
        assert response.status_code == 200
        body = response.json()
        assert body == {
            "id": mock.ANY,
            "dag_id": "test_dag1",
            "run_id": "run_id_5",
            "logical_date": "2025-01-01T00:00:00Z",
            "run_after": "2025-01-01T00:00:00Z",
            "start_date": "2025-01-01T00:00:00Z",
            "end_date": "2025-01-01T01:00:00Z",
            "state": "failed",
            "duration": 3600.0,
        }

    def test_latest_run_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/dags/{DAG1_ID}/latest_run")
        assert response.status_code == 401

    def test_latest_run_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/dags/{DAG1_ID}/latest_run")
        assert response.status_code == 403

    def test_latest_run_should_response_400_when_dag_id_is_tilde(self, test_client):
        response = test_client.get("/dags/~/latest_run")
        assert response.status_code == 400
        assert response.json() == {
            "detail": "`~` was supplied as dag_id, but querying multiple dags is not supported."
        }

    @pytest.mark.parametrize(
        ("query_params", "expected_dag_count"),
        [
            ({"has_asset_schedule": True}, 3),
            ({"has_asset_schedule": False}, 2),
            ({"asset_dependency": "test_asset"}, 1),
            ({"asset_dependency": "dataset"}, 1),
            ({"asset_dependency": "bucket"}, 1),
            ({"asset_dependency": "s3://"}, 1),
            ({"asset_dependency": "nonexistent"}, 0),
            ({"has_asset_schedule": True, "asset_dependency": "test_asset"}, 1),  # Combined filters
            ({"has_asset_schedule": False, "asset_dependency": "test_asset"}, 0),  # No match
        ],
    )
    def test_asset_filtering(self, test_client, query_params, expected_dag_count, session):
        """Test asset-based filtering on the UI DAGs endpoint."""

        self._create_asset_test_data(session)

        response = test_client.get("/dags", params=query_params)
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == expected_dag_count
        assert len(body["dags"]) == expected_dag_count

    @pytest.mark.parametrize(
        ("readable_asset_names", "asset_dependency", "expected_dag_count"),
        [
            ({"test_asset_1"}, "test_asset", 1),
            ({"test_asset_1"}, "dataset", 0),
            (set(), "test_asset", 0),
        ],
    )
    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
    )
    def test_asset_dependency_matches_only_readable_assets(
        self,
        mock_get_authorized_assets,
        test_client,
        readable_asset_names,
        asset_dependency,
        expected_dag_count,
        session,
    ):
        self._create_asset_test_data(session)
        mock_get_authorized_assets.return_value = set(
            session.scalars(select(AssetModel.id).where(AssetModel.name.in_(readable_asset_names)))
        )

        response = test_client.get("/dags", params={"asset_dependency": asset_dependency})

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == expected_dag_count
        assert len(body["dags"]) == expected_dag_count
        # The asset_dependency filter shares the readable assets the route already looks up.
        mock_get_authorized_assets.assert_called_once()

    def test_is_favorite_field_with_multiple_favorites(self, test_client, session):
        """Test is_favorite field with multiple DAGs marked as favorites."""
        # Mark both DAG1 and DAG2 as favorites
        session.add(DagFavorite(user_id="test", dag_id=DAG1_ID))
        session.add(DagFavorite(user_id="test", dag_id=DAG2_ID))
        session.commit()

        response = test_client.get("/dags")
        assert response.status_code == 200
        body = response.json()

        # Count favorites in response
        favorite_count = sum(1 for dag in body["dags"] if dag["is_favorite"])
        assert favorite_count == 2

        # Verify specific DAGs are marked as favorites
        dag_favorites = {dag["dag_id"]: dag["is_favorite"] for dag in body["dags"]}
        assert dag_favorites[DAG1_ID] is True
        assert dag_favorites[DAG2_ID] is True

    def test_is_favorite_field_user_specific(self, test_client, session):
        """Test that is_favorite field is user-specific."""
        # Mark DAG1 as favorite for a different user
        session.add(DagFavorite(user_id="other_user", dag_id=DAG1_ID))
        session.commit()

        # Request as the test user (not other_user)
        response = test_client.get("/dags")
        assert response.status_code == 200
        body = response.json()

        # Verify that DAG1 is not marked as favorite for the test user
        dag1_data = next(dag for dag in body["dags"] if dag["dag_id"] == DAG1_ID)
        assert dag1_data["is_favorite"] is False


# Rows seeded by the parent ``TestPublicDagEndpoint.setup`` fixture. Tracked here
# so expected counts below stay derivable if the parent fixture is ever changed.
_PARENT_DAG1_FAILED = 1  # via ``dag_maker.create_dagrun(state=FAILED)``
_PARENT_DAG3_FAILED = 1  # via ``_create_deactivated_paused_dag``
_PARENT_DAG3_SUCCESS = 1  # via ``_create_deactivated_paused_dag``


class TestGetDagTimetableTypes(TestPublicDagEndpoint):
    @pytest.fixture(autouse=True)
    def setup_timetable_types(self, session):
        session.get(DagModel, DAG1_ID).timetable_type = "CronTriggerTimetable"
        session.get(DagModel, DAG2_ID).timetable_type = "example.CustomTimetable"
        session.get(DagModel, DAG3_ID).timetable_type = "StaleOnlyTimetable"
        session.commit()

    @pytest.mark.parametrize(
        ("query_params", "expected_types", "expected_total_entries"),
        [
            ({}, ["CronTriggerTimetable", "example.CustomTimetable"], 2),
            ({"limit": 1}, ["CronTriggerTimetable"], 2),
            ({"offset": 1}, ["example.CustomTimetable"], 2),
            (
                {"timetable_type_prefix_pattern": "example"},
                ["example.CustomTimetable"],
                1,
            ),
            ({"timetable_type_prefix_pattern": "missing"}, [], 0),
        ],
    )
    def test_get_dag_timetable_types(
        self,
        test_client,
        query_params,
        expected_types,
        expected_total_entries,
    ):
        response = test_client.get("/dags/timetable_types", params=query_params)

        assert response.status_code == 200
        assert response.json() == {
            "timetable_types": expected_types,
            "total_entries": expected_total_entries,
        }

    @mock.patch("airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids")
    def test_only_returns_types_from_readable_dags(
        self,
        mock_get_authorized_dag_ids,
        test_client,
    ):
        mock_get_authorized_dag_ids.return_value = {DAG2_ID}

        response = test_client.get("/dags/timetable_types")

        mock_get_authorized_dag_ids.assert_called_once_with(user=mock.ANY, method="GET")
        assert response.status_code == 200
        assert response.json() == {
            "timetable_types": ["example.CustomTimetable"],
            "total_entries": 1,
        }

    def test_excludes_blank_timetable_types(self, test_client, session):
        session.get(DagModel, DAG1_ID).timetable_type = ""
        session.commit()

        response = test_client.get("/dags/timetable_types")

        assert response.status_code == 200
        assert response.json() == {
            "timetable_types": ["example.CustomTimetable"],
            "total_entries": 1,
        }

    def test_returns_distinct_timetable_types(self, test_client, session):
        session.get(DagModel, DAG2_ID).timetable_type = "CronTriggerTimetable"
        session.commit()

        response = test_client.get("/dags/timetable_types")

        assert response.status_code == 200
        assert response.json() == {
            "timetable_types": ["CronTriggerTimetable"],
            "total_entries": 1,
        }


class TestGetDagRunStateCounts(TestPublicDagEndpoint):
    """Tests for ``GET /ui/dags/run_state_counts``."""

    @pytest.fixture(autouse=True)
    def seed_dag_runs(self, setup, session) -> None:
        # DAG1 gets runs in every state. DAG2 gets only SUCCESS/FAILED.
        # DAG3 is left to the parent fixture.
        base = utcnow() - pendulum.duration(days=10)
        for dag_id, scheme in (
            (
                DAG1_ID,
                [
                    DagRunState.SUCCESS,
                    DagRunState.SUCCESS,
                    DagRunState.FAILED,
                    DagRunState.FAILED,
                    DagRunState.RUNNING,
                    DagRunState.QUEUED,
                ],
            ),
            (DAG2_ID, [DagRunState.SUCCESS, DagRunState.FAILED]),
        ):
            for idx, state in enumerate(scheme):
                # Offset by idx seconds so the (dag_id, logical_date) and
                # (dag_id, run_after) uniqueness constraints both hold.
                run_after = base + pendulum.duration(seconds=idx)
                session.add(
                    DagRun(
                        dag_id=dag_id,
                        run_id=f"{dag_id}_state_run_{idx}",
                        run_type=DagRunType.MANUAL,
                        start_date=run_after,
                        logical_date=run_after,
                        run_after=run_after,
                        state=state,
                        triggered_by=DagRunTriggeredByType.TEST,
                    )
                )
        session.commit()

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_returns_zero_filled_counts_per_requested_dag(self, test_client):
        response = test_client.get(
            "/dags/run_state_counts",
            params={"dag_ids": [DAG1_ID, DAG3_ID]},
        )
        assert response.status_code == 200
        counts = {entry["dag_id"]: entry["state_counts"] for entry in response.json()["dags"]}
        # DAG1: 2 SUCCESS + 2 FAILED + 1 RUNNING + 1 QUEUED locally + parent seeds.
        assert counts[DAG1_ID] == {
            "success": 2,
            "failed": 2 + _PARENT_DAG1_FAILED,
            "running": 1,
            "queued": 1,
        }
        # DAG3: only parent seeds (this fixture skips DAG3).
        assert counts[DAG3_ID] == {
            "success": _PARENT_DAG3_SUCCESS,
            "failed": _PARENT_DAG3_FAILED,
            "running": 0,
            "queued": 0,
        }

    def test_deduplicates_dag_ids(self, test_client):
        response = test_client.get(
            "/dags/run_state_counts",
            params={"dag_ids": [DAG1_ID, DAG1_ID]},
        )
        assert response.status_code == 200
        dag_ids = [entry["dag_id"] for entry in response.json()["dags"]]
        assert dag_ids == [DAG1_ID]

    def test_rejects_too_many_dag_ids(self, test_client):
        # The page never sends more than maximum_page_limit dag_ids; a direct call with a
        # larger list is rejected so the per-Dag UNION ALL width stays bounded.
        too_many = [f"dag_{idx}" for idx in range(conf.getint("api", "maximum_page_limit") + 1)]
        response = test_client.get("/dags/run_state_counts", params={"dag_ids": too_many})
        assert response.status_code == 422

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_permission_filter_hides_disallowed_dags(self, test_client, session):
        # The test user is granted read on DAG1, DAG2, DAG4, DAG5 (DAG3 is paused/stale in
        # the parent fixture). Asking for a dag that exists but the caller cannot read
        # should silently drop it from the result.
        with mock.patch.object(
            SimpleAuthManager,
            "get_authorized_dag_ids",
            return_value={DAG1_ID},
        ):
            response = test_client.get(
                "/dags/run_state_counts",
                params={"dag_ids": [DAG1_ID, DAG2_ID]},
            )
        assert response.status_code == 200
        dag_ids = [entry["dag_id"] for entry in response.json()["dags"]]
        assert dag_ids == [DAG1_ID]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @mock.patch("airflow.api_fastapi.core_api.routes.ui.dags.STATE_COUNT_CAP", 3)
    def test_caps_counts_at_state_count_cap(self, test_client, session):
        # Push SUCCESS over the (patched) cap while FAILED stays under it: states cap independently.
        base = utcnow() - pendulum.duration(days=5)
        for idx in range(5):
            run_after = base + pendulum.duration(seconds=idx)
            session.add(
                DagRun(
                    dag_id=DAG2_ID,
                    run_id=f"{DAG2_ID}_cap_run_{idx}",
                    run_type=DagRunType.MANUAL,
                    start_date=run_after,
                    logical_date=run_after,
                    run_after=run_after,
                    state=DagRunState.SUCCESS,
                    triggered_by=DagRunTriggeredByType.TEST,
                )
            )
        session.commit()

        response = test_client.get("/dags/run_state_counts", params={"dag_ids": [DAG2_ID]})
        assert response.status_code == 200
        body = response.json()
        assert body["state_count_limit"] == 3
        counts = {entry["dag_id"]: entry["state_counts"] for entry in body["dags"]}
        assert counts[DAG2_ID]["success"] == 3
        assert counts[DAG2_ID]["failed"] == 1

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dags/run_state_counts", params={"dag_ids": [DAG1_ID]})
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dags/run_state_counts", params={"dag_ids": [DAG1_ID]})
        assert response.status_code == 403


TI_COUNTS_DAG_ID = "test_dag_recent_ti_counts"
RECENT_TI_COUNTS_ENDPOINT = "/dags/recent_task_instance_state_counts"


class TestGetRecentTaskInstanceStateCounts(TestPublicDagEndpoint):
    """Tests for ``GET /ui/dags/recent_task_instance_state_counts``."""

    @pytest.fixture(autouse=True)
    def seed_runs_with_task_instances(self, setup, dag_maker, session) -> None:
        # A dedicated Dag with an older finished run and a latest running run. The older
        # run proves which runs are counted: it joins the counts only once it is running.
        # The latest run's four tasks cover three distinct states plus the null-state
        # ("no_status") case.
        with dag_maker(TI_COUNTS_DAG_ID, schedule=None, session=session):
            for idx in range(4):
                EmptyOperator(task_id=f"task_{idx}")

        base = utcnow() - pendulum.duration(days=1)
        older_run = dag_maker.create_dagrun(
            run_id="older_run", state=DagRunState.SUCCESS, logical_date=base, run_after=base
        )
        for ti in older_run.task_instances:
            ti.state = TaskInstanceState.SUCCESS
        latest = base + pendulum.duration(hours=1)
        latest_run = dag_maker.create_dagrun(
            run_id="latest_run", state=DagRunState.RUNNING, logical_date=latest, run_after=latest
        )
        latest_states = [
            TaskInstanceState.SUCCESS,
            TaskInstanceState.FAILED,
            TaskInstanceState.RUNNING,
            None,
        ]
        tis = sorted(latest_run.task_instances, key=lambda ti: ti.task_id)
        for ti, state in zip(tis, latest_states, strict=True):
            ti.state = state
        dag_maker.sync_dagbag_to_db()
        session.commit()
        self.older_run_id = older_run.id
        self.latest_run_id = latest_run.id

    @staticmethod
    def _run_id_for(session, dag_id: str) -> int:
        return session.scalar(
            select(DagRun.id).where(DagRun.dag_id == dag_id).order_by(DagRun.run_after.desc()).limit(1)
        )

    @staticmethod
    def _set_run_state(session, run_id: int, state: DagRunState) -> None:
        session.get(DagRun, run_id).set_state(state)
        session.commit()

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_counts_the_running_run(self, test_client):
        response = test_client.get(RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id]})
        assert response.status_code == 200
        # Only the running run's states may appear: the older all-success run must not
        # leak in (it would push success to 5), and unset states surface as "no_status".
        assert response.json()["dags"] == [
            {
                "dag_id": TI_COUNTS_DAG_ID,
                "run_ids": ["latest_run"],
                "state_counts": {"success": 1, "failed": 1, "running": 1, "no_status": 1},
            }
        ]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_sums_every_running_run(self, test_client, session):
        self._set_run_state(session, self.older_run_id, DagRunState.RUNNING)

        response = test_client.get(RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id]})
        assert response.status_code == 200
        assert response.json()["dags"] == [
            {
                "dag_id": TI_COUNTS_DAG_ID,
                "run_ids": ["older_run", "latest_run"],
                "state_counts": {"success": 5, "failed": 1, "running": 1, "no_status": 1},
            }
        ]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_running_runs_win_over_the_requested_run(self, test_client):
        # The requested run only stands in when its Dag has nothing running, so asking for
        # the finished older run still returns the running latest run's counts.
        response = test_client.get(RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.older_run_id]})
        assert response.status_code == 200
        assert response.json()["dags"] == [
            {
                "dag_id": TI_COUNTS_DAG_ID,
                "run_ids": ["latest_run"],
                "state_counts": {"success": 1, "failed": 1, "running": 1, "no_status": 1},
            }
        ]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_falls_back_to_the_requested_run_when_none_is_running(self, test_client, session):
        self._set_run_state(session, self.latest_run_id, DagRunState.FAILED)

        response = test_client.get(RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id]})
        assert response.status_code == 200
        assert response.json()["dags"] == [
            {
                "dag_id": TI_COUNTS_DAG_ID,
                "run_ids": ["latest_run"],
                "state_counts": {"success": 1, "failed": 1, "running": 1, "no_status": 1},
            }
        ]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_lists_a_counted_run_without_task_instances(self, test_client, session):
        session.execute(delete(TI).where(TI.run_id == "latest_run"))
        session.commit()

        response = test_client.get(RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id]})
        assert response.status_code == 200
        assert response.json()["dags"] == [
            {"dag_id": TI_COUNTS_DAG_ID, "run_ids": ["latest_run"], "state_counts": {}},
        ]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_omits_unknown_run_ids(self, test_client):
        response = test_client.get(
            RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id, 999999]}
        )
        assert response.status_code == 200
        dag_ids = [entry["dag_id"] for entry in response.json()["dags"]]
        assert dag_ids == [TI_COUNTS_DAG_ID]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_counts_multiple_dags_independently(self, test_client, session):
        dag1_run_id = self._run_id_for(session, DAG1_ID)
        response = test_client.get(
            RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id, dag1_run_id]}
        )
        assert response.status_code == 200
        by_dag = {entry["dag_id"]: entry for entry in response.json()["dags"]}
        assert set(by_dag) == {TI_COUNTS_DAG_ID, DAG1_ID}
        # DAG1's only run comes from the parent fixture: a single task instance that was
        # never scheduled, so it surfaces under "no_status".
        assert by_dag[DAG1_ID]["state_counts"] == {"no_status": 1}
        assert by_dag[TI_COUNTS_DAG_ID]["state_counts"] == {
            "success": 1,
            "failed": 1,
            "running": 1,
            "no_status": 1,
        }

    def test_deduplicates_run_ids(self, test_client):
        response = test_client.get(
            RECENT_TI_COUNTS_ENDPOINT,
            params={"dag_run_ids": [self.latest_run_id, self.latest_run_id]},
        )
        assert response.status_code == 200
        dag_ids = [entry["dag_id"] for entry in response.json()["dags"]]
        assert dag_ids == [TI_COUNTS_DAG_ID]

    def test_rejects_too_many_run_ids(self, test_client):
        # The page never sends more than maximum_page_limit runs; a direct call with a
        # larger list is rejected so the per-run UNION ALL width stays bounded.
        too_many = list(range(conf.getint("api", "maximum_page_limit") + 1))
        response = test_client.get(RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": too_many})
        assert response.status_code == 422

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_permission_filter_hides_disallowed_dags(self, test_client, session):
        dag1_run_id = self._run_id_for(session, DAG1_ID)
        with mock.patch.object(
            SimpleAuthManager,
            "get_authorized_dag_ids",
            return_value={TI_COUNTS_DAG_ID},
        ):
            response = test_client.get(
                RECENT_TI_COUNTS_ENDPOINT,
                params={"dag_run_ids": [self.latest_run_id, dag1_run_id]},
            )
        assert response.status_code == 200
        dag_ids = [entry["dag_id"] for entry in response.json()["dags"]]
        assert dag_ids == [TI_COUNTS_DAG_ID]

    def test_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(
            RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id]}
        )
        assert response.status_code == 401

    def test_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(
            RECENT_TI_COUNTS_ENDPOINT, params={"dag_run_ids": [self.latest_run_id]}
        )
        assert response.status_code == 403


# Maps dag_id -> (bundle_name, relative_fileloc). ``team_alpha`` proves a folder
# name is never matched as a prefix of another (``team_a`` must not catch it),
# ``root_dag.py`` lives at the bundle root (no folder), and ``other_bundle`` reuses
# the ``team_a/etl`` path to prove folders are kept separate per bundle.
OTHER_BUNDLE = "other_bundle"
FOLDER_DAGS = {
    "folder_dag_a_etl_extract": ("dag_maker", "team_a/etl/extract.py"),
    "folder_dag_a_etl_load": ("dag_maker", "team_a/etl/load.py"),
    "folder_dag_a_report": ("dag_maker", "team_a/report.py"),
    "folder_dag_b_ml_train": ("dag_maker", "team_b/ml/train.py"),
    "folder_dag_alpha": ("dag_maker", "team_alpha/x.py"),
    "folder_dag_root": ("dag_maker", "root_dag.py"),
    "folder_dag_other_etl": (OTHER_BUNDLE, "team_a/etl/other.py"),
}


class TestDagFolders(TestPublicDagEndpoint):
    @pytest.fixture(autouse=True)
    @provide_session
    def setup_folder_dags(self, *, session: Session = NEW_SESSION) -> None:
        # The extra bundle must exist before its Dags are inserted (FK on ``bundle_name``).
        session.merge(DagBundleModel(name=OTHER_BUNDLE))
        session.flush()
        for dag_id, (bundle_name, relative_fileloc) in FOLDER_DAGS.items():
            session.add(
                DagModel(
                    dag_id=dag_id,
                    bundle_name=bundle_name,
                    relative_fileloc=relative_fileloc,
                    fileloc=f"/tmp/{relative_fileloc}",
                    is_stale=False,
                    is_paused=False,
                )
            )
        session.commit()

    def test_get_dag_folders(self, test_client):
        response = test_client.get("/dags/folders")
        assert response.status_code == 200
        body = response.json()
        # Distinct (bundle, folder) pairs of every readable Dag, sorted. Root-level
        # Dags emit an empty folder string, and ``team_a/etl`` exists under both
        # bundles yet stays as two separate entries.
        assert body["folders"] == [
            {"bundle_name": "dag_maker", "folder": ""},
            {"bundle_name": "dag_maker", "folder": "team_a"},
            {"bundle_name": "dag_maker", "folder": "team_a/etl"},
            {"bundle_name": "dag_maker", "folder": "team_alpha"},
            {"bundle_name": "dag_maker", "folder": "team_b/ml"},
            {"bundle_name": OTHER_BUNDLE, "folder": "team_a/etl"},
        ]
        assert body["total_entries"] == 6

    def test_get_dag_folders_query_count_does_not_scale_with_dags(self, session, test_client):
        """The folders endpoint must run a finite number of queries regardless of how many Dags exist."""
        with count_queries() as result:
            response = test_client.get("/dags/folders")
        assert response.status_code == 200
        baseline = sum(result.values())

        # Add many more Dags (in both new and existing folders); the query count must not grow.
        for i in range(50):
            relative_fileloc = f"team_c/sub_{i}/dag_{i}.py"
            session.add(
                DagModel(
                    dag_id=f"folder_scale_dag_{i}",
                    bundle_name="dag_maker",
                    relative_fileloc=relative_fileloc,
                    fileloc=f"/tmp/{relative_fileloc}",
                    is_stale=False,
                    is_paused=False,
                )
            )
        session.commit()
        session.expire_all()

        with count_queries() as result_after:
            response = test_client.get("/dags/folders")
        assert response.status_code == 200
        assert sum(result_after.values()) == baseline

    def test_get_dag_folders_excludes_stale_dags(self, session, test_client):
        # A bundle that stops being parsed leaves its Dags stale; the Dag list hides them by
        # default, so their folders must not linger in the tree and select down to nothing.
        session.merge(DagBundleModel(name="retired_bundle"))
        session.flush()
        session.add(
            DagModel(
                dag_id="folder_dag_retired",
                bundle_name="retired_bundle",
                relative_fileloc="retired/old.py",
                fileloc="/tmp/retired/old.py",
                is_stale=True,
                is_paused=False,
            )
        )
        session.commit()

        response = test_client.get("/dags/folders")
        assert response.status_code == 200
        folders = response.json()["folders"]
        assert {"bundle_name": "retired_bundle", "folder": "retired"} not in folders
        # The live folders are still returned.
        assert {"bundle_name": OTHER_BUNDLE, "folder": "team_a/etl"} in folders

    def test_get_dag_folders_includes_root_only_bundles(self, session, test_client):
        session.merge(DagBundleModel(name="root_only_bundle"))
        session.merge(DagBundleModel(name="stale_root_bundle"))
        session.flush()
        session.add_all(
            [
                DagModel(
                    dag_id="folder_dag_root_only",
                    bundle_name="root_only_bundle",
                    relative_fileloc="root_only.py",
                    fileloc="/tmp/root_only.py",
                    is_stale=False,
                    is_paused=False,
                ),
                DagModel(
                    dag_id="folder_dag_stale_root",
                    bundle_name="stale_root_bundle",
                    relative_fileloc="stale_root.py",
                    fileloc="/tmp/stale_root.py",
                    is_stale=True,
                    is_paused=False,
                ),
            ]
        )
        session.commit()

        response = test_client.get("/dags/folders")
        assert response.status_code == 200
        folders = response.json()["folders"]
        assert {"bundle_name": "root_only_bundle", "folder": ""} in folders
        # Bundles with root-level Dags emit "", bundles with only subfolder Dags do
        # not, and bundles with only stale root Dags remain hidden.
        assert {"bundle_name": "dag_maker", "folder": ""} in folders
        assert {"bundle_name": OTHER_BUNDLE, "folder": ""} not in folders
        assert {"bundle_name": "stale_root_bundle", "folder": ""} not in folders

    @pytest.fixture
    def folder_import_errors(self, session):
        """Import errors in ``broken_team`` (no Dag left there), ``team_a`` and at bundle roots."""
        clear_db_import_errors()
        for bundle_name, filename in (
            ("dag_maker", "broken_team/sub/dag.py"),
            ("dag_maker", "team_a/broken.py"),
            ("dag_maker", "root_broken.py"),
            ("errors_only_bundle", "root_broken.py"),
        ):
            session.add(
                ParseImportError(
                    filename=filename, bundle_name=bundle_name, timestamp=utcnow(), stacktrace="boom"
                )
            )
        session.commit()
        yield
        clear_db_import_errors()

    @pytest.mark.usefixtures("folder_import_errors")
    def test_get_dag_folders_includes_import_error_folders(self, test_client):
        # A folder whose files all fail to parse holds no Dag, yet must stay selectable so
        # its import errors can be reached; bundle-root errors map to the "" root marker.
        folders = test_client.get("/dags/folders").json()["folders"]
        assert {"bundle_name": "dag_maker", "folder": "broken_team/sub"} in folders
        assert sum(folder == {"bundle_name": "dag_maker", "folder": "team_a"} for folder in folders) == 1
        assert {"bundle_name": "errors_only_bundle", "folder": ""} in folders
        assert all(folder["folder"] != "." for folder in folders)

    @pytest.mark.usefixtures("folder_import_errors")
    @pytest.mark.parametrize(
        ("can_view_import_errors", "can_view_all_import_errors", "expected_visible"),
        [
            pytest.param(True, True, True, id="readable"),
            pytest.param(False, True, False, id="no-import-errors-view"),
            pytest.param(True, False, False, id="no-import-errors-all-view"),
        ],
    )
    def test_get_dag_folders_import_error_folders_follow_import_error_access(
        self, test_client, can_view_import_errors, can_view_all_import_errors, expected_visible
    ):
        auth_manager = test_client.app.state.auth_manager
        with (
            mock.patch(
                "airflow.api_fastapi.core_api.services.public.import_errors.get_auth_manager",
                autospec=True,
                return_value=auth_manager,
            ),
            mock.patch.object(
                auth_manager, "is_authorized_view", autospec=True, return_value=can_view_import_errors
            ),
            mock.patch.object(
                auth_manager, "authorize_view", autospec=True, return_value=can_view_all_import_errors
            ),
        ):
            folders = test_client.get("/dags/folders").json()["folders"]
        assert ({"bundle_name": "errors_only_bundle", "folder": ""} in folders) is expected_visible
        assert {"bundle_name": "dag_maker", "folder": "team_a"} in folders

    def test_get_dag_folders_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dags/folders")
        assert response.status_code == 401

    def test_get_dag_folders_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dags/folders")
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("prefix", "expected_dag_ids"),
        [
            pytest.param(
                "team_a",
                {
                    "folder_dag_a_etl_extract",
                    "folder_dag_a_etl_load",
                    "folder_dag_a_report",
                    "folder_dag_other_etl",
                },
                id="folder-with-subfolders",
            ),
            pytest.param(
                "team_a/etl",
                {"folder_dag_a_etl_extract", "folder_dag_a_etl_load", "folder_dag_other_etl"},
                id="nested-folder-across-bundles",
            ),
            pytest.param(
                "team_a/etl/",
                {"folder_dag_a_etl_extract", "folder_dag_a_etl_load", "folder_dag_other_etl"},
                id="trailing-slash-normalized",
            ),
            pytest.param("team_b", {"folder_dag_b_ml_train"}, id="intermediate-folder"),
            pytest.param("team_b/ml", {"folder_dag_b_ml_train"}, id="leaf-folder"),
            pytest.param("team_alpha", {"folder_dag_alpha"}, id="sibling-prefix-folder"),
            pytest.param("does/not/exist", set(), id="no-match"),
        ],
    )
    def test_folder_filter(self, test_client, prefix, expected_dag_ids):
        # The folder filter matches on path only; bundle scoping is layered on via the
        # existing ``bundle_name`` filter (see test_folder_filter_scoped_by_bundle).
        response = test_client.get("/dags", params={"relative_fileloc_prefix": prefix})
        assert response.status_code == 200
        returned = {dag["dag_id"] for dag in response.json()["dags"]}
        # Intersect with our Dags so pre-existing setup Dags don't affect the assertion.
        assert returned & set(FOLDER_DAGS) == expected_dag_ids
        # ``team_a`` must never match ``team_alpha`` (and vice-versa).
        if prefix == "team_a":
            assert "folder_dag_alpha" not in returned

    @pytest.mark.parametrize(
        ("bundle_name", "expected_dag_ids"),
        [
            pytest.param(
                "dag_maker",
                {"folder_dag_a_etl_extract", "folder_dag_a_etl_load"},
                id="dag_maker-bundle",
            ),
            pytest.param(OTHER_BUNDLE, {"folder_dag_other_etl"}, id="other-bundle"),
        ],
    )
    def test_folder_filter_scoped_by_bundle(self, test_client, bundle_name, expected_dag_ids):
        # Selecting a folder in the UI combines the folder path with its bundle, so the
        # same ``team_a/etl`` path resolves to different Dags in different bundles.
        response = test_client.get(
            "/dags",
            params={"relative_fileloc_prefix": "team_a/etl", "bundle_name": bundle_name},
        )
        assert response.status_code == 200
        returned = {dag["dag_id"] for dag in response.json()["dags"]}
        assert returned & set(FOLDER_DAGS) == expected_dag_ids

    # MySQL compares ``relative_fileloc`` with the database's (usually case-insensitive)
    # default collation, so there ``team_a`` and ``TEAM_A`` are the same folder.
    @pytest.mark.backend("sqlite", "postgres")
    def test_folder_filter_is_case_sensitive(self, session, test_client):
        session.add(
            DagModel(
                dag_id="folder_dag_upper_team_a",
                bundle_name="dag_maker",
                relative_fileloc="TEAM_A/upper.py",
                fileloc="/tmp/TEAM_A/upper.py",
                is_stale=False,
                is_paused=False,
            )
        )
        session.commit()

        folders = test_client.get("/dags/folders").json()["folders"]
        assert {"bundle_name": "dag_maker", "folder": "TEAM_A"} in folders

        response = test_client.get("/dags", params={"relative_fileloc_prefix": "team_a"})
        assert response.status_code == 200
        assert "folder_dag_upper_team_a" not in {dag["dag_id"] for dag in response.json()["dags"]}

    def test_no_folder_filter_returns_all_folder_dags(self, test_client):
        response = test_client.get("/dags", params={"limit": 100})
        assert response.status_code == 200
        returned = {dag["dag_id"] for dag in response.json()["dags"]}
        assert set(FOLDER_DAGS) <= returned
