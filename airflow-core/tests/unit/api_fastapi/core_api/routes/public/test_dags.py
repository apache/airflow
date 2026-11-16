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

import re
from datetime import UTC, datetime, timedelta
from unittest import mock

import pendulum
import pytest
import time_machine
from fastapi.testclient import TestClient
from sqlalchemy import delete, func, insert, select, update

from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser
from airflow.models.asset import AssetModel, AssetPartitionDagRun, DagScheduleAssetReference
from airflow.models.dag import DagModel, DagTag
from airflow.models.dag_favorite import DagFavorite
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import Asset
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference
from airflow.timetables.simple import PartitionedAssetTimetable, PartitionedAtRuntime
from airflow.timetables.trigger import CronPartitionTimetable
from airflow.utils.state import DagRunState, DagSchedulingState, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects, count_queries
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_connections,
    clear_db_dags,
    clear_db_deadline,
    clear_db_deadline_alert,
    clear_db_runs,
    clear_db_serialized_dags,
)
from tests_common.test_utils.logs import check_last_log

pytestmark = pytest.mark.db_test

DAG1_ID = "test_dag1"
DAG1_DISPLAY_NAME = "display1"
DAG2_ID = "test_dag2"
DAG1_START_DATE = datetime(2018, 6, 15, 0, 0, tzinfo=UTC)
DAG2_START_DATE = datetime(2021, 6, 15, tzinfo=UTC)
DAG3_ID = "test_dag3"
DAG4_ID = "test_dag4"
DAG4_DISPLAY_NAME = "display4"
DAG5_ID = "test_dag5"
DAG5_DISPLAY_NAME = "display5"
ASSET_SCHEDULED_DAG_ID = "test_asset_scheduled_dag"
ASSET_DEP_DAG_ID = "test_asset_dep_dag"
ASSET_DEP_DAG2_ID = "test_asset_dep_dag2"
TASK_ID = "op1"
UTC_JSON_REPR = "UTC" if pendulum.__version__.startswith("3") else "Timezone('UTC')"
API_PREFIX = "/dags"
DAG3_START_DATE_1 = datetime(2018, 1, 1, 12, 0, 0, tzinfo=UTC)
DAG3_START_DATE_2 = datetime(2019, 1, 1, 12, 0, 0, tzinfo=UTC)

_DEADLINE_CALLBACK_PATH = "tests.unit.api_fastapi.core_api.routes.public.test_dags._noop_deadline_callback"


async def _noop_deadline_callback(**kwargs):
    pass


def _deadline_callback() -> AsyncCallback:
    return AsyncCallback(_DEADLINE_CALLBACK_PATH)


def _deadline_alert(reference=DeadlineReference.DAGRUN_LOGICAL_DATE, hours: int = 1) -> DeadlineAlert:
    return DeadlineAlert(reference=reference, interval=timedelta(hours=hours), callback=_deadline_callback())


# ``dag_maker`` writes a SerializedDagModel row itself on exit, bypassing
# ``SerializedDagModel.write_dag``. Without dropping the update interval, the later
# ``sync_dagbag_to_db()`` short-circuits and no deadline_alert rows are ever created.
_ALWAYS_RESERIALIZE = conf_vars({("core", "min_serialized_dag_update_interval"): "0"})


def _count_deadline_alerts(session, dag_id: str) -> int:
    session.expire_all()
    return session.scalar(
        select(func.count())
        .select_from(DeadlineAlertModel)
        .join(SerializedDagModel, SerializedDagModel.id == DeadlineAlertModel.serialized_dag_id)
        .where(SerializedDagModel.dag_id == dag_id)
    )


class TestDagEndpoint:
    """Common class for /dags related unit tests."""

    @staticmethod
    def _clear_db():
        clear_db_deadline()
        clear_db_deadline_alert()
        clear_db_connections()
        clear_db_runs()
        clear_db_dags()
        clear_db_assets()
        clear_db_serialized_dags()

    def _create_deactivated_paused_dag(self, session=None):
        dag_model = DagModel(
            dag_id=DAG3_ID,
            bundle_name="dag_maker",
            relative_fileloc="dag_del_1.py",
            fileloc="/tmp/dag_del_1.py",
            timetable_summary="2 2 * * *",
            timetable_type="CronTriggerTimetable",
            is_stale=True,
            is_paused=True,
            owners="test_owner,another_test_owner",
            next_dagrun=datetime(2021, 1, 1, 12, 0, 0, tzinfo=UTC),
        )

        dagrun_failed = DagRun(
            dag_id=DAG3_ID,
            run_id="run1",
            logical_date=datetime(2018, 1, 1, 12, 0, 0, tzinfo=UTC),
            start_date=DAG3_START_DATE_1,
            run_type=DagRunType.SCHEDULED,
            state=DagRunState.FAILED,
            triggered_by=DagRunTriggeredByType.TEST,
        )

        dagrun_success = DagRun(
            dag_id=DAG3_ID,
            run_id="run2",
            logical_date=datetime(2019, 1, 1, 12, 0, 0, tzinfo=UTC),
            start_date=DAG3_START_DATE_2,
            run_type=DagRunType.MANUAL,
            state=DagRunState.SUCCESS,
            triggered_by=DagRunTriggeredByType.TEST,
        )

        session.add(dag_model)
        session.add(dagrun_failed)
        session.add(dagrun_success)

    def _create_dag_tags(self, session=None):
        session.add(DagTag(dag_id=DAG1_ID, name="tag_2"))
        session.add(DagTag(dag_id=DAG2_ID, name="tag_1"))
        session.add(DagTag(dag_id=DAG3_ID, name="tag_1"))

    def _create_asset_test_data(self, session=None):
        """Create test assets and asset-scheduled DAGs."""
        # Create assets
        asset1 = AssetModel(uri="test://asset1", name="test_asset_1", group="test-group")
        asset2 = AssetModel(uri="s3://bucket/dataset", name="dataset_asset", group="test-group")
        asset3 = AssetModel(uri="test://scheduled_asset", name="scheduled_asset", group="test-group")
        session.add_all([asset1, asset2, asset3])
        session.commit()

        # Create a DAG with asset-based scheduling
        asset_scheduled_dag = DagModel(
            dag_id=ASSET_SCHEDULED_DAG_ID,
            bundle_name="dag_maker",
            relative_fileloc="asset_scheduled_dag.py",
            fileloc="/tmp/asset_scheduled_dag.py",
            timetable_summary="Asset",
            timetable_description="Triggered by assets",
            is_stale=False,
            is_paused=False,
            owners="airflow",
            asset_expression={
                "any": [
                    {
                        "asset": {
                            "uri": "test://scheduled_asset",
                            "name": "scheduled_asset",
                            "group": "test-group",
                        }
                    }
                ]
            },
            max_active_tasks=16,
            max_active_runs=16,
            max_consecutive_failed_dag_runs=0,
            has_task_concurrency_limits=False,
            has_import_errors=False,
        )

        # Create DAGs with asset dependencies
        asset_dep_dag = DagModel(
            dag_id=ASSET_DEP_DAG_ID,
            bundle_name="dag_maker",
            relative_fileloc="asset_dep_dag.py",
            fileloc="/tmp/asset_dep_dag.py",
            timetable_summary="Asset",
            timetable_description="Triggered by assets",
            is_stale=False,
            is_paused=False,
            owners="airflow",
            asset_expression={
                "any": [{"asset": {"uri": "test://asset1", "name": "test_asset_1", "group": "test-group"}}]
            },
            max_active_tasks=16,
            max_active_runs=16,
            max_consecutive_failed_dag_runs=0,
            has_task_concurrency_limits=False,
            has_import_errors=False,
        )

        asset_dep_dag2 = DagModel(
            dag_id=ASSET_DEP_DAG2_ID,
            bundle_name="dag_maker",
            relative_fileloc="asset_dep_dag2.py",
            fileloc="/tmp/asset_dep_dag2.py",
            timetable_summary="Asset",
            timetable_description="Triggered by assets",
            is_stale=False,
            is_paused=False,
            owners="airflow",
            asset_expression={
                "any": [
                    {"asset": {"uri": "s3://bucket/dataset", "name": "dataset_asset", "group": "test-group"}}
                ]
            },
            max_active_tasks=16,
            max_active_runs=16,
            max_consecutive_failed_dag_runs=0,
            has_task_concurrency_limits=False,
            has_import_errors=False,
        )

        session.add_all([asset_scheduled_dag, asset_dep_dag, asset_dep_dag2])
        session.commit()

        # Create asset dependencies
        asset_ref1 = DagScheduleAssetReference(dag_id=ASSET_DEP_DAG_ID, asset_id=asset1.id)
        asset_ref2 = DagScheduleAssetReference(dag_id=ASSET_DEP_DAG2_ID, asset_id=asset2.id)
        asset_ref3 = DagScheduleAssetReference(dag_id=ASSET_SCHEDULED_DAG_ID, asset_id=asset3.id)
        session.add_all([asset_ref1, asset_ref2, asset_ref3])
        session.commit()

    @pytest.fixture(autouse=True)
    def setup(self, dag_maker, session) -> None:
        self._clear_db()

        with dag_maker(
            DAG1_ID,
            dag_display_name=DAG1_DISPLAY_NAME,
            schedule=None,
            start_date=DAG1_START_DATE,
            doc_md="details",
            default_args={
                "depends_on_past": False,
                "retries": 1,
                "retry_delay": timedelta(minutes=5),
            },
            params={"foo": 1},
            tags=["example"],
        ):
            EmptyOperator(task_id=TASK_ID)

        dag_maker.create_dagrun(state=DagRunState.FAILED)

        with dag_maker(
            DAG2_ID,
            schedule=None,
            start_date=DAG2_START_DATE,
            doc_md="details",
            default_args={
                "depends_on_past": False,
                "retries": 1,
                "retry_delay": timedelta(minutes=5),
            },
            params={"foo": 1},
            max_active_tasks=16,
            max_active_runs=16,
        ):
            EmptyOperator(task_id=TASK_ID)

        self._create_deactivated_paused_dag(session)
        self._create_dag_tags(session)
        dag_maker.sync_dagbag_to_db()
        dag_maker.dag_model.last_parse_duration = 0.24
        dag_maker.dag_model.has_task_concurrency_limits = True
        session.merge(dag_maker.dag_model)
        session.commit()

    def teardown_method(self) -> None:
        self._clear_db()


class TestGetDags(TestDagEndpoint):
    """Unit tests for Get DAGs."""

    def _update_and_assert_dag_fields(self, session, expected_fields):
        """Persist DAG controls and query them back before exercising the API."""
        for dag_id, fields in expected_fields.items():
            dag_model = session.get(DagModel, dag_id)
            for field, value in fields.items():
                setattr(dag_model, field, value)
        session.commit()
        session.expire_all()

        persisted = {
            dag_model.dag_id: dag_model
            for dag_model in session.scalars(
                select(DagModel).where(DagModel.dag_id.in_(expected_fields))
            ).all()
        }
        assert set(persisted) == set(expected_fields)
        for dag_id, fields in expected_fields.items():
            for field, value in fields.items():
                assert getattr(persisted[dag_id], field) == value

    def test_get_dags_filter_is_scheduled_combines_with_paused(self, session, test_client):
        self._update_and_assert_dag_fields(
            session,
            {
                DAG1_ID: {"timetable_type": "NullTimetable", "is_paused": True},
                DAG2_ID: {"timetable_type": "NullTimetable", "is_paused": False},
                DAG3_ID: {"timetable_type": "CronTriggerTimetable", "is_paused": True},
            },
        )

        response = test_client.get(
            "/dags",
            params={"is_scheduled": False, "paused": True, "exclude_stale": False},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG1_ID]

    @pytest.mark.parametrize(
        "query_params",
        [
            pytest.param({}, id="no-other-parameters"),
            pytest.param({"limit": 100}, id="with-unrelated-parameter"),
        ],
    )
    def test_get_dags_without_is_scheduled_returns_all_dags(self, test_client, query_params):
        query_params = {**query_params, "exclude_stale": False}

        response = test_client.get("/dags", params=query_params)

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 3
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG1_ID, DAG2_ID, DAG3_ID]

    @pytest.mark.parametrize(
        ("timetable_type", "is_scheduled", "other_timetable_type"),
        [
            pytest.param("NullTimetable", False, "CronTriggerTimetable", id="null"),
            pytest.param(
                "PartitionedAtRuntime",
                False,
                "CronTriggerTimetable",
                id="partitioned-at-runtime",
            ),
            pytest.param("CronTriggerTimetable", True, "NullTimetable", id="cron"),
            pytest.param("OnceTimetable", True, "NullTimetable", id="once"),
            pytest.param("my_plugin.timetables.Custom", True, "NullTimetable", id="plugin"),
        ],
    )
    def test_get_dags_filter_is_scheduled_by_timetable_type(
        self,
        session,
        test_client,
        timetable_type,
        is_scheduled,
        other_timetable_type,
    ):
        self._update_and_assert_dag_fields(
            session,
            {
                DAG1_ID: {"timetable_type": timetable_type},
                DAG2_ID: {"timetable_type": other_timetable_type},
                DAG3_ID: {"timetable_type": other_timetable_type},
            },
        )

        response = test_client.get(
            "/dags",
            params={"is_scheduled": is_scheduled, "exclude_stale": False},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG1_ID]

    @pytest.mark.parametrize(
        "timetable_summary",
        [
            pytest.param("None", id="None"),
            pytest.param(None, id="NoneValue"),
            pytest.param("", id="empty"),
            pytest.param("2 2 * * *", id="cron-summary"),
        ],
    )
    def test_get_dags_filter_is_scheduled_ignores_summary(self, session, test_client, timetable_summary):
        self._update_and_assert_dag_fields(
            session,
            {
                DAG1_ID: {
                    "timetable_type": "NullTimetable",
                    "timetable_summary": timetable_summary,
                },
                DAG2_ID: {"timetable_type": "CronTriggerTimetable"},
                DAG3_ID: {"timetable_type": "CronTriggerTimetable"},
            },
        )

        response = test_client.get(
            "/dags",
            params={"is_scheduled": False, "exclude_stale": False},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG1_ID]

    def test_get_dags_filter_is_scheduled_true(self, session, test_client):
        self._update_and_assert_dag_fields(
            session,
            {
                DAG1_ID: {"timetable_type": "NullTimetable"},
                DAG2_ID: {"timetable_type": "NullTimetable"},
                DAG3_ID: {"timetable_type": "CronTriggerTimetable"},
            },
        )

        response = test_client.get(
            "/dags",
            params={"is_scheduled": True, "exclude_stale": False},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG3_ID]

    def test_get_dags_filter_is_scheduled_combines_with_asset_filter(self, session, test_client):
        self._create_asset_test_data(session)
        self._update_and_assert_dag_fields(
            session,
            {
                ASSET_DEP_DAG_ID: {"timetable_type": "AssetTriggeredTimetable"},
                ASSET_DEP_DAG2_ID: {"timetable_type": "AssetTriggeredTimetable"},
                ASSET_SCHEDULED_DAG_ID: {"timetable_type": "AssetTriggeredTimetable"},
                DAG1_ID: {"timetable_type": "NullTimetable"},
                DAG2_ID: {"timetable_type": "NullTimetable"},
                DAG3_ID: {"timetable_type": "CronTriggerTimetable"},
            },
        )

        response = test_client.get(
            "/dags",
            params={
                "is_scheduled": True,
                "has_asset_schedule": False,
                "exclude_stale": False,
            },
        )

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG3_ID]

    def test_get_dags_filter_is_scheduled_preserves_total_when_paginated(self, session, test_client):
        self._update_and_assert_dag_fields(
            session,
            {
                DAG1_ID: {"timetable_type": "NullTimetable"},
                DAG2_ID: {"timetable_type": "NullTimetable"},
                DAG3_ID: {"timetable_type": "CronTriggerTimetable"},
            },
        )

        response = test_client.get(
            "/dags",
            params={"is_scheduled": False, "exclude_stale": False, "limit": 1},
        )

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG1_ID]

    def test_get_dags_filter_is_scheduled_rejects_invalid_boolean(self, test_client):
        response = test_client.get("/dags", params={"is_scheduled": "not-a-boolean"})

        assert response.status_code == 422

    def test_get_dags_filter_is_scheduled_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dags", params={"is_scheduled": False})

        assert response.status_code == 401

    def test_get_dags_filter_is_scheduled_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dags", params={"is_scheduled": False})

        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("query_params", "expected_total_entries", "expected_ids"),
        [
            # Filters
            ({}, 2, [DAG1_ID, DAG2_ID]),
            ({"limit": 1}, 2, [DAG1_ID]),
            ({"offset": 1}, 2, [DAG2_ID]),
            ({"tags": ["example"]}, 1, [DAG1_ID]),
            (
                {"exclude_stale": False},
                3,
                [DAG1_ID, DAG2_ID, DAG3_ID],
            ),
            ({"paused": True, "exclude_stale": False}, 1, [DAG3_ID]),
            (
                {"paused": False},
                2,
                [DAG1_ID, DAG2_ID],
            ),
            (
                {"owners": ["airflow"]},
                2,
                [DAG1_ID, DAG2_ID],
            ),
            ({"owners": ["test_owner"], "exclude_stale": False}, 1, [DAG3_ID]),
            ({"last_dag_run_state": "success", "exclude_stale": False}, 1, [DAG3_ID]),
            ({"last_dag_run_state": "failed", "exclude_stale": False}, 1, [DAG1_ID]),
            ({"dag_run_state": "failed"}, 1, [DAG1_ID]),
            ({"dag_run_state": "failed", "exclude_stale": False}, 1, [DAG1_ID]),
            (
                {"dag_run_start_date_gte": DAG3_START_DATE_2.isoformat(), "exclude_stale": False},
                1,
                [DAG3_ID],
            ),
            (
                {"dag_run_start_date_gt": DAG3_START_DATE_1.isoformat(), "exclude_stale": False},
                2,
                [DAG1_ID, DAG3_ID],
            ),
            (
                {
                    "dag_run_start_date_gte": DAG1_START_DATE.isoformat(),
                    "dag_run_start_date_lte": DAG2_START_DATE.isoformat(),
                },
                1,
                [DAG1_ID],
            ),
            (
                {
                    "dag_run_start_date_gt": DAG1_START_DATE.isoformat(),
                    "dag_run_start_date_lt": DAG2_START_DATE.isoformat(),
                },
                0,
                [],
            ),
            (
                {
                    "dag_run_start_date_gte": (DAG1_START_DATE - timedelta(days=1)).isoformat(),
                    "dag_run_start_date_gt": (DAG1_START_DATE - timedelta(days=1)).isoformat(),
                },
                1,
                [DAG1_ID],
            ),
            (
                {
                    "dag_run_start_date_gt": DAG1_START_DATE.isoformat(),
                    "dag_run_start_date_lte": DAG2_START_DATE.isoformat(),
                },
                0,
                [],
            ),
            (
                {
                    "dag_run_start_date_lt": DAG2_START_DATE.isoformat(),
                },
                1,
                [DAG1_ID],
            ),
            (
                {
                    "dag_run_start_date_lt": DAG2_START_DATE.isoformat(),
                    "dag_run_start_date_lte": DAG3_START_DATE_2.isoformat(),
                },
                1,
                [DAG1_ID],
            ),
            (
                {
                    "dag_run_end_date_lte": (datetime.now(tz=UTC) + timedelta(days=1)).isoformat(),
                    "exclude_stale": False,
                },
                2,
                [DAG1_ID, DAG3_ID],
            ),
            (
                {
                    "dag_run_end_date_gte": DAG3_START_DATE_2.isoformat(),
                    "dag_run_end_date_lte": (datetime.now(tz=UTC) + timedelta(days=1)).isoformat(),
                    "exclude_stale": False,
                    "last_dag_run_state": "success",
                },
                1,
                [DAG3_ID],
            ),
            (
                {
                    "dag_run_start_date_gte": DAG2_START_DATE.isoformat(),
                    "dag_run_end_date_lte": (datetime.now(tz=UTC) + timedelta(days=1)).isoformat(),
                },
                0,
                [],
            ),
            (
                {
                    "dag_run_start_date_gte": (DAG3_START_DATE_1 - timedelta(days=1)).isoformat(),
                    "dag_run_start_date_lte": (DAG3_START_DATE_1 + timedelta(days=1)).isoformat(),
                    "last_dag_run_state": "success",
                    "dag_run_state": "failed",
                    "exclude_stale": False,
                },
                0,
                [],
            ),
            # Sort
            (
                {"order_by": "-dag_id"},
                2,
                [DAG2_ID, DAG1_ID],
            ),
            (
                {"order_by": "-dag_display_name"},
                2,
                [DAG2_ID, DAG1_ID],
            ),
            (
                {"order_by": "dag_display_name"},
                2,
                [DAG1_ID, DAG2_ID],
            ),
            # Search
            ({"dag_id_pattern": "1"}, 1, [DAG1_ID]),
            ({"dag_id_pattern": "1|2"}, 2, [DAG1_ID, DAG2_ID]),
            ({"dag_display_name_pattern": "test_dag2"}, 1, [DAG2_ID]),
            ({"dag_id_prefix_pattern": "test_dag1"}, 1, [DAG1_ID]),
            ({"dag_id_prefix_pattern": "test_dag1|test_dag2"}, 2, [DAG1_ID, DAG2_ID]),
            ({"dag_display_name_prefix_pattern": "test_dag2"}, 1, [DAG2_ID]),
            # Bundle filters
            (
                {"bundle_name": "dag_maker"},
                2,
                [DAG1_ID, DAG2_ID],
            ),
            ({"bundle_name": "wrong_bundle"}, 0, []),
            ({"bundle_version": "1.0.0"}, 0, []),
            # Timetable type filter
            (
                {
                    "timetable_type": ["CronTriggerTimetable"],
                    "exclude_stale": False,
                },
                1,
                [DAG3_ID],
            ),
            (
                {"timetable_type": ["NullTimetable"], "exclude_stale": False},
                2,
                [DAG1_ID, DAG2_ID],
            ),
            # Asset filters
            ({"has_asset_schedule": True}, 3, [ASSET_DEP_DAG_ID, ASSET_DEP_DAG2_ID, ASSET_SCHEDULED_DAG_ID]),
            ({"has_asset_schedule": False}, 2, [DAG1_ID, DAG2_ID]),
            ({"asset_dependency": "test_asset"}, 1, [ASSET_DEP_DAG_ID]),
            ({"asset_dependency": "dataset"}, 1, [ASSET_DEP_DAG2_ID]),
            ({"asset_dependency": "bucket"}, 1, [ASSET_DEP_DAG2_ID]),
            ({"asset_dependency": "s3://"}, 1, [ASSET_DEP_DAG2_ID]),
            ({"asset_dependency": "nonexistent"}, 0, []),
            ({"has_asset_schedule": True, "asset_dependency": "test_asset"}, 1, [ASSET_DEP_DAG_ID]),
            ({"has_asset_schedule": False, "asset_dependency": "test_asset"}, 0, []),
        ],
    )
    def test_get_dags(self, test_client, query_params, expected_total_entries, expected_ids, session):
        # Only create asset test data for asset-related tests to avoid affecting other tests
        if any(param in query_params for param in ["has_asset_schedule", "asset_dependency"]):
            self._create_asset_test_data(session)

        with assert_queries_count(4):
            response = test_client.get("/dags", params=query_params)
        assert response.status_code == 200
        body = response.json()

        assert body["total_entries"] == expected_total_entries
        actual_ids = [dag["dag_id"] for dag in body["dags"]]

        assert actual_ids == expected_ids

    # Ordering of nulls values is DB specific.
    @pytest.mark.backend("sqlite")
    @pytest.mark.parametrize(
        ("query_params", "expected_total_entries", "expected_ids"),
        [
            (
                {"order_by": "next_dagrun", "exclude_stale": False},
                3,
                [DAG1_ID, DAG2_ID, DAG3_ID],
            ),
            (
                {"order_by": "last_run_state", "exclude_stale": False},
                3,
                [DAG2_ID, DAG1_ID, DAG3_ID],
            ),
            (
                {"order_by": "-last_run_state", "exclude_stale": False},
                3,
                [DAG3_ID, DAG1_ID, DAG2_ID],
            ),
            (
                {"order_by": "last_run_start_date", "exclude_stale": False},
                3,
                [DAG2_ID, DAG1_ID, DAG3_ID],
            ),
            (
                {"order_by": "-last_run_start_date", "exclude_stale": False},
                3,
                [DAG3_ID, DAG1_ID, DAG2_ID],
            ),
            (
                {"order_by": ["next_dagrun", "-dag_display_name"], "exclude_stale": False},
                3,
                [DAG2_ID, DAG1_ID, DAG3_ID],
            ),
        ],
    )
    def test_get_dags_with_nullable_fields(
        self, test_client, query_params, expected_total_entries, expected_ids, session
    ):
        with assert_queries_count(4):
            response = test_client.get("/dags", params=query_params)
        assert response.status_code == 200
        body = response.json()

        assert body["total_entries"] == expected_total_entries
        actual_ids = [dag["dag_id"] for dag in body["dags"]]

        assert actual_ids == expected_ids

    @mock.patch("airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids")
    def test_get_dags_should_call_get_authorized_dag_ids(self, mock_get_authorized_dag_ids, test_client):
        mock_get_authorized_dag_ids.return_value = {DAG1_ID, DAG2_ID}
        response = test_client.get("/dags")
        mock_get_authorized_dag_ids.assert_called_once_with(user=mock.ANY, method="GET")
        assert response.status_code == 200
        body = response.json()

        assert body["total_entries"] == 2
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG1_ID, DAG2_ID]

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

    @pytest.mark.parametrize(
        ("setup_favorites", "expected_total_entries", "expected_ids"),
        [
            ([], 0, []),
            ([DAG1_ID], 1, [DAG1_ID]),
            ([DAG1_ID, DAG2_ID], 2, [DAG1_ID, DAG2_ID]),
        ],
    )
    def test_get_dags_filter_favorites(
        self, session, test_client, setup_favorites, expected_total_entries, expected_ids
    ):
        """Test filtering DAGs by is_favorite=true."""
        for dag_id in setup_favorites:
            session.add(DagFavorite(user_id="test", dag_id=dag_id))
        session.commit()

        response = test_client.get("/dags", params={"is_favorite": True})

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == expected_total_entries
        assert sorted([dag["dag_id"] for dag in body["dags"]]) == sorted(expected_ids)

    def test_get_dags_filter_non_favorites(self, session, test_client):
        """Test filtering DAGs by is_favorite=false."""
        # Mark DAG1 as favorite
        session.add(DagFavorite(user_id="test", dag_id=DAG1_ID))
        session.commit()

        response = test_client.get("/dags", params={"is_favorite": False})

        assert response.status_code == 200
        body = response.json()

        # Should return only non-favorite DAGs (DAG2)
        assert body["total_entries"] == 1
        assert [dag["dag_id"] for dag in body["dags"]] == [DAG2_ID]

    def test_get_dags_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dags")
        assert response.status_code == 401

    def test_get_dags_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dags")
        assert response.status_code == 403

    @pytest.mark.parametrize(
        "params",
        [
            {"last_dag_run_state": "success"},
            {"dag_run_state": ["success"]},
            {"dag_run_start_date_gte": "2020-01-01T00:00:00Z"},
            {"dag_run_end_date_lte": "2020-01-01T00:00:00Z"},
            {"order_by": "last_run_state"},
            {"order_by": "-last_run_start_date"},
        ],
    )
    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.is_authorized_dag",
        autospec=True,
        side_effect=lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.RUN
        ),
    )
    def test_get_dags_by_dag_runs_should_response_403_without_dag_run_access(self, _, test_client, params):
        response = test_client.get("/dags", params=params)
        assert response.status_code == 403

    @pytest.mark.parametrize("params", [{}, {"order_by": "dag_id"}, {"paused": False}])
    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.is_authorized_dag",
        autospec=True,
        side_effect=lambda _self, *, method, user, access_entity=None, details=None: (
            access_entity != DagAccessEntity.RUN
        ),
    )
    def test_get_dags_without_dag_run_params_does_not_need_dag_run_access(self, _, test_client, params):
        response = test_client.get("/dags", params=params)
        assert response.status_code == 200
        assert DAG1_ID in [dag["dag_id"] for dag in response.json()["dags"]]

    @pytest.mark.parametrize(
        ("filter_value", "expected_ids"),
        [
            (True, [DAG1_ID]),
            (False, [DAG2_ID]),
        ],
    )
    def test_get_dags_filter_has_import_errors(self, session, test_client, filter_value, expected_ids):
        dag = session.get(DagModel, DAG1_ID)
        dag.has_import_errors = True
        session.commit()

        response = test_client.get("/dags", params={"has_import_errors": filter_value})
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert [dag["dag_id"] for dag in body["dags"]] == expected_ids

    def test_get_dags_no_n_plus_one_queries(self, session, test_client):
        """Test that fetching DAGs with tags doesn't trigger n+1 queries."""
        num_dags = 5
        for i in range(num_dags):
            dag_id = f"test_dag_queries_{i}"
            dag_model = DagModel(
                dag_id=dag_id,
                bundle_name="dag_maker",
                fileloc=f"/tmp/{dag_id}.py",
                is_stale=False,
            )
            session.add(dag_model)
            session.flush()

            for j in range(3):
                tag = DagTag(name=f"tag_{i}_{j}", dag_id=dag_id)
                session.add(tag)

        session.commit()
        session.expire_all()

        with count_queries() as result:
            response = test_client.get("/dags", params={"limit": 10})

        assert response.status_code == 200
        body = response.json()
        dags_with_our_prefix = [d for d in body["dags"] if d["dag_id"].startswith("test_dag_queries_")]
        assert len(dags_with_our_prefix) == num_dags
        for dag in dags_with_our_prefix:
            assert len(dag["tags"]) == 3

        first_query_count = sum(result.values())

        # Add more DAGs and verify query count doesn't scale linearly
        for i in range(num_dags, num_dags + 3):
            dag_id = f"test_dag_queries_{i}"
            dag_model = DagModel(
                dag_id=dag_id,
                bundle_name="dag_maker",
                fileloc=f"/tmp/{dag_id}.py",
                is_stale=False,
            )
            session.add(dag_model)
            session.flush()

            for j in range(3):
                tag = DagTag(name=f"tag_{i}_{j}", dag_id=dag_id)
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

    def test_get_dags_should_not_query_on_event_loop(self, test_client, event_loop_queries):
        """Nothing is queried while the response is serialized on the event loop."""
        response = test_client.get("/dags")
        assert response.status_code == 200
        tags = {dag["dag_id"]: [tag["name"] for tag in dag["tags"]] for dag in response.json()["dags"]}
        assert "tag_2" in tags[DAG1_ID]
        assert event_loop_queries == []

    @pytest.mark.parametrize(
        ("deadline", "expected_alert_count"),
        [
            pytest.param(_deadline_alert(), 1, id="single-deadline"),
            pytest.param(
                [
                    _deadline_alert(DeadlineReference.DAGRUN_LOGICAL_DATE, hours=1),
                    _deadline_alert(DeadlineReference.DAGRUN_QUEUED_AT, hours=2),
                ],
                2,
                id="multiple-deadlines",
            ),
        ],
    )
    @_ALWAYS_RESERIALIZE
    def test_get_dags_includes_dag_with_deadline(
        self, dag_maker, test_client, session, deadline, expected_alert_count
    ):
        deadline_dag_id = "test_dag_with_deadline"
        with dag_maker(deadline_dag_id, schedule=None, start_date=DAG1_START_DATE, deadline=deadline):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()
        assert _count_deadline_alerts(session, deadline_dag_id) == expected_alert_count

        response = test_client.get("/dags")
        assert response.status_code == 200
        dag_ids = [dag["dag_id"] for dag in response.json()["dags"]]
        assert deadline_dag_id in dag_ids


class TestPatchDag(TestDagEndpoint):
    """Unit tests for Patch DAG."""

    @pytest.mark.parametrize(
        (
            "query_params",
            "dag_id",
            "body",
            "expected_status_code",
            "expected_is_paused",
            "expected_tags",
            "expected_display_name",
        ),
        [
            ({}, "fake_dag_id", {"is_paused": True}, 404, None, [], "fake_dag_display_name"),
            (
                {"update_mask": ["field_1", "is_paused"]},
                DAG1_ID,
                {"is_paused": True},
                400,
                None,
                [],
                DAG1_DISPLAY_NAME,
            ),
            ({}, DAG1_ID, {"is_paused": True}, 200, True, ["example", "tag_2"], DAG1_DISPLAY_NAME),
            ({}, DAG1_ID, {"is_paused": False}, 200, False, ["example", "tag_2"], DAG1_DISPLAY_NAME),
            (
                {"update_mask": ["is_paused"]},
                DAG1_ID,
                {"is_paused": True},
                200,
                True,
                ["example", "tag_2"],
                DAG1_DISPLAY_NAME,
            ),
            (
                {"update_mask": ["is_paused"]},
                DAG1_ID,
                {"is_paused": False},
                200,
                False,
                ["example", "tag_2"],
                DAG1_DISPLAY_NAME,
            ),
        ],
    )
    def test_patch_dag(
        self,
        test_client,
        query_params,
        dag_id,
        body,
        expected_status_code,
        expected_is_paused,
        expected_tags,
        expected_display_name,
        session,
    ):
        response = test_client.patch(f"/dags/{dag_id}", json=body, params=query_params)

        assert response.status_code == expected_status_code
        if expected_status_code == 200:
            body = response.json()
            assert body["is_paused"] == expected_is_paused
            check_last_log(session, dag_id=dag_id, event="patch_dag", logical_date=None)

            tags = body.get("tags", [])
            assert len(tags) == len(expected_tags)

            for tag in tags:
                assert tag["name"] in expected_tags
                assert tag["dag_id"] == dag_id
                assert tag["dag_display_name"] == expected_display_name

    @pytest.mark.parametrize(
        ("requested_state", "is_paused", "is_draining"),
        [
            (DagSchedulingState.ACTIVE, False, False),
            (DagSchedulingState.DRAINING, False, True),
            (DagSchedulingState.PAUSED, True, False),
        ],
    )
    def test_patch_dag_scheduling_state(self, test_client, session, requested_state, is_paused, is_draining):
        response = test_client.patch(
            f"/dags/{DAG1_ID}",
            json={"scheduling_state": requested_state},
        )

        assert response.status_code == 200
        assert response.json()["scheduling_state"] == requested_state
        dag_model = session.get(DagModel, DAG1_ID)
        assert dag_model.is_paused is is_paused
        assert dag_model.is_draining is is_draining

    def test_patch_dag_rejects_multiple_state_fields(self, test_client):
        response = test_client.patch(
            f"/dags/{DAG1_ID}",
            json={"is_paused": False, "scheduling_state": DagSchedulingState.DRAINING},
        )

        assert response.status_code == 422

    @pytest.mark.parametrize(
        ("body", "expected_state"),
        [
            ({"is_paused": True, "scheduling_state": None}, DagSchedulingState.PAUSED),
            ({"is_paused": False, "scheduling_state": None}, DagSchedulingState.ACTIVE),
            (
                {"is_paused": None, "scheduling_state": DagSchedulingState.DRAINING},
                DagSchedulingState.DRAINING,
            ),
        ],
    )
    def test_patch_dag_accepts_unset_counterpart_sent_as_null(self, test_client, body, expected_state):
        """Generated clients send the whole model, so the unused field arrives as an explicit null."""
        response = test_client.patch(f"/dags/{DAG1_ID}", json=body)

        assert response.status_code == 200
        assert response.json()["scheduling_state"] == expected_state

    @pytest.mark.parametrize("field", ["is_paused", "scheduling_state"])
    def test_patch_dag_rejects_null_state(self, test_client, field):
        response = test_client.patch(f"/dags/{DAG1_ID}", json={field: None})

        assert response.status_code == 422

    def test_patch_dag_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch(f"/dags/{DAG1_ID}", json={"is_paused": True})
        assert response.status_code == 401

    def test_patch_dag_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(f"/dags/{DAG1_ID}", json={"is_paused": True})
        assert response.status_code == 403

    @pytest.mark.parametrize(
        "is_paused_value",
        [True, False],
    )
    def test_patch_dag_audit_log_payload(self, test_client, is_paused_value, session):
        """Test that audit log payload correctly reflects the is_paused value."""
        response = test_client.patch(f"/dags/{DAG1_ID}", json={"is_paused": is_paused_value})
        assert response.status_code == 200

        # Check that the audit log has the correct is_paused value
        expected_extra = {"is_paused": is_paused_value, "method": "PATCH"}
        check_last_log(
            session, dag_id=DAG1_ID, event="patch_dag", logical_date=None, expected_extra=expected_extra
        )

    @_ALWAYS_RESERIALIZE
    def test_patch_dag_with_deadline(self, dag_maker, test_client, session):
        deadline_dag_id = "test_patch_deadline_dag"
        with dag_maker(
            deadline_dag_id,
            schedule=None,
            start_date=DAG1_START_DATE,
            deadline=_deadline_alert(),
        ):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()
        assert _count_deadline_alerts(session, deadline_dag_id) == 1

        response = test_client.patch(f"/dags/{deadline_dag_id}", json={"is_paused": True})
        assert response.status_code == 200
        assert response.json()["is_paused"] is True

        response = test_client.patch(f"/dags/{deadline_dag_id}", json={"is_paused": False})
        assert response.status_code == 200
        assert response.json()["is_paused"] is False


class TestPatchDags(TestDagEndpoint):
    """Unit tests for Patch DAGs."""

    @pytest.mark.parametrize(
        ("query_params", "body", "expected_status_code", "expected_ids", "expected_paused_ids"),
        [
            ({"update_mask": ["field_1", "is_paused"]}, {"is_paused": True}, 400, None, None),
            (
                {"exclude_stale": False},
                {"is_paused": True},
                200,
                [],
                [],
            ),  # no-op because the dag_id_pattern is not provided
            (
                {"exclude_stale": False, "dag_id_pattern": "~"},
                {"is_paused": True},
                200,
                [DAG1_ID, DAG2_ID, DAG3_ID],
                [DAG1_ID, DAG2_ID, DAG3_ID],
            ),
            (
                {"exclude_stale": False, "dag_id_pattern": "~"},
                {"is_paused": False},
                200,
                [DAG1_ID, DAG2_ID, DAG3_ID],
                [],
            ),
            (
                {"dag_id_pattern": "~"},
                {"is_paused": True},
                200,
                [DAG1_ID, DAG2_ID],
                [DAG1_ID, DAG2_ID],
            ),
            (
                {"dag_id_pattern": "dag1"},
                {"is_paused": True},
                200,
                [DAG1_ID],
                [DAG1_ID],
            ),
        ],
    )
    def test_patch_dags(
        self,
        test_client,
        query_params,
        body,
        expected_status_code,
        expected_ids,
        expected_paused_ids,
        session,
    ):
        response = test_client.patch("/dags", json=body, params=query_params)

        assert response.status_code == expected_status_code
        if expected_status_code == 200:
            body = response.json()
            assert {dag["dag_id"] for dag in body["dags"]} == set(expected_ids)
            paused_dag_ids = {dag["dag_id"] for dag in body["dags"] if dag["is_paused"]}
            assert paused_dag_ids == set(expected_paused_ids)
            check_last_log(session, dag_id=None, event="patch_dags", logical_date=None)

    def test_patch_dags_should_not_query_tags_on_event_loop(self, test_client, event_loop_queries):
        """Nothing is queried while the response is serialized on the event loop."""
        response = test_client.patch("/dags", json={"is_paused": True}, params={"dag_id_pattern": "~"})
        assert response.status_code == 200
        tags = {dag["dag_id"]: [tag["name"] for tag in dag["tags"]] for dag in response.json()["dags"]}
        assert "tag_2" in tags[DAG1_ID]
        assert event_loop_queries == []

    @pytest.mark.parametrize(
        ("tags_to_add", "query_params", "body", "expected_ids", "expected_paused_ids"),
        [
            (
                [(DAG1_ID, "tag_1"), (DAG2_ID, "tag_1")],
                {"dag_id_pattern": "~", "tags": ["tag_1"], "tags_match_mode": "any"},
                {"is_paused": True},
                [DAG1_ID, DAG2_ID],
                [DAG1_ID, DAG2_ID],
            ),
            (
                [(DAG1_ID, "tag_1"), (DAG2_ID, "tag_2")],
                {"dag_id_pattern": "~", "tags": ["tag_1", "tag_2"], "tags_match_mode": "any"},
                {"is_paused": True},
                [DAG1_ID, DAG2_ID],
                [DAG1_ID, DAG2_ID],
            ),
            (
                [(DAG1_ID, "tag_1"), (DAG1_ID, "tag_3"), (DAG2_ID, "tag_1"), (DAG2_ID, "tag_3")],
                {"dag_id_pattern": "~", "tags": ["tag_1", "tag_3"], "tags_match_mode": "all"},
                {"is_paused": True},
                [DAG1_ID, DAG2_ID],
                [DAG1_ID, DAG2_ID],
            ),
        ],
    )
    def test_patch_dags_by_tags(
        self,
        test_client,
        tags_to_add,
        query_params,
        body,
        expected_ids,
        expected_paused_ids,
        session,
    ):
        for dag_id, tag_name in tags_to_add:
            session.add(DagTag(dag_id=dag_id, name=tag_name))
        session.commit()

        response = test_client.patch("/dags", json=body, params=query_params)
        assert response.status_code == 200
        resp_body = response.json()
        assert {dag["dag_id"] for dag in resp_body["dags"]} == set(expected_ids)
        paused_dag_ids = {dag["dag_id"] for dag in resp_body["dags"] if dag["is_paused"]}
        assert paused_dag_ids == set(expected_paused_ids)

    def test_patch_dags_updates_all_beyond_limit(self, test_client, session):
        response = test_client.patch(
            "/dags",
            json={"is_paused": True},
            params={"dag_id_pattern": "~", "limit": 1},
        )
        assert response.status_code == 200
        assert len(response.json()["dags"]) == 1
        paused_dags = session.scalars(
            select(DagModel.dag_id).where(DagModel.is_paused, ~DagModel.is_stale)
        ).all()
        assert set(paused_dags) == {DAG1_ID, DAG2_ID}

    @pytest.mark.parametrize(
        ("requested_state", "expected_states"),
        [
            (DagSchedulingState.DRAINING, {DAG1_ID: DagSchedulingState.DRAINING}),
            (DagSchedulingState.PAUSED, {DAG1_ID: DagSchedulingState.PAUSED}),
        ],
    )
    def test_patch_dags_scheduling_state(self, test_client, requested_state, expected_states):
        response = test_client.patch(
            "/dags",
            json={"scheduling_state": requested_state},
            params={"dag_id_pattern": "dag1"},
        )

        assert response.status_code == 200
        assert {dag["dag_id"]: dag["scheduling_state"] for dag in response.json()["dags"]} == expected_states

    def test_patch_dags_rejects_update_mask_for_other_state_field(self, test_client):
        response = test_client.patch(
            "/dags",
            json={"scheduling_state": DagSchedulingState.DRAINING},
            params={"dag_id_pattern": "dag1", "update_mask": "is_paused"},
        )

        assert response.status_code == 422

    @mock.patch("airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids")
    def test_patch_dags_should_call_authorized_dag_ids(self, mock_get_authorized_dag_ids, test_client):
        mock_get_authorized_dag_ids.return_value = {DAG1_ID, DAG2_ID}
        response = test_client.patch(
            "/dags", json={"is_paused": False}, params={"exclude_stale": False, "dag_id_pattern": "~"}
        )
        mock_get_authorized_dag_ids.assert_called_once_with(user=mock.ANY, method="PUT")
        assert response.status_code == 200
        body = response.json()

        assert {dag["dag_id"] for dag in body["dags"]} == {DAG1_ID, DAG2_ID}

    def test_patch_dags_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch("/dags", json={"is_paused": True})
        assert response.status_code == 401

    def test_patch_dags_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch("/dags", json={"is_paused": True})
        assert response.status_code == 403

    @_ALWAYS_RESERIALIZE
    def test_patch_dags_includes_dag_with_deadline(self, dag_maker, test_client, session):
        deadline_dag_id = "test_bulk_patch_deadline"
        with dag_maker(
            deadline_dag_id,
            schedule=None,
            start_date=DAG1_START_DATE,
            deadline=_deadline_alert(),
        ):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()
        assert _count_deadline_alerts(session, deadline_dag_id) == 1

        response = test_client.patch(
            "/dags",
            json={"is_paused": True},
            params={"dag_id_pattern": "~"},
        )
        assert response.status_code == 200
        body = response.json()
        patched_ids = {dag["dag_id"] for dag in body["dags"]}
        assert deadline_dag_id in patched_ids
        assert all(dag["is_paused"] for dag in body["dags"] if dag["dag_id"] == deadline_dag_id)


class TestBulkDags(TestDagEndpoint):
    """Unit tests for bulk pause/resume/drain of Dags."""

    def test_bulk_update_pauses_dags(self, test_client, session):
        response = test_client.patch(
            "/dags/bulk",
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"dag_id": DAG1_ID, "scheduling_state": DagSchedulingState.PAUSED},
                            {"dag_id": DAG2_ID, "scheduling_state": DagSchedulingState.PAUSED},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert sorted(body["update"]["success"]) == [DAG1_ID, DAG2_ID]
        assert body["update"]["errors"] == []
        session.expire_all()
        assert session.scalar(select(DagModel.is_paused).where(DagModel.dag_id == DAG1_ID)) is True
        assert session.scalar(select(DagModel.is_paused).where(DagModel.dag_id == DAG2_ID)) is True
        check_last_log(session, dag_id=None, event="bulk_dags", logical_date=None)

    def test_bulk_update_drains_dags(self, test_client, session):
        response = test_client.patch(
            "/dags/bulk",
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"dag_id": DAG1_ID, "scheduling_state": DagSchedulingState.DRAINING},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == [DAG1_ID]
        session.expire_all()
        dag = session.scalar(select(DagModel).where(DagModel.dag_id == DAG1_ID))
        assert dag.is_paused is False
        assert dag.is_draining is True

    def test_bulk_update_unpauses_paused_and_draining_dags(self, test_client, session):
        session.execute(update(DagModel).where(DagModel.dag_id == DAG1_ID).values(is_paused=True))
        session.execute(update(DagModel).where(DagModel.dag_id == DAG2_ID).values(is_draining=True))
        session.commit()

        response = test_client.patch(
            "/dags/bulk",
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"dag_id": DAG1_ID, "scheduling_state": DagSchedulingState.ACTIVE},
                            {"dag_id": DAG2_ID, "scheduling_state": DagSchedulingState.ACTIVE},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        assert sorted(response.json()["update"]["success"]) == [DAG1_ID, DAG2_ID]
        session.expire_all()
        for dag_id in (DAG1_ID, DAG2_ID):
            dag = session.get(DagModel, dag_id)
            assert dag.is_paused is False
            assert dag.is_draining is False

    def test_bulk_update_accepts_legacy_is_paused(self, test_client, session):
        response = test_client.patch(
            "/dags/bulk",
            json={"actions": [{"action": "update", "entities": [{"dag_id": DAG1_ID, "is_paused": True}]}]},
        )
        assert response.status_code == 200
        session.expire_all()
        assert session.scalar(select(DagModel.is_paused).where(DagModel.dag_id == DAG1_ID)) is True

    def test_bulk_update_not_found_fails(self, test_client, session):
        """FAIL semantics: an unknown dag_id fails the whole action and nothing is updated."""
        response = test_client.patch(
            "/dags/bulk",
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"dag_id": DAG1_ID, "scheduling_state": DagSchedulingState.PAUSED},
                            {"dag_id": "does_not_exist", "scheduling_state": DagSchedulingState.PAUSED},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == []
        errors = body["update"]["errors"]
        assert len(errors) == 1
        assert errors[0]["status_code"] == 404
        assert "does_not_exist" in errors[0]["error"]
        session.expire_all()
        assert session.scalar(select(DagModel.is_paused).where(DagModel.dag_id == DAG1_ID)) is False

    def test_bulk_update_not_found_skip(self, test_client, session):
        response = test_client.patch(
            "/dags/bulk",
            json={
                "actions": [
                    {
                        "action": "update",
                        "action_on_non_existence": "skip",
                        "entities": [
                            {"dag_id": DAG1_ID, "scheduling_state": DagSchedulingState.PAUSED},
                            {"dag_id": "does_not_exist", "scheduling_state": DagSchedulingState.PAUSED},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == [DAG1_ID]
        assert body["update"]["errors"] == []

    @pytest.mark.parametrize("action", ["create", "delete"])
    def test_bulk_create_and_delete_not_supported(self, test_client, action):
        entity = (
            {"dag_id": DAG1_ID, "scheduling_state": DagSchedulingState.PAUSED}
            if action == "create"
            else DAG1_ID
        )
        response = test_client.patch(
            "/dags/bulk",
            json={"actions": [{"action": action, "entities": [entity]}]},
        )
        assert response.status_code == 200
        body = response.json()
        assert body[action]["success"] == []
        assert body[action]["errors"][0]["status_code"] == 405

    def test_bulk_update_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch(
            "/dags/bulk",
            json={"actions": [{"action": "update", "entities": [{"dag_id": DAG1_ID, "is_paused": True}]}]},
        )
        assert response.status_code == 401

    def test_bulk_update_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch(
            "/dags/bulk",
            json={"actions": [{"action": "update", "entities": [{"dag_id": DAG1_ID, "is_paused": True}]}]},
        )
        assert response.status_code == 403

    def test_bulk_update_rejects_unauthorized_dag_ids(self, test_client, session):
        """A 403 if any entity references a Dag the user can't access; nothing is updated."""
        restricted_bundle = DagBundleModel(name="restricted-bundle-bulk")
        restricted_team = Team(name="restricted-team-bulk")
        restricted_bundle.teams.append(restricted_team)
        session.add_all([restricted_bundle, restricted_team])
        session.flush()
        session.execute(
            update(DagModel).where(DagModel.dag_id == DAG2_ID).values(bundle_name="restricted-bundle-bulk")
        )
        session.commit()

        auth_manager = test_client.app.state.auth_manager
        token = auth_manager._get_token_signer().generate(
            auth_manager.serialize_user(
                SimpleAuthManagerUser(username="limited-user", role="user", teams=[]),
            )
        )
        with (
            mock.patch("airflow.models.revoked_token.RevokedToken.is_revoked", return_value=False),
            TestClient(
                test_client.app,
                headers={"Authorization": f"Bearer {token}"},
                base_url=str(test_client.base_url),
            ) as limited_test_client,
        ):
            response = limited_test_client.patch(
                "/dags/bulk",
                json={
                    "actions": [
                        {
                            "action": "update",
                            "entities": [
                                {"dag_id": DAG1_ID, "is_paused": True},
                                {"dag_id": DAG2_ID, "is_paused": True},
                            ],
                        }
                    ]
                },
            )

        assert response.status_code == 403
        session.expire_all()
        assert session.scalar(select(DagModel.is_paused).where(DagModel.dag_id == DAG1_ID)) is False


class TestFavoriteDag(TestDagEndpoint):
    """Unit tests for favoriting a DAG."""

    @pytest.mark.parametrize(
        ("dag_id", "expected_status_code", "expected_exist_in_favorites"),
        [
            ("fake_dag_id", 404, None),
            (DAG1_ID, 204, True),
        ],
    )
    def test_favorite_dag(
        self, test_client, dag_id, expected_status_code, expected_exist_in_favorites, session
    ):
        response = test_client.post(f"/dags/{dag_id}/favorite")
        assert response.status_code == expected_status_code

        if expected_status_code == 204:
            result = session.execute(
                select(DagFavorite).where(DagFavorite.dag_id == dag_id, DagFavorite.user_id == "test")
            ).first()
            assert result is not None if expected_exist_in_favorites else result is None
            check_last_log(session, dag_id=dag_id, event="favorite_dag", logical_date=None)

    def test_favorite_dag_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post(f"/dags/{DAG1_ID}/favorite")
        assert response.status_code == 401

    def test_favorite_dag_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post(f"/dags/{DAG1_ID}/favorite")
        assert response.status_code == 403

    def test_favoriting_already_favorited_dag_returns_409(self, test_client):
        response = test_client.post(f"/dags/{DAG1_ID}/favorite")
        assert response.status_code == 204

        response = test_client.post(f"/dags/{DAG1_ID}/favorite")
        assert response.status_code == 409
        assert response.json()["detail"] == "Dag is already marked as favorite"

    def test_favorite_dag_existence_check_is_bounded(self, test_client):
        """The existing-favorite existence probe must ask the DB for one row."""
        with capture_orm_selects("dag_favorite") as statements:
            response = test_client.post(f"/dags/{DAG1_ID}/favorite")

        assert response.status_code == 204
        assert statements, "expected the endpoint to query the dag_favorite table"
        for sql in statements:
            assert re.search(r"\bLIMIT 1\b", sql), (
                f"favorite existence check is not bounded to one row: {sql}"
            )


class TestUnfavoriteDag(TestDagEndpoint):
    """Unit tests for unfavoriting a DAG."""

    @pytest.mark.parametrize(
        ("dag_id", "expected_status_code", "expected_exist_in_favorites"),
        [
            ("fake_dag_id", 404, None),
            (DAG1_ID, 204, False),
        ],
    )
    def test_unfavorite_dag(
        self, test_client, dag_id, expected_status_code, expected_exist_in_favorites, session
    ):
        if dag_id != "fake_dag_id":
            session.execute(insert(DagFavorite).values(dag_id=dag_id, user_id="test"))
            session.commit()

        response = test_client.post(f"/dags/{dag_id}/unfavorite")
        assert response.status_code == expected_status_code

        if expected_status_code == 204:
            result = session.execute(
                select(DagFavorite).where(DagFavorite.dag_id == dag_id, DagFavorite.user_id == "test")
            ).first()
            assert result is not None if expected_exist_in_favorites else result is None
            check_last_log(session, dag_id=dag_id, event="unfavorite_dag", logical_date=None)

    def test_unfavorite_dag_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post(f"/dags/{DAG1_ID}/unfavorite")
        assert response.status_code == 401

    def test_unfavorite_dag_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post(f"/dags/{DAG1_ID}/unfavorite")
        assert response.status_code == 403

    def test_unfavoriting_dag_that_is_not_favorite_returns_409(self, test_client):
        response = test_client.post(f"/dags/{DAG1_ID}/unfavorite")
        assert response.status_code == 409

    def test_unfavorite_dag_existence_check_is_bounded(self, test_client, session):
        """The existing-favorite existence probe must ask the DB for one row."""
        session.execute(insert(DagFavorite).values(dag_id=DAG1_ID, user_id="test"))
        session.commit()

        with capture_orm_selects("dag_favorite") as statements:
            response = test_client.post(f"/dags/{DAG1_ID}/unfavorite")

        assert response.status_code == 204
        assert statements, "expected the endpoint to query the dag_favorite table"
        for sql in statements:
            assert re.search(r"\bLIMIT 1\b", sql), (
                f"favorite existence check is not bounded to one row: {sql}"
            )


class TestDagDetails(TestDagEndpoint):
    """Unit tests for DAG Details."""

    @pytest.mark.parametrize(
        (
            "query_params",
            "dag_id",
            "expected_status_code",
            "dag_display_name",
            "start_date",
            "owner_links",
            "last_parse_duration",
        ),
        [
            ({}, "fake_dag_id", 404, "fake_dag", "2023-12-31T00:00:00Z", {}, None),
            ({}, DAG2_ID, 200, DAG2_ID, "2021-06-15T00:00:00Z", {}, 0.24),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_dag_details(
        self,
        test_client,
        query_params,
        dag_id,
        expected_status_code,
        dag_display_name,
        start_date,
        owner_links,
        last_parse_duration,
    ):
        response = test_client.get(f"/dags/{dag_id}/details", params=query_params)
        assert response.status_code == expected_status_code
        if expected_status_code != 200:
            return

        # Match expected and actual responses below.
        res_json = response.json()
        last_parsed = res_json["last_parsed"]
        last_parsed_time = res_json["last_parsed_time"]
        file_token = res_json["file_token"]
        expected = {
            "active_runs_count": 0,
            "allowed_run_types": None,
            "asset_expression": None,
            "bundle_name": "dag_maker",
            "bundle_version": None,
            "catchup": False,
            "concurrency": 16,
            "dag_display_name": dag_display_name,
            "dag_id": dag_id,
            "dag_run_timeout": None,
            "default_args": {
                "depends_on_past": False,
                "retries": 1,
                "retry_delay": "PT5M",
            },
            "description": None,
            "doc_md": "details",
            "end_date": None,
            "fileloc": __file__,
            "file_token": file_token,
            "has_import_errors": False,
            "has_task_concurrency_limits": True,
            "is_backfillable": False,
            "is_favorite": False,
            "is_paused": False,
            "is_paused_upon_creation": None,
            "is_stale": False,
            "latest_dag_version": {
                "bundle_name": "dag_maker",
                # The bundle has no version yet, and a url template that interpolates one has
                # nothing to render until it does.
                "bundle_url": None,
                "bundle_version": None,
                "created_at": mock.ANY,
                "dag_id": "test_dag2",
                "id": mock.ANY,
                "version_number": 1,
                "dag_display_name": dag_display_name,
            },
            "last_expired": None,
            "last_parsed": last_parsed,
            "last_parsed_time": last_parsed_time,
            "last_parse_duration": last_parse_duration,
            "max_active_runs": 16,
            "max_active_tasks": 16,
            "max_consecutive_failed_dag_runs": 0,
            "next_dagrun_data_interval_end": None,
            "next_dagrun_data_interval_start": None,
            "next_dagrun_logical_date": None,
            "next_dagrun_run_after": None,
            "owners": ["airflow"],
            "owner_links": {},
            "params": {
                "foo": {
                    "description": None,
                    "schema": {},
                    "source": None,
                    "value": 1,
                }
            },
            "relative_fileloc": "test_dags.py",
            "render_template_as_native_obj": False,
            "rerun_with_latest_version": None,
            "scheduling_state": "active",
            "start_date": start_date,
            "suggested_partition_key": None,
            "tags": [],
            "template_search_path": None,
            "timetable_description": "Never, external triggers only",
            "timetable_partitioned": False,
            "timetable_partitioned_at_runtime": False,
            "timetable_periodic": False,
            "timetable_summary": None,
            "timezone": UTC_JSON_REPR,
            "team_name": None,
        }
        assert res_json == expected

    def test_dag_details_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/dags/{DAG1_ID}/details")
        assert response.status_code == 401

    def test_dag_details_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/dags/{DAG1_ID}/details")
        assert response.status_code == 403

    def test_dag_details_includes_is_favorite_field(self, session, test_client):
        """Test that DAG details include the is_favorite field."""
        # Mark DAG2 as favorite
        session.add(DagFavorite(user_id="test", dag_id=DAG2_ID))
        session.commit()

        response = test_client.get(f"/dags/{DAG2_ID}/details")
        assert response.status_code == 200
        body = response.json()

        # Verify is_favorite field is present and correct
        assert "is_favorite" in body
        assert isinstance(body["is_favorite"], bool)
        assert body["is_favorite"] is True

        # Test with non-favorite DAG
        response = test_client.get(f"/dags/{DAG1_ID}/details")
        assert response.status_code == 200
        body = response.json()

        assert "is_favorite" in body
        assert isinstance(body["is_favorite"], bool)
        assert body["is_favorite"] is False

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
    )
    def test_dag_details_hides_assets_the_caller_may_not_read(
        self, mock_get_authorized_assets, session, test_client
    ):
        dag_model = session.get(DagModel, DAG2_ID)
        dag_model.asset_expression = {
            "all": [
                {"asset": {"uri": "s3://bucket/visible", "name": "visible", "group": "asset", "id": 1}},
                {"asset": {"uri": "s3://bucket/secret", "name": "secret", "group": "asset", "id": 2}},
            ]
        }
        session.commit()
        mock_get_authorized_assets.return_value = {1}

        response = test_client.get(f"/dags/{DAG2_ID}/details")

        assert response.status_code == 200
        assert response.json()["asset_expression"] == {
            "all": [
                {
                    "asset": {
                        "uri": "s3://bucket/visible",
                        "name": "visible",
                        "group": "asset",
                        "id": 1,
                        "hidden": False,
                    }
                },
                {"asset": {"uri": None, "name": None, "group": "asset", "id": None, "hidden": True}},
            ]
        }
        assert "s3://bucket/secret" not in response.text

        # Only the response is redacted: writing the blanked leaves back through the request
        # session would overwrite the stored expression when that session commits.
        session.expire_all()
        assert session.get(DagModel, DAG2_ID).asset_expression["all"][1]["asset"]["name"] == "secret"

    def test_dag_details_serves_legacy_asset_expression_as_null(self, session, test_client):
        """A pre-3.0 dataset-format ``asset_expression`` that the typed model cannot describe is
        served as ``null`` instead of 500ing the endpoint (handled by ``MaybeAssetExpression``)."""
        dag_model = session.get(DagModel, DAG2_ID)
        # The 2.x dataset scheduler stored bare-string leaves; the 3.0 column rename kept them verbatim.
        dag_model.asset_expression = {"any": ["s3://legacy-a", "s3://legacy-b"]}
        session.commit()

        response = test_client.get(f"/dags/{DAG2_ID}/details")

        assert response.status_code == 200
        assert response.json()["asset_expression"] is None

    def test_dag_details_includes_active_runs_count(self, session, test_client):
        """Test that DAG details include the active_runs_count field."""
        # Create running and queued DAG runs for DAG2
        session.add(
            DagRun(
                dag_id=DAG2_ID,
                run_id="running_run_1",
                logical_date=datetime(2021, 6, 15, 1, 0, 0, tzinfo=UTC),
                start_date=datetime(2021, 6, 15, 1, 0, 0, tzinfo=UTC),
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
                triggered_by=DagRunTriggeredByType.TEST,
            )
        )
        session.add(
            DagRun(
                dag_id=DAG2_ID,
                run_id="queued_run_1",
                logical_date=datetime(2021, 6, 15, 2, 0, 0, tzinfo=UTC),
                start_date=datetime(2021, 6, 15, 2, 0, 0, tzinfo=UTC),
                run_type=DagRunType.MANUAL,
                state=DagRunState.QUEUED,
                triggered_by=DagRunTriggeredByType.TEST,
            )
        )
        # Add a successful DAG run (should not be counted)
        session.add(
            DagRun(
                dag_id=DAG2_ID,
                run_id="success_run_1",
                logical_date=datetime(2021, 6, 15, 3, 0, 0, tzinfo=UTC),
                start_date=datetime(2021, 6, 15, 3, 0, 0, tzinfo=UTC),
                run_type=DagRunType.MANUAL,
                state=DagRunState.SUCCESS,
                triggered_by=DagRunTriggeredByType.TEST,
            )
        )
        session.commit()

        response = test_client.get(f"/dags/{DAG2_ID}/details")
        assert response.status_code == 200
        body = response.json()

        # Verify active_runs_count field is present and correct
        assert "active_runs_count" in body
        assert isinstance(body["active_runs_count"], int)
        assert body["active_runs_count"] == 1  # only running counts, queued does not

        # Test with DAG that has no active runs
        response = test_client.get(f"/dags/{DAG1_ID}/details")
        assert response.status_code == 200
        body = response.json()

        assert "active_runs_count" in body
        assert isinstance(body["active_runs_count"], int)
        assert body["active_runs_count"] == 0

    def test_dag_details_team_name_none_without_multi_team(self, test_client):
        """Without multi-team enabled, ``team_name`` stays ``None`` and no lookup happens."""
        response = test_client.get(f"/dags/{DAG1_ID}/details")
        assert response.status_code == 200
        assert response.json()["team_name"] is None

    def test_dag_details_should_not_query_on_event_loop(self, test_client, event_loop_queries):
        """Regression for #74239: the latest Dag version must not be queried during serialization."""
        response = test_client.get(f"/dags/{DAG2_ID}/details")
        assert response.status_code == 200
        assert response.json()["latest_dag_version"]["version_number"] == 1
        assert event_loop_queries == []

    @conf_vars({("core", "multi_team"): "True"})
    def test_dag_details_includes_team_name(self, session, test_client):
        original_bundle_name = session.scalar(select(DagModel.bundle_name).where(DagModel.dag_id == DAG1_ID))
        bundle = DagBundleModel(name="team-bundle-details")
        bundle.teams.append(Team(name="team-details"))
        session.add(bundle)
        session.flush()
        session.execute(
            update(DagModel).where(DagModel.dag_id == DAG1_ID).values(bundle_name="team-bundle-details")
        )
        session.commit()
        try:
            response = test_client.get(f"/dags/{DAG1_ID}/details")
            assert response.status_code == 200
            assert response.json()["team_name"] == "team-details"
        finally:
            session.execute(
                update(DagModel).where(DagModel.dag_id == DAG1_ID).values(bundle_name=original_bundle_name)
            )
            session.execute(delete(DagBundleModel).where(DagBundleModel.name == "team-bundle-details"))
            session.execute(delete(Team).where(Team.name == "team-details"))
            session.commit()

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @_ALWAYS_RESERIALIZE
    def test_dag_details_with_deadline(self, dag_maker, test_client, session):
        deadline_dag_id = "test_details_deadline"
        with dag_maker(
            deadline_dag_id,
            schedule=None,
            start_date=DAG1_START_DATE,
            deadline=_deadline_alert(),
        ):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()
        assert _count_deadline_alerts(session, deadline_dag_id) == 1

        response = test_client.get(f"/dags/{deadline_dag_id}/details")
        assert response.status_code == 200
        assert response.json()["dag_id"] == deadline_dag_id

    @pytest.mark.parametrize(
        ("tz", "expected"),
        [
            (pendulum.timezone("America/New_York"), "America/New_York"),
            (pendulum.fixed_timezone(5 * 3600), "+05:00"),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @_ALWAYS_RESERIALIZE
    def test_dag_details_returns_dag_timezone(self, dag_maker, test_client, tz, expected):
        with dag_maker("test_details_timezone", schedule=None, start_date=datetime(2021, 6, 15, tzinfo=tz)):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()

        response = test_client.get("/dags/test_details_timezone/details")
        assert response.status_code == 200
        assert response.json()["timezone"] == expected


class TestGetDag(TestDagEndpoint):
    """Unit tests for Get DAG."""

    @pytest.mark.parametrize(
        ("query_params", "dag_id", "expected_status_code", "dag_display_name", "expected_tags"),
        [
            ({}, "fake_dag_id", 404, "fake_dag", []),
            ({}, DAG2_ID, 200, DAG2_ID, []),
        ],
    )
    def test_get_dag(
        self, test_client, query_params, dag_id, expected_status_code, dag_display_name, expected_tags
    ):
        response = test_client.get(f"/dags/{dag_id}", params=query_params)
        assert response.status_code == expected_status_code
        if expected_status_code != 200:
            return

        # Match expected and actual responses below.
        res_json = response.json()
        last_parsed_time = res_json["last_parsed_time"]
        last_parse_duration = res_json["last_parse_duration"]
        file_token = res_json["file_token"]
        tags = res_json.get("tags", [])

        assert len(tags) == len(expected_tags)

        for tag in tags:
            assert tag["name"] in expected_tags
            assert tag["dag_id"] == dag_id
            assert tag["dag_display_name"] == dag_display_name

        expected = {
            "dag_id": dag_id,
            "dag_display_name": dag_display_name,
            "allowed_run_types": None,
            "bundle_name": "dag_maker",
            "bundle_version": None,
            "description": None,
            "fileloc": __file__,
            "file_token": file_token,
            "has_import_errors": False,
            "has_task_concurrency_limits": True,
            "is_backfillable": False,
            "is_paused": False,
            "is_stale": False,
            "last_expired": None,
            "last_parse_duration": last_parse_duration,
            "last_parsed_time": last_parsed_time,
            "max_active_runs": 16,
            "max_active_tasks": 16,
            "max_consecutive_failed_dag_runs": 0,
            "next_dagrun_data_interval_start": None,
            "next_dagrun_data_interval_end": None,
            "next_dagrun_logical_date": None,
            "next_dagrun_run_after": None,
            "owners": ["airflow"],
            "relative_fileloc": "test_dags.py",
            "scheduling_state": "active",
            "tags": tags,
            "timetable_description": "Never, external triggers only",
            "timetable_partitioned": False,
            "timetable_partitioned_at_runtime": False,
            "timetable_periodic": False,
            "timetable_summary": None,
        }
        assert res_json == expected

    def test_get_dag_tags_sorted_alphabetically(self, session, test_client, dag_maker):
        """Test that tags are returned in alphabetical order for a single DAG."""
        dag_id = "test_dag_single_sorted_tags"

        # Create a DAG using dag_maker
        with dag_maker(dag_id=dag_id, schedule=None):
            EmptyOperator(task_id="task1")

        dag_maker.sync_dagbag_to_db()

        # Add tags in non-alphabetical order
        tag_names = ["zebra", "alpha", "mike", "bravo"]
        for tag_name in tag_names:
            tag = DagTag(name=tag_name, dag_id=dag_id)
            session.add(tag)

        session.commit()

        response = test_client.get(f"/dags/{dag_id}")
        assert response.status_code == 200
        res_json = response.json()

        # Verify tags are sorted alphabetically
        tag_names_in_response = [tag["name"] for tag in res_json["tags"]]
        expected_sorted_tags = sorted(tag_names)
        assert tag_names_in_response == expected_sorted_tags

    @pytest.mark.parametrize(
        ("schedule", "expected"),
        [
            pytest.param(PartitionedAtRuntime(), True, id="partitioned-at-runtime"),
            pytest.param(CronPartitionTimetable("0 0 * * *", timezone="UTC"), False, id="cron-partition"),
            pytest.param(None, False, id="unpartitioned"),
        ],
    )
    def test_get_dag_and_list_report_partitioned_at_runtime(
        self, session, test_client, dag_maker, schedule, expected
    ):
        dag_id = "test_dag_partitioned_at_runtime_flag"
        with dag_maker(dag_id=dag_id, schedule=schedule, serialized=True):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()
        session.commit()

        response = test_client.get(f"/dags/{dag_id}")
        assert response.status_code == 200
        assert response.json()["timetable_partitioned_at_runtime"] is expected

        response = test_client.get("/dags", params={"dag_id_pattern": dag_id})
        assert response.status_code == 200
        [dag] = response.json()["dags"]
        assert dag["timetable_partitioned_at_runtime"] is expected

    def test_get_dag_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/dags/{DAG1_ID}")
        assert response.status_code == 401

    def test_get_dag_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/dags/{DAG1_ID}")
        assert response.status_code == 403

    @_ALWAYS_RESERIALIZE
    def test_get_dag_with_deadline(self, dag_maker, test_client, session):
        deadline_dag_id = "test_get_deadline_dag"
        with dag_maker(
            deadline_dag_id,
            schedule=None,
            start_date=DAG1_START_DATE,
            deadline=_deadline_alert(),
        ):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()
        assert _count_deadline_alerts(session, deadline_dag_id) == 1

        response = test_client.get(f"/dags/{deadline_dag_id}")
        assert response.status_code == 200
        body = response.json()
        assert body["dag_id"] == deadline_dag_id
        assert body["is_paused"] is False


class TestSuggestedPartitionKey(TestDagEndpoint):
    """Unit tests for the ``suggested_partition_key`` field of the Dag details endpoint."""

    @time_machine.travel(datetime(2026, 2, 18, 9, 30, tzinfo=UTC), tick=False)
    def test_details_endpoint_suggests_last_elapsed_partition(self, session, test_client, dag_maker):
        dag_id = "test_cron_partitioned_suggested_key"
        with dag_maker(
            dag_id=dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.sync_dagbag_to_db()
        session.commit()

        response = test_client.get(f"/dags/{dag_id}/details")

        assert response.status_code == 200
        assert response.json()["suggested_partition_key"] == "2026-02-18T00:00:00"

    @mock.patch.object(CronPartitionTimetable, "suggest_partition_key", autospec=True, side_effect=ValueError)
    def test_details_endpoint_returns_null_when_timetable_suggestion_fails(
        self, mock_suggest, session, test_client, dag_maker, caplog
    ):
        dag_id = "test_cron_partitioned_failing_suggestion"
        with dag_maker(
            dag_id=dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.sync_dagbag_to_db()
        session.commit()

        response = test_client.get(f"/dags/{dag_id}/details")

        assert response.status_code == 200
        assert response.json()["suggested_partition_key"] is None
        mock_suggest.assert_called_once()
        assert {"event": "Failed to compute suggested partition key", "dag_id": dag_id} in caplog

    def test_details_endpoint_suggests_pending_partition_for_asset_driven_dag(
        self, session, test_client, dag_maker
    ):
        dag_id = "test_dag_asset_driven_suggestion"
        asset = Asset(name=f"{dag_id}_asset", uri=f"s3://bucket/{dag_id}")
        with dag_maker(dag_id=dag_id, schedule=PartitionedAssetTimetable(assets=asset), serialized=True):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.sync_dagbag_to_db()
        session.add(AssetPartitionDagRun(target_dag_id=dag_id, partition_key="pending-key"))
        session.commit()

        response = test_client.get(f"/dags/{dag_id}/details")

        assert response.status_code == 200
        assert response.json()["suggested_partition_key"] == "pending-key"

    def test_details_endpoint_suggests_last_successful_run_for_runtime_partitioned_dag(
        self, session, test_client, dag_maker
    ):
        dag_id = "test_dag_partitioned_at_runtime_suggestion"
        with dag_maker(dag_id=dag_id, schedule=PartitionedAtRuntime(), serialized=True):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.create_dagrun(state=DagRunState.SUCCESS, partition_key="runtime-key")
        dag_maker.sync_dagbag_to_db()
        session.commit()

        response = test_client.get(f"/dags/{dag_id}/details")

        assert response.status_code == 200
        assert response.json()["suggested_partition_key"] == "runtime-key"

    @time_machine.travel(datetime(2026, 2, 18, 9, 30, tzinfo=UTC), tick=False)
    def test_details_endpoint_prefers_cron_tick_over_last_successful_run(
        self, session, test_client, dag_maker
    ):
        dag_id = "test_cron_partitioned_ignores_last_run"
        with dag_maker(
            dag_id=dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.create_dagrun(state=DagRunState.SUCCESS, partition_key="older-run-key")
        dag_maker.sync_dagbag_to_db()
        # Left over from when the Dag was asset-driven: nothing deletes these rows.
        session.add(AssetPartitionDagRun(target_dag_id=dag_id, partition_key="stale-pending-key"))
        session.commit()

        response = test_client.get(f"/dags/{dag_id}/details")

        assert response.status_code == 200
        assert response.json()["suggested_partition_key"] == "2026-02-18T00:00:00"

    @mock.patch(
        "airflow.api_fastapi.core_api.routes.public.dags.suggest_partition_key_for_dag", autospec=True
    )
    def test_get_dag_does_not_compute_suggestion(self, mock_suggest, session, test_client, dag_maker):
        dag_id = "test_get_dag_without_suggestion"
        asset = Asset(name=f"{dag_id}_asset", uri=f"s3://bucket/{dag_id}")
        with dag_maker(dag_id=dag_id, schedule=PartitionedAssetTimetable(assets=asset), serialized=True):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.create_dagrun(state=DagRunState.SUCCESS, partition_key="runtime-key")
        dag_maker.sync_dagbag_to_db()
        session.add(AssetPartitionDagRun(target_dag_id=dag_id, partition_key="pending-key"))
        session.commit()

        with capture_orm_selects("asset_partition_dag_run") as apdr_selects:
            response = test_client.get(f"/dags/{dag_id}")

        assert response.status_code == 200
        assert "suggested_partition_key" not in response.json()
        mock_suggest.assert_not_called()
        assert apdr_selects == []

    @pytest.mark.parametrize(
        "make_dag",
        [
            pytest.param("asset_driven", id="asset-driven-pending-partition"),
            pytest.param("runtime", id="partitioned-at-runtime-last-run"),
        ],
    )
    @mock.patch("airflow.api_fastapi.core_api.routes.public.dags.get_auth_manager", autospec=True)
    def test_details_endpoint_ignores_run_data_without_run_read_access(
        self, mock_get_auth_manager, make_dag, session, test_client, dag_maker
    ):
        mock_get_auth_manager.return_value.is_authorized_dag.side_effect = lambda *, access_entity=None, **_: (
            access_entity is not DagAccessEntity.RUN
        )
        dag_id = f"test_dag_without_run_read_{make_dag}"
        if make_dag == "asset_driven":
            asset = Asset(name=f"{dag_id}_asset", uri=f"s3://bucket/{dag_id}")
            schedule = PartitionedAssetTimetable(assets=asset)
        else:
            schedule = PartitionedAtRuntime()
        with dag_maker(dag_id=dag_id, schedule=schedule, serialized=True):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.create_dagrun(state=DagRunState.SUCCESS, partition_key="run-key")
        dag_maker.sync_dagbag_to_db()
        session.add(AssetPartitionDagRun(target_dag_id=dag_id, partition_key="pending-key"))
        session.commit()

        with (
            capture_orm_selects("asset_partition_dag_run") as apdr_selects,
            capture_orm_selects("dag_run") as dag_run_selects,
        ):
            response = test_client.get(f"/dags/{dag_id}/details")

        assert response.status_code == 200
        assert response.json()["suggested_partition_key"] is None
        assert apdr_selects == []
        assert not any("partition_key" in select for select in dag_run_selects)
        mock_get_auth_manager.return_value.is_authorized_dag.assert_called_once_with(
            method="GET",
            access_entity=DagAccessEntity.RUN,
            details=DagDetails(id=dag_id, team_name=None),
            user=mock.ANY,
        )

    @pytest.mark.parametrize(
        "schedule",
        [
            pytest.param(None, id="not-partitioned"),
            pytest.param(CronPartitionTimetable("0 0 * * *", timezone="UTC"), id="cron-partitioned"),
        ],
    )
    @mock.patch("airflow.api_fastapi.core_api.routes.public.dags.get_auth_manager", autospec=True)
    def test_details_endpoint_skips_run_read_check_when_timetable_ignores_run_data(
        self, mock_get_auth_manager, schedule, session, test_client, dag_maker
    ):
        dag_id = "test_dag_no_run_read_check"
        with dag_maker(dag_id=dag_id, schedule=schedule, session=session, serialized=True):
            EmptyOperator(task_id=TASK_ID)
        dag_maker.sync_dagbag_to_db()
        session.commit()

        response = test_client.get(f"/dags/{dag_id}/details")

        assert response.status_code == 200
        mock_get_auth_manager.return_value.is_authorized_dag.assert_not_called()


class TestDagWithoutFileloc(TestDagEndpoint):
    def _make_dag_without_fileloc(self, dag_maker, session, dag_id="test_dag_no_fileloc"):
        with dag_maker(dag_id=dag_id, schedule=None):
            EmptyOperator(task_id="task1")
        dag_maker.create_dagrun(state=DagRunState.SUCCESS)
        dag_maker.sync_dagbag_to_db()
        dag_model = session.get(DagModel, dag_id)
        dag_model.fileloc = None
        dag_model.relative_fileloc = None
        session.commit()
        return dag_id

    @pytest.mark.parametrize("path_suffix", ["", "/details"])
    def test_detail_endpoints_serve_dag_with_null_fileloc(self, session, test_client, dag_maker, path_suffix):
        dag_id = self._make_dag_without_fileloc(dag_maker, session)
        response = test_client.get(f"/dags/{dag_id}{path_suffix}")
        assert response.status_code == 200
        assert response.json()["fileloc"] is None


class TestDeleteDAG(TestDagEndpoint):
    """Unit tests for Delete DAG."""

    def _create_dag_for_deletion(
        self,
        dag_maker,
        dag_id=None,
        dag_display_name=None,
        has_running_dagruns=False,
    ):
        with dag_maker(
            dag_id,
            dag_display_name=dag_display_name,
            start_date=datetime(2024, 10, 10, tzinfo=UTC),
        ):
            EmptyOperator(task_id="dummy")

        if has_running_dagruns:
            dr = dag_maker.create_dagrun()
            ti = dr.get_task_instances()[0]
            ti.set_state(TaskInstanceState.RUNNING)

        dag_maker.sync_dagbag_to_db()

    @pytest.mark.parametrize(
        (
            "dag_id",
            "dag_display_name",
            "status_code_delete",
            "status_code_details",
            "has_running_dagruns",
            "is_create_dag",
        ),
        [
            ("test_nonexistent_dag_id", "nonexistent_display_name", 404, 404, False, False),
            (DAG4_ID, DAG4_DISPLAY_NAME, 204, 404, False, True),
            (DAG5_ID, DAG5_DISPLAY_NAME, 409, 200, True, True),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_delete_dag(
        self,
        dag_maker,
        test_client,
        dag_id,
        dag_display_name,
        status_code_delete,
        status_code_details,
        has_running_dagruns,
        is_create_dag,
        session,
    ):
        if is_create_dag:
            self._create_dag_for_deletion(
                dag_maker=dag_maker,
                dag_id=dag_id,
                dag_display_name=dag_display_name,
                has_running_dagruns=has_running_dagruns,
            )

        delete_response = test_client.delete(f"{API_PREFIX}/{dag_id}")
        assert delete_response.status_code == status_code_delete

        details_response = test_client.get(f"{API_PREFIX}/{dag_id}/details")
        assert details_response.status_code == status_code_details

        if details_response.status_code == 204:
            check_last_log(session, dag_id=dag_id, event="delete_dag", logical_date=None)

    @_ALWAYS_RESERIALIZE
    def test_delete_dag_with_deadline(self, dag_maker, test_client, session):
        """Deleting a DAG with deadline alerts succeeds without FK constraint errors."""
        deadline_dag_id = "test_delete_deadline_dag"
        with dag_maker(
            deadline_dag_id,
            schedule=None,
            start_date=datetime(2024, 10, 10, tzinfo=UTC),
            deadline=_deadline_alert(),
        ):
            EmptyOperator(task_id="task1")
        dag_maker.sync_dagbag_to_db()
        assert _count_deadline_alerts(session, deadline_dag_id) == 1

        response = test_client.get(f"{API_PREFIX}/{deadline_dag_id}")
        assert response.status_code == 200

        delete_response = test_client.delete(f"{API_PREFIX}/{deadline_dag_id}")
        assert delete_response.status_code == 204

        details_response = test_client.get(f"{API_PREFIX}/{deadline_dag_id}/details")
        assert details_response.status_code == 404
        assert _count_deadline_alerts(session, deadline_dag_id) == 0

    def test_delete_dag_should_response_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.delete(f"{API_PREFIX}/{DAG1_ID}")
        assert response.status_code == 401

    def test_delete_dag_should_response_403(self, unauthorized_test_client):
        response = unauthorized_test_client.delete(f"{API_PREFIX}/{DAG1_ID}")
        assert response.status_code == 403
