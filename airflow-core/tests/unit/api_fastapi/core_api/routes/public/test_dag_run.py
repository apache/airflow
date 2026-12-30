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

import json
import math
from datetime import datetime, timedelta
from typing import TYPE_CHECKING
from unittest import mock

import pytest
import time_machine
import uuid6
from fastapi import HTTPException, status
from sqlalchemy import delete, func, insert, select, update

from airflow import plugins_manager
from airflow._shared.module_loading import qualname
from airflow._shared.state import TaskScope
from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.managers.models.resource_details import DagAccessEntity, DagDetails
from airflow.api_fastapi.auth.managers.simple.user import SimpleAuthManagerUser
from airflow.api_fastapi.common.dagbag import resolve_run_on_latest_version
from airflow.api_fastapi.common.db.dag_runs import attach_dag_versions_to_runs
from airflow.api_fastapi.core_api.datamodels.dag_run import (
    BulkDAGRunBody,
    BulkDAGRunClearBody,
)
from airflow.api_fastapi.core_api.datamodels.dag_versions import DagVersionResponse
from airflow.api_fastapi.core_api.routes.public.dag_run import clear_dag_runs
from airflow.api_fastapi.core_api.services.public.dag_run import DagRunWaiter
from airflow.exceptions import ParamValidationError
from airflow.jobs.job import Job
from airflow.jobs.scheduler_job_runner import SchedulerJobRunner
from airflow.models import DagModel, DagRun, DagTag, Log
from airflow.models.asset import AssetEvent, AssetModel
from airflow.models.callback import Callback
from airflow.models.dag_version import DagVersion
from airflow.models.dagbag import DBDagBag
from airflow.models.dagbundle import DagBundleModel
from airflow.models.deadline import Deadline
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.dynamic_region import DynamicRegion
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstance import TaskInstance, clear_task_instances
from airflow.models.team import Team
from airflow.models.xcom import XComModel
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import DAG, Asset, Param, result, task, task_group
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.sdk.definitions.deadline import DeadlineAlert as SDKDeadlineAlert, DeadlineReference
from airflow.sdk.serde import serialize
from airflow.serialization.encoders import encode_deadline_reference
from airflow.state.metastore import MetastoreBackend
from airflow.timetables.interval import CronDataIntervalTimetable
from airflow.timetables.simple import PartitionedAssetTimetable, PartitionedAtRuntime
from airflow.timetables.trigger import CronPartitionTimetable
from airflow.utils.session import provide_session
from airflow.utils.state import DagRunState, DagSchedulingState, State, TaskInstanceState
from airflow.utils.types import DagRunTriggeredByType, DagRunType

from tests_common.test_utils.api_fastapi import _check_dag_run_note, _check_last_log
from tests_common.test_utils.asserts import assert_queries_count
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import (
    clear_db_assets,
    clear_db_connections,
    clear_db_dags,
    clear_db_logs,
    clear_db_runs,
    clear_db_serialized_dags,
)
from tests_common.test_utils.format_datetime import from_datetime_to_zulu, from_datetime_to_zulu_without_ms
from tests_common.test_utils.taskinstance import run_task_instance
from tests_common.test_utils.team import attach_dag_to_team
from unit.listeners.class_listener import ClassBasedListener

if TYPE_CHECKING:
    from airflow.timetables.base import DataInterval

pytestmark = pytest.mark.db_test


class CustomTimetable(CronDataIntervalTimetable):
    """Custom timetable that generates custom run IDs."""

    def generate_run_id(
        self,
        *,
        run_type: DagRunType,
        run_after,
        data_interval: DataInterval | None,
        **kwargs,
    ) -> str:
        if data_interval:
            return f"custom_{data_interval.start.strftime('%Y%m%d%H%M%S')}"
        return f"custom_manual_{run_after.strftime('%Y%m%d%H%M%S')}"


@pytest.fixture
def custom_timetable_plugin(monkeypatch):
    """Fixture to register CustomTimetable for serialization."""
    timetable_class_name = qualname(CustomTimetable)
    existing_timetables = getattr(plugins_manager, "timetable_classes", None) or {}

    monkeypatch.setattr(
        plugins_manager,
        "get_timetables_plugins",
        lambda: {**existing_timetables, timetable_class_name: CustomTimetable},
    )


DAG1_ID = "test_dag1"
DAG1_DISPLAY_NAME = "test_dag1"
DAG2_ID = "test_dag2"
DAG1_RUN1_ID = "dag_run_1"
DAG1_RUN2_ID = "dag_run_2"
DAG2_RUN1_ID = "dag_run_3"
DAG2_RUN2_ID = "dag_run_4"
DAG1_RUN1_STATE = DagRunState.SUCCESS
DAG1_RUN2_STATE = DagRunState.FAILED
DAG2_RUN1_STATE = DagRunState.SUCCESS
DAG2_RUN2_STATE = DagRunState.SUCCESS
DAG1_RUN1_RUN_TYPE = DagRunType.MANUAL
DAG1_RUN2_RUN_TYPE = DagRunType.SCHEDULED
DAG2_RUN1_RUN_TYPE = DagRunType.BACKFILL_JOB
DAG2_RUN2_RUN_TYPE = DagRunType.ASSET_TRIGGERED
DAG1_RUN1_TRIGGERED_BY = DagRunTriggeredByType.UI
DAG1_RUN2_TRIGGERED_BY = DagRunTriggeredByType.ASSET
DAG2_RUN1_TRIGGERED_BY = DagRunTriggeredByType.CLI
DAG2_RUN2_TRIGGERED_BY = DagRunTriggeredByType.REST_API
START_DATE1 = datetime(2024, 1, 15, 0, 0, tzinfo=timezone.utc)
LOGICAL_DATE1 = datetime(2024, 2, 16, 0, 0, tzinfo=timezone.utc)
LOGICAL_DATE2 = datetime(2024, 2, 20, 0, 0, tzinfo=timezone.utc)
RUN_AFTER1 = datetime(2024, 2, 16, 0, 0, tzinfo=timezone.utc)
RUN_AFTER2 = datetime(2024, 2, 20, 0, 0, tzinfo=timezone.utc)
START_DATE2 = datetime(2024, 4, 15, 0, 0, tzinfo=timezone.utc)
LOGICAL_DATE3 = datetime(2024, 5, 16, 0, 0, tzinfo=timezone.utc)
LOGICAL_DATE4 = datetime(2024, 5, 25, 0, 0, tzinfo=timezone.utc)
PARTITION_DATE1 = datetime(2024, 6, 1, 0, 0, tzinfo=timezone.utc)
PARTITION_DATE2 = datetime(2024, 6, 2, 0, 0, tzinfo=timezone.utc)
PARTITION_DATE3 = datetime(2024, 6, 3, 0, 0, tzinfo=timezone.utc)
PARTITION_DATE4 = datetime(2024, 6, 4, 0, 0, tzinfo=timezone.utc)
DAG1_RUN1_NOTE = "test_note"
DAG2_PARAM = {"validated_number": Param(1, minimum=1, maximum=10)}

DAG_RUNS_LIST = [DAG1_RUN1_ID, DAG1_RUN2_ID, DAG2_RUN1_ID, DAG2_RUN2_ID]


def _create_bundled_run_with_history(dag_id, dag_maker, session):
    with dag_maker(
        dag_id=dag_id, schedule=None, start_date=START_DATE1, bundle_version="v1", serialized=True
    ):
        EmptyOperator(task_id="0")
        EmptyOperator(task_id="1")
    dag_run = dag_maker.create_dagrun(state=DagRunState.SUCCESS)
    old_dag_version = DagVersion.get_latest_version(dag_id)
    for ti in dag_run.task_instances:
        ti.state = TaskInstanceState.SUCCESS
        session.merge(ti)
    session.flush()

    with dag_maker(
        dag_id=dag_id, schedule=None, start_date=START_DATE1, bundle_version="v2", serialized=True
    ):
        EmptyOperator(task_id="0")
        EmptyOperator(task_id="1")
    new_dag_version = DagVersion.get_latest_version(dag_id)
    assert old_dag_version.id != new_dag_version.id

    clear_task_instances(list(dag_run.task_instances), session, run_on_latest_version=True)
    session.commit()

    archived_version_ids = set(
        session.scalars(
            select(TaskInstance.dag_version_id)
            .where(
                TaskInstance.dag_id == dag_id,
                TaskInstance.run_id == dag_run.run_id,
                TaskInstance.dag_version_id.is_not(None),
            )
            .execution_options(include_all_attempts=True)
        )
    )
    assert old_dag_version.id in archived_version_ids
    return dag_run.run_id, old_dag_version, new_dag_version


def _dag_bag_from_serialized(session):
    """DagBag that resolves DAGs from SerializedDagModel in the current session."""
    dag_bag = mock.Mock(spec=DBDagBag)

    def get_dag_for_run(dag_run, session=session):
        sdm = None
        if dag_run.created_dag_version_id is not None:
            sdm = session.scalar(
                select(SerializedDagModel).where(
                    SerializedDagModel.dag_version_id == dag_run.created_dag_version_id
                )
            )
        if sdm is None:
            sdm = SerializedDagModel.get(dag_run.dag_id, session=session)
        return None if sdm is None else sdm.dag

    dag_bag.get_dag_for_run.side_effect = get_dag_for_run
    return dag_bag


@pytest.fixture(autouse=True)
@provide_session
def setup(request, dag_maker, *, session=None):
    clear_db_connections()
    clear_db_runs()
    clear_db_dags()
    clear_db_serialized_dags()
    clear_db_logs()
    clear_db_assets()

    if "no_setup" in request.keywords:
        return

    with dag_maker(DAG1_ID, schedule=None, start_date=START_DATE1, serialized=True):
        task1 = EmptyOperator(task_id="task_1")
        task2 = EmptyOperator(task_id="task_2")
        dag_maker.dag.add_result(task2.output)

    dag_run1 = dag_maker.create_dagrun(
        run_id=DAG1_RUN1_ID,
        state=DAG1_RUN1_STATE,
        run_type=DAG1_RUN1_RUN_TYPE,
        triggered_by=DAG1_RUN1_TRIGGERED_BY,
        logical_date=LOGICAL_DATE1,
    )
    # Set triggering_user_name for testing
    dag_run1.triggering_user_name = "alice_admin"
    # Set partition_key for testing partition_key_pattern / partition_key_prefix_pattern filters.
    # The value uses the ProductMapper default delimiter (|) to form a composite key so we can
    # verify that the filter treats | as a literal character, not an OR separator.
    dag_run1.partition_key = "2026-01-01|us"
    # Set a real partition_date so the GET/list responses exercise the serialized
    # (non-None) partition_date path, not just the None case.
    dag_run1.partition_date = datetime(2026, 1, 1, tzinfo=timezone.utc)
    dag_run1.note = (DAG1_RUN1_NOTE, "not_test")
    # Set end_date for testing duration filter
    dag_run1.end_date = dag_run1.start_date + timedelta(seconds=101)
    # Set conf for testing conf_contains filter (values ordered for predictable sorting)
    dag_run1.conf = {"env": "development", "version": "1.0"}
    dag_run1.partition_date = PARTITION_DATE1

    for i, t in enumerate([task1, task2], start=1):
        ti = dag_run1.get_task_instance(task_id=t.task_id)
        ti.task = t
        ti.state = State.SUCCESS
        session.merge(ti)
        XComModel.set(
            key="return_value",
            value=f"result_{i}",
            task_id=ti.task_id,
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            map_index=ti.map_index,
            dag_result=t.returns_dag_result,
            session=session,
        )

    dag_run2 = dag_maker.create_dagrun(
        run_id=DAG1_RUN2_ID,
        state=DAG1_RUN2_STATE,
        run_type=DAG1_RUN2_RUN_TYPE,
        triggered_by=DAG1_RUN2_TRIGGERED_BY,
        logical_date=LOGICAL_DATE2,
    )
    # Set triggering_user_name for testing
    dag_run2.triggering_user_name = "bob_service"
    # Set end_date for testing duration filter
    dag_run2.end_date = dag_run2.start_date + timedelta(seconds=201)
    # Set conf for testing conf_contains filter
    dag_run2.conf = {"env": "production", "debug": True}
    dag_run2.partition_date = PARTITION_DATE2

    ti1 = dag_run2.get_task_instance(task_id=task1.task_id)
    ti1.task = task1
    ti1.state = State.SUCCESS

    ti2 = dag_run2.get_task_instance(task_id=task2.task_id)
    ti2.task = task2
    ti2.state = State.FAILED

    with dag_maker(DAG2_ID, schedule=None, start_date=START_DATE2, params=DAG2_PARAM, serialized=True):
        EmptyOperator(task_id="task_2")

    dag_run3 = dag_maker.create_dagrun(
        run_id=DAG2_RUN1_ID,
        state=DAG2_RUN1_STATE,
        run_type=DAG2_RUN1_RUN_TYPE,
        triggered_by=DAG2_RUN1_TRIGGERED_BY,
        logical_date=LOGICAL_DATE3,
    )
    # Set triggering_user_name for testing
    dag_run3.triggering_user_name = "service_account"
    # Set partition_key for testing: plain single-dimension key to pair with dag_run1's composite key.
    dag_run3.partition_key = "us"
    # Set end_date for testing duration filter
    dag_run3.end_date = dag_run3.start_date + timedelta(seconds=51)
    # Set conf for testing conf_contains filter
    dag_run3.conf = {"env": "staging", "test_mode": True}
    dag_run3.partition_date = PARTITION_DATE3

    dag_run4 = dag_maker.create_dagrun(
        run_id=DAG2_RUN2_ID,
        state=DAG2_RUN2_STATE,
        run_type=DAG2_RUN2_RUN_TYPE,
        triggered_by=DAG2_RUN2_TRIGGERED_BY,
        logical_date=LOGICAL_DATE4,
    )
    # Leave triggering_user_name as None for testing
    dag_run4.triggering_user_name = None
    # Set end_date for testing duration filter
    dag_run4.end_date = dag_run4.start_date + timedelta(seconds=150)
    # Set conf for testing conf_contains filter
    dag_run4.conf = {"env": "testing", "mode": "ci"}
    dag_run4.partition_date = PARTITION_DATE4

    dag_maker.sync_dagbag_to_db()
    dag_maker.dag_model.has_task_concurrency_limits = True
    session.merge(ti1)
    session.merge(ti2)
    session.merge(dag_maker.dag_model)
    session.commit()

    asset1 = AssetModel(name="sales", uri="s3://bucket/sales")
    asset2 = AssetModel(name="customer", uri="s3://bucket/customer")
    session.add_all([asset1, asset2])
    session.flush()

    event1 = AssetEvent(
        asset_id=asset1.id,
        source_dag_id="source_dag",
        source_run_id="source_run",
        source_task_id="source_task",
    )
    event2 = AssetEvent(
        asset_id=asset2.id,
        source_dag_id="source_dag",
        source_run_id="source_run",
        source_task_id="source_task",
    )
    session.add_all([event1, event2])
    session.flush()

    dag_run1 = session.scalar(select(DagRun).filter(DagRun.id == dag_run1.id))
    dag_run2 = session.scalar(select(DagRun).filter(DagRun.id == dag_run2.id))

    dag_run1.consumed_asset_events.append(event1)
    dag_run2.consumed_asset_events.append(event2)

    session.commit()


def get_dag_versions_dict(dag_versions: list[DagVersion]) -> list[dict]:
    return [
        # must set mode="json" or the created_at and id will be python datetime and UUID instead of string
        DagVersionResponse.model_validate(dag_version, from_attributes=True).model_dump(mode="json")
        for dag_version in dag_versions
    ]


def get_dag_run_dict(run: DagRun):
    return {
        "bundle_version": None,
        "dag_display_name": run.dag_model.dag_display_name,
        "dag_run_id": run.run_id,
        "dag_id": run.dag_id,
        "logical_date": from_datetime_to_zulu_without_ms(run.logical_date) if run.logical_date else None,
        "queued_at": from_datetime_to_zulu(run.queued_at) if run.queued_at else None,
        "run_after": from_datetime_to_zulu_without_ms(run.run_after),
        "start_date": from_datetime_to_zulu_without_ms(run.start_date) if run.start_date else None,
        "end_date": from_datetime_to_zulu_without_ms(run.end_date) if run.end_date else None,
        "duration": run.duration,
        "data_interval_start": from_datetime_to_zulu_without_ms(run.data_interval_start)
        if run.data_interval_start
        else None,
        "data_interval_end": from_datetime_to_zulu_without_ms(run.data_interval_end)
        if run.data_interval_end
        else None,
        "last_scheduling_decision": (
            from_datetime_to_zulu(run.last_scheduling_decision) if run.last_scheduling_decision else None
        ),
        "run_type": run.run_type,
        "state": run.state,
        "triggered_by": run.triggered_by.value if run.triggered_by else None,
        "triggering_user_name": run.triggering_user_name,
        "conf": run.conf,
        "note": run.note,
        "dag_versions": get_dag_versions_dict(run.dag_versions),
        "partition_key": run.partition_key,
        "partition_date": (
            from_datetime_to_zulu_without_ms(run.partition_date) if run.partition_date else None
        ),
        "team_name": None,
    }


def _attach_tags_to_dag(session, dag_id: str, tag_names: list[str]) -> None:
    """Assign Dag tags for tag-filter tests."""
    for tag_name in tag_names:
        session.add(DagTag(dag_id=dag_id, name=tag_name))
    session.commit()


def _detach_tags_from_dag(session, dag_id: str) -> None:
    """Undo :func:`_attach_tags_to_dag`."""
    session.execute(delete(DagTag).where(DagTag.dag_id == dag_id))
    session.commit()


class TestGetDagRun:
    @pytest.mark.parametrize(
        ("dag_id", "run_id", "state", "run_type", "triggered_by", "dag_run_note"),
        [
            (
                DAG1_ID,
                DAG1_RUN1_ID,
                DAG1_RUN1_STATE,
                DAG1_RUN1_RUN_TYPE,
                DAG1_RUN1_TRIGGERED_BY,
                DAG1_RUN1_NOTE,
            ),
            (
                DAG1_ID,
                DAG1_RUN2_ID,
                DAG1_RUN2_STATE,
                DAG1_RUN2_RUN_TYPE,
                DAG1_RUN2_TRIGGERED_BY,
                None,
            ),
            (
                DAG2_ID,
                DAG2_RUN1_ID,
                DAG2_RUN1_STATE,
                DAG2_RUN1_RUN_TYPE,
                DAG2_RUN1_TRIGGERED_BY,
                None,
            ),
            (
                DAG2_ID,
                DAG2_RUN2_ID,
                DAG2_RUN2_STATE,
                DAG2_RUN2_RUN_TYPE,
                DAG2_RUN2_TRIGGERED_BY,
                None,
            ),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_get_dag_run(self, test_client, dag_id, run_id, state, run_type, triggered_by, dag_run_note):
        response = test_client.get(f"/dags/{dag_id}/dagRuns/{run_id}")
        assert response.status_code == 200
        body = response.json()
        assert body["dag_id"] == dag_id
        assert body["dag_run_id"] == run_id
        assert body["state"] == state
        assert body["run_type"] == run_type
        assert body["triggered_by"] == triggered_by.value
        assert body["note"] == dag_run_note

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_get_dag_run_includes_team_name(self, test_client, session):
        with attach_dag_to_team(session, DAG1_ID, bundle_name="team-bundle-run", team_name="team-run"):
            response = test_client.get(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}")
            assert response.status_code == 200
            assert response.json()["team_name"] == "team-run"

    def test_get_dag_run_not_found(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns/invalid")
        assert response.status_code == 404
        body = response.json()
        assert body["detail"] == "The DagRun with dag_id: `test_dag1` and run_id: `invalid` was not found"

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_get_dag_run_includes_archived_attempt_versions(self, test_client, dag_maker, session):
        dag_id = "test_get_dag_run_prefetch_history"
        run_id, old_dag_version, new_dag_version = _create_bundled_run_with_history(
            dag_id, dag_maker, session
        )

        response = test_client.get(f"/dags/{dag_id}/dagRuns/{run_id}")
        assert response.status_code == 200
        assert {dv["id"] for dv in response.json()["dag_versions"]} == {
            str(old_dag_version.id),
            str(new_dag_version.id),
        }

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(f"/dags/{DAG1_ID}/dagRuns/invalid")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(f"/dags/{DAG1_ID}/dagRuns/invalid")
        assert response.status_code == 403

    def test_masks_conf_value_for_password_format_param(self, test_client, dag_maker, session):
        with dag_maker(
            "test_dag_password_param",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        dag_run = dag_maker.create_dagrun(
            run_id="run_with_secret",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        dag_run.conf = {"one_time_code": "super-secret-value", "note": "not-a-secret"}
        session.merge(dag_run)
        session.commit()

        response = test_client.get("/dags/test_dag_password_param/dagRuns/run_with_secret")
        assert response.status_code == 200
        body = response.json()
        assert body["conf"]["one_time_code"] == "***"
        assert body["conf"]["note"] == "not-a-secret"

    def test_does_not_mask_conf_without_declared_password_param(self, test_client):
        # DAG2_ID's params (DAG2_PARAM) declare no password-format param, so conf stays as-is.
        response = test_client.get(f"/dags/{DAG2_ID}/dagRuns/{DAG2_RUN1_ID}")
        assert response.status_code == 200
        body = response.json()
        assert body["conf"] == {"env": "staging", "test_mode": True}


class TestGetDagRuns:
    @pytest.mark.parametrize(
        ("dag_id", "total_entries"),
        [(DAG1_ID, 2), (DAG2_ID, 2), ("~", 4)],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_get_dag_runs(self, test_client, session, dag_id, total_entries):
        response = test_client.get(f"/dags/{dag_id}/dagRuns")
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == total_entries
        for each in body["dag_runs"]:
            run = session.scalars(
                select(DagRun).where(DagRun.dag_id == each["dag_id"], DagRun.run_id == each["dag_run_id"])
            ).one()
            assert each == get_dag_run_dict(run)

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_get_dag_runs_not_found(self, test_client):
        response = test_client.get("/dags/invalid/dagRuns")
        assert response.status_code == 404
        body = response.json()
        assert body["detail"] == "The Dag with ID: `invalid` was not found"

    def test_partition_date_day_filters_reject_all_dags_selector(self, test_client):
        response = test_client.get("/dags/~/dagRuns", params={"partition_date_gte": "2025-01-01"})
        assert response.status_code == 400
        assert response.json()["detail"] == (
            "partition_date_gte and partition_date_lte require a specific dag_id."
        )

    def test_partition_date_day_filters_reject_non_partitioned_dag(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns", params={"partition_date_gte": "2025-01-01"})
        assert response.status_code == 400
        assert response.json()["detail"] == (
            f"Dag with dag_id: '{DAG1_ID}' is not partitioned; "
            "partition_date_gte and partition_date_lte are not supported."
        )

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_get_dag_runs_includes_team_name(self, test_client, session):
        with attach_dag_to_team(session, DAG1_ID, bundle_name="team-bundle-runs", team_name="team-runs"):
            response = test_client.get(f"/dags/{DAG1_ID}/dagRuns")
            assert response.status_code == 200
            body = response.json()
            assert body["dag_runs"]
            assert all(run["team_name"] == "team-runs" for run in body["dag_runs"])

    @conf_vars({("core", "multi_team"): "True"})
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_get_dag_runs_filtered_by_team(self, test_client, session):
        with attach_dag_to_team(session, DAG1_ID, bundle_name="team-bundle-filter", team_name="team-filter"):
            response = test_client.get("/dags/~/dagRuns", params={"teams": ["team-filter"]})
            assert response.status_code == 200
            body = response.json()
            assert body["total_entries"] == 2
            assert {run["dag_id"] for run in body["dag_runs"]} == {DAG1_ID}

            # A team with no Dags returns nothing.
            response = test_client.get("/dags/~/dagRuns", params={"teams": ["nonexistent-team"]})
            assert response.status_code == 200
            assert response.json()["total_entries"] == 0

    def test_get_dag_runs_filtered_by_tag(self, test_client, session):
        _attach_tags_to_dag(session, DAG1_ID, ["tag-filter-only"])
        try:
            response = test_client.get("/dags/~/dagRuns", params={"tags": ["tag-filter-only"]})
            assert response.status_code == 200
            body = response.json()
            assert body["total_entries"] == 2
            assert {run["dag_id"] for run in body["dag_runs"]} == {DAG1_ID}

            # A tag with no Dags returns nothing.
            response = test_client.get("/dags/~/dagRuns", params={"tags": ["nonexistent-tag"]})
            assert response.status_code == 200
            assert response.json()["total_entries"] == 0
        finally:
            _detach_tags_from_dag(session, DAG1_ID)

    def test_get_dag_runs_filtered_by_tags_match_mode(self, test_client, session):
        _attach_tags_to_dag(session, DAG1_ID, ["tag-filter-a"])
        _attach_tags_to_dag(session, DAG2_ID, ["tag-filter-a", "tag-filter-b"])
        try:
            response = test_client.get(
                "/dags/~/dagRuns",
                params={"tags": ["tag-filter-a", "tag-filter-b"], "tags_match_mode": "any"},
            )
            assert response.status_code == 200
            assert response.json()["total_entries"] == 4

            response = test_client.get(
                "/dags/~/dagRuns",
                params={"tags": ["tag-filter-a", "tag-filter-b"], "tags_match_mode": "all"},
            )
            assert response.status_code == 200
            body = response.json()
            assert body["total_entries"] == 2
            assert {run["dag_id"] for run in body["dag_runs"]} == {DAG2_ID}
        finally:
            _detach_tags_from_dag(session, DAG1_ID)
            _detach_tags_from_dag(session, DAG2_ID)

    def test_invalid_order_by_raises_400(self, test_client):
        response = test_client.get("/dags/test_dag1/dagRuns?order_by=invalid")
        assert response.status_code == 400
        body = response.json()
        assert (
            body["detail"]
            == "Ordering with 'invalid' is disallowed or the attribute does not exist on the model"
        )

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get("/dags/test_dag1/dagRuns?order_by=invalid")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get("/dags/test_dag1/dagRuns?order_by=invalid")
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("order_by", "expected_order"),
        [
            pytest.param("id", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_id"),
            pytest.param("state", [DAG1_RUN2_ID, DAG1_RUN1_ID], id="order_by_state"),
            pytest.param("dag_id", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_dag_id"),
            pytest.param("logical_date", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_logical_date"),
            pytest.param("partition_date", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_partition_date"),
            pytest.param("dag_run_id", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_dag_run_id"),
            pytest.param("start_date", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_start_date"),
            pytest.param("end_date", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_end_date"),
            pytest.param("updated_at", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_updated_at"),
            pytest.param("conf", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_conf"),
            pytest.param("duration", [DAG1_RUN1_ID, DAG1_RUN2_ID], id="order_by_duration"),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_return_correct_results_with_order_by(self, test_client, order_by, expected_order):
        # Test ascending order

        # +1 vs. the pre-masking baseline: resolving the Dag version for runs that carry conf,
        # so their password-format Param keys can be redacted.
        with assert_queries_count(8):
            response = test_client.get("/dags/test_dag1/dagRuns", params={"order_by": order_by})

        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        assert [each["dag_run_id"] for each in body["dag_runs"]] == expected_order

        # Test descending order
        response = test_client.get("/dags/test_dag1/dagRuns", params={"order_by": f"-{order_by}"})
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        assert [each["dag_run_id"] for each in body["dag_runs"]] == expected_order[::-1]

    @pytest.mark.parametrize(
        ("query_params", "expected_dag_id_order"),
        [
            ({}, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            ({"limit": 1}, [DAG1_RUN1_ID]),
            ({"limit": 3}, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            ({"offset": 1}, [DAG1_RUN2_ID]),
            ({"offset": 2}, []),
            ({"limit": 1, "offset": 1}, [DAG1_RUN2_ID]),
            ({"limit": 1, "offset": 2}, []),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_limit_and_offset(self, test_client, query_params, expected_dag_id_order):
        response = test_client.get("/dags/test_dag1/dagRuns", params=query_params)
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        assert [each["dag_run_id"] for each in body["dag_runs"]] == expected_dag_id_order

    @pytest.mark.parametrize(
        ("query_params", "expected_detail"),
        [
            (
                {"limit": 1, "offset": -1},
                [
                    {
                        "type": "greater_than_equal",
                        "loc": ["query", "offset"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": "-1",
                        "ctx": {"ge": 0},
                    }
                ],
            ),
            (
                {"limit": -1, "offset": 1},
                [
                    {
                        "type": "greater_than_equal",
                        "loc": ["query", "limit"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": "-1",
                        "ctx": {"ge": 0},
                    }
                ],
            ),
            (
                {"limit": -1, "offset": -1},
                [
                    {
                        "type": "greater_than_equal",
                        "loc": ["query", "limit"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": "-1",
                        "ctx": {"ge": 0},
                    },
                    {
                        "type": "greater_than_equal",
                        "loc": ["query", "offset"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": "-1",
                        "ctx": {"ge": 0},
                    },
                ],
            ),
        ],
    )
    def test_bad_limit_and_offset(self, test_client, query_params, expected_detail):
        response = test_client.get("/dags/test_dag1/dagRuns", params=query_params)
        assert response.status_code == 422
        assert response.json()["detail"] == expected_detail

    @pytest.mark.parametrize(
        "order_by",
        [
            "id",
            "dag_run_id",
            "logical_date",
            "-run_after",
        ],  # test with multiple ordering fields (alias, non-alias, datetime, non-datetime)
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_cursor_pagination_first_two_page(self, test_client, order_by):
        """First page with cursor='' and second page fetched via the returned next_cursor."""
        response = test_client.get(
            "/dags/~/dagRuns",
            params={"limit": 2, "order_by": order_by, "cursor": ""},
        )
        assert response.status_code == 200, response.json()
        body = response.json()
        assert body["next_cursor"] is not None
        assert body["previous_cursor"] is None
        assert body["total_entries"] == 4
        assert body["total_entries_limit"] == 50_000
        assert len(body["dag_runs"]) == 2

        response2 = test_client.get(
            "/dags/~/dagRuns",
            params={"limit": 2, "order_by": order_by, "cursor": body["next_cursor"]},
        )
        assert response2.status_code == 200, response2.json()
        body2 = response2.json()
        assert body2["previous_cursor"] is not None
        assert body2["total_entries"] == 4
        assert body2["total_entries_limit"] == 50_000
        assert len(body2["dag_runs"]) == 2
        first_page_ids = {(r["dag_id"], r["dag_run_id"]) for r in body["dag_runs"]}
        second_page_ids = {(r["dag_id"], r["dag_run_id"]) for r in body2["dag_runs"]}
        assert first_page_ids.isdisjoint(second_page_ids)

    @pytest.mark.parametrize(
        "order_by",
        ["id", "dag_run_id", "logical_date", "-run_after"],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_cursor_pagination_returns_cursor_response(self, test_client, order_by):
        """When cursor param is provided, response has cursor fields and a bounded total_entries."""
        response1 = test_client.get(
            "/dags/~/dagRuns",
            params={"limit": 2, "order_by": order_by, "cursor": ""},
        )
        assert response1.status_code == 200
        body1 = response1.json()
        assert body1["total_entries"] == 4
        assert body1["total_entries_limit"] == 50_000
        assert len(body1["dag_runs"]) == 2
        next_cursor = body1["next_cursor"]
        assert next_cursor is not None

        # Second (last) page using next_cursor from first page — only 2 dag runs remain
        response2 = test_client.get(
            "/dags/~/dagRuns",
            params={"limit": 100, "cursor": next_cursor, "order_by": order_by},
        )
        assert response2.status_code == 200, response2.json()
        body2 = response2.json()
        assert body2["next_cursor"] is None
        assert body2["previous_cursor"] is not None
        assert body2["total_entries"] == 4
        assert body2["total_entries_limit"] == 50_000

    @pytest.mark.parametrize(
        "order_by",
        ["id", "dag_run_id", "logical_date", "-run_after"],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_cursor_pagination_forward_and_backward_consistency(self, test_client, order_by):
        """Walk all pages forward via next_cursor, then backward via previous_cursor, and compare."""
        total_runs = 4  # 4 dag runs are created by the setup fixture
        page_size = 2
        max_pages = math.ceil(total_runs / page_size)

        forward_ids: list[tuple[str, str]] = []
        forward_pages: list[dict] = []
        cursor_token = ""
        for _ in range(max_pages):
            response = test_client.get(
                "/dags/~/dagRuns",
                params={"limit": page_size, "order_by": order_by, "cursor": cursor_token},
            )
            assert response.status_code == 200, response.json()
            body = response.json()
            assert body["total_entries"] == total_runs
            assert body["total_entries_limit"] == 50_000
            forward_pages.append(body)
            forward_ids.extend((r["dag_id"], r["dag_run_id"]) for r in body["dag_runs"])

            cursor_token = body.get("next_cursor")
            if cursor_token is None:
                break

        assert len(forward_ids) == total_runs
        assert len(forward_ids) == len(set(forward_ids)), "Forward pages should not overlap"
        assert len(forward_pages) == max_pages

        assert forward_pages[0]["previous_cursor"] is None
        assert forward_pages[-1]["next_cursor"] is None

        backward_ids: list[tuple[str, str]] = []
        cursor_token = forward_pages[-1]["previous_cursor"]
        assert cursor_token is not None

        for _ in range(max_pages):
            response = test_client.get(
                "/dags/~/dagRuns",
                params={"limit": page_size, "order_by": order_by, "cursor": cursor_token},
            )
            assert response.status_code == 200, response.json()
            body = response.json()
            backward_ids = [(r["dag_id"], r["dag_run_id"]) for r in body["dag_runs"]] + backward_ids

            cursor_token = body.get("previous_cursor")
            if cursor_token is None:
                break

        all_backward = backward_ids + [(r["dag_id"], r["dag_run_id"]) for r in forward_pages[-1]["dag_runs"]]
        assert all_backward == forward_ids

    @mock.patch("airflow.api_fastapi.common.db.common.EXACT_COUNT_LIMIT", 2)
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_cursor_pagination_total_entries_capped(self, test_client):
        """With more matching runs than the cap, total_entries is reported as the cap."""
        response = test_client.get(
            "/dags/~/dagRuns",
            params={"limit": 1, "order_by": "id", "cursor": ""},
        )
        assert response.status_code == 200, response.json()
        body = response.json()
        # 4 runs match but the count stops scanning at the cap.
        assert body["total_entries"] == 2
        assert body["total_entries_limit"] == 2

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_cursor_pagination_invalid_token(self, test_client):
        response = test_client.get(
            "/dags/~/dagRuns",
            params={"cursor": "this-is-not-valid", "order_by": "id"},
        )
        assert response.status_code == 400

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_cursor_pagination_nullable_sort_column_returns_all_rows(self, test_client, session):
        """Cursor pagination sorted by a nullable column must not silently drop rows.

        With a NULL in the sort column, the keyset predicate and the ORDER BY can disagree
        on NULL placement and drop every row on one side of the NULL/non-NULL boundary.
        """
        # Null out one run's start_date so the NULL/non-NULL boundary is crossed mid-walk.
        run = session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN1_ID))
        run.start_date = None
        session.commit()

        full = test_client.get("/dags/~/dagRuns", params={"limit": 100})
        assert full.status_code == 200, full.json()
        full_ids = {(r["dag_id"], r["dag_run_id"]) for r in full.json()["dag_runs"]}
        assert len(full_ids) == 4

        collected: list[tuple[str, str]] = []
        cursor_token: str | None = ""
        for _ in range(20):
            resp = test_client.get(
                "/dags/~/dagRuns",
                params={"limit": 1, "order_by": "start_date", "cursor": cursor_token},
            )
            assert resp.status_code == 200, resp.json()
            body = resp.json()
            collected.extend((r["dag_id"], r["dag_run_id"]) for r in body["dag_runs"])
            cursor_token = body.get("next_cursor")
            if cursor_token is None:
                break

        assert len(collected) == len(set(collected)), "cursor pages overlapped"
        assert set(collected) == full_ids, "cursor pagination dropped rows across the NULL boundary"

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_start_date_lower_bound_excludes_finished_runs_with_null_start_date(self, test_client, session):
        run = session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN2_ID))
        run.start_date = None
        run.end_date = START_DATE1 + timedelta(minutes=5)
        session.commit()

        response = test_client.get(
            "/dags/~/dagRuns",
            params={"start_date_gte": START_DATE2.isoformat(), "order_by": "dag_run_id"},
        )

        assert response.status_code == 200, response.json()
        body = response.json()
        assert body["total_entries"] == 2
        assert [run["dag_run_id"] for run in body["dag_runs"]] == [DAG2_RUN1_ID, DAG2_RUN2_ID]

    @pytest.mark.parametrize(
        ("dag_id", "query_params", "expected_dag_id_list"),
        [
            (
                DAG1_ID,
                {"logical_date_gte": LOGICAL_DATE1.isoformat()},
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (DAG2_ID, {"logical_date_lte": LOGICAL_DATE3.isoformat()}, [DAG2_RUN1_ID]),
            (
                "~",
                {
                    "start_date_gte": START_DATE1.isoformat(),
                    "start_date_lte": (START_DATE2 - timedelta(days=1)).isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (
                "~",
                {
                    "start_date_gt": START_DATE1.isoformat(),
                    "start_date_lt": (START_DATE2 - timedelta(days=1)).isoformat(),
                },
                [],
            ),
            (
                "~",
                {
                    "start_date_gt": (START_DATE1 - timedelta(hours=1)).isoformat(),
                    "start_date_lt": (START_DATE2 - timedelta(days=1)).isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (
                DAG1_ID,
                {
                    "end_date_gte": START_DATE2.isoformat(),  # 2024-04-15
                    "end_date_lte": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                # DAG1 runs have end_date based on START_DATE1 (2024-01-15), so all < 2024-04-15
                [],
            ),
            (
                DAG1_ID,
                {
                    "end_date_gt": START_DATE2.isoformat(),  # 2024-04-15
                    "end_date_lt": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                # DAG1 runs have end_date based on START_DATE1 (2024-01-15), so all < 2024-04-15
                [],
            ),
            (
                DAG1_ID,
                {
                    "end_date_gt": (
                        START_DATE1 + timedelta(seconds=50)
                    ).isoformat(),  # Between the two end dates
                    "end_date_lt": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],  # Both should match as their end_date > start + 50s
            ),
            (
                DAG1_ID,
                {
                    "logical_date_gte": LOGICAL_DATE1.isoformat(),
                    "logical_date_lte": LOGICAL_DATE2.isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (
                DAG1_ID,
                {
                    "logical_date_gt": LOGICAL_DATE1.isoformat(),
                    "logical_date_lt": LOGICAL_DATE2.isoformat(),
                },
                [],
            ),
            (
                DAG1_ID,
                {
                    "logical_date_gt": (LOGICAL_DATE1 - timedelta(hours=1)).isoformat(),
                    "logical_date_lt": LOGICAL_DATE2.isoformat(),
                },
                [DAG1_RUN1_ID],
            ),
            (
                DAG1_ID,
                {
                    "run_after_gte": RUN_AFTER1.isoformat(),
                    "run_after_lte": RUN_AFTER2.isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (
                DAG1_ID,
                {
                    "run_after_gt": RUN_AFTER1.isoformat(),
                    "run_after_lt": RUN_AFTER2.isoformat(),
                },
                [],
            ),
            (
                DAG1_ID,
                {
                    "run_after_gt": (RUN_AFTER1 - timedelta(hours=1)).isoformat(),
                    "run_after_lt": (RUN_AFTER2 + timedelta(hours=1)).isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (
                DAG2_ID,
                {
                    "start_date_gte": START_DATE2.isoformat(),
                    "end_date_lte": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                [DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),
            (
                DAG2_ID,
                {
                    "start_date_gt": START_DATE2.isoformat(),
                    "end_date_lt": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                [],
            ),
            (
                DAG2_ID,
                {
                    "start_date_gt": (START_DATE2 - timedelta(hours=1)).isoformat(),
                    "end_date_lt": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                [DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),
            (DAG1_ID, {"state": DagRunState.SUCCESS.value}, [DAG1_RUN1_ID]),
            (DAG2_ID, {"state": DagRunState.FAILED.value}, []),
            (
                DAG1_ID,
                {
                    "state": DagRunState.SUCCESS.value,
                    "logical_date_gte": LOGICAL_DATE1.isoformat(),
                },
                [DAG1_RUN1_ID],
            ),
            (
                DAG1_ID,
                {
                    "state": DagRunState.FAILED.value,
                    "start_date_gte": START_DATE1.isoformat(),
                },
                [DAG1_RUN2_ID],
            ),
            (DAG1_ID, {"run_id_pattern": DAG1_RUN1_ID}, [DAG1_RUN1_ID]),
            (DAG2_ID, {"run_id_pattern": DAG2_RUN1_ID}, [DAG2_RUN1_ID]),
            ("~", {"run_id_pattern": DAG1_RUN1_ID}, [DAG1_RUN1_ID]),
            ("~", {"run_id_pattern": "non_existent_run_id"}, []),
            (DAG1_ID, {"run_id_pattern": "run_1"}, [DAG1_RUN1_ID]),
            (DAG1_ID, {"run_id_pattern": "dag_%_1"}, [DAG1_RUN1_ID]),
            ("~", {"run_id_pattern": "dag_run_"}, [DAG1_RUN1_ID, DAG1_RUN2_ID, DAG2_RUN1_ID, DAG2_RUN2_ID]),
            # Pipe (OR) operator returns results matching either term
            ("~", {"run_id_pattern": f"{DAG1_RUN1_ID}|{DAG1_RUN2_ID}"}, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            # Trailing/leading pipe should not leak into the LIKE pattern
            ("~", {"run_id_pattern": f"{DAG1_RUN1_ID}|"}, [DAG1_RUN1_ID]),
            ("~", {"run_id_pattern": f"|{DAG1_RUN1_ID}"}, [DAG1_RUN1_ID]),
            (
                DAG1_ID,
                {
                    "run_id_pattern": DAG1_RUN1_ID,
                    "state": DagRunState.SUCCESS.value,
                },
                [DAG1_RUN1_ID],
            ),
            # run_id_prefix_pattern counterpart
            (DAG1_ID, {"run_id_prefix_pattern": DAG1_RUN1_ID}, [DAG1_RUN1_ID]),
            ("~", {"run_id_prefix_pattern": f"{DAG1_RUN1_ID}|{DAG1_RUN2_ID}"}, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            ("~", {"run_id_prefix_pattern": "nonexistent"}, []),
            # Test triggering_user_name_pattern filter
            (DAG1_ID, {"triggering_user_name_pattern": "alice_admin"}, [DAG1_RUN1_ID]),
            (DAG1_ID, {"triggering_user_name_pattern": "bob_service"}, [DAG1_RUN2_ID]),
            (DAG2_ID, {"triggering_user_name_pattern": "service_account"}, [DAG2_RUN1_ID]),
            ("~", {"triggering_user_name_pattern": "alice%"}, [DAG1_RUN1_ID]),
            ("~", {"triggering_user_name_pattern": "%service%"}, [DAG1_RUN2_ID, DAG2_RUN1_ID]),
            ("~", {"triggering_user_name_pattern": "nonexistent"}, []),
            (
                DAG1_ID,
                {
                    "triggering_user_name_pattern": "alice%",
                    "state": DagRunState.SUCCESS.value,
                },
                [DAG1_RUN1_ID],
            ),
            # triggering_user_name_prefix_pattern counterpart
            (DAG1_ID, {"triggering_user_name_prefix_pattern": "alice_admin"}, [DAG1_RUN1_ID]),
            ("~", {"triggering_user_name_prefix_pattern": "alice"}, [DAG1_RUN1_ID]),
            ("~", {"triggering_user_name_prefix_pattern": "nonexistent"}, []),
            # Test dag_id_pattern filter
            ("~", {"dag_id_pattern": "test_dag1"}, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            ("~", {"dag_id_pattern": "test_dag2"}, [DAG2_RUN1_ID, DAG2_RUN2_ID]),
            ("~", {"dag_id_pattern": "test_%"}, [DAG1_RUN1_ID, DAG1_RUN2_ID, DAG2_RUN1_ID, DAG2_RUN2_ID]),
            ("~", {"dag_id_pattern": "%_dag1"}, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            ("~", {"dag_id_pattern": "%_dag2"}, [DAG2_RUN1_ID, DAG2_RUN2_ID]),
            ("~", {"dag_id_pattern": "test_dag_"}, [DAG1_RUN1_ID, DAG1_RUN2_ID, DAG2_RUN1_ID, DAG2_RUN2_ID]),
            ("~", {"dag_id_pattern": "nonexistent"}, []),
            (
                "~",
                {
                    "dag_id_pattern": "test_dag1",
                    "state": DagRunState.SUCCESS.value,
                },
                [DAG1_RUN1_ID],
            ),
            # dag_id_prefix_pattern counterpart
            ("~", {"dag_id_prefix_pattern": "test_dag1"}, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            (
                "~",
                {"dag_id_prefix_pattern": "test_"},
                [DAG1_RUN1_ID, DAG1_RUN2_ID, DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),
            ("~", {"dag_id_prefix_pattern": "nonexistent"}, []),
            # Test dag_version filter
            (
                DAG1_ID,
                {"dag_version": [1]},
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),  # Version 1 should match all DAG1 runs
            (
                DAG2_ID,
                {"dag_version": [1]},
                [DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),  # Version 1 should match all DAG2 runs
            (
                "~",
                {"dag_version": [1]},
                [DAG1_RUN1_ID, DAG1_RUN2_ID, DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),  # Version 1 should match all runs
            ("~", {"dag_version": [999]}, []),  # Non-existent version should match no runs
            (
                DAG1_ID,
                {"dag_version": [1, 999]},
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),  # Multiple versions, only existing ones match
            # Test duration filters
            ("~", {"duration_gte": 200}, [DAG1_RUN2_ID]),  # Test >= 200 seconds
            ("~", {"duration_lt": 100}, [DAG2_RUN1_ID]),  # Test < 100 seconds
            (
                "~",
                {"duration_gte": 100, "duration_lte": 150},
                [DAG1_RUN1_ID, DAG2_RUN2_ID],
            ),  # Test between 100 and 150 (inclusive)
            # Test conf_contains filter
            ("~", {"conf_contains": "development"}, [DAG1_RUN1_ID]),  # Test for "development" env
            (
                "~",
                {"conf_contains": "debug"},
                [DAG1_RUN2_ID],
            ),  # Test for debug key
            ("~", {"conf_contains": "version"}, [DAG1_RUN1_ID]),  # Test for the key "version"
            ("~", {"conf_contains": "nonexistent_key"}, []),  # Test for a key that doesn't exist
            # Test consuming_asset_pattern filter
            ("~", {"consuming_asset_pattern": "sales"}, [DAG1_RUN1_ID]),  # Filter by asset name
            ("~", {"consuming_asset_pattern": "s3://bucket/sales"}, [DAG1_RUN1_ID]),  # Filter by asset URI
            ("~", {"consuming_asset_pattern": "customer"}, [DAG1_RUN2_ID]),  # Filter by another asset
            (
                "~",
                {"consuming_asset_pattern": "s3://bucket/customer"},
                [DAG1_RUN2_ID],
            ),  # Filter by customer URI
            (
                "~",
                {"consuming_asset_pattern": "s3://bucket"},
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),  # Partial URI match
            ("~", {"consuming_asset_pattern": "nonexistent_asset"}, []),  # Non-existent asset returns empty
            # Test partition_key_pattern filter.
            # dag_run1 has partition_key="2026-01-01|us" (composite key with | as ProductMapper delimiter).
            # dag_run3 has partition_key="us" (plain single-dimension key).
            # dag_run2 and dag_run4 have partition_key=None.
            #
            # Composite-key literal match: the full "2026-01-01|us" matches only dag_run1 and NOT dag_run3.
            # This verifies that | is NOT treated as an OR separator.
            ("~", {"partition_key_pattern": "2026-01-01|us"}, [DAG1_RUN1_ID]),
            # Substring "us" matches both dag_run1 (contains "|us") and dag_run3 (equals "us").
            ("~", {"partition_key_pattern": "us"}, [DAG1_RUN1_ID, DAG2_RUN1_ID]),
            # Substring "2026-01-01" matches only dag_run1 — NOT split on | to also match dag_run3.
            ("~", {"partition_key_pattern": "2026-01-01"}, [DAG1_RUN1_ID]),
            # No match → empty result.
            ("~", {"partition_key_pattern": "nonexistent"}, []),
            # dag_id_pattern still uses | as OR (other search params unaffected by this fix).
            ("~", {"dag_id_pattern": f"{DAG1_ID}|{DAG2_ID}"}, DAG_RUNS_LIST),
            # Test partition_key_prefix_pattern filter.
            # Exact prefix "2026-01-01|us" matches dag_run1.
            ("~", {"partition_key_prefix_pattern": "2026-01-01|us"}, [DAG1_RUN1_ID]),
            # Prefix "us" matches only dag_run3 (dag_run1 starts with "2026", not "us").
            ("~", {"partition_key_prefix_pattern": "us"}, [DAG2_RUN1_ID]),
            # Prefix "2026" matches dag_run1 (starts with "2026-01-01|us").
            ("~", {"partition_key_prefix_pattern": "2026"}, [DAG1_RUN1_ID]),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_filters(self, test_client, dag_id, query_params, expected_dag_id_list):
        response = test_client.get(f"/dags/{dag_id}/dagRuns", params=query_params)
        assert response.status_code == 200
        body = response.json()
        assert [each["dag_run_id"] for each in body["dag_runs"]] == expected_dag_id_list

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_partition_date_day_filters_use_timetable_timezone(self, test_client, dag_maker, session):
        dag_id = "test_partition_date_local_day"
        with dag_maker(
            dag_id=dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="Asia/Taipei"),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        for run_id, partition_date in [
            ("before_local_day", datetime(2025, 1, 1, 15, 59, 59, tzinfo=timezone.utc)),
            ("start_local_day", datetime(2025, 1, 1, 16, 0, 0, tzinfo=timezone.utc)),
            ("end_local_day", datetime(2025, 1, 2, 15, 59, 59, tzinfo=timezone.utc)),
            ("after_local_day", datetime(2025, 1, 2, 16, 0, 0, tzinfo=timezone.utc)),
        ]:
            dag_maker.create_dagrun(
                run_id=run_id,
                state=DagRunState.SUCCESS,
                logical_date=None,
                partition_date=partition_date,
                partition_key=run_id,
            )
        dag_maker.sync_dagbag_to_db()
        session.commit()

        response = test_client.get(
            f"/dags/{dag_id}/dagRuns",
            params={
                "partition_date_gte": "2025-01-02",
                "partition_date_lte": "2025-01-02",
                "order_by": "partition_date",
            },
        )
        assert response.status_code == 200
        assert [each["dag_run_id"] for each in response.json()["dag_runs"]] == [
            "start_local_day",
            "end_local_day",
        ]

    def test_bad_filters(self, test_client):
        query_params = {
            "logical_date_gte": "invalid",
            "start_date_gte": "invalid",
            "end_date_gte": "invalid",
            "run_after_gte": "invalid",
            "logical_date_lte": "invalid",
            "start_date_lte": "invalid",
            "end_date_lte": "invalid",
            "run_after_lte": "invalid",
        }
        expected_detail = [
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "run_after_gte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "run_after_lte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "logical_date_gte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "logical_date_lte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "start_date_gte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "start_date_lte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "end_date_gte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["query", "end_date_lte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
        ]
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns", params=query_params)
        assert response.status_code == 422
        body = response.json()
        assert body["detail"] == expected_detail

    @pytest.mark.usefixtures("make_dag_with_multiple_versions")
    @pytest.mark.parametrize(
        ("dag_id", "query_params", "expected_dag_run_ids"),
        [
            ("dag_with_multiple_versions", {"bundle_version": "some_commit_hash1"}, ["run1"]),
            ("dag_with_multiple_versions", {"bundle_version": "some_commit_hash2"}, ["run2"]),
            ("dag_with_multiple_versions", {"bundle_version": "some_commit_hash3"}, ["run3"]),
            ("~", {"bundle_version": "some_commit_hash2"}, ["run2"]),
            ("~", {"bundle_version": "does_not_exist"}, []),
        ],
    )
    def test_filter_by_bundle_version(self, test_client, dag_id, query_params, expected_dag_run_ids):
        response = test_client.get(f"/dags/{dag_id}/dagRuns", params=query_params)
        assert response.status_code == 200
        body = response.json()
        assert [each["dag_run_id"] for each in body["dag_runs"]] == expected_dag_run_ids

    def test_invalid_state(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns", params={"state": ["invalid"]})
        assert response.status_code == 422
        assert (
            response.json()["detail"] == f"Invalid value for state. Valid values are {', '.join(DagRunState)}"
        )

    def test_invalid_dag_version(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns", params={"dag_version": ["invalid"]})
        assert response.status_code == 422
        body = response.json()
        assert body["detail"][0]["type"] == "int_parsing"
        assert "dag_version" in body["detail"][0]["loc"]

    def test_list_across_all_dags_masks_only_relevant_runs(self, test_client, dag_maker, session):
        with dag_maker(
            "test_dag_password_param_list",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        dag_run = dag_maker.create_dagrun(
            run_id="run_with_secret_list",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        dag_run.conf = {"one_time_code": "super-secret-value"}
        session.merge(dag_run)
        session.commit()

        response = test_client.get(
            "/dags/~/dagRuns", params={"dag_ids": ["test_dag_password_param_list", DAG2_ID]}
        )
        assert response.status_code == 200
        by_run_id = {run["dag_run_id"]: run for run in response.json()["dag_runs"]}

        assert by_run_id["run_with_secret_list"]["conf"]["one_time_code"] == "***"
        # DAG2's runs declare no password-format param, must stay untouched
        assert by_run_id[DAG2_RUN1_ID]["conf"] == {"env": "staging", "test_mode": True}

    def test_list_masks_only_the_version_that_declares_password(self, test_client, dag_maker, session):
        from airflow.models.dag_version import DagVersion

        # Version 1 of the Dag: one_time_code is a plain string param (not masked).
        with dag_maker(
            "test_dag_password_versioned",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        version_1 = session.scalar(
            select(DagVersion)
            .where(DagVersion.dag_id == "test_dag_password_versioned")
            .order_by(DagVersion.version_number.desc())
        )

        run_v1 = dag_maker.create_dagrun(
            run_id="run_v1_not_password",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        run_v1.conf = {"one_time_code": "not-actually-a-secret"}
        # dag_maker doesn't set bundle_version by default, and DBDagBag._version_from_dag_run
        # falls back to the *latest* Dag version whenever bundle_version is falsy, regardless of
        # created_dag_version_id. Pin both explicitly so this run actually resolves to version 1,
        # which is the exact behavior this test needs to exercise.
        run_v1.created_dag_version_id = version_1.id
        run_v1.bundle_version = "test-bundle-v1"
        session.merge(run_v1)
        session.commit()

        # Version 2 of the SAME dag_id: one_time_code is now declared format="password".
        # Re-entering dag_maker with a different params schema produces a new DagVersion.
        with dag_maker(
            "test_dag_password_versioned",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        version_2 = session.scalar(
            select(DagVersion)
            .where(DagVersion.dag_id == "test_dag_password_versioned")
            .order_by(DagVersion.version_number.desc())
        )
        assert version_2.id != version_1.id, "expected a new Dag version to have been created"

        run_v2 = dag_maker.create_dagrun(
            run_id="run_v2_is_password",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE2,
        )
        run_v2.conf = {"one_time_code": "super-secret-v2"}
        run_v2.created_dag_version_id = version_2.id
        run_v2.bundle_version = "test-bundle-v2"
        session.merge(run_v2)
        session.commit()

        response = test_client.get("/dags/~/dagRuns", params={"dag_ids": ["test_dag_password_versioned"]})
        assert response.status_code == 200
        by_run_id = {run["dag_run_id"]: run for run in response.json()["dag_runs"]}

        # v1's run must stay unmasked: its Dag version never declared format="password".
        assert by_run_id["run_v1_not_password"]["conf"]["one_time_code"] == "not-actually-a-secret"
        # v2's run must be masked: its Dag version does declare format="password".
        assert by_run_id["run_v2_is_password"]["conf"]["one_time_code"] == "***"

    @pytest.mark.parametrize("dag_id", ["~", DAG1_ID])
    @pytest.mark.parametrize("order_by", ["conf", "-conf"])
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_cursor_pagination_rejects_order_by_conf(self, test_client, dag_id, order_by):
        response = test_client.get(
            f"/dags/{dag_id}/dagRuns",
            params={"limit": 1, "order_by": order_by, "cursor": ""},
        )
        assert response.status_code == 400
        assert "Sorting by `conf` is not supported with cursor pagination" in response.json()["detail"]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_conf_contains_and_order_by_conf_blocked_for_password_param_dag(
        self, test_client, dag_maker, session
    ):
        with dag_maker(
            "test_dag_password_conf_guard",
            schedule=None,
            start_date=START_DATE1,
            params={
                "one_time_code": Param("default", type="string", format="password"),
                "note": Param("", type="string"),
            },
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        dag_run = dag_maker.create_dagrun(
            run_id="run_with_password_guard",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        dag_run.conf = {"one_time_code": "SecretCodeAlpha99", "note": "first"}
        session.merge(dag_run)
        session.commit()

        # Single-Dag conf_contains and order_by=conf are rejected for Dags with password params.
        for params in (
            {"conf_contains": "SecretCodeAlpha99"},
            {"order_by": "conf"},
            {"order_by": "-conf"},
        ):
            response = test_client.get("/dags/test_dag_password_conf_guard/dagRuns", params=params)
            assert response.status_code == 400

        # Wildcard conf_contains excludes password-param Dags and reports the excluded count
        # without breaking non-password Dags (for both offset and cursor pagination).
        for extra_params in ({}, {"cursor": ""}):
            secret_probe = test_client.get(
                "/dags/~/dagRuns",
                params={"conf_contains": "SecretCodeAlpha99", **extra_params},
            )
            assert secret_probe.status_code == 200
            assert secret_probe.json()["dag_runs"] == []
            assert secret_probe.json()["conf_filter_excluded_dag_count"] == 1

            non_secret_probe = test_client.get(
                "/dags/~/dagRuns",
                params={"conf_contains": "development", **extra_params},
            )
            assert non_secret_probe.status_code == 200
            assert [run["dag_run_id"] for run in non_secret_probe.json()["dag_runs"]] == [DAG1_RUN1_ID]
            assert non_secret_probe.json()["conf_filter_excluded_dag_count"] == 1

        # Omitting conf_contains leaves conf_filter_excluded_dag_count null.
        unfiltered = test_client.get("/dags/~/dagRuns")
        assert unfiltered.status_code == 200
        assert unfiltered.json()["conf_filter_excluded_dag_count"] is None

        # Dag-level filters narrow which password-param Dags count as excluded and allow offset sort
        # when no matching Dag declares password params.
        narrowed_non_secret = test_client.get(
            "/dags/~/dagRuns",
            params={"dag_id_pattern": DAG1_ID, "conf_contains": "development"},
        )
        assert narrowed_non_secret.status_code == 200
        assert [run["dag_run_id"] for run in narrowed_non_secret.json()["dag_runs"]] == [DAG1_RUN1_ID]
        assert narrowed_non_secret.json()["conf_filter_excluded_dag_count"] == 0

        narrowed_sort = test_client.get(
            "/dags/~/dagRuns",
            params={"dag_id_pattern": DAG1_ID, "order_by": "conf"},
        )
        assert narrowed_sort.status_code == 200
        assert [run["dag_run_id"] for run in narrowed_sort.json()["dag_runs"]] == [DAG1_RUN1_ID, DAG1_RUN2_ID]

        narrowed_secret = test_client.get(
            "/dags/~/dagRuns",
            params={"dag_id_pattern": "test_dag_password_conf_guard", "conf_contains": "first"},
        )
        assert narrowed_secret.status_code == 200
        assert narrowed_secret.json()["dag_runs"] == []
        assert narrowed_secret.json()["conf_filter_excluded_dag_count"] == 1

        # Wildcard order_by=conf is rejected when any matching readable Dag declares a password param.
        wildcard_sort = test_client.get("/dags/~/dagRuns", params={"order_by": "conf"})
        assert wildcard_sort.status_code == 400

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_wildcard_conf_contains_does_not_deserialize_non_password_dags(
        self, test_client, dag_maker, session
    ):
        """Wildcard conf_contains checks the indexed flag and never deserializes unrelated Dags."""
        from airflow.serialization.serialized_objects import DagSerialization

        with dag_maker(
            "test_dag_with_plain_params_no_runs",
            schedule=None,
            start_date=START_DATE1,
            params={"env": Param("prod", type="string")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")
        session.commit()

        with mock.patch.object(
            DagSerialization, "from_dict", wraps=DagSerialization.from_dict, autospec=True
        ) as from_dict:
            response = test_client.get("/dags/~/dagRuns", params={"conf_contains": "no_such_substring_xyz"})

        assert response.status_code == 200
        assert response.json()["dag_runs"] == []
        assert response.json()["conf_filter_excluded_dag_count"] == 0
        # Zero matching runs means zero Dag deserializations even though a readable Dag declares params.
        assert from_dict.call_count == 0

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_wildcard_conf_contains_excluded_count_respects_readable_dags(
        self, test_client, dag_maker, session
    ):
        """Unreadable password-param Dags must not be counted in conf_filter_excluded_dag_count."""
        from airflow.api_fastapi.app import get_auth_manager

        with dag_maker(
            "test_dag_unreadable_password_param",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")
        session.commit()

        with mock.patch.object(
            get_auth_manager(),
            "get_authorized_dag_ids",
            return_value={DAG1_ID, DAG2_ID},
            autospec=True,
        ):
            response = test_client.get("/dags/~/dagRuns", params={"conf_contains": "development"})

        assert response.status_code == 200
        assert [run["dag_run_id"] for run in response.json()["dag_runs"]] == [DAG1_RUN1_ID]
        assert response.json()["conf_filter_excluded_dag_count"] == 0

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_conf_contains_blocked_when_older_dag_version_declared_password(
        self, test_client, dag_maker, session
    ):
        with dag_maker(
            "test_dag_password_removed_in_v2",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        dag_run = dag_maker.create_dagrun(
            run_id="run_from_v1_password",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        dag_run.conf = {"one_time_code": "HistoricalSecretV1"}
        session.merge(dag_run)
        session.commit()

        # Version 2 drops format="password"; historical runs must still be protected from conf_contains.
        with dag_maker(
            "test_dag_password_removed_in_v2",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        response = test_client.get(
            "/dags/test_dag_password_removed_in_v2/dagRuns",
            params={"conf_contains": "HistoricalSecretV1"},
        )
        assert response.status_code == 400


class TestListDagRunsBatch:
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_list_dag_runs_return_200(self, test_client, session):
        # +5 vs. the pre-masking baseline: the runs here carry conf, so each needs its Dag
        # version resolved to find password-format keys (runs without conf skip this).
        with assert_queries_count(10):
            response = test_client.post("/dags/~/dagRuns/list", json={})
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 4
        for each in body["dag_runs"]:
            run = session.scalars(select(DagRun).where(DagRun.run_id == each["dag_run_id"])).one()
            expected = get_dag_run_dict(run)
            assert each == expected

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post("/dags/~/dagRuns/list", json={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post("/dags/~/dagRuns/list", json={})
        assert response.status_code == 403

    def test_list_dag_runs_with_invalid_dag_id(self, test_client):
        response = test_client.post("/dags/invalid/dagRuns/list", json={})
        assert response.status_code == 422
        body = response.json()
        assert body["detail"] == [
            {
                "type": "literal_error",
                "loc": ["path", "dag_id"],
                "msg": "Input should be '~'",
                "input": "invalid",
                "ctx": {"expected": "'~'"},
            }
        ]

    @pytest.mark.parametrize(
        ("dag_ids", "status_code", "expected_dag_id_list"),
        [
            ([], 200, DAG_RUNS_LIST),
            ([DAG1_ID], 200, [DAG1_RUN1_ID, DAG1_RUN2_ID]),
            [["invalid"], 200, []],
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_list_dag_runs_with_dag_ids_filter(self, test_client, dag_ids, status_code, expected_dag_id_list):
        # Upper bound covers all three parametrized cases: filtering to one dag_id costs less (7)
        # than no filter (10); assert_queries_count only checks an upper bound, so one number
        # with margin is enough rather than a per-case expectation.
        with assert_queries_count(7, margin=3):
            response = test_client.post("/dags/~/dagRuns/list", json={"dag_ids": dag_ids})
        assert response.status_code == status_code
        assert set([each["dag_run_id"] for each in response.json()["dag_runs"]]) == set(expected_dag_id_list)

    def test_invalid_order_by_raises_400(self, test_client):
        response = test_client.post("/dags/~/dagRuns/list", json={"order_by": "invalid"})
        assert response.status_code == 400
        body = response.json()
        assert (
            body["detail"]
            == "Ordering with 'invalid' is disallowed or the attribute does not exist on the model"
        )

    @pytest.mark.parametrize(
        ("order_by", "expected_order"),
        [
            pytest.param("id", DAG_RUNS_LIST, id="order_by_id"),
            pytest.param(
                "state", [DAG1_RUN2_ID, DAG1_RUN1_ID, DAG2_RUN1_ID, DAG2_RUN2_ID], id="order_by_state"
            ),
            pytest.param("dag_id", DAG_RUNS_LIST, id="order_by_dag_id"),
            pytest.param("run_after", DAG_RUNS_LIST, id="order_by_run_after"),
            pytest.param("logical_date", DAG_RUNS_LIST, id="order_by_logical_date"),
            pytest.param("dag_run_id", DAG_RUNS_LIST, id="order_by_dag_run_id"),
            pytest.param("start_date", DAG_RUNS_LIST, id="order_by_start_date"),
            pytest.param("end_date", DAG_RUNS_LIST, id="order_by_end_date"),
            pytest.param("updated_at", DAG_RUNS_LIST, id="order_by_updated_at"),
            pytest.param("conf", DAG_RUNS_LIST, id="order_by_conf"),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_dag_runs_ordering(self, test_client, order_by, expected_order):
        # Test ascending order
        response = test_client.post("/dags/~/dagRuns/list", json={"order_by": order_by})
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 4
        assert [run["dag_run_id"] for run in body["dag_runs"]] == expected_order

        # Test descending order
        response = test_client.post("/dags/~/dagRuns/list", json={"order_by": f"-{order_by}"})
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 4
        assert [run["dag_run_id"] for run in body["dag_runs"]] == expected_order[::-1]

    @pytest.mark.parametrize(
        ("post_body", "expected_dag_id_order"),
        [
            ({}, DAG_RUNS_LIST),
            ({"page_limit": 1}, DAG_RUNS_LIST[:1]),
            ({"page_limit": 3}, DAG_RUNS_LIST[:3]),
            ({"page_offset": 1}, DAG_RUNS_LIST[1:]),
            ({"page_offset": 5}, []),
            ({"page_limit": 1, "page_offset": 1}, DAG_RUNS_LIST[1:2]),
            ({"page_limit": 1, "page_offset": 2}, DAG_RUNS_LIST[2:3]),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_limit_and_offset(self, test_client, post_body, expected_dag_id_order):
        response = test_client.post("/dags/~/dagRuns/list", json=post_body)
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 4
        assert [each["dag_run_id"] for each in body["dag_runs"]] == expected_dag_id_order

    @pytest.mark.parametrize(
        ("post_body", "expected_detail"),
        [
            (
                {"page_limit": 1, "page_offset": -1},
                [
                    {
                        "type": "greater_than_equal",
                        "loc": ["body", "page_offset"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": -1,
                        "ctx": {"ge": 0},
                    }
                ],
            ),
            (
                {"page_limit": -1, "page_offset": 1},
                [
                    {
                        "type": "greater_than_equal",
                        "loc": ["body", "page_limit"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": -1,
                        "ctx": {"ge": 0},
                    }
                ],
            ),
            (
                {"page_limit": -1, "page_offset": -1},
                [
                    {
                        "type": "greater_than_equal",
                        "loc": ["body", "page_offset"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": -1,
                        "ctx": {"ge": 0},
                    },
                    {
                        "type": "greater_than_equal",
                        "loc": ["body", "page_limit"],
                        "msg": "Input should be greater than or equal to 0",
                        "input": -1,
                        "ctx": {"ge": 0},
                    },
                ],
            ),
        ],
    )
    def test_bad_limit_and_offset(self, test_client, post_body, expected_detail):
        response = test_client.post("/dags/~/dagRuns/list", json=post_body)
        assert response.status_code == 422
        assert response.json()["detail"] == expected_detail

    @pytest.mark.parametrize(
        ("post_body", "expected_dag_id_list"),
        [
            (
                {"logical_date_gte": LOGICAL_DATE1.isoformat()},
                DAG_RUNS_LIST,
            ),
            ({"logical_date_lte": LOGICAL_DATE3.isoformat()}, DAG_RUNS_LIST[:3]),
            (
                {
                    "start_date_gte": START_DATE1.isoformat(),
                    "start_date_lte": (START_DATE2 - timedelta(days=1)).isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (
                {
                    "end_date_gte": START_DATE2.isoformat(),  # 2024-04-15
                    "end_date_lte": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                # Only DAG2 runs match: their start_date is 2024-04-15, so end_date >= 2024-04-15
                # DAG1 runs have start_date 2024-01-15, so end_date < 2024-04-15
                [DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),
            (
                {
                    "logical_date_gte": LOGICAL_DATE1.isoformat(),
                    "logical_date_lte": LOGICAL_DATE2.isoformat(),
                },
                [DAG1_RUN1_ID, DAG1_RUN2_ID],
            ),
            (
                {
                    "start_date_gte": START_DATE2.isoformat(),
                    "end_date_lte": (datetime.now(tz=timezone.utc) + timedelta(days=1)).isoformat(),
                },
                [DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),
            (
                {"states": [DagRunState.SUCCESS.value]},
                [DAG1_RUN1_ID, DAG2_RUN1_ID, DAG2_RUN2_ID],
            ),
            ({"states": [DagRunState.FAILED.value]}, [DAG1_RUN2_ID]),
            (
                {
                    "states": [DagRunState.SUCCESS.value],
                    "logical_date_gte": LOGICAL_DATE2.isoformat(),
                },
                DAG_RUNS_LIST[2:],
            ),
            (
                {
                    "states": [DagRunState.FAILED.value],
                    "start_date_gte": START_DATE1.isoformat(),
                },
                [DAG1_RUN2_ID],
            ),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_filters(self, test_client, post_body, expected_dag_id_list):
        response = test_client.post("/dags/~/dagRuns/list", json=post_body)
        assert response.status_code == 200
        body = response.json()
        assert [each["dag_run_id"] for each in body["dag_runs"]] == expected_dag_id_list

    def test_bad_filters(self, test_client):
        post_body = {
            "logical_date_gte": "invalid",
            "start_date_gte": "invalid",
            "end_date_gte": "invalid",
            "logical_date_lte": "invalid",
            "start_date_lte": "invalid",
            "end_date_lte": "invalid",
            "dag_ids": "invalid",
        }
        expected_detail = [
            {
                "input": "invalid",
                "loc": ["body", "dag_ids"],
                "msg": "Input should be a valid list",
                "type": "list_type",
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["body", "logical_date_gte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["body", "logical_date_lte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["body", "start_date_gte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["body", "start_date_lte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["body", "end_date_gte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
            {
                "type": "datetime_from_date_parsing",
                "loc": ["body", "end_date_lte"],
                "msg": "Input should be a valid datetime or date, input is too short",
                "input": "invalid",
                "ctx": {"error": "input is too short"},
            },
        ]
        response = test_client.post("/dags/~/dagRuns/list", json=post_body)
        assert response.status_code == 422
        body = response.json()
        assert body["detail"] == expected_detail

    @pytest.mark.parametrize(
        ("post_body", "expected_response"),
        [
            (
                {"states": ["invalid"]},
                [
                    {
                        "type": "enum",
                        "loc": ["body", "states", 0],
                        "msg": "Input should be 'queued', 'running', 'success' or 'failed'",
                        "input": "invalid",
                        "ctx": {"expected": "'queued', 'running', 'success' or 'failed'"},
                    }
                ],
            ),
            (
                {"states": "invalid"},
                [
                    {
                        "type": "list_type",
                        "loc": ["body", "states"],
                        "msg": "Input should be a valid list",
                        "input": "invalid",
                    }
                ],
            ),
        ],
    )
    def test_invalid_state(self, test_client, post_body, expected_response):
        response = test_client.post("/dags/~/dagRuns/list", json=post_body)
        assert response.status_code == 422
        assert response.json()["detail"] == expected_response

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_conf_contains_and_order_by_conf_guard_password_param_dag(self, test_client, dag_maker, session):
        with dag_maker(
            "test_dag_password_batch_guard",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        dag_run = dag_maker.create_dagrun(
            run_id="run_with_batch_password",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        dag_run.conf = {"one_time_code": "BatchSecret99"}
        session.merge(dag_run)
        session.commit()

        # Both omitted dag_ids and empty dag_ids=[] match all readable Dags and must exclude the secret Dag.
        for body in (
            {"conf_contains": "BatchSecret99"},
            {"dag_ids": [], "conf_contains": "BatchSecret99"},
            {"dag_ids": ["test_dag_password_batch_guard"], "conf_contains": "BatchSecret99"},
        ):
            response = test_client.post("/dags/~/dagRuns/list", json=body)
            assert response.status_code == 200
            assert response.json()["dag_runs"] == []
            assert response.json()["conf_filter_excluded_dag_count"] == 1

        non_secret_response = test_client.post("/dags/~/dagRuns/list", json={"conf_contains": "development"})
        assert non_secret_response.status_code == 200
        assert [run["dag_run_id"] for run in non_secret_response.json()["dag_runs"]] == [DAG1_RUN1_ID]
        assert non_secret_response.json()["conf_filter_excluded_dag_count"] == 1

        scoped_conf = test_client.post(
            "/dags/~/dagRuns/list",
            json={"dag_ids": [DAG1_ID], "conf_contains": "development"},
        )
        assert scoped_conf.status_code == 200
        assert [run["dag_run_id"] for run in scoped_conf.json()["dag_runs"]] == [DAG1_RUN1_ID]
        assert scoped_conf.json()["conf_filter_excluded_dag_count"] == 0

        unfiltered = test_client.post("/dags/~/dagRuns/list", json={})
        assert unfiltered.status_code == 200
        assert unfiltered.json()["conf_filter_excluded_dag_count"] is None

        for body in (
            {"order_by": "conf"},
            {"dag_ids": [], "order_by": "-conf"},
            {"dag_ids": ["test_dag_password_batch_guard"], "order_by": "conf"},
        ):
            response = test_client.post("/dags/~/dagRuns/list", json=body)
            assert response.status_code == 400

        # Explicitly scoping dag_ids to Dags without password params keeps order_by=conf working.
        scoped_sort = test_client.post(
            "/dags/~/dagRuns/list",
            json={"dag_ids": [DAG1_ID], "order_by": "conf"},
        )
        assert scoped_sort.status_code == 200
        assert [run["dag_run_id"] for run in scoped_sort.json()["dag_runs"]] == [DAG1_RUN1_ID, DAG1_RUN2_ID]


class TestPatchDagRun:
    @pytest.mark.parametrize(
        ("dag_id", "run_id", "patch_body", "response_body", "note_data"),
        [
            (
                DAG1_ID,
                DAG1_RUN1_ID,
                {"state": DagRunState.FAILED, "note": "new_note2"},
                {"state": DagRunState.FAILED, "note": "new_note2"},
                {"user_id": "test", "content": "new_note2"},
            ),
            (
                DAG1_ID,
                DAG1_RUN2_ID,
                {"state": DagRunState.SUCCESS},
                {"state": DagRunState.SUCCESS, "note": None},
                None,
            ),
            (
                DAG2_ID,
                DAG2_RUN1_ID,
                {"state": DagRunState.QUEUED},
                {"state": DagRunState.QUEUED, "note": None},
                None,
            ),
            (
                DAG1_ID,
                DAG1_RUN1_ID,
                {"note": "updated note"},
                {"state": DagRunState.SUCCESS, "note": "updated note"},
                {"user_id": "test", "content": "updated note"},
            ),
            (
                DAG1_ID,
                DAG1_RUN1_ID,
                {"note": ""},
                {"state": DagRunState.SUCCESS, "note": None},
                None,
            ),
            (
                DAG1_ID,
                DAG1_RUN2_ID,
                {"note": "new note", "state": DagRunState.FAILED},
                {"state": DagRunState.FAILED, "note": "new note"},
                {"user_id": "test", "content": "new note"},
            ),
            (
                DAG1_ID,
                DAG1_RUN2_ID,
                {"note": None},
                {"state": DagRunState.FAILED, "note": None},
                {"user_id": "test", "content": None},
            ),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run(self, test_client, dag_id, run_id, patch_body, response_body, note_data, session):
        response = test_client.patch(f"/dags/{dag_id}/dagRuns/{run_id}", json=patch_body)
        assert response.status_code == 200
        body = response.json()
        assert body["dag_id"] == dag_id
        assert body["dag_run_id"] == run_id
        assert body.get("state") == response_body.get("state")
        assert body.get("note") == response_body.get("note")

        _check_dag_run_note(session, run_id, note_data)
        _check_last_log(session, dag_id=dag_id, event="patch_dag_run", logical_date=None)

    @pytest.mark.parametrize(
        "initial_state",
        [DagRunState.FAILED, DagRunState.RUNNING],
        ids=["failed", "running"],
    )
    @pytest.mark.parametrize("missed", [False, True], ids=["pending", "missed"])
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_to_queued_removes_pending_execution_started_deadline(
        self, test_client, session, missed, initial_state
    ):
        dag_run = session.scalar(
            select(DagRun).where(
                DagRun.dag_id == DAG1_ID,
                DagRun.run_id == DAG1_RUN1_ID,
            )
        )
        assert dag_run is not None

        dag_run.state = initial_state
        dag_run.start_date = timezone.utcnow() - timedelta(minutes=10)

        serialized_dag_id = session.scalar(
            select(SerializedDagModel.id).where(
                SerializedDagModel.dag_version_id == dag_run.created_dag_version_id
            )
        )
        assert serialized_dag_id is not None

        interval = timedelta(minutes=30)
        deadline_alert = DeadlineAlertModel(
            serialized_dag_id=serialized_dag_id,
            reference=encode_deadline_reference(DeadlineReference.DAGRUN_EXECUTION_STARTED),
            interval=serialize(interval),
            callback_def=serialize(AsyncCallback("classpath.notify")),
        )
        session.add(deadline_alert)
        session.flush()

        deadline = Deadline(
            dagrun_id=dag_run.id,
            deadline_alert_id=deadline_alert.id,
            deadline_time=dag_run.start_date + interval,
            callback=AsyncCallback("classpath.notify"),
            dag_id=dag_run.dag_id,
        )
        deadline.missed = missed
        session.add(deadline)
        session.flush()

        deadline_id = deadline.id
        callback_id = deadline.callback_id
        session.commit()

        response = test_client.patch(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}",
            json={"state": "queued"},
        )

        assert response.status_code == 200
        assert response.json()["state"] == "queued"

        session.expire_all()
        session.refresh(dag_run)
        assert dag_run.state == DagRunState.QUEUED

        remaining_deadline_id = session.scalar(select(Deadline.id).where(Deadline.id == deadline_id))
        remaining_callback_id = session.scalar(select(Callback.id).where(Callback.id == callback_id))

        if missed:
            assert remaining_deadline_id == deadline_id
            assert remaining_callback_id == callback_id
        else:
            assert remaining_deadline_id is None
            assert remaining_callback_id is None

    @pytest.mark.parametrize(
        "initial_state",
        [DagRunState.FAILED, DagRunState.RUNNING],
        ids=["failed", "running"],
    )
    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_to_queued_recreates_execution_started_deadline_on_restart(
        self, test_client, testing_dag_bundle, session, initial_state
    ):
        from tests_common.test_utils.dag import sync_dag_to_db

        dag_id = "test_api_requeue_execution_started_deadline"
        original_start = timezone.utcnow()
        restarted_at = original_start + timedelta(minutes=10)
        interval = timedelta(minutes=30)

        with time_machine.travel(original_start, tick=False):
            with DAG(
                dag_id=dag_id,
                schedule=None,
                start_date=START_DATE1,
                deadline=SDKDeadlineAlert(
                    reference=DeadlineReference.DAGRUN_EXECUTION_STARTED,
                    interval=interval,
                    callback=AsyncCallback("classpath.notify"),
                ),
            ) as dag:
                EmptyOperator(task_id="task")

            scheduler_dag = sync_dag_to_db(dag, session=session)

            dag_run = scheduler_dag.create_dagrun(
                run_id="manual__api_requeue_execution_started",
                run_type=DagRunType.MANUAL,
                state=DagRunState.RUNNING,
                start_date=original_start,
                logical_date=original_start,
                run_after=original_start - timedelta(minutes=1),
                triggered_by=DagRunTriggeredByType.TEST,
                session=session,
            )
            session.flush()

        deadline_query = select(Deadline).where(Deadline.dagrun_id == dag_run.id)
        original_deadline = session.scalars(deadline_query).one()
        assert original_deadline.deadline_time == original_start + interval
        assert original_deadline.missed is False

        original_deadline_id = original_deadline.id
        original_callback_id = original_deadline.callback_id
        alert_id = original_deadline.deadline_alert_id
        run_id = dag_run.run_id

        dag_run.state = initial_state
        dag_model = session.get(DagModel, dag_id)
        dag_model.is_paused = False
        session.commit()

        response = test_client.patch(
            f"/dags/{dag_id}/dagRuns/{run_id}",
            json={"state": "queued"},
        )

        assert response.status_code == 200
        assert response.json()["state"] == "queued"

        session.expire_all()
        session.refresh(dag_run)
        assert dag_run.state == DagRunState.QUEUED
        assert session.scalars(deadline_query).all() == []
        assert session.scalar(select(Callback.id).where(Callback.id == original_callback_id)) is None

        job_runner = SchedulerJobRunner(job=Job())

        with time_machine.travel(restarted_at, tick=False):
            job_runner._start_queued_dagruns(session)
            session.flush()

        session.refresh(dag_run)
        assert dag_run.state == DagRunState.RUNNING
        assert dag_run.start_date == restarted_at

        replacement = session.scalars(deadline_query).one()
        assert replacement.id != original_deadline_id
        assert replacement.deadline_alert_id == alert_id
        assert replacement.deadline_time == restarted_at + interval
        assert replacement.missed is False

        replacement_id = replacement.id

        with time_machine.travel(restarted_at + timedelta(minutes=1), tick=False):
            job_runner._start_queued_dagruns(session)
            session.flush()

        assert session.scalars(deadline_query).one().id == replacement_id

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch("/dags/dag_1/dagRuns/run_1", json={})
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.patch("/dags/dag_1/dagRuns/run_1", json={})
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("query_params", "patch_body", "response_body", "expected_status_code", "note_data"),
        [
            (
                {"update_mask": ["state"]},
                {"state": DagRunState.SUCCESS},
                {"state": "success"},
                200,
                {"user_id": "not_test", "content": "test_note"},
            ),
            (
                {"update_mask": ["note"]},
                {"state": DagRunState.FAILED, "note": "new_note1"},
                {"note": "new_note1", "state": "success"},
                200,
                {"user_id": "test", "content": "new_note1"},
            ),
            (
                {},
                {"state": DagRunState.FAILED, "note": "new_note2"},
                {"note": "new_note2", "state": "failed"},
                200,
                {"user_id": "test", "content": "new_note2"},
            ),
            (
                {"update_mask": ["note"]},
                {},
                {"state": "success", "note": "test_note"},
                200,
                {"user_id": "not_test", "content": "test_note"},
            ),
            (
                {"update_mask": ["note"]},
                {"note": None},
                {"state": "success", "note": None},
                200,
                {"user_id": "test", "content": None},
            ),
            (
                {"update_mask": ["random"]},
                {"state": DagRunState.FAILED},
                {"state": "success", "note": "test_note"},
                200,
                {"user_id": "not_test", "content": "test_note"},
            ),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_with_update_mask(
        self, test_client, query_params, patch_body, response_body, expected_status_code, note_data, session
    ):
        response = test_client.patch(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}",
            params=query_params,
            json=patch_body,
        )
        response_json = response.json()
        assert response.status_code == expected_status_code
        for key, value in response_body.items():
            assert response_json.get(key) == value
        _check_dag_run_note(session, DAG1_RUN1_ID, note_data)

    def test_patch_dag_run_not_found(self, test_client):
        response = test_client.patch(
            f"/dags/{DAG1_ID}/dagRuns/invalid",
            json={"state": DagRunState.SUCCESS},
        )
        assert response.status_code == 404
        body = response.json()
        assert body["detail"] == "The DagRun with dag_id: `test_dag1` and run_id: `invalid` was not found"

    def test_patch_dag_run_bad_request(self, test_client):
        response = test_client.patch(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}", json={"state": "running"})
        assert response.status_code == 422
        body = response.json()
        assert body["detail"][0]["msg"] == "Input should be 'queued', 'success' or 'failed'"

    @pytest.mark.parametrize(
        ("state", "expected_dagrun_state", "expected_msg"),
        [
            ("queued", [], None),
            ("success", [DagRunState.SUCCESS], "Dag Run's state was manually set to `success`."),
            ("failed", [DagRunState.FAILED], "Dag Run's state was manually set to `failed`."),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_notifies_listeners(
        self, test_client, state, expected_dagrun_state, expected_msg, listener_manager
    ):
        listener = ClassBasedListener()
        listener_manager(listener)
        response = test_client.patch(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}", json={"state": state})
        assert response.status_code == 200
        assert listener.state == expected_dagrun_state
        if expected_msg is not None:
            assert listener.dag_run_msg == expected_msg
            assert listener.dag_run_has_dag_attr is True

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_listener_sees_note_when_note_and_state_both_patched(
        self, test_client, listener_manager
    ):
        listener = ClassBasedListener()
        listener_manager(listener)
        response = test_client.patch(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN2_ID}",
            json={"state": "success", "note": "listener_note"},
        )
        assert response.status_code == 200
        assert listener.dag_run_note_at_listener == "listener_note"

    @pytest.mark.parametrize(
        ("dag_run_state", "expected_ti_state"),
        [
            ("success", TaskInstanceState.SUCCESS),
            ("failed", TaskInstanceState.FAILED),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_notifies_ti_listeners_for_running_tasks(
        self,
        test_client,
        dag_maker,
        session,
        listener_manager,
        dag_run_state,
        expected_ti_state,
    ):
        with dag_maker(dag_id="test_ti_listeners", schedule=None, serialized=True):
            EmptyOperator(task_id="t1")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == dr.dag_id,
                TaskInstance.run_id == dr.run_id,
                TaskInstance.task_id == "t1",
            )
        )
        ti.state = TaskInstanceState.RUNNING
        dag_maker.sync_dagbag_to_db()
        session.commit()

        listener = ClassBasedListener()
        listener_manager(listener)

        response = test_client.patch(
            f"/dags/test_ti_listeners/dagRuns/{dr.run_id}", json={"state": dag_run_state}
        )
        assert response.status_code == 200
        assert listener.state[0] is expected_ti_state
        assert listener.state[1] is DagRunState(dag_run_state)
        assert len(listener.state) == 2

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_does_not_notify_ti_listeners_for_non_running_tasks(
        self,
        test_client,
        dag_maker,
        session,
        listener_manager,
    ):
        with dag_maker(dag_id="test_ti_listeners_queued", schedule=None, serialized=True):
            EmptyOperator(task_id="t1")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        ti = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == dr.dag_id,
                TaskInstance.run_id == dr.run_id,
                TaskInstance.task_id == "t1",
            )
        )
        ti.state = TaskInstanceState.QUEUED
        dag_maker.sync_dagbag_to_db()
        session.commit()

        listener = ClassBasedListener()
        listener_manager(listener)

        response = test_client.patch(
            f"/dags/test_ti_listeners_queued/dagRuns/{dr.run_id}", json={"state": "success"}
        )
        assert response.status_code == 200
        # Only the dagrun-level hook should have fired; no TI hooks for a non-running task.
        # The list length check distinguishes "only dagrun fired" from "both fired".
        assert listener.state == [DagRunState.SUCCESS]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_patch_dag_run_does_not_notify_ti_listeners_for_running_teardown_tasks(
        self,
        test_client,
        dag_maker,
        session,
        listener_manager,
    ):
        with dag_maker(dag_id="test_ti_listeners_teardown", schedule=None, serialized=True):
            normal = EmptyOperator(task_id="normal")
            teardown = EmptyOperator(task_id="teardown").as_teardown(setups=normal)
            normal >> teardown

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING)
        for task_id in ("normal", "teardown"):
            ti = session.scalar(
                select(TaskInstance).where(
                    TaskInstance.dag_id == dr.dag_id,
                    TaskInstance.run_id == dr.run_id,
                    TaskInstance.task_id == task_id,
                )
            )
            ti.state = TaskInstanceState.RUNNING
        dag_maker.sync_dagbag_to_db()
        session.commit()

        listener = ClassBasedListener()
        listener_manager(listener)

        response = test_client.patch(
            f"/dags/test_ti_listeners_teardown/dagRuns/{dr.run_id}", json={"state": "success"}
        )
        assert response.status_code == 200
        # Normal task was killed — its TI listener fires. Teardown task is intentionally skipped.
        assert len(listener.state) == 2
        assert listener.state[0] is TaskInstanceState.SUCCESS
        assert listener.state[1] is DagRunState.SUCCESS

    def test_patch_response_masks_password_conf(self, test_client, dag_maker, session):
        with dag_maker(
            "test_dag_password_patch",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        dag_run = dag_maker.create_dagrun(
            run_id="run_patch_secret",
            state=DagRunState.QUEUED,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        dag_run.conf = {"one_time_code": "super-secret-value"}
        session.merge(dag_run)
        session.commit()

        response = test_client.patch(
            "/dags/test_dag_password_patch/dagRuns/run_patch_secret",
            json={"note": "updated note"},
        )
        assert response.status_code == 200
        assert response.json()["conf"]["one_time_code"] == "***"


class TestDeleteDagRun:
    def test_delete_dag_run(self, test_client, session):
        response = test_client.delete(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}")
        assert response.status_code == 204
        _check_last_log(session, dag_id=DAG1_ID, event="delete_dag_run", logical_date=None)

    def test_delete_dag_run_not_found(self, test_client):
        response = test_client.delete(f"/dags/{DAG1_ID}/dagRuns/invalid")
        assert response.status_code == 404
        body = response.json()
        assert body["detail"] == "The DagRun with dag_id: `test_dag1` and run_id: `invalid` was not found"

    def test_delete_dag_run_in_running_state(self, test_client, dag_maker, session):
        with dag_maker(dag_id="test_running_dag"):
            EmptyOperator(task_id="t1")

        dag_maker.create_dagrun(
            run_id="test_running",
            state=DagRunState.RUNNING,
        )
        session.commit()
        response = test_client.delete("/dags/test_running_dag/dagRuns/test_running")
        assert response.status_code == 409
        body = response.json()
        assert body["detail"] == (
            "The DagRun with dag_id: `test_running_dag` and run_id: `test_running` "
            "cannot be deleted in running state"
        )

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.delete(f"/dags/{DAG1_ID}/dagRuns/invalid")
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.delete(f"/dags/{DAG1_ID}/dagRuns/invalid")
        assert response.status_code == 403


class TestGetDagRunAssetTriggerEvents:
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize(
        "partition_key",
        ["test_partition_key", None],
        ids=["partitioned", "non-partitioned"],
    )
    @pytest.mark.parametrize(
        ("state", "start_date_is_none"),
        [
            pytest.param(DagRunState.RUNNING, False, id="running"),
            pytest.param(DagRunState.QUEUED, True, id="queued-without-start-date"),
        ],
    )
    def test_should_respond_200(
        self, partition_key, state, start_date_is_none, test_client, dag_maker, session
    ):
        asset1 = Asset(name="ds1", uri="file:///da1")

        # Use PartitionedAtRuntime for partitioned cases so the partition_key gate does not reject the key.
        source_schedule = PartitionedAtRuntime() if partition_key is not None else timedelta(days=1)
        with dag_maker(
            dag_id="source_dag", start_date=START_DATE1, schedule=source_schedule, session=session
        ):
            EmptyOperator(task_id="task", outlets=[asset1])
        dr = dag_maker.create_dagrun(partition_key=partition_key)
        ti = dr.task_instances[0]

        asset1_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset1.uri))
        event = AssetEvent(
            asset_id=asset1_id,
            source_task_id=ti.task_id,
            source_dag_id=ti.dag_id,
            source_run_id=ti.run_id,
            source_map_index=ti.map_index,
            partition_key=partition_key,
        )
        session.add(event)

        trigger_schedule = PartitionedAtRuntime() if partition_key is not None else timedelta(days=1)
        with dag_maker(
            dag_id="TEST_DAG_ID", start_date=START_DATE1, schedule=trigger_schedule, session=session
        ):
            pass
        create_dagrun_kwargs: dict = {
            "run_id": "TEST_DAG_RUN_ID",
            "run_type": DagRunType.ASSET_TRIGGERED,
            "partition_key": partition_key,
        }
        if partition_key is not None:
            # PartitionedAtRuntime is a null-timetable with no scheduled runs; supply logical_date=None
            # explicitly so dag_maker does not try to infer it via next_dagrun_info (which returns None).
            create_dagrun_kwargs["logical_date"] = None
        dr = dag_maker.create_dagrun(**create_dagrun_kwargs)
        dr.state = state
        if start_date_is_none:
            dr.start_date = None
        dr.consumed_asset_events.append(event)

        session.commit()
        assert event.timestamp

        with assert_queries_count(7):
            response = test_client.get(
                "/dags/TEST_DAG_ID/dagRuns/TEST_DAG_RUN_ID/upstreamAssetEvents",
            )
        assert response.status_code == 200
        expected_response = {
            "asset_events": [
                {
                    "timestamp": from_datetime_to_zulu(event.timestamp),
                    "asset_id": asset1_id,
                    "uri": "file:///da1",
                    "extra": {},
                    "id": event.id,
                    "group": "asset",
                    "name": "ds1",
                    "source_dag_id": ti.dag_id,
                    "source_map_index": ti.map_index,
                    "source_task_instance_id": None,
                    "source_region_id": None,
                    "source_region_index": None,
                    "source_run_id": ti.run_id,
                    "source_task_id": ti.task_id,
                    "created_dagruns": [
                        {
                            "dag_id": "TEST_DAG_ID",
                            "run_id": "TEST_DAG_RUN_ID",
                            "data_interval_end": from_datetime_to_zulu_without_ms(dr.data_interval_end),
                            "data_interval_start": from_datetime_to_zulu_without_ms(dr.data_interval_start),
                            "end_date": None,
                            "logical_date": from_datetime_to_zulu_without_ms(dr.logical_date),
                            "start_date": (
                                None
                                if start_date_is_none
                                else from_datetime_to_zulu_without_ms(dr.start_date)
                            ),
                            "state": state.value,
                            "partition_key": partition_key,
                            "triggering": True,
                        }
                    ],
                    "partition_key": partition_key,
                }
            ],
            "total_entries": 1,
        }
        assert response.json() == expected_response

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize("num_events", [1, 5])
    def test_query_count_does_not_scale_with_consumed_events(
        self, num_events, test_client, dag_maker, session
    ):
        """A run consuming N asset events must not issue a query per event (guard against N+1)."""
        asset1 = Asset(name="ds1", uri="file:///da1")
        with dag_maker(
            dag_id="source_dag", start_date=START_DATE1, schedule=timedelta(days=1), session=session
        ):
            EmptyOperator(task_id="task", outlets=[asset1])
        source_run = dag_maker.create_dagrun()
        ti = source_run.task_instances[0]
        asset1_id = session.scalar(select(AssetModel.id).where(AssetModel.uri == asset1.uri))

        events = [
            AssetEvent(
                asset_id=asset1_id,
                source_task_id=ti.task_id,
                source_dag_id=ti.dag_id,
                source_run_id=ti.run_id,
                source_map_index=ti.map_index,
                timestamp=START_DATE1 + timedelta(minutes=index),
            )
            for index in range(num_events)
        ]
        session.add_all(events)

        with dag_maker(
            dag_id="TEST_DAG_ID", start_date=START_DATE1, schedule=timedelta(days=1), session=session
        ):
            pass
        consuming_run = dag_maker.create_dagrun(run_id="TEST_DAG_RUN_ID", run_type=DagRunType.ASSET_TRIGGERED)
        for event in events:
            consuming_run.consumed_asset_events.append(event)
        session.commit()

        # Constant regardless of the number of consumed events (parametrized 1 vs 5).
        with assert_queries_count(7):
            response = test_client.get("/dags/TEST_DAG_ID/dagRuns/TEST_DAG_RUN_ID/upstreamAssetEvents")

        assert response.status_code == 200
        payload = response.json()
        assert payload["total_entries"] == num_events
        # Only the run's most recent consumed event triggered it; the rest were merely included.
        triggering_by_event = {
            event["id"]: event["created_dagruns"][0]["triggering"] for event in payload["asset_events"]
        }
        newest_event_id = max(event.id for event in events)
        assert triggering_by_event[newest_event_id] is True
        assert all(value is False for eid, value in triggering_by_event.items() if eid != newest_event_id)

    def _create_consuming_run_with_events(self, dag_maker, session):
        """
        Create a run consuming three events: one per source Dag, one with no source Dag.

        Returns the asset ids keyed by index and the event ids keyed by scenario.
        """
        asset_ids = {}
        for index in (1, 2):
            asset = AssetModel(name=f"ds{index}", uri=f"file:///da{index}", group="asset")
            session.add(asset)
            session.flush()
            asset_ids[index] = asset.id
        events = {
            "dag_a": AssetEvent(asset_id=asset_ids[1], source_dag_id="source_dag_a", timestamp=START_DATE1),
            "dag_b": AssetEvent(asset_id=asset_ids[2], source_dag_id="source_dag_b", timestamp=START_DATE1),
            "dagless": AssetEvent(asset_id=asset_ids[1], timestamp=START_DATE1),
        }
        session.add_all(events.values())
        session.flush()
        with dag_maker(
            dag_id="TEST_DAG_ID", start_date=START_DATE1, schedule=timedelta(days=1), session=session
        ):
            pass
        dag_run = dag_maker.create_dagrun(run_id="TEST_DAG_RUN_ID", run_type=DagRunType.ASSET_TRIGGERED)
        dag_run.consumed_asset_events.extend(events.values())
        session.commit()
        return asset_ids, {key: event.id for key, event in events.items()}

    @pytest.mark.parametrize(
        ("readable_dags", "expected_events"),
        [
            pytest.param(["source_dag_a"], ["dag_a", "dagless"], id="one-readable-source-dag-plus-dagless"),
            pytest.param(
                ["source_dag_a", "source_dag_b"],
                ["dag_a", "dag_b", "dagless"],
                id="both-source-dags-readable",
            ),
            pytest.param([], ["dagless"], id="no-readable-source-dags-still-sees-dagless"),
        ],
    )
    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids",
        autospec=True,
    )
    def test_returns_only_events_from_source_dags_the_caller_may_read(
        self, mock_get_authorized_dag_ids, test_client, dag_maker, session, readable_dags, expected_events
    ):
        """Reading the consuming run must not expose events produced by Dags the caller cannot read."""
        mock_get_authorized_dag_ids.return_value = set(readable_dags)
        _, event_ids = self._create_consuming_run_with_events(dag_maker, session)
        expected_ids = [event_ids[key] for key in expected_events]

        response = test_client.get("/dags/TEST_DAG_ID/dagRuns/TEST_DAG_RUN_ID/upstreamAssetEvents")

        assert response.status_code == 200
        body = response.json()
        assert [event["id"] for event in body["asset_events"]] == expected_ids
        # The count must be scoped too, so the existence of hidden events does not leak.
        assert body["total_entries"] == len(expected_ids)

    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids",
        autospec=True,
    )
    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.simple_auth_manager.SimpleAuthManager.get_authorized_assets",
        autospec=True,
    )
    def test_returns_only_events_of_assets_the_caller_may_read(
        self, mock_get_authorized_assets, mock_get_authorized_dag_ids, test_client, dag_maker, session
    ):
        """An event of an asset the caller cannot read is hidden even when its source Dag is readable."""
        asset_ids, event_ids = self._create_consuming_run_with_events(dag_maker, session)
        mock_get_authorized_dag_ids.return_value = {"source_dag_a", "source_dag_b"}
        mock_get_authorized_assets.return_value = {asset_ids[2]}

        response = test_client.get("/dags/TEST_DAG_ID/dagRuns/TEST_DAG_RUN_ID/upstreamAssetEvents")

        assert response.status_code == 200
        body = response.json()
        assert [event["id"] for event in body["asset_events"]] == [event_ids["dag_b"]]
        assert {event["uri"] for event in body["asset_events"]} == {"file:///da2"}
        assert body["total_entries"] == 1

    @pytest.mark.parametrize(
        ("readable_dags", "expected_run_dags"),
        [
            pytest.param({"TEST_DAG_ID"}, ["TEST_DAG_ID"], id="other-consumer-dag-not-readable"),
            pytest.param(
                {"TEST_DAG_ID", "other_consumer"}, ["TEST_DAG_ID", "other_consumer"], id="both-readable"
            ),
        ],
    )
    @mock.patch(
        "airflow.api_fastapi.auth.managers.base_auth_manager.BaseAuthManager.get_authorized_dag_ids",
        autospec=True,
    )
    def test_returns_only_created_dagruns_of_readable_dags(
        self, mock_get_authorized_dag_ids, test_client, dag_maker, session, readable_dags, expected_run_dags
    ):
        """An event's created Dag runs are narrowed to the Dags the caller may read."""
        mock_get_authorized_dag_ids.return_value = readable_dags
        asset = AssetModel(name="ds1", uri="file:///da1", group="asset")
        session.add(asset)
        session.flush()
        # No source Dag, so the event itself is visible to every caller.
        event = AssetEvent(asset_id=asset.id, timestamp=START_DATE1)
        session.add(event)
        session.flush()
        with dag_maker(
            dag_id="TEST_DAG_ID", start_date=START_DATE1, schedule=timedelta(days=1), session=session
        ):
            pass
        dag_run = dag_maker.create_dagrun(run_id="TEST_DAG_RUN_ID", run_type=DagRunType.ASSET_TRIGGERED)
        dag_run.consumed_asset_events.append(event)
        session.merge(DagBundleModel(name="testing"))
        session.flush()
        session.add(DagModel(dag_id="other_consumer", bundle_name="testing"))
        session.flush()
        other_run = DagRun(
            dag_id="other_consumer",
            run_id="other_consumer_run",
            run_type=DagRunType.ASSET_TRIGGERED,
            logical_date=START_DATE1,
            start_date=START_DATE1,
            data_interval=(START_DATE1, START_DATE1),
            state=DagRunState.SUCCESS,
        )
        other_run.consumed_asset_events.append(event)
        session.add(other_run)
        session.commit()

        response = test_client.get("/dags/TEST_DAG_ID/dagRuns/TEST_DAG_RUN_ID/upstreamAssetEvents")

        assert response.status_code == 200
        [returned_event] = response.json()["asset_events"]
        assert sorted(run["dag_id"] for run in returned_event["created_dagruns"]) == expected_run_dags

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(
            "/dags/TEST_DAG_ID/dagRuns/TEST_DAG_RUN_ID/upstreamAssetEvents",
        )
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(
            "/dags/TEST_DAG_ID/dagRuns/TEST_DAG_RUN_ID/upstreamAssetEvents"
        )
        assert response.status_code == 403

    def test_should_respond_404(self, test_client):
        response = test_client.get(
            "/dags/invalid-id/dagRuns/invalid-run-id/upstreamAssetEvents",
        )
        assert response.status_code == 404
        assert (
            response.json()["detail"]
            == "The DagRun with dag_id: `invalid-id` and run_id: `invalid-run-id` was not found"
        )


class TestClearDagRun:
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run(self, test_client, session):
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_id"] == DAG1_ID
        assert body["dag_run_id"] == DAG1_RUN1_ID
        assert body["state"] == "queued"
        _check_last_log(
            session,
            dag_id=DAG1_ID,
            event="clear_dag_run",
            logical_date=None,
        )

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize(
        ("url", "extra_body"),
        [
            pytest.param(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear", {}, id="single"),
            pytest.param(
                f"/dags/{DAG1_ID}/clearDagRuns", {"dag_runs": [{"dag_run_id": DAG1_RUN1_ID}]}, id="bulk"
            ),
        ],
    )
    @pytest.mark.parametrize("keep_task_state", [False, True])
    def test_clear_dag_run_task_state(self, test_client, session, url, extra_body, keep_task_state):
        tis = session.scalars(
            select(TaskInstance).where(TaskInstance.dag_id == DAG1_ID, TaskInstance.run_id == DAG1_RUN1_ID)
        ).all()
        for ti in tis:
            MetastoreBackend().set(
                TaskScope(dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=ti.map_index),
                "job_id",
                "app_1234",
                session=session,
            )
        session.commit()

        response = test_client.post(
            url, json={"dry_run": False, "keep_task_state": keep_task_state, **extra_body}
        )
        assert response.status_code == 200

        session.expire_all()
        remaining = session.scalars(
            select(TaskStateStoreModel.task_id).where(TaskStateStoreModel.run_id == DAG1_RUN1_ID)
        ).all()
        assert sorted(remaining) == (sorted(ti.task_id for ti in tis) if keep_task_state else [])

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_whose_dag_version_was_deleted(self, test_client, session):
        """A run that kept its bundle version after ``airflow db clean`` removed its Dag version."""
        session.execute(
            update(DagRun)
            .where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN1_ID)
            .values(created_dag_version_id=None, bundle_version="deleted-version")
        )
        session.commit()

        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": False},
        )
        assert response.status_code == 200
        assert response.json()["state"] == "queued"

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": False},
        )
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": False},
        )
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("body", "expected_note"),
        [
            ({"dry_run": False, "note": "cleared by test"}, "cleared by test"),
            ({"dry_run": False, "note": ""}, None),
            ({"dry_run": False, "note": None}, "test_note"),
            ({"dry_run": False}, "test_note"),
        ],
        ids=[
            "set-new-note",
            "empty-note-removes-existing",
            "explicit-null-leaves-existing",
            "omit-leaves-existing",
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_applies_note(self, test_client, session, body, expected_note):
        """``note`` in the clear body writes to the Dag Run; ``None`` / unset leaves it alone."""
        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear", json=body)
        assert response.status_code == 200
        assert response.json()["note"] == expected_note
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN1_ID)
        )
        assert dag_run.note == expected_note

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_dry_run_does_not_apply_note(self, test_client, session):
        """``note`` is ignored on dry-run (no side effects)."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": True, "note": "ignored"},
        )
        assert response.status_code == 200
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN1_ID)
        )
        assert dag_run.note == "test_note"

    @pytest.mark.parametrize(
        ("body", "dag_run_id", "expected_state"),
        [
            [{"dry_run": True}, DAG1_RUN1_ID, ["success", "success"]],
            [{}, DAG1_RUN1_ID, ["success", "success"]],
            [{}, DAG1_RUN2_ID, ["success", "failed"]],
            [{"only_failed": True}, DAG1_RUN2_ID, ["failed"]],
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_dry_run(self, test_client, session, body, dag_run_id, expected_state):
        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns/{dag_run_id}/clear", json=body)
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == len(expected_state)
        for index, each in enumerate(sorted(body["task_instances"], key=lambda x: x["task_id"])):
            assert each["state"] == expected_state[index]
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN1_ID)
        )
        assert dag_run.state == DAG1_RUN1_STATE

        logs = session.scalar(
            select(func.count())
            .select_from(Log)
            .where(Log.dag_id == DAG1_ID, Log.run_id == dag_run_id, Log.event == "clear_dag_run")
        )
        assert logs == 0

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_dry_run_reports_loop_coordinates(self, test_client, dag_maker, session):
        @task_group
        def body():
            EmptyOperator(task_id="work")

        with dag_maker("dry_run_loop", serialized=True):
            loop = create_loop(body, max_iterations=3)
        run = dag_maker.create_dagrun(run_id="dry_run_loop_run")
        region = session.scalar(select(DynamicRegion).where(DynamicRegion.node_id == loop.group_id))
        later = TaskInstance(
            task=dag_maker.dag.get_task("body.work"),
            run_id=run.run_id,
            dag_version_id=run.created_dag_version_id,
            region_id=region.id,
            region_index=2,
        )
        later.state = State.SUCCESS
        session.add(later)
        session.commit()

        response = test_client.post(
            f"/dags/{run.dag_id}/dagRuns/{run.run_id}/clear", json={"dry_run": True, "only_failed": False}
        )

        assert response.status_code == 200, response.text
        work = [row for row in response.json()["task_instances"] if row["task_id"] == "body.work"]
        assert {row["region_index"] for row in work} == {1, 2}
        assert {row["map_index"] for row in work} == {-1}
        assert all(
            row["loop_iteration"] == {"loop_id": loop.group_id, "iteration": row["region_index"]}
            for row in work
        )

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_dry_run_response_has_full_task_instance_fields(self, test_client):
        """Regression test: dry-run response must include all TaskInstanceResponse fields.

        Previously, dag.clear(dry_run=True) returned raw ORM objects without eager-loaded
        relationships, so Pydantic could not populate fields like dag_display_name (requires
        dag_run.dag_model) and the serialization silently failed, causing the UI modal to
        show an empty task list.
        """
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": True, "only_failed": False, "only_new": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        assert len(body["task_instances"]) == 2

        for ti in body["task_instances"]:
            # Fields that require dag_run → dag_model join (previously missing)
            assert ti["dag_display_name"] == DAG1_DISPLAY_NAME
            # run_id is serialised under the alias dag_run_id
            assert ti["dag_run_id"] == DAG1_RUN1_ID
            assert ti["dag_id"] == DAG1_ID
            assert ti["task_id"] is not None
            assert ti["state"] is not None
            # rendered_fields must be present (defaults to {})
            assert "rendered_fields" in ti

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_dry_run_only_failed_returns_only_failed_tasks_with_full_fields(self, test_client):
        """Regression test: only_failed=True dry-run must return only failed TIs with full fields.

        Verifies that:
        1. Only FAILED / UPSTREAM_FAILED task instances are included (not SUCCESS).
        2. All TaskInstanceResponse fields (dag_display_name, dag_run_id, rendered_fields)
           are fully populated — the same eager-loading requirement as the general dry-run path.
        """
        # DAG1_RUN2_ID has task_1=SUCCESS, task_2=FAILED — only task_2 should be returned.
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN2_ID}/clear",
            json={"dry_run": True, "only_failed": True, "only_new": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1

        (ti,) = body["task_instances"]
        assert ti["state"] == "failed"
        assert ti["dag_display_name"] == DAG1_DISPLAY_NAME
        assert ti["dag_run_id"] == DAG1_RUN2_ID
        assert ti["dag_id"] == DAG1_ID
        assert "rendered_fields" in ti

    def test_clear_dag_run_not_found(self, test_client):
        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns/invalid/clear", json={"dry_run": False})
        assert response.status_code == 404
        body = response.json()
        assert body["detail"] == "The DagRun with dag_id: `test_dag1` and run_id: `invalid` was not found"

    def test_clear_dag_run_unprocessable_entity(self, test_client):
        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear")
        assert response.status_code == 422
        body = response.json()
        assert body["detail"][0]["msg"] == "Field required"
        assert body["detail"][0]["loc"][0] == "body"

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_only_new_dry_run(self, test_client, session):
        """Test that only_new dry_run returns 0 new tasks when all tasks already have TIs.

        The new implementation uses TI-existence checks rather than DAG version comparison.
        DAG1_RUN1_ID already has TIs for every task in the latest DAG version, so there are
        no new tasks to queue and dag.clear() is not called for the dry-run path.
        """
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": True, "only_new": True},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["task_instances"] == []
        assert body["total_entries"] == 0
        logs = session.scalar(
            select(func.count())
            .select_from(Log)
            .where(Log.dag_id == DAG1_ID, Log.run_id == DAG1_RUN1_ID, Log.event == "clear_dag_run")
        )
        assert logs == 0

    @mock.patch("airflow.serialization.definitions.dag.SerializedDAG.clear")
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_dag_run_only_new_non_dry_run(self, mock_clear, test_client, session):
        """Test that only_new non-dry_run clears and returns a DAGRunResponse."""
        mock_clear.return_value = 2
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": False, "only_new": True},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_id"] == DAG1_ID
        assert body["dag_run_id"] == DAG1_RUN1_ID
        mock_clear.assert_called_once_with(
            run_id=DAG1_RUN1_ID,
            task_ids=None,
            only_new=True,
            only_failed=False,
            run_on_latest_version=False,
            keep_task_state=False,
            session=mock.ANY,
        )
        _check_last_log(
            session,
            dag_id=DAG1_ID,
            event="clear_dag_run",
            logical_date=None,
        )

    def test_clear_dag_run_only_new_and_only_failed_mutually_exclusive(self, test_client):
        """Test that only_new and only_failed cannot both be True."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
            json={"dry_run": True, "only_new": True, "only_failed": True},
        )
        assert response.status_code == 422

    def test_single_run_clear_response_masks_password_conf(self, test_client, dag_maker, session):
        with dag_maker(
            "test_dag_password_clear",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        dag_run = dag_maker.create_dagrun(
            run_id="run_clear_secret",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        dag_run.conf = {"one_time_code": "super-secret-value"}
        session.merge(dag_run)
        session.commit()

        # dry_run=False so the response comes from perform_clear_dag_run(), not the dry-run
        # ClearTaskInstanceCollectionResponse branch.
        response = test_client.post(
            "/dags/test_dag_password_clear/dagRuns/run_clear_secret/clear",
            json={"dry_run": False},
        )
        assert response.status_code == 200
        assert response.json()["conf"]["one_time_code"] == "***"


class TestBulkClearDagRuns:
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @mock.patch(
        "airflow.api_fastapi.core_api.routes.public.dag_run.attach_dag_versions_to_runs",
        autospec=True,
        wraps=attach_dag_versions_to_runs,
    )
    def test_clear_dag_runs_includes_archived_attempt_versions(self, mock_attach, dag_maker, session):
        run_id_a, old_a, new_a = _create_bundled_run_with_history(
            "test_bulk_clear_prefetch_history_a", dag_maker, session
        )
        run_id_b, old_b, new_b = _create_bundled_run_with_history(
            "test_bulk_clear_prefetch_history_b", dag_maker, session
        )

        session.expire_all()
        result = clear_dag_runs(
            dag_id="~",
            body=BulkDAGRunClearBody(
                dry_run=False,
                dag_runs=[
                    BulkDAGRunBody(dag_id="test_bulk_clear_prefetch_history_a", dag_run_id=run_id_a),
                    BulkDAGRunBody(dag_id="test_bulk_clear_prefetch_history_b", dag_run_id=run_id_b),
                ],
            ),
            dag_bag=_dag_bag_from_serialized(session),
            session=session,
            user=SimpleAuthManagerUser(username="test", role="admin"),
        )
        assert result.total_entries == 2
        versions_by_key = {
            ("test_bulk_clear_prefetch_history_a", run_id_a): (old_a, new_a),
            ("test_bulk_clear_prefetch_history_b", run_id_b): (old_b, new_b),
        }
        for resp in result.dag_runs:
            old_dag_version, new_dag_version = versions_by_key[(resp.dag_id, resp.dag_run_id)]
            assert {dv.id for dv in resp.dag_versions} == {old_dag_version.id, new_dag_version.id}
        mock_attach.assert_called_once()
        assert len(mock_attach.call_args.args[0]) == 2

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_specific_dag(self, test_client, session):
        """Specific dag_id in URL, dag_run_id in body — clears both runs and queues them."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={
                "dry_run": False,
                "dag_runs": [{"dag_run_id": DAG1_RUN1_ID}, {"dag_run_id": DAG1_RUN2_ID}],
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        returned_run_ids = sorted(run["dag_run_id"] for run in body["dag_runs"])
        assert returned_run_ids == sorted([DAG1_RUN1_ID, DAG1_RUN2_ID])
        for run in body["dag_runs"]:
            assert run["state"] == "queued"
            assert run["dag_id"] == DAG1_ID

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_wildcard_across_dags(self, test_client, session):
        """``~`` URL with per-entity dag_id — clears runs across Dags in one call."""
        response = test_client.post(
            "/dags/~/clearDagRuns",
            json={
                "dry_run": False,
                "dag_runs": [
                    {"dag_id": DAG1_ID, "dag_run_id": DAG1_RUN1_ID},
                    {"dag_id": DAG2_ID, "dag_run_id": DAG2_RUN1_ID},
                ],
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 2
        pairs = sorted((run["dag_id"], run["dag_run_id"]) for run in body["dag_runs"])
        assert pairs == sorted([(DAG1_ID, DAG1_RUN1_ID), (DAG2_ID, DAG2_RUN1_ID)])
        for run in body["dag_runs"]:
            assert run["state"] == "queued"

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_dry_run_collects_affected_tis_across_runs(self, test_client, session):
        """Dry-run returns the union of affected TIs across the listed runs without mutating state."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={
                "dry_run": True,
                "dag_runs": [{"dag_run_id": DAG1_RUN1_ID}, {"dag_run_id": DAG1_RUN2_ID}],
            },
        )
        assert response.status_code == 200
        body = response.json()
        # Both DAG1 runs have two task instances each.
        assert body["total_entries"] == 4
        run_ids_in_response = {ti["dag_run_id"] for ti in body["task_instances"]}
        assert run_ids_in_response == {DAG1_RUN1_ID, DAG1_RUN2_ID}
        # No state changes — dry_run never writes.
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN1_ID)
        )
        assert dag_run.state == DAG1_RUN1_STATE

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_dry_run_only_failed_filters(self, test_client):
        """``only_failed=True`` shrinks the dry-run preview to failed TIs only."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={
                "dry_run": True,
                "only_failed": True,
                "dag_runs": [{"dag_run_id": DAG1_RUN2_ID}],
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert all(ti["state"] == "failed" for ti in body["task_instances"])
        assert body["total_entries"] == 1

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_applies_note_to_each_run(self, test_client, session):
        """``note`` in the body is applied to every cleared run in the same transaction."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={
                "dry_run": False,
                "note": "bulk cleared by test",
                "dag_runs": [{"dag_run_id": DAG1_RUN1_ID}, {"dag_run_id": DAG1_RUN2_ID}],
            },
        )
        assert response.status_code == 200
        for run_id in (DAG1_RUN1_ID, DAG1_RUN2_ID):
            dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == run_id))
            assert dag_run.note == "bulk cleared by test"

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_wildcard_rejects_missing_dag_id(self, test_client):
        """``~`` URL requires every entry to carry a concrete dag_id; 400 otherwise."""
        response = test_client.post(
            "/dags/~/clearDagRuns",
            json={
                "dry_run": False,
                "dag_runs": [{"dag_run_id": DAG1_RUN1_ID}],
            },
        )
        assert response.status_code == 400
        assert DAG1_RUN1_ID in response.json()["detail"]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_specific_url_rejects_mismatched_dag_id(self, test_client):
        """When the URL has a specific dag_id, mismatched per-entity dag_id is rejected."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={
                "dry_run": False,
                "dag_runs": [{"dag_id": DAG2_ID, "dag_run_id": DAG2_RUN1_ID}],
            },
        )
        assert response.status_code == 400

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_missing_run_returns_404(self, test_client):
        response = test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={
                "dry_run": False,
                "dag_runs": [{"dag_run_id": "does_not_exist"}],
            },
        )
        assert response.status_code == 404

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_rejects_only_new_with_only_failed(self, test_client):
        """``only_new`` and ``only_failed`` are mutually exclusive at the body validator level."""
        response = test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={
                "dry_run": True,
                "only_new": True,
                "only_failed": True,
                "dag_runs": [{"dag_run_id": DAG1_RUN1_ID}],
            },
        )
        assert response.status_code == 422

    def test_bulk_clear_unauthenticated_returns_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={"dry_run": False, "dag_runs": [{"dag_run_id": DAG1_RUN1_ID}]},
        )
        assert response.status_code == 401

    def test_bulk_clear_unauthorized_returns_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post(
            f"/dags/{DAG1_ID}/clearDagRuns",
            json={"dry_run": False, "dag_runs": [{"dag_run_id": DAG1_RUN1_ID}]},
        )
        assert response.status_code == 403

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_clear_rejects_unauthorized_dag_ids_from_request_body(self, test_client, session):
        """A 403 at the route level if any entry references a Dag the user can't access; nothing is cleared."""
        restricted_bundle_name = "restricted-bundle-clear"
        restricted_team_name = "restricted-team-clear"
        restricted_bundle = DagBundleModel(name=restricted_bundle_name)
        restricted_team = Team(name=restricted_team_name)
        restricted_bundle.teams.append(restricted_team)
        session.add_all([restricted_bundle, restricted_team])
        session.flush()
        # Restrict DAG2 by attaching it to a team-scoped bundle the limited user has no access to.
        session.execute(
            update(DagModel).where(DagModel.dag_id == DAG2_ID).values(bundle_name=restricted_bundle_name)
        )
        session.commit()

        states_before = {
            run_id: session.scalar(select(DagRun.state).where(DagRun.run_id == run_id))
            for run_id in (DAG1_RUN1_ID, DAG2_RUN1_ID)
        }

        auth_manager = test_client.app.state.auth_manager
        token = auth_manager._get_token_signer().generate(
            auth_manager.serialize_user(
                SimpleAuthManagerUser(username="limited-user", role="user", teams=[]),
            )
        )
        response = test_client.post(
            "/dags/~/clearDagRuns",
            json={
                "dry_run": False,
                "dag_runs": [
                    {"dag_id": DAG1_ID, "dag_run_id": DAG1_RUN1_ID},
                    {"dag_id": DAG2_ID, "dag_run_id": DAG2_RUN1_ID},
                ],
            },
            headers={"Authorization": f"Bearer {token}"},
        )

        assert response.status_code == 403
        # The batched auth check rejects the whole request, so the authorized Dag's run is not cleared either.
        session.expire_all()
        for run_id, state_before in states_before.items():
            assert session.scalar(select(DagRun.state).where(DagRun.run_id == run_id)) == state_before


class TestClearDagRunOnlyNew:
    """Integration tests for only_new=True using a real two-version DAG.

    These tests use real serialised DAG versions to confirm that:
      - the dry-run preview lists the correct new task IDs (TI-existence check), and
      - the actual action creates the new TI in the task_instance table.
    """

    @pytest.fixture
    def dag_two_versions(self, dag_maker, configure_git_connection_for_dag_bundle, session):
        """
        Two-version DAG with one run on v1.

        v1: task_a only
        v2: task_a + task_b   (task_b is the "new" task)

        The v1 run has a TI for task_a only; task_b has no TI yet.
        """
        dag_id = "dag_only_new_test"

        # --- v1 ---
        with dag_maker(dag_id, session=session, serialized=True):
            EmptyOperator(task_id="task_a")
        run = dag_maker.create_dagrun(
            run_id="run_v1",
            logical_date=datetime(2024, 3, 1, tzinfo=timezone.utc),
            state=DagRunState.SUCCESS,
            session=session,
        )
        session.flush()
        ti_a = run.get_task_instance(task_id="task_a", session=session)
        ti_a.state = State.SUCCESS
        session.merge(ti_a)

        # --- v2: task_b added ---
        with dag_maker(dag_id, session=session, serialized=True):
            EmptyOperator(task_id="task_a")
            EmptyOperator(task_id="task_b")
        session.commit()

        return {"dag_id": dag_id, "run_id": "run_v1"}

    def test_only_new_dry_run_identifies_new_task(self, test_client, dag_two_versions):
        """Dry-run with only_new=True must identify tasks added in the latest version."""
        dag_id = dag_two_versions["dag_id"]
        run_id = dag_two_versions["run_id"]

        response = test_client.post(
            f"/dags/{dag_id}/dagRuns/{run_id}/clear",
            json={"dry_run": True, "only_new": True},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert body["task_instances"][0]["task_id"] == "task_b"

    def test_only_new_creates_task_instance_in_db(self, test_client, session, dag_two_versions):
        """Non-dry-run with only_new=True must create a TI for task_b in the DB."""
        dag_id = dag_two_versions["dag_id"]
        run_id = dag_two_versions["run_id"]

        response = test_client.post(
            f"/dags/{dag_id}/dagRuns/{run_id}/clear",
            json={"dry_run": False, "only_new": True},
        )
        assert response.status_code == 200
        assert response.json()["dag_run_id"] == run_id

        session.expire_all()
        task_ids = {
            ti.task_id
            for ti in session.scalars(
                select(TaskInstance).where(
                    TaskInstance.dag_id == dag_id,
                    TaskInstance.run_id == run_id,
                )
            ).all()
        }
        assert "task_b" in task_ids, "task_b TI was not created after only_new clear"

    def test_only_new_skips_task_that_already_has_ti(self, test_client, dag_two_versions):
        """Tasks with an existing TI must NOT appear in the only_new preview, regardless of version.

        This verifies the TI-existence check: even though task_b was added in v2, once its TI
        exists in the run it must not be returned as "new". We create the TI by running the
        non-dry-run endpoint first, then confirm the dry-run preview shows 0 new tasks.
        """
        dag_id = dag_two_versions["dag_id"]
        run_id = dag_two_versions["run_id"]

        # Create task_b's TI by executing the actual only_new clear (non-dry-run)
        resp = test_client.post(
            f"/dags/{dag_id}/dagRuns/{run_id}/clear",
            json={"dry_run": False, "only_new": True},
        )
        assert resp.status_code == 200

        # Now the dry-run preview should show 0 new tasks — task_b already has a TI
        response = test_client.post(
            f"/dags/{dag_id}/dagRuns/{run_id}/clear",
            json={"dry_run": True, "only_new": True},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 0, (
            f"Expected 0 new tasks but got {body['total_entries']}: {body['task_instances']}"
        )


PARTITION_DAG_ID = "partition_test_dag"


class TestBulkClearDagRunsPartitionSelector:
    """
    Tests for the partition-selector extensions to clearDagRuns (Part A).

    These tests cover: partition_key selector, partition_date window, dry_run,
    mutual-exclusion validation, wildcard rejection, and authz bypass fix (B1).
    """

    @pytest.fixture
    def partition_dag(self, dag_maker, configure_git_connection_for_dag_bundle, session):
        """Dag with two runs carrying partition_key and partition_date."""
        with dag_maker(
            PARTITION_DAG_ID,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            serialized=True,
        ):
            task_1 = EmptyOperator(task_id="task_1")

        run_specs = [
            ("partition_run_a", "2026-01-01|us", datetime(2026, 1, 1, tzinfo=timezone.utc)),
            ("partition_run_b", "2026-01-02|us", datetime(2026, 1, 2, tzinfo=timezone.utc)),
            ("partition_run_c", "2026-01-03|us", datetime(2026, 1, 3, tzinfo=timezone.utc)),
        ]
        for run_id, partition_key, partition_date in run_specs:
            run = dag_maker.create_dagrun(
                run_id=run_id,
                state=DagRunState.SUCCESS,
                run_type=DagRunType.MANUAL,
                triggered_by=DagRunTriggeredByType.REST_API,
                logical_date=partition_date,
            )
            run.partition_key = partition_key
            run.partition_date = partition_date
            ti = run.get_task_instance(task_id="task_1")
            ti.task = task_1
            ti.state = State.SUCCESS
            session.merge(ti)

        dag_maker.sync_dagbag_to_db()
        session.flush()
        return {
            "dag_id": PARTITION_DAG_ID,
            "run_a_id": "partition_run_a",
            "run_b_id": "partition_run_b",
            "run_c_id": "partition_run_c",
        }

    def test_partition_key_selector_clears_matching_run(self, test_client, session, partition_dag):
        """partition_key selector resolves the matching run and clears it (state → queued)."""
        dag_id = partition_dag["dag_id"]
        response = test_client.post(
            f"/dags/{dag_id}/clearDagRuns",
            json={"dry_run": False, "partition_key": "2026-01-01|us"},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 1
        assert body["dag_runs"][0]["dag_run_id"] == partition_dag["run_a_id"]
        assert body["dag_runs"][0]["state"] == "queued"

        # run_b and run_c must be untouched
        session.expire_all()
        for run_id in (partition_dag["run_b_id"], partition_dag["run_c_id"]):
            state = session.scalar(select(DagRun.state).where(DagRun.run_id == run_id))
            assert state == DagRunState.SUCCESS

    def test_partition_date_window_inclusive_end(self, test_client, session, partition_dag):
        """
        Window [Jan 1, Jan 2] must include runs with partition_date on Jan 1 and Jan 2
        but exclude Jan 3 (cap-boundary pair: end==Jan 2 included, end+1==Jan 3 excluded).
        """
        dag_id = partition_dag["dag_id"]
        response = test_client.post(
            f"/dags/{dag_id}/clearDagRuns",
            json={
                "dry_run": False,
                "partition_date_start": "2026-01-01T00:00:00Z",
                "partition_date_end": "2026-01-02T00:00:00Z",
            },
        )
        assert response.status_code == 200
        body = response.json()
        cleared_run_ids = sorted(r["dag_run_id"] for r in body["dag_runs"])
        assert cleared_run_ids == sorted([partition_dag["run_a_id"], partition_dag["run_b_id"]])
        for run in body["dag_runs"]:
            assert run["state"] == "queued"

        # Jan 3 run must be untouched
        session.expire_all()
        state_c = session.scalar(select(DagRun.state).where(DagRun.run_id == partition_dag["run_c_id"]))
        assert state_c == DagRunState.SUCCESS

    def test_partition_date_end_boundary_excludes_next_day(self, test_client, session, partition_dag):
        """Upper bound is inclusive: run on end datetime is included, run after end is not."""
        dag_id = partition_dag["dag_id"]
        # Window: start=Jan 1, end=Jan 1T00:00Z → only run_a selected (run_b on Jan 2 excluded)
        response = test_client.post(
            f"/dags/{dag_id}/clearDagRuns",
            json={
                "dry_run": True,
                "partition_date_start": "2026-01-01T00:00:00Z",
                "partition_date_end": "2026-01-01T00:00:00Z",
            },
        )
        assert response.status_code == 200
        body = response.json()
        affected_run_ids = {ti["dag_run_id"] for ti in body["task_instances"]}
        assert affected_run_ids == {partition_dag["run_a_id"]}

    def test_partition_selector_dry_run_does_not_write(self, test_client, session, partition_dag):
        """dry_run=True returns affected TIs without modifying run state."""
        dag_id = partition_dag["dag_id"]
        response = test_client.post(
            f"/dags/{dag_id}/clearDagRuns",
            json={"dry_run": True, "partition_key": "2026-01-01|us"},
        )
        assert response.status_code == 200
        body = response.json()
        # dry_run returns ClearTaskInstanceCollectionResponse
        assert "task_instances" in body
        assert len(body["task_instances"]) > 0, "dry_run must return at least one affected TI"
        session.expire_all()
        state = session.scalar(select(DagRun.state).where(DagRun.run_id == partition_dag["run_a_id"]))
        assert state == DagRunState.SUCCESS

    @pytest.mark.parametrize(
        "build_body",
        [
            pytest.param(
                lambda d: {
                    "dry_run": True,
                    "dag_runs": [{"dag_run_id": d["run_a_id"]}],
                    "partition_key": "2026-01-01|us",
                },
                id="dag_runs_and_partition_key",
            ),
            pytest.param(
                lambda d: {
                    "dry_run": True,
                    "partition_key": "2026-01-01|us",
                    "partition_date_start": "2026-01-01T00:00:00Z",
                },
                id="two_partition_selectors",
            ),
            pytest.param(
                lambda d: {"dry_run": True},
                id="no_selector",
            ),
            pytest.param(
                lambda d: {
                    "dry_run": True,
                    "partition_date_start": "2026-01-03T00:00:00Z",
                    "partition_date_end": "2026-01-01T00:00:00Z",
                },
                id="start_after_end",
            ),
            pytest.param(
                lambda d: {
                    "dry_run": True,
                    "partition_date_start": "2026-01-01T00:00:00",
                    "partition_date_end": "2026-01-03T00:00:00Z",
                },
                id="naive_start_aware_end",
            ),
        ],
    )
    def test_invalid_selector_combination_returns_422(self, test_client, partition_dag, build_body):
        """Invalid selector combinations must be rejected with 422."""
        response = test_client.post(
            f"/dags/{partition_dag['dag_id']}/clearDagRuns",
            json=build_body(partition_dag),
        )
        assert response.status_code == 422

    def test_wildcard_dag_id_with_partition_selector_returns_400(self, test_client, partition_dag):
        """'~' dag_id + partition selector must be rejected with 400 (timetable unknown)."""
        response = test_client.post(
            "/dags/~/clearDagRuns",
            json={"dry_run": True, "partition_key": "2026-01-01|us"},
        )
        assert response.status_code == 400

    def test_partition_selector_unauthenticated_returns_401(self, unauthenticated_test_client, partition_dag):
        """Unauthenticated request with partition selector must return 401."""
        response = unauthenticated_test_client.post(
            f"/dags/{partition_dag['dag_id']}/clearDagRuns",
            json={"dry_run": True, "partition_key": "2026-01-01|us"},
        )
        assert response.status_code == 401

    def test_partition_selector_unauthorized_returns_403(self, unauthorized_test_client, partition_dag):
        """Unauthorized user with partition selector must return 403 (authz bypass fix B1)."""
        response = unauthorized_test_client.post(
            f"/dags/{partition_dag['dag_id']}/clearDagRuns",
            json={"dry_run": True, "partition_key": "2026-01-01|us"},
        )
        assert response.status_code == 403

    def test_partition_key_no_match_returns_200_empty(self, test_client, session, partition_dag):
        """A partition_key matching no run returns 200 with an empty result, not 404."""
        dag_id = partition_dag["dag_id"]
        response = test_client.post(
            f"/dags/{dag_id}/clearDagRuns",
            json={"dry_run": False, "partition_key": "9999-12-31|none"},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["total_entries"] == 0
        assert body["dag_runs"] == []

        # All runs must be untouched.
        session.expire_all()
        for run_id in (partition_dag["run_a_id"], partition_dag["run_b_id"], partition_dag["run_c_id"]):
            state = session.scalar(select(DagRun.state).where(DagRun.run_id == run_id))
            assert state == DagRunState.SUCCESS

    @pytest.mark.parametrize(
        ("window", "expected_run_keys"),
        [
            pytest.param(
                {"partition_date_start": "2026-01-02T00:00:00Z"},
                ("run_b_id", "run_c_id"),
                id="start-only-includes-from-start-onward",
            ),
            pytest.param(
                {"partition_date_end": "2026-01-02T00:00:00Z"},
                ("run_a_id", "run_b_id"),
                id="end-only-includes-up-to-and-including-end",
            ),
        ],
    )
    def test_partition_date_single_bound_window(
        self, test_client, session, partition_dag, window, expected_run_keys
    ):
        """A window with only one bound is open-ended on the missing side."""
        dag_id = partition_dag["dag_id"]
        response = test_client.post(
            f"/dags/{dag_id}/clearDagRuns",
            json={"dry_run": False, **window},
        )
        assert response.status_code == 200
        body = response.json()
        cleared_run_ids = sorted(r["dag_run_id"] for r in body["dag_runs"])
        assert cleared_run_ids == sorted(partition_dag[k] for k in expected_run_keys)


class TestClearPartitions:
    """
    Tests for the new clearPartitions endpoint (Part B/C).

    Covers: run_id selector, partition_key selector, partition_date window,
    clear_task_instances, dry_run, mutual-exclusion validation, and authz.
    """

    @pytest.fixture
    def partitioned_dag_with_runs(self, dag_maker, configure_git_connection_for_dag_bundle, session):
        """Dag with three runs carrying partition fields and task instances."""
        dag_id = "clear_partitions_test_dag"
        with dag_maker(
            dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            serialized=True,
        ):
            task_x = EmptyOperator(task_id="task_x")
            task_y = EmptyOperator(task_id="task_y")

        run_specs = [
            ("cp_run_a", "key-a", datetime(2026, 1, 1, tzinfo=timezone.utc)),
            ("cp_run_b", "key-b", datetime(2026, 1, 2, tzinfo=timezone.utc)),
            ("cp_run_c", "key-c", datetime(2026, 1, 3, tzinfo=timezone.utc)),
        ]
        runs = {}
        for run_id, partition_key, partition_date in run_specs:
            run = dag_maker.create_dagrun(
                run_id=run_id,
                state=DagRunState.SUCCESS,
                run_type=DagRunType.MANUAL,
                triggered_by=DagRunTriggeredByType.REST_API,
                logical_date=partition_date,
            )
            run.partition_key = partition_key
            run.partition_date = partition_date
            runs[run_id] = run

        # Only run_a carries task instances, for the clear_task_instances tests
        for op in (task_x, task_y):
            ti = runs["cp_run_a"].get_task_instance(task_id=op.task_id)
            ti.task = op
            ti.state = State.SUCCESS
            session.merge(ti)

        dag_maker.sync_dagbag_to_db()
        session.flush()
        return {
            "dag_id": dag_id,
            "run_a_id": "cp_run_a",
            "run_b_id": "cp_run_b",
            "run_c_id": "cp_run_c",
        }

    def test_run_id_selector_clears_partition_fields(self, test_client, session, partitioned_dag_with_runs):
        """run_id selector resets partition fields to None on the matching run."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"run_id": info["run_a_id"], "dry_run": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 1
        assert body["task_instances_cleared"] == 0
        assert body["dry_run"] is False

        session.expire_all()
        run = session.scalar(select(DagRun).where(DagRun.run_id == info["run_a_id"]))
        assert run.partition_key is None
        assert run.partition_date is None
        # Other runs untouched
        run_b = session.scalar(select(DagRun).where(DagRun.run_id == info["run_b_id"]))
        assert run_b.partition_key == "key-b"

    def test_partition_key_selector_clears_partition_fields(
        self, test_client, session, partitioned_dag_with_runs
    ):
        """partition_key selector resets partition fields to None on matching run."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"partition_key": "key-b", "dry_run": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 1
        assert body["dry_run"] is False

        session.expire_all()
        run_b = session.scalar(select(DagRun).where(DagRun.run_id == info["run_b_id"]))
        assert run_b.partition_key is None
        assert run_b.partition_date is None

    def test_partition_date_window_clears_fields_within_range(
        self, test_client, session, partitioned_dag_with_runs
    ):
        """partition_date window [Jan 1, Jan 2] clears run_a and run_b, leaves run_c."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={
                "partition_date_start": "2026-01-01T00:00:00Z",
                "partition_date_end": "2026-01-02T00:00:00Z",
                "dry_run": False,
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 2
        assert body["dry_run"] is False

        session.expire_all()
        for run_id in (info["run_a_id"], info["run_b_id"]):
            run = session.scalar(select(DagRun).where(DagRun.run_id == run_id))
            assert run.partition_key is None
            assert run.partition_date is None
        # run_c (Jan 3) must be untouched
        run_c = session.scalar(select(DagRun).where(DagRun.run_id == info["run_c_id"]))
        assert run_c.partition_key == "key-c"

    def test_dry_run_returns_counts_without_writing(self, test_client, session, partitioned_dag_with_runs):
        """dry_run=True reports the would-be count but does not modify the DB."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"partition_key": "key-a", "dry_run": True},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 1
        assert body["dry_run"] is True

        session.expire_all()
        run_a = session.scalar(select(DagRun).where(DagRun.run_id == info["run_a_id"]))
        assert run_a.partition_key == "key-a"  # unchanged

    def test_clear_task_instances_non_dry_run(self, test_client, session, partitioned_dag_with_runs):
        """clear_task_instances=True clears TIs and reports the count."""
        info = partitioned_dag_with_runs
        # run_a has 2 TIs (task_x and task_y)
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"run_id": info["run_a_id"], "clear_task_instances": True, "dry_run": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 1
        assert body["task_instances_cleared"] == 2
        assert body["dry_run"] is False

    def test_clear_task_instances_dry_run_counts_tis(self, test_client, session, partitioned_dag_with_runs):
        """dry_run + clear_task_instances reports TI count without writing."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"run_id": info["run_a_id"], "clear_task_instances": True, "dry_run": True},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["task_instances_cleared"] == 2
        assert body["dry_run"] is True

        session.expire_all()
        run_a = session.scalar(select(DagRun).where(DagRun.run_id == info["run_a_id"]))
        assert run_a.partition_key == "key-a"  # not cleared (dry_run)

    @pytest.mark.parametrize(
        "build_body",
        [
            pytest.param(
                lambda d: {"run_id": d["run_a_id"], "partition_key": "key-a", "dry_run": True},
                id="run_id_and_partition_key",
            ),
            pytest.param(
                lambda d: {"dry_run": True},
                id="no_selector",
            ),
            pytest.param(
                lambda d: {
                    "partition_date_start": "2026-01-03T00:00:00Z",
                    "partition_date_end": "2026-01-01T00:00:00Z",
                    "dry_run": True,
                },
                id="start_after_end",
            ),
            pytest.param(
                lambda d: {
                    "partition_date_start": "2026-01-01T00:00:00",
                    "partition_date_end": "2026-01-03T00:00:00Z",
                    "dry_run": True,
                },
                id="naive_start_aware_end",
            ),
        ],
    )
    def test_invalid_selector_combination_returns_422(
        self, test_client, partitioned_dag_with_runs, build_body
    ):
        """Invalid selector combinations must be rejected with 422."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json=build_body(info),
        )
        assert response.status_code == 422

    def test_unauthenticated_returns_401(self, unauthenticated_test_client, partitioned_dag_with_runs):
        """Unauthenticated request must return 401."""
        info = partitioned_dag_with_runs
        response = unauthenticated_test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"partition_key": "key-a", "dry_run": True},
        )
        assert response.status_code == 401

    def test_unauthorized_returns_403(self, unauthorized_test_client, partitioned_dag_with_runs):
        """Unauthorized user must return 403."""
        info = partitioned_dag_with_runs
        response = unauthorized_test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"partition_key": "key-a", "dry_run": True},
        )
        assert response.status_code == 403

    def test_partition_key_no_match_returns_200_zero_count(
        self, test_client, session, partitioned_dag_with_runs
    ):
        """A partition_key matching no run returns 200 with zero counts, not 404."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"partition_key": "nonexistent-key", "dry_run": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 0
        assert body["task_instances_cleared"] == 0

        # Existing runs keep their partition fields.
        session.expire_all()
        run_a = session.scalar(select(DagRun).where(DagRun.run_id == info["run_a_id"]))
        assert run_a.partition_key == "key-a"

    @pytest.mark.parametrize(
        ("window", "expected_run_keys"),
        [
            pytest.param(
                {"partition_date_start": "2026-01-02T00:00:00Z"},
                ("run_b_id", "run_c_id"),
                id="start-only-includes-from-start-onward",
            ),
            pytest.param(
                {"partition_date_end": "2026-01-02T00:00:00Z"},
                ("run_a_id", "run_b_id"),
                id="end-only-includes-up-to-and-including-end",
            ),
        ],
    )
    def test_partition_date_single_bound_window(
        self, test_client, session, partitioned_dag_with_runs, window, expected_run_keys
    ):
        """A window with only one bound is open-ended on the missing side."""
        info = partitioned_dag_with_runs
        response = test_client.post(
            f"/dags/{info['dag_id']}/clearPartitions",
            json={"dry_run": False, **window},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 2

        session.expire_all()
        cleared_ids = {info[k] for k in expected_run_keys}
        for run_id in (info["run_a_id"], info["run_b_id"], info["run_c_id"]):
            run = session.scalar(select(DagRun).where(DagRun.run_id == run_id))
            if run_id in cleared_ids:
                assert run.partition_key is None
                assert run.partition_date is None
            else:
                assert run.partition_key is not None

    def test_cross_dag_run_id_collision_does_not_clear_other_dag(
        self, test_client, session, dag_maker, configure_git_connection_for_dag_bundle
    ):
        """Clearing by run_id only affects the target Dag; a second Dag with the same run_id is untouched."""
        shared_run_id = "shared_run_id"

        # Build target Dag with the shared run_id.
        dag_id_target = "cp_cross_dag_target"
        with dag_maker(
            dag_id_target,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            serialized=True,
        ):
            task_a = EmptyOperator(task_id="task_a")

        run_target = dag_maker.create_dagrun(
            run_id=shared_run_id,
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.REST_API,
            logical_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        run_target.partition_key = "key-target"
        run_target.partition_date = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ti_target = run_target.get_task_instance(task_id=task_a.task_id)
        ti_target.task = task_a
        ti_target.state = State.SUCCESS
        session.merge(ti_target)

        # Build bystander Dag with the same run_id.
        dag_id_bystander = "cp_cross_dag_bystander"
        with dag_maker(
            dag_id_bystander,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            serialized=True,
        ):
            task_b = EmptyOperator(task_id="task_b")

        run_bystander = dag_maker.create_dagrun(
            run_id=shared_run_id,
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.REST_API,
            logical_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        run_bystander.partition_key = "key-bystander"
        run_bystander.partition_date = datetime(2026, 1, 1, tzinfo=timezone.utc)
        ti_bystander = run_bystander.get_task_instance(task_id=task_b.task_id)
        ti_bystander.task = task_b
        ti_bystander.state = State.SUCCESS
        session.merge(ti_bystander)

        dag_maker.sync_dagbag_to_db()
        session.flush()

        response = test_client.post(
            f"/dags/{dag_id_target}/clearPartitions",
            json={"run_id": shared_run_id, "clear_task_instances": True, "dry_run": False},
        )
        assert response.status_code == 200
        body = response.json()
        assert body["dag_runs_cleared"] == 1
        assert body["task_instances_cleared"] == 1

        # Target Dag's run and TI are cleared.
        session.expire_all()
        run_t = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag_id_target, DagRun.run_id == shared_run_id)
        )
        assert run_t.partition_key is None
        assert run_t.partition_date is None

        # Bystander Dag's run and TI are completely untouched.
        run_b = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag_id_bystander, DagRun.run_id == shared_run_id)
        )
        assert run_b.partition_key == "key-bystander"
        assert run_b.partition_date is not None

        ti_b_after = session.scalar(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag_id_bystander, TaskInstance.run_id == shared_run_id
            )
        )
        assert ti_b_after.state == State.SUCCESS

    def test_cross_dag_run_id_collision_dry_run_counts_only_target_dag(
        self, test_client, session, dag_maker, configure_git_connection_for_dag_bundle
    ):
        """dry_run=True TI count only includes the target Dag's TIs, not a bystander sharing the same run_id."""
        shared_run_id = "shared_dry_run_id"

        dag_id_target = "cp_cross_dag_dry_target"
        with dag_maker(
            dag_id_target,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            serialized=True,
        ):
            task_a = EmptyOperator(task_id="task_a")
            task_b = EmptyOperator(task_id="task_b")

        run_target = dag_maker.create_dagrun(
            run_id=shared_run_id,
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.REST_API,
            logical_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        run_target.partition_key = "key-target-dry"
        run_target.partition_date = datetime(2026, 1, 1, tzinfo=timezone.utc)
        for op in (task_a, task_b):
            ti = run_target.get_task_instance(task_id=op.task_id)
            ti.task = op
            ti.state = State.SUCCESS
            session.merge(ti)

        dag_id_bystander = "cp_cross_dag_dry_bystander"
        with dag_maker(
            dag_id_bystander,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
            serialized=True,
        ):
            task_c = EmptyOperator(task_id="task_c")
            task_d = EmptyOperator(task_id="task_d")
            task_e = EmptyOperator(task_id="task_e")

        run_bystander = dag_maker.create_dagrun(
            run_id=shared_run_id,
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.REST_API,
            logical_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
        )
        run_bystander.partition_key = "key-bystander-dry"
        run_bystander.partition_date = datetime(2026, 1, 1, tzinfo=timezone.utc)
        for op in (task_c, task_d, task_e):
            ti = run_bystander.get_task_instance(task_id=op.task_id)
            ti.task = op
            ti.state = State.SUCCESS
            session.merge(ti)

        dag_maker.sync_dagbag_to_db()
        session.flush()

        response = test_client.post(
            f"/dags/{dag_id_target}/clearPartitions",
            json={"run_id": shared_run_id, "clear_task_instances": True, "dry_run": True},
        )
        assert response.status_code == 200
        body = response.json()
        # Only the 2 TIs from the target Dag count; the 3 bystander TIs must not be included.
        assert body["task_instances_cleared"] == 2
        assert body["dry_run"] is True

        # Neither run is written to (dry_run=True).
        session.expire_all()
        run_t = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag_id_target, DagRun.run_id == shared_run_id)
        )
        assert run_t.partition_key == "key-target-dry"
        run_b = session.scalar(
            select(DagRun).where(DagRun.dag_id == dag_id_bystander, DagRun.run_id == shared_run_id)
        )
        assert run_b.partition_key == "key-bystander-dry"


class TestTriggerDagRun:
    def _dags_for_trigger_tests(self, session=None):
        inactive_dag = DagModel(
            dag_id="inactive",
            bundle_name="testing",
            fileloc="/tmp/dag_del_1.py",
            timetable_summary="2 2 * * *",
            is_stale=True,
            is_paused=True,
            owners="test_owner,another_test_owner",
            next_dagrun=datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
        )

        import_errors_dag = DagModel(
            dag_id="import_errors",
            bundle_name="testing",
            fileloc="/tmp/dag_del_2.py",
            timetable_summary="2 2 * * *",
            is_stale=False,
            owners="test_owner,another_test_owner",
            next_dagrun=datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
        )
        import_errors_dag.has_import_errors = True

        allowed_scheduled_dag = DagModel(
            dag_id="allowed_scheduled",
            bundle_name="testing",
            fileloc="/tmp/dag_del_3.py",
            timetable_summary="2 2 * * *",
            is_stale=False,
            owners="test_owner",
            next_dagrun=datetime(2021, 1, 1, 12, 0, 0, tzinfo=timezone.utc),
            allowed_run_types=["scheduled"],
        )

        session.add(inactive_dag)
        session.add(import_errors_dag)
        session.add(allowed_scheduled_dag)
        session.commit()

    @time_machine.travel(timezone.utcnow(), tick=False)
    @pytest.mark.parametrize(
        ("dag_run_id", "note", "data_interval_start", "data_interval_end", "note_data"),
        [
            ("dag_run_5", "test-note", None, None, {"user_id": "test", "content": "test-note"}),
            (
                "dag_run_6",
                "test-note",
                "2024-01-03T00:00:00+00:00",
                "2024-01-04T05:00:00+00:00",
                {"user_id": "test", "content": "test-note"},
            ),
            (None, None, None, None, None),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_respond_200(
        self, test_client, dag_run_id, note, data_interval_start, data_interval_end, note_data, session
    ):
        fixed_now = timezone.utcnow().isoformat()

        request_json = {"note": note, "logical_date": fixed_now}
        if dag_run_id is not None:
            request_json["dag_run_id"] = dag_run_id
        if data_interval_start is not None:
            request_json["data_interval_start"] = data_interval_start
        if data_interval_end is not None:
            request_json["data_interval_end"] = data_interval_end
        request_json["logical_date"] = fixed_now
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json=request_json,
        )
        assert response.status_code == 200

        if dag_run_id is None:
            expected_dag_run_id = f"manual__{fixed_now}"
        else:
            expected_dag_run_id = dag_run_id

        expected_data_interval_start = fixed_now.replace("+00:00", "Z")
        expected_data_interval_end = fixed_now.replace("+00:00", "Z")
        if data_interval_start is not None and data_interval_end is not None:
            expected_data_interval_start = data_interval_start.replace("+00:00", "Z")
            expected_data_interval_end = data_interval_end.replace("+00:00", "Z")
        expected_logical_date = fixed_now.replace("+00:00", "Z")

        run = session.scalars(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == expected_dag_run_id)
        ).one()

        expected_response_json = {
            "bundle_version": None,
            "conf": {},
            "dag_display_name": DAG1_DISPLAY_NAME,
            "dag_id": DAG1_ID,
            "dag_run_id": expected_dag_run_id,
            "dag_versions": get_dag_versions_dict(run.dag_versions),
            "end_date": None,
            "logical_date": expected_logical_date,
            "run_after": fixed_now.replace("+00:00", "Z"),
            "start_date": None,
            "duration": None,
            "run_type": "manual",
            "state": "queued",
            "data_interval_end": expected_data_interval_end,
            "data_interval_start": expected_data_interval_start,
            "queued_at": fixed_now.replace("+00:00", "Z"),
            "last_scheduling_decision": None,
            "note": note,
            "triggered_by": "rest_api",
            "triggering_user_name": "test",
            "partition_key": None,
            "partition_date": None,
            "team_name": None,
        }

        assert response.json() == expected_response_json

        _check_dag_run_note(session, expected_dag_run_id, note_data)

        _check_last_log(session, dag_id=DAG1_ID, event="trigger_dag_run", logical_date=None)

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={},
        )
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={},
        )
        assert response.status_code == 403

    @pytest.mark.parametrize(
        ("post_body", "expected_detail"),
        [
            (
                {"executiondate": "2020-11-10T08:25:56Z"},
                {
                    "detail": [
                        {
                            "input": "2020-11-10T08:25:56Z",
                            "loc": ["body", "executiondate"],
                            "msg": "Extra inputs are not permitted",
                            "type": "extra_forbidden",
                        }
                    ]
                },
            ),
            (
                {"data_interval_start": "2020-11-10T08:25:56"},
                {
                    "detail": [
                        {
                            "input": "2020-11-10T08:25:56",
                            "loc": ["body", "data_interval_start"],
                            "msg": "Input should have timezone info",
                            "type": "timezone_aware",
                        }
                    ]
                },
            ),
            (
                {"data_interval_end": "2020-11-10T08:25:56"},
                {
                    "detail": [
                        {
                            "input": "2020-11-10T08:25:56",
                            "loc": ["body", "data_interval_end"],
                            "msg": "Input should have timezone info",
                            "type": "timezone_aware",
                        }
                    ]
                },
            ),
            (
                {"dag_run_id": 20},
                {
                    "detail": [
                        {
                            "input": 20,
                            "loc": ["body", "dag_run_id"],
                            "msg": "Input should be a valid string",
                            "type": "string_type",
                        }
                    ]
                },
            ),
            (
                {"note": 20},
                {
                    "detail": [
                        {
                            "input": 20,
                            "loc": ["body", "note"],
                            "msg": "Input should be a valid string",
                            "type": "string_type",
                        }
                    ]
                },
            ),
            (
                {"conf": 20},
                {
                    "detail": [
                        {
                            "input": 20,
                            "loc": ["body", "conf"],
                            "msg": "Input should be a valid dictionary",
                            "type": "dict_type",
                        }
                    ]
                },
            ),
            (
                [],
                {
                    "detail": [
                        {
                            "type": "model_attributes_type",
                            "loc": ["body"],
                            "msg": "Input should be a valid dictionary or object to extract fields from",
                            "input": [],
                        }
                    ]
                },
            ),
        ],
    )
    def test_invalid_data(self, test_client, post_body, expected_detail):
        if isinstance(post_body, dict):
            now = timezone.utcnow().isoformat()
            post_body["logical_date"] = now
        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns", json=post_body)
        assert response.status_code == 422
        assert response.json() == expected_detail

    @pytest.mark.parametrize(
        ("key", "conf"),
        [
            ("__classname__", {"__classname__": "builtins.dict", "__version__": 0, "__data__": {}}),
            ("__type", {"nested": {"__type": "datetime", "__var": 0.0}}),
        ],
    )
    def test_trigger_dag_run_rejects_reserved_conf_keys(self, test_client, session, key, conf):
        count_runs = select(func.count()).select_from(DagRun).where(DagRun.dag_id == DAG1_ID)
        runs_before = session.scalar(count_runs)
        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns", json={"conf": conf, "logical_date": None})
        assert response.status_code == 422
        detail = str(response.json()["detail"])
        assert "reserved serialization keys" in detail
        assert key in detail
        assert session.scalar(count_runs) == runs_before

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_trigger_dag_run_keeps_json_string_conf_value(self, test_client):
        conf = {"nested": json.dumps({"__type": "datetime", "__var": 0.0})}
        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns", json={"conf": conf, "logical_date": None})
        assert response.status_code == 200
        assert response.json()["conf"] == conf

    def test_post_dag_runs_with_empty_payload(self, test_client):
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns", data={}, headers={"Content-Type": "application/json"}
        )
        assert response.status_code == 422
        body = response.json()
        assert body["detail"] == [
            {
                "input": None,
                "loc": ["body"],
                "msg": "Field required",
                "type": "missing",
            },
        ]

    @mock.patch("airflow.serialization.definitions.dag.SerializedDAG.create_dagrun")
    def test_dagrun_creation_param_validation_error_returns_400(self, mock_create_dagrun, test_client):
        now = timezone.utcnow().isoformat()
        error_message = "Invalid input for param x"
        mock_create_dagrun.side_effect = ParamValidationError(error_message)

        response = test_client.post(f"/dags/{DAG1_ID}/dagRuns", json={"logical_date": now})
        assert response.status_code == 400
        assert response.json() == {"detail": error_message}

    @mock.patch("airflow.serialization.definitions.dag.SerializedDAG.create_dagrun")
    def test_dagrun_creation_non_validation_error_propagates(self, mock_create_dagrun, test_client):
        """
        Non-ParamValidationError exceptions from create_dagrun() must not be swallowed.

        TestClient's default raise_server_exceptions=True surfaces server-side
        exceptions to the caller; in production these would become a 500. The
        regression we are guarding against is the old behavior where any
        ValueError got silently converted to 400.
        """
        now = timezone.utcnow().isoformat()
        mock_create_dagrun.side_effect = RuntimeError("boom")

        with pytest.raises(RuntimeError, match="boom"):
            test_client.post(f"/dags/{DAG1_ID}/dagRuns", json={"logical_date": now})

    def test_should_respond_404_if_a_dag_is_inactive(self, test_client, session, testing_dag_bundle):
        now = timezone.utcnow().isoformat()
        self._dags_for_trigger_tests(session)
        response = test_client.post("/dags/inactive/dagRuns", json={"logical_date": now})
        assert response.status_code == 404
        assert response.json()["detail"] == "Dag with dag_id: 'inactive' not found"

    def test_should_respond_400_if_a_dag_has_import_errors(self, test_client, session, testing_dag_bundle):
        now = timezone.utcnow().isoformat()
        self._dags_for_trigger_tests(session)
        response = test_client.post("/dags/import_errors/dagRuns", json={"logical_date": now})
        assert response.status_code == 400
        assert (
            response.json()["detail"]
            == "Dag with dag_id: 'import_errors' has import errors and cannot be triggered"
        )

    def test_should_respond_400_if_manual_runs_denied(self, test_client, session, dag_maker):
        now = timezone.utcnow().isoformat()
        dag_id = "allowed_scheduled"
        with dag_maker(
            dag_id=dag_id,
            schedule="@daily",
            allowed_run_types=[DagRunType.SCHEDULED],
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")
        session.commit()

        response = test_client.post(f"/dags/{dag_id}/dagRuns", json={"logical_date": now})
        assert response.status_code == 400
        assert response.json()["detail"] == f"Dag with dag_id: '{dag_id}' does not allow manual runs"

    @time_machine.travel(timezone.utcnow(), tick=False)
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_response_409_for_duplicate_logical_date(self, test_client):
        RUN_ID_1 = "random_1"
        RUN_ID_2 = "random_2"
        now = from_datetime_to_zulu(timezone.utcnow())
        note = "duplicate logical date test"
        response_1 = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={"dag_run_id": RUN_ID_1, "note": note, "logical_date": now},
        )
        response_2 = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={"dag_run_id": RUN_ID_2, "note": note, "logical_date": now},
        )

        assert response_1.status_code == 200
        assert response_1.json() == {
            "bundle_version": None,
            "dag_display_name": DAG1_DISPLAY_NAME,
            "dag_run_id": RUN_ID_1,
            "dag_id": DAG1_ID,
            "dag_versions": mock.ANY,
            "logical_date": now,
            "queued_at": now,
            "start_date": None,
            "end_date": None,
            "duration": None,
            "run_after": now,
            "data_interval_start": now,
            "data_interval_end": now,
            "last_scheduling_decision": None,
            "run_type": "manual",
            "state": "queued",
            "triggered_by": "rest_api",
            "triggering_user_name": "test",
            "conf": {},
            "note": note,
            "partition_key": None,
            "partition_date": None,
            "team_name": None,
        }

        assert response_2.status_code == 409

    @pytest.mark.parametrize(
        ("data_interval_start", "data_interval_end"),
        [
            (
                LOGICAL_DATE1.isoformat(),
                None,
            ),
            (
                None,
                LOGICAL_DATE1.isoformat(),
            ),
        ],
    )
    def test_should_response_422_for_missing_start_date_or_end_date(
        self, test_client, data_interval_start, data_interval_end
    ):
        now = timezone.utcnow().isoformat()
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={
                "data_interval_start": data_interval_start,
                "data_interval_end": data_interval_end,
                "logical_date": now,
            },
        )
        assert response.status_code == 422
        assert (
            response.json()["detail"][0]["msg"]
            == "Value error, Either both data_interval_start and data_interval_end must be provided or both must be None"
        )

    def test_raises_validation_error_for_invalid_params(self, test_client):
        now = timezone.utcnow().isoformat()
        response = test_client.post(
            f"/dags/{DAG2_ID}/dagRuns",
            json={"conf": {"validated_number": 5000}, "logical_date": now},
        )
        assert response.status_code == 400
        assert "Invalid input for param validated_number" in response.json()["detail"]

    def test_response_404(self, test_client):
        now = timezone.utcnow().isoformat()
        response = test_client.post("/dags/randoms/dagRuns", json={"logical_date": now})
        assert response.status_code == 404
        assert response.json()["detail"] == "Dag with dag_id: 'randoms' not found"

    def test_response_409(self, test_client):
        now = timezone.utcnow().isoformat()
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns", json={"dag_run_id": DAG1_RUN1_ID, "logical_date": now}
        )
        assert response.status_code == 409
        response_json = response.json()
        assert "detail" in response_json
        assert list(response_json["detail"].keys()) == ["reason", "statement", "orig_error", "message"]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize(
        ("drain_dag", "expected_state"),
        [
            pytest.param(True, DagSchedulingState.DRAINING, id="drain"),
            pytest.param(False, DagSchedulingState.PAUSED, id="leave-paused"),
        ],
    )
    def test_trigger_paused_dag_with_drain_dag(self, test_client, session, drain_dag, expected_state):
        session.execute(update(DagModel).where(DagModel.dag_id == DAG1_ID).values(is_paused=True))
        session.commit()

        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns", json={"logical_date": None, "drain_dag": drain_dag}
        )

        assert response.status_code == 200
        assert response.json()["state"] == "queued"
        session.expire_all()
        assert session.get(DagModel, DAG1_ID).scheduling_state == expected_state

    def test_trigger_rejects_null_drain_dag(self, test_client):
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns", json={"logical_date": None, "drain_dag": None}
        )

        assert response.status_code == 422

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    @pytest.mark.parametrize(
        ("drain_dag", "expected_status"),
        [pytest.param(True, 403, id="drain"), pytest.param(False, 200, id="no-drain")],
    )
    def test_drain_dag_requires_dag_edit_access(
        self, test_client, session, deny_dag_edit_access, drain_dag, expected_status
    ):
        session.execute(update(DagModel).where(DagModel.dag_id == DAG1_ID).values(is_paused=True))
        session.commit()
        count_dag_runs = select(func.count()).select_from(DagRun).where(DagRun.dag_id == DAG1_ID)
        dag_runs_before = session.scalar(count_dag_runs)

        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns", json={"logical_date": None, "drain_dag": drain_dag}
        )

        assert response.status_code == expected_status
        session.expire_all()
        assert session.get(DagModel, DAG1_ID).scheduling_state == DagSchedulingState.PAUSED
        if drain_dag:
            assert response.json()["detail"] == f"Draining requires permission to edit Dag: {DAG1_ID}"
            assert session.scalar(count_dag_runs) == dag_runs_before
            assert (
                mock.call(mock.ANY, method="PUT", details=DagDetails(id=DAG1_ID), user=mock.ANY)
                in deny_dag_edit_access.call_args_list
            )

    def test_trigger_with_drain_dag_leaves_dag_paused_when_run_is_rejected(self, test_client, session):
        session.execute(update(DagModel).where(DagModel.dag_id == DAG1_ID).values(is_paused=True))
        session.commit()

        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={
                "dag_run_id": DAG1_RUN1_ID,
                "logical_date": timezone.utcnow().isoformat(),
                "drain_dag": True,
            },
        )

        assert response.status_code == 409
        session.expire_all()
        assert session.get(DagModel, DAG1_ID).scheduling_state == DagSchedulingState.PAUSED

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_respond_200_with_null_logical_date(self, test_client):
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={"logical_date": None},
        )
        assert response.status_code == 200
        assert response.json() == {
            "bundle_version": None,
            "dag_display_name": DAG1_DISPLAY_NAME,
            "dag_run_id": mock.ANY,
            "dag_id": DAG1_ID,
            "dag_versions": mock.ANY,
            "logical_date": None,
            "queued_at": mock.ANY,
            "run_after": mock.ANY,
            "start_date": None,
            "end_date": None,
            "duration": None,
            "data_interval_start": mock.ANY,
            "data_interval_end": mock.ANY,
            "last_scheduling_decision": None,
            "run_type": "manual",
            "state": "queued",
            "triggered_by": "rest_api",
            "triggering_user_name": "test",
            "conf": {},
            "note": None,
            "partition_key": None,
            "partition_date": None,
            "team_name": None,
        }

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_generate_unique_run_id_for_scheduled_dag(self, dag_maker, test_client, session):
        "Ensure manual triggers on scheduled DAGs don't conflict on run_id"
        scheduled_dag_id = "test_scheduled_dag"
        with dag_maker(
            dag_id=scheduled_dag_id,
            schedule="@daily",
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="test_task")

        session.commit()

        response_1 = test_client.post(
            f"/dags/{scheduled_dag_id}/dagRuns",
            json={
                "logical_date": "2025-12-11T16:00:00+00:00",
                "run_after": "2025-12-11T16:00:00+00:00",
            },
        )
        assert response_1.status_code == 200

        response_2 = test_client.post(
            f"/dags/{scheduled_dag_id}/dagRuns",
            json={
                "logical_date": "2025-12-11T16:01:00+00:00",
                "run_after": "2025-12-11T16:01:00+00:00",
            },
        )
        assert response_2.status_code == 200

        assert response_1.json()["dag_run_id"] != response_2.json()["dag_run_id"]

    @mock.patch(
        "airflow.api_fastapi.auth.managers.simple.user.SimpleAuthManagerUser.get_display_name",
        return_value="Jane Doe",
    )
    def test_trigger_records_triggering_user_display_name(
        self, mock_display_name, dag_maker, test_client, session
    ):
        dag_id = "test_trigger_display_name"
        with dag_maker(dag_id=dag_id, schedule=None, session=session, serialized=True):
            EmptyOperator(task_id="task")
        session.commit()
        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={"logical_date": "2024-01-01T00:00:00Z"},
        )
        assert response.status_code == 200
        run = session.scalars(select(DagRun).where(DagRun.run_id == response.json()["dag_run_id"])).one()
        assert run.triggering_user_name == "Jane Doe"

    @time_machine.travel("2025-10-02 12:00:00", tick=False)
    @pytest.mark.usefixtures("custom_timetable_plugin")
    def test_custom_timetable_generate_run_id_for_manual_trigger(self, dag_maker, test_client, session):
        """Test that custom timetable's generate_run_id is used for manual triggers (issue #55908)."""
        custom_dag_id = "test_custom_timetable_dag"
        with dag_maker(
            dag_id=custom_dag_id,
            schedule=CustomTimetable("0 0 * * *", timezone="UTC"),
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="test_task")

        session.commit()

        logical_date = datetime(2025, 10, 1, 0, 0, 0, tzinfo=timezone.utc)
        response = test_client.post(
            f"/dags/{custom_dag_id}/dagRuns",
            json={"logical_date": logical_date.isoformat()},
        )
        assert response.status_code == 200
        run_id_with_logical_date = response.json()["dag_run_id"]
        assert run_id_with_logical_date.startswith("custom_")

        run = session.scalars(select(DagRun).where(DagRun.run_id == run_id_with_logical_date)).one()
        assert run.dag_id == custom_dag_id

        response = test_client.post(
            f"/dags/{custom_dag_id}/dagRuns",
            json={"logical_date": None},
        )
        assert response.status_code == 200
        run_id_without_logical_date = response.json()["dag_run_id"]
        assert run_id_without_logical_date.startswith("custom_manual_")

        run = session.scalars(select(DagRun).where(DagRun.run_id == run_id_without_logical_date)).one()
        assert run.dag_id == custom_dag_id

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_trigger_dag_run_with_bundle_version(self, test_client, session, dag_maker):
        """Test triggering a DAG run with a specific bundle version."""
        from tests_common.test_utils.dag import sync_dag_to_db

        dag_id = "test_bundle_version_dag"
        bundle_name = "testing_bundle"

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v1",
            session=session,
        ) as dag1:
            EmptyOperator(task_id="task_1")
        sync_dag_to_db(dag1, bundle_name=bundle_name, bundle_version="v1")

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v2",
            session=session,
        ) as dag2:
            EmptyOperator(task_id="task_1")
            EmptyOperator(task_id="task_2")
        sync_dag_to_db(dag2, bundle_name=bundle_name, bundle_version="v2")

        response = test_client.post(
            f"/dags/{dag_id}/dagRuns", json={"logical_date": "2024-01-01T00:00:00Z", "bundle_version": "v1"}
        )
        assert response.status_code == 200
        assert response.json()["dag_versions"][0]["bundle_version"] == "v1"
        run_id_v1 = response.json()["dag_run_id"]
        dr_v1 = session.scalars(select(DagRun).where(DagRun.run_id == run_id_v1)).one()
        assert {ti.task_id for ti in dr_v1.task_instances} == {"task_1"}

        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={
                "logical_date": "2024-01-02T00:00:00Z",
            },
        )
        assert response.status_code == 200
        assert response.json()["dag_versions"][0]["bundle_version"] == "v2"
        run_id_v2 = response.json()["dag_run_id"]
        dr_v2 = session.scalars(select(DagRun).where(DagRun.run_id == run_id_v2)).one()
        assert {ti.task_id for ti in dr_v2.task_instances} == {"task_1", "task_2"}

        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={"logical_date": "2024-01-03T00:00:00Z", "bundle_version": "invalid_version"},
        )
        assert response.status_code == 404
        assert (
            f"DAG with dag_id: '{dag_id}' does not have a version for bundle_version 'invalid_version'"
            in response.json()["detail"]
        )

        dag2.disable_bundle_versioning = True
        sync_dag_to_db(dag2, bundle_name=bundle_name)

        response = test_client.post(
            f"/dags/{dag_id}/dagRuns", json={"logical_date": "2024-01-04T00:00:00Z", "bundle_version": "v1"}
        )
        assert response.status_code == 400
        assert f"DAG with dag_id: '{dag_id}' does not support bundle versioning" in response.json()["detail"]

    def test_trigger_dag_run_bundle_version_validates_against_old_param_schema(
        self, test_client, session, dag_maker
    ):
        """Conf is validated against the requested bundle version's param schema, not the live dag's."""
        from tests_common.test_utils.dag import sync_dag_to_db

        dag_id = "test_bundle_param_schema_dag"
        bundle_name = "param_schema_bundle"

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v1",
            session=session,
            params={"env": Param("staging", type="string", enum=["staging", "prod"])},
        ) as dag1:
            EmptyOperator(task_id="task_1")
        sync_dag_to_db(dag1, bundle_name=bundle_name, bundle_version="v1")

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v2",
            session=session,
            params={"env": Param("dev", type="string", enum=["dev", "staging", "prod"])},
        ) as dag2:
            EmptyOperator(task_id="task_1")
        sync_dag_to_db(dag2, bundle_name=bundle_name, bundle_version="v2")

        # "dev" is valid for v2 but not for v1's enum — triggering v1 should reject it.
        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={"logical_date": "2024-02-01T00:00:00Z", "bundle_version": "v1", "conf": {"env": "dev"}},
        )
        assert response.status_code == 400

        # "staging" is valid for both v1 and v2 — triggering v1 should accept it.
        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={
                "logical_date": "2024-02-02T00:00:00Z",
                "bundle_version": "v1",
                "conf": {"env": "staging"},
            },
        )
        assert response.status_code == 200

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_trigger_dag_run_bundle_version_uses_v1_timetable(self, test_client, session, dag_maker):
        """Triggering with bundle_version='v1' must derive data_interval from v1's timetable, not v2's."""
        from tests_common.test_utils.dag import sync_dag_to_db

        dag_id = "test_bundle_timetable_dag"
        bundle_name = "timetable_bundle"

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v1",
            schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
            session=session,
        ) as dag1:
            EmptyOperator(task_id="task_1")
        sync_dag_to_db(dag1, bundle_name=bundle_name, bundle_version="v1")

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v2",
            schedule=None,
            session=session,
        ) as dag2:
            EmptyOperator(task_id="task_1")
        sync_dag_to_db(dag2, bundle_name=bundle_name, bundle_version="v2")

        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={"logical_date": "2024-01-01T00:00:00Z", "bundle_version": "v1"},
        )
        assert response.status_code == 200
        data = response.json()
        assert data["dag_versions"][0]["bundle_version"] == "v1"
        # data_interval must come from v1's daily cron timetable, not v2's null timetable.
        # For a "0 0 * * *" cron, logical_date is the interval END, so interval is [prev_day, logical_date].
        assert data["data_interval_start"] == "2023-12-31T00:00:00Z"
        assert data["data_interval_end"] == "2024-01-01T00:00:00Z"

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_trigger_dag_run_allowed_run_types_from_requested_version(self, test_client, session, dag_maker):
        """allowed_run_types is enforced from the requested bundle version, not the latest."""
        from tests_common.test_utils.dag import sync_dag_to_db

        dag_id = "test_bundle_allowed_run_types_dag"
        bundle_name = "allowed_run_types_bundle"

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v1",
            schedule="@daily",
            allowed_run_types=[DagRunType.MANUAL, DagRunType.SCHEDULED],
            session=session,
        ) as dag1:
            EmptyOperator(task_id="task_1")
        sync_dag_to_db(dag1, bundle_name=bundle_name, bundle_version="v1")

        with dag_maker(
            dag_id=dag_id,
            bundle_name=bundle_name,
            bundle_version="v2",
            schedule="@daily",
            allowed_run_types=[DagRunType.SCHEDULED],
            session=session,
        ) as dag2:
            EmptyOperator(task_id="task_1")
        sync_dag_to_db(dag2, bundle_name=bundle_name, bundle_version="v2")

        # Latest (v2) disallows manual runs; v1 allows them. Triggering v1 must succeed.
        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={"logical_date": "2024-02-01T00:00:00Z", "bundle_version": "v1"},
        )
        assert response.status_code == 200

        # Without bundle_version the latest (v2) governs and rejects the manual run.
        response = test_client.post(
            f"/dags/{dag_id}/dagRuns",
            json={"logical_date": "2024-02-02T00:00:00Z"},
        )
        assert response.status_code == 400
        assert response.json()["detail"] == f"Dag with dag_id: '{dag_id}' does not allow manual runs"

    def test_should_respond_400_when_partition_key_given_for_non_partitioned_dag(self, test_client):
        """Passing partition_key to a non-partitioned Dag via REST trigger must return 400, not 500.

        The validation happens in TriggerDAGRunPostBody.validate_context(), which is now called
        inside the try/except block that converts ValueError to HTTP 400.
        """
        now = timezone.utcnow().isoformat()
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={"logical_date": now, "partition_key": "some-partition"},
        )
        assert response.status_code == 400
        assert "not a partitioned Dag" in response.json()["detail"]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_respond_200_when_partition_key_given_for_partitioned_dag(
        self, dag_maker, test_client, session
    ):
        """partition_key on a genuinely partitioned Dag must not be rejected (happy-path guard).

        Uses CronPartitionTimetable (partitioned=True) to confirm the reject path does not
        fire for legitimate partitioned Dags.
        """
        partitioned_dag_id = "test_partitioned_dag_trigger"
        with dag_maker(
            dag_id=partitioned_dag_id,
            schedule=CronPartitionTimetable("0 * * * *", timezone="UTC"),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        session.commit()

        response = test_client.post(
            f"/dags/{partitioned_dag_id}/dagRuns",
            json={"logical_date": None, "partition_key": "2025-01-01T00:00:00"},
        )
        assert response.status_code == 200

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_respond_200_when_partition_key_given_for_partitioned_at_runtime_dag(
        self, dag_maker, test_client, session
    ):
        """partition_key on a PartitionedAtRuntime Dag must also be accepted (deferred validation).

        partitioned_at_runtime=True means the Dag accepts runtime-discovered partition keys, so
        the REST layer must not reject it even though timetable.partitioned is False.
        """
        runtime_dag_id = "test_partitioned_at_runtime_dag_trigger"
        with dag_maker(
            dag_id=runtime_dag_id,
            schedule=PartitionedAtRuntime(),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        session.commit()

        response = test_client.post(
            f"/dags/{runtime_dag_id}/dagRuns",
            json={"logical_date": None, "partition_key": "runtime-key"},
        )
        assert response.status_code == 200

    def test_should_respond_400_when_empty_partition_key(self, test_client):
        """An empty partition_key must return 400, not 500."""
        now = timezone.utcnow().isoformat()
        response = test_client.post(
            f"/dags/{DAG1_ID}/dagRuns",
            json={"logical_date": now, "partition_key": ""},
        )
        assert response.status_code == 400
        assert (
            response.json()["detail"]
            == "Dag 'test_dag1' is not a partitioned Dag and does not accept a partition_key."
        )

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_respond_400_when_over_length_partition_key(self, dag_maker, test_client, session):
        """A partition_key exceeding 250 characters must return 400, not 500."""
        partitioned_dag_id = "test_over_length_partition_key"
        with dag_maker(
            dag_id=partitioned_dag_id,
            schedule=CronPartitionTimetable("0 * * * *", timezone="UTC"),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        session.commit()

        response = test_client.post(
            f"/dags/{partitioned_dag_id}/dagRuns",
            json={"logical_date": None, "partition_key": "a" * 251},
        )
        assert response.status_code == 400
        assert "at most 250 characters" in response.json()["detail"]

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_should_respond_200_when_exactly_max_length_partition_key(self, dag_maker, test_client, session):
        """A partition_key of exactly 250 characters must be accepted."""
        partitioned_dag_id = "test_max_length_partition_key"
        with dag_maker(
            dag_id=partitioned_dag_id,
            schedule=PartitionedAssetTimetable(assets=Asset("test")),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        session.commit()

        response = test_client.post(
            f"/dags/{partitioned_dag_id}/dagRuns",
            json={"logical_date": None, "partition_key": "a" * 250},
        )
        assert response.status_code == 200

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_trigger_partitioned_dag_populates_partition_date(self, dag_maker, test_client, session):
        """Triggering a CronPartitionTimetable Dag with a valid key populates partition_date on the run.

        Regression guard: before this fix partition_date was NULL for manually triggered runs even
        when partition_key was supplied, making partition-date-based filtering (e.g.
        ``airflow dags clear --partition-date-*``) silently skip those runs.
        """
        partitioned_dag_id = "test_trigger_populates_partition_date"
        with dag_maker(
            dag_id=partitioned_dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        session.commit()

        response = test_client.post(
            f"/dags/{partitioned_dag_id}/dagRuns",
            json={"logical_date": None, "partition_key": "2025-06-01T00:00:00"},
        )
        assert response.status_code == 200

        dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == partitioned_dag_id))
        assert dag_run is not None
        assert dag_run.partition_key == "2025-06-01T00:00:00"
        assert dag_run.partition_date == datetime(2025, 6, 1, 0, 0, 0, tzinfo=timezone.utc)

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_trigger_partitioned_dag_invalid_key_returns_400(self, dag_maker, test_client, session):
        """An invalid partition_key for a CronPartitionTimetable Dag must return HTTP 400."""
        partitioned_dag_id = "test_trigger_invalid_partition_key"
        with dag_maker(
            dag_id=partitioned_dag_id,
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC"),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        session.commit()

        response = test_client.post(
            f"/dags/{partitioned_dag_id}/dagRuns",
            json={"logical_date": None, "partition_key": "not-a-valid-date"},
        )
        assert response.status_code == 400

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_trigger_partitioned_at_runtime_dag_leaves_partition_date_none(
        self, dag_maker, test_client, session
    ):
        """PartitionedAtRuntime Dag with an arbitrary key must produce partition_date=None."""
        runtime_dag_id = "test_trigger_partitioned_at_runtime_none_date"
        with dag_maker(
            dag_id=runtime_dag_id,
            schedule=PartitionedAtRuntime(),
            start_date=START_DATE1,
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="task")

        session.commit()

        response = test_client.post(
            f"/dags/{runtime_dag_id}/dagRuns",
            json={"logical_date": None, "partition_key": "arbitrary-key"},
        )
        assert response.status_code == 200

        dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == runtime_dag_id))
        assert dag_run is not None
        assert dag_run.partition_key == "arbitrary-key"
        assert dag_run.partition_date is None

    def test_trigger_response_masks_password_conf(self, test_client, dag_maker):
        with dag_maker(
            "test_dag_password_trigger",
            schedule=None,
            start_date=START_DATE1,
            params={"one_time_code": Param("default", type="string", format="password")},
            serialized=True,
        ):
            EmptyOperator(task_id="task_1")

        now = timezone.utcnow().isoformat()
        response = test_client.post(
            "/dags/test_dag_password_trigger/dagRuns",
            json={"conf": {"one_time_code": "super-secret-value"}, "logical_date": now},
        )
        assert response.status_code == 200
        assert response.json()["conf"]["one_time_code"] == "***"


class TestResolveRunOnLatestVersion:
    @pytest.mark.parametrize("explicit_value", [True, False])
    def test_explicit_value_takes_precedence(self, explicit_value, dag_maker, session):
        """Explicit value always wins, regardless of DAG or global config."""

        with dag_maker("test_resolver_explicit", serialized=True, session=session):
            ...

        result = resolve_run_on_latest_version(explicit_value, "test_resolver_explicit", session)
        assert result is explicit_value

    def test_dag_level_takes_precedence_over_global(self, dag_maker, session):
        """DAG-level rerun_with_latest_version=True takes precedence over global False."""

        with dag_maker("test_resolver_dag", serialized=True, session=session, rerun_with_latest_version=True):
            ...

        result = resolve_run_on_latest_version(None, "test_resolver_dag", session)
        assert result is True

    def test_global_config_used_when_dag_not_set(self, dag_maker, session):
        """Falls back to global config when DAG doesn't set rerun_with_latest_version."""

        with dag_maker("test_resolver_global", serialized=True, session=session):
            ...

        with mock.patch("airflow.configuration.conf.getboolean", return_value=True):
            result = resolve_run_on_latest_version(None, "test_resolver_global", session)
        assert result is True

    def test_default_is_false(self, dag_maker, session):
        """Returns False when no explicit value, no DAG config, no global config."""

        with dag_maker("test_resolver_default", serialized=True, session=session):
            ...

        result = resolve_run_on_latest_version(None, "test_resolver_default", session)
        assert result is False

    def test_fallback_true_for_backfills(self, dag_maker, session):
        """Backfill callers pass fallback=True to preserve historical default."""

        with dag_maker("test_resolver_fallback_true", serialized=True, session=session):
            ...

        # With no DAG config and no global config set, the fallback kicks in
        result = resolve_run_on_latest_version(None, "test_resolver_fallback_true", session, fallback=True)
        assert result is True

    def test_dag_level_false_overrides_fallback_true(self, dag_maker, session):
        """DAG-level False takes precedence over a True fallback (backfill case)."""

        with dag_maker(
            "test_resolver_dag_false",
            serialized=True,
            session=session,
            rerun_with_latest_version=False,
        ):
            ...

        result = resolve_run_on_latest_version(None, "test_resolver_dag_false", session, fallback=True)
        assert result is False

    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_clear_endpoint_invokes_resolver_when_field_omitted(self, test_client):
        """Clearing without run_on_latest_version triggers the server-side resolver."""
        with mock.patch(
            "airflow.api_fastapi.core_api.services.public.dag_run.resolve_run_on_latest_version",
            return_value=False,
        ) as mock_resolver:
            response = test_client.post(
                f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/clear",
                json={"dry_run": False},
            )
        assert response.status_code == 200
        mock_resolver.assert_called_once()
        # First positional arg should be None (omitted from request body)
        assert mock_resolver.call_args.args[0] is None


class TestWaitDagRun:
    @pytest.mark.parametrize("state", [DagRunState.RUNNING, DagRunState.SUCCESS])
    @pytest.mark.parametrize("explicit", [False, True])
    @pytest.mark.parametrize("mapped", [False, True])
    @pytest.mark.parametrize("has_live_tis", [False, True])
    def test_rejects_loop_results_before_streaming(
        self, test_client, dag_maker, session, state, explicit, mapped, has_live_tis
    ):
        with dag_maker("wait_loop_result", session=session):

            @task
            def value(v=1):
                return v

            @task_group
            def body():
                output = value.expand(v=[1, 2]) if mapped else value()
                if not explicit:
                    # Authoring rejects this now; a Dag serialized before that still reaches the wait API.
                    output.operator.returns_dag_result = True

            create_loop(body, max_iterations=2)

        run = dag_maker.create_dagrun(state=state, session=session)
        if not has_live_tis:
            session.execute(delete(TaskInstance).where(TaskInstance.dag_id == run.dag_id))
        session.commit()
        with mock.patch.object(DagRunWaiter, "wait", autospec=True, return_value=iter(())) as stream:
            response = test_client.get(
                f"/dags/{run.dag_id}/dagRuns/{run.run_id}/wait",
                params={"interval": 1, **({"result": "body.value"} if explicit else {})},
            )

        assert response.status_code == 409
        assert "outside the loop" in response.json()["detail"]
        stream.assert_not_called()

    @pytest.mark.parametrize("explicit", [False, True])
    def test_loop_result_preflight_uses_pinned_definition(self, test_client, dag_maker, session, explicit):
        with dag_maker("wait_pinned_loop", session=session):

            @task_group
            def body():
                output = EmptyOperator(task_id="value")
                output.returns_dag_result = True

            create_loop(body, max_iterations=2)
        run = dag_maker.create_dagrun(state=DagRunState.SUCCESS, session=session)
        session.commit()

        with dag_maker("wait_pinned_loop", session=session):
            EmptyOperator(task_id="body.value")

        response = test_client.get(
            f"/dags/{run.dag_id}/dagRuns/{run.run_id}/wait",
            params={"interval": 1, **({"result": "body.value"} if explicit else {})},
        )
        assert response.status_code == 409

    def test_loop_run_can_return_an_outside_result(self, test_client, dag_maker, session):
        with dag_maker("wait_outside_result", session=session) as dag:

            @task_group
            def body():
                EmptyOperator(task_id="value")

            loop = create_loop(body, max_iterations=2)
            outside = EmptyOperator(task_id="outside")
            loop >> outside
            dag.add_result(outside.output)
        run = dag_maker.create_dagrun(state=DagRunState.SUCCESS, session=session)
        XComModel.set(
            key="return_value",
            value=42,
            dag_id=run.dag_id,
            run_id=run.run_id,
            task_id="outside",
            dag_result=True,
            session=session,
        )
        session.commit()
        response = test_client.get(
            f"/dags/{run.dag_id}/dagRuns/{run.run_id}/wait",
            params={"interval": 1},
        )
        assert response.status_code == 200
        assert response.json() == {"state": "success", "results": {"outside": "42"}}

    @pytest.mark.asyncio
    @pytest.mark.parametrize("mapped", [False, True])
    async def test_result_rejects_ambiguous_loop_producers(self, dag_maker, session, mapped):
        with dag_maker("ambiguous_loop_result") as dag:

            @result
            @task
            def value(v=0):
                return v

            if mapped:
                value.expand(v=[0])
            else:
                value()
        run = dag_maker.create_dagrun(state=DagRunState.SUCCESS)
        loop = DynamicRegion(dag_id=run.dag_id, run_id=run.run_id, node_id="loop")
        session.add(loop)
        session.flush()
        original = run.task_instances[0]
        for index in range(2):
            region = loop
            if mapped:
                region = DynamicRegion(
                    dag_id=run.dag_id,
                    run_id=run.run_id,
                    node_id="value",
                    parent_region_id=loop.id,
                    parent_region_index=index,
                )
                session.add(region)
                session.flush()
            ti = (
                original
                if index == 0
                else TaskInstance(
                    dag.get_task("value"), run_id=run.run_id, dag_version_id=original.dag_version_id
                )
            )
            ti.region_id, ti.region_index = region.id, 0 if mapped else index
            session.add(ti)
            session.flush()
            XComModel.set_for_attempt(
                task_instance_id=ti.id,
                key="return_value",
                value=index,
                serialize=False,
                dag_result=True,
                session=session,
            )
        session.commit()

        waiter = DagRunWaiter(run.dag_id, run.run_id, 1, None)
        with pytest.raises(ValueError, match="Ambiguous current producers for task 'value'"):
            await waiter._serialize_xcoms()

    def test_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.get(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait",
            params={"interval": "1"},
        )
        assert response.status_code == 401

    def test_should_respond_403(self, unauthorized_test_client):
        response = unauthorized_test_client.get(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait",
            params={"interval": "1"},
        )
        assert response.status_code == 403

    def test_should_respond_404(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns/does-not-exist/wait", params={"interval": "1"})
        assert response.status_code == 404

    def test_should_respond_422_without_interval_param(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait")
        assert response.status_code == 422

    @pytest.mark.parametrize(
        ("run_id", "expected"),
        [
            pytest.param(
                DAG1_RUN1_ID,
                {"state": DAG1_RUN1_STATE, "results": {"task_2": '"result_2"'}},
                id="return-result-task",
            ),
            pytest.param(
                DAG1_RUN2_ID,
                {"state": DAG1_RUN2_STATE},
                id="no-result-task",
            ),
        ],
    )
    def test_should_respond_200_with_implicit_return_value(self, test_client, run_id, expected):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns/{run_id}/wait", params={"interval": "100"})
        assert response.status_code == 200
        data = response.json()
        assert data == expected

    @pytest.mark.parametrize(
        ("requested", "results"),
        [
            pytest.param("task_1", {"task_1": '"result_1"'}, id="only-non-result"),
            pytest.param("task_2", {"task_2": '"result_2"'}, id="only-result"),
        ],
    )
    def test_should_respond_200_with_explicit_return_value(self, test_client, requested, results):
        response = test_client.get(
            f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait",
            params={"interval": "1", "result": requested},
        )
        assert response.status_code == 200
        data = response.json()
        assert data == {"state": DagRunState.SUCCESS, "results": results}

    def test_collect_authored_task_results(self, test_client):
        response = test_client.get(f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait", params={"interval": "1"})
        assert response.status_code == 200
        data = response.json()
        assert data == {"state": DagRunState.SUCCESS, "results": {"task_2": '"result_2"'}}

    def test_should_respond_403_when_user_lacks_xcom_permission(self, test_client):
        with mock.patch(
            "airflow.api_fastapi.core_api.routes.public.dag_run.get_auth_manager",
            autospec=True,
        ) as mock_get_auth_manager:
            mock_get_auth_manager.return_value.is_authorized_dag.return_value = False

            response = test_client.get(
                f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait",
                params={"interval": "1", "result": "task_1"},
            )

            assert response.status_code == 403
            mock_get_auth_manager.return_value.is_authorized_dag.assert_called_once_with(
                method="GET",
                access_entity=DagAccessEntity.XCOM,
                details=DagDetails(id=DAG1_ID),
                user=mock.ANY,
            )

    @pytest.mark.parametrize("team_name", ["team_b", None])
    def test_authorizes_xcom_against_the_dags_team(self, test_client, team_name):
        """The XCom check must carry the Dag's team, matching what the route dependency above already
        resolves — see the call site's comment for why."""
        with (
            mock.patch(
                "airflow.api_fastapi.core_api.routes.public.dag_run.get_auth_manager",
                autospec=True,
            ) as mock_get_auth_manager,
            mock.patch.object(DagModel, "get_team_name", return_value=team_name, autospec=True),
        ):
            mock_get_auth_manager.return_value.is_authorized_dag.return_value = True

            response = test_client.get(
                f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait",
                params={"interval": "1", "result": "task_1"},
            )

            assert response.status_code == 200
            mock_get_auth_manager.return_value.is_authorized_dag.assert_called_once_with(
                method="GET",
                access_entity=DagAccessEntity.XCOM,
                details=DagDetails(id=DAG1_ID, team_name=team_name),
                user=mock.ANY,
            )

    def test_should_respond_200_without_result_when_user_lacks_xcom_permission(self, test_client):
        """Waiting without result parameter should not require XCom permissions."""
        with mock.patch(
            "airflow.api_fastapi.core_api.routes.public.dag_run.get_auth_manager",
            autospec=True,
        ) as mock_get_auth_manager:
            mock_get_auth_manager.return_value.is_authorized_dag.return_value = False

            response = test_client.get(
                f"/dags/{DAG1_ID}/dagRuns/{DAG1_RUN1_ID}/wait",
                params={"interval": "1"},
            )

        assert response.status_code == 200
        data = response.json()
        assert data == {"state": DagRunState.SUCCESS}

    @pytest.mark.parametrize("explicit", [False, True])
    def test_collect_mapped_task_dag_result(self, test_client, dag_maker, session, explicit):
        """XComs from a mapped @result task are aggregated into a list ordered by map_index."""
        with dag_maker("dag_mapped_result"):

            @result
            @task(task_id="a")
            def double(v):
                return v * 2

            mapped = double.expand(v=[1, 2])

        mapped_op = mapped.operator  # MappedOperator with returns_dag_result=True

        dag_run = dag_maker.create_dagrun(
            run_id="mapped_run_1",
            state=DagRunState.SUCCESS,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.UI,
            logical_date=LOGICAL_DATE1,
        )
        for ti in dag_run.task_instances:
            run_task_instance(ti, mapped_op, session=session)
        first = session.scalars(
            select(TaskInstance).where(
                TaskInstance.dag_id == dag_run.dag_id,
                TaskInstance.run_id == dag_run.run_id,
                TaskInstance.region_index == 0,
            )
        ).one()
        archived = {column.name: getattr(first, column.key) for column in TaskInstance.__table__.columns} | {
            "id": uuid6.uuid7(),
            "working_set": None,
            "archived_reason": "retry",
            "try_number": 7,
        }
        session.execute(insert(TaskInstance.__table__).values(archived))
        XComModel.set_for_attempt(
            task_instance_id=archived["id"],
            key="return_value",
            value=-999,
            serialize=False,
            dag_result=True,
            session=session,
        )
        session.commit()

        response = test_client.get(
            f"/dags/dag_mapped_result/dagRuns/{dag_run.run_id}/wait",
            params={"interval": "1", **({"result": "a"} if explicit else {})},
        )
        assert response.status_code == 200
        assert response.json() == {"state": DagRunState.SUCCESS, "results": {"a": [2, 4]}}


class TestBulkDagRuns:
    ENDPOINT_URL = f"/dags/{DAG1_ID}/dagRuns"
    WILDCARD_ENDPOINT = "/dags/~/dagRuns"

    def test_bulk_delete(self, test_client, session):
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": [DAG1_RUN1_ID, DAG1_RUN2_ID],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert sorted(body["delete"]["success"]) == sorted(
            [f"{DAG1_ID}.{DAG1_RUN1_ID}", f"{DAG1_ID}.{DAG1_RUN2_ID}"]
        )
        session.expire_all()
        remaining = session.scalars(select(DagRun).where(DagRun.dag_id == DAG1_ID)).all()
        assert remaining == []

    def test_bulk_delete_with_entity_object(self, test_client, session):
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": [{"dag_run_id": DAG1_RUN1_ID}],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["delete"]["success"] == [f"{DAG1_ID}.{DAG1_RUN1_ID}"]
        session.expire_all()
        dr = session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN1_ID))
        assert dr is None

    def test_bulk_delete_rejects_running_state(self, test_client, dag_maker, session):
        """Mirror the single-run DELETE: a RUNNING Dag Run can't be bulk-deleted (409)."""
        with dag_maker(dag_id="test_running_bulk_dag"):
            EmptyOperator(task_id="t1")
        dag_maker.create_dagrun(run_id="running_run", state=DagRunState.RUNNING)
        session.commit()

        response = test_client.patch(
            "/dags/test_running_bulk_dag/dagRuns",
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": ["running_run"],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["delete"]["success"] == []
        assert body["delete"]["errors"] == [
            {
                "error": (
                    "The DagRun with dag_id: `test_running_bulk_dag` and run_id: `running_run` "
                    "cannot be deleted in running state"
                ),
                "status_code": 409,
            }
        ]
        session.expire_all()
        assert session.scalar(select(DagRun).where(DagRun.run_id == "running_run")) is not None

    def test_bulk_delete_not_found_fails(self, test_client, session):
        """FAIL semantics: a single missing run fails the whole action and nothing is deleted."""
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": [DAG1_RUN1_ID, "non_existent_run", "another_missing_run"],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["delete"]["success"] == []
        errors = body["delete"]["errors"]
        assert len(errors) == 1
        assert errors[0]["status_code"] == 404
        assert "non_existent_run" in errors[0]["error"]
        assert "another_missing_run" in errors[0]["error"]
        session.expire_all()
        # The matched run must not be deleted when another entity is missing.
        assert session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN1_ID)) is not None

    def test_bulk_delete_not_found_skip(self, test_client, session):
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "action_on_non_existence": "skip",
                        "entities": [DAG1_RUN1_ID, "non_existent_run"],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["delete"]["success"] == [f"{DAG1_ID}.{DAG1_RUN1_ID}"]
        assert body["delete"]["errors"] == []

    def test_bulk_delete_across_dags_with_wildcard(self, test_client, session):
        response = test_client.patch(
            self.WILDCARD_ENDPOINT,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": [
                            {"dag_id": DAG1_ID, "dag_run_id": DAG1_RUN1_ID},
                            {"dag_id": DAG2_ID, "dag_run_id": DAG2_RUN1_ID},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert sorted(body["delete"]["success"]) == sorted(
            [f"{DAG1_ID}.{DAG1_RUN1_ID}", f"{DAG2_ID}.{DAG2_RUN1_ID}"]
        )
        session.expire_all()
        assert session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN1_ID)) is None
        assert session.scalar(select(DagRun).where(DagRun.run_id == DAG2_RUN1_ID)) is None

    def test_bulk_delete_wildcard_requires_dag_id_in_body(self, test_client):
        response = test_client.patch(
            self.WILDCARD_ENDPOINT,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": [DAG1_RUN1_ID],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["delete"]["success"] == []
        assert len(body["delete"]["errors"]) == 1
        assert body["delete"]["errors"][0]["status_code"] == 400

    def test_bulk_create_not_supported(self, test_client):
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "create",
                        "entities": [{"dag_run_id": "brand_new_run"}],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["create"]["success"] == []
        assert len(body["create"]["errors"]) == 1
        assert body["create"]["errors"][0]["status_code"] == 405

    def test_bulk_update_marks_state(self, test_client, session):
        """Bulk update marks the selected Dag Runs to the requested state in a single call."""
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"dag_run_id": DAG1_RUN1_ID, "state": "failed"},
                            {"dag_run_id": DAG1_RUN2_ID, "state": "failed"},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert sorted(body["update"]["success"]) == sorted(
            [f"{DAG1_ID}.{DAG1_RUN1_ID}", f"{DAG1_ID}.{DAG1_RUN2_ID}"]
        )
        assert body["update"]["errors"] == []
        session.expire_all()
        for run_id in (DAG1_RUN1_ID, DAG1_RUN2_ID):
            dag_run = session.scalar(select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == run_id))
            assert dag_run.state == DagRunState.FAILED

    def test_bulk_update_across_dags_with_wildcard(self, test_client, session):
        """``~`` URL with per-entity dag_id marks runs across Dags in one call."""
        response = test_client.patch(
            self.WILDCARD_ENDPOINT,
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"dag_id": DAG1_ID, "dag_run_id": DAG1_RUN1_ID, "state": "success"},
                            {"dag_id": DAG2_ID, "dag_run_id": DAG2_RUN1_ID, "state": "success"},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert sorted(body["update"]["success"]) == sorted(
            [f"{DAG1_ID}.{DAG1_RUN1_ID}", f"{DAG2_ID}.{DAG2_RUN1_ID}"]
        )
        session.expire_all()
        for run_id in (DAG1_RUN1_ID, DAG2_RUN1_ID):
            assert session.scalar(select(DagRun).where(DagRun.run_id == run_id)).state == DagRunState.SUCCESS

    def test_bulk_update_note_only(self, test_client, session):
        """A bulk update may set only the note, without a target state."""
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [{"dag_run_id": DAG1_RUN1_ID, "note": "bulk note"}],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == [f"{DAG1_ID}.{DAG1_RUN1_ID}"]
        assert body["update"]["errors"] == []
        session.expire_all()
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN1_ID)
        )
        assert dag_run.note == "bulk note"
        assert dag_run.state == DAG1_RUN1_STATE

    @pytest.mark.parametrize("state", [DagRunState.SUCCESS, DagRunState.FAILED])
    @pytest.mark.parametrize(
        ("existing_note", "new_note", "expected_note"),
        [
            pytest.param(None, "new note", "new note", id="new-note"),
            pytest.param("old note", "new note", "new note", id="replace-stale-note"),
            pytest.param("old note", "", None, id="empty-string-clears-note"),
        ],
    )
    @pytest.mark.usefixtures("configure_git_connection_for_dag_bundle")
    def test_bulk_update_listener_sees_note_when_note_and_state_both_updated(
        self, test_client, listener_manager, session, state, existing_note, new_note, expected_note
    ):
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN2_ID)
        )
        dag_run.state = DagRunState.RUNNING
        if existing_note is not None:
            dag_run.note = (existing_note, "not_test")
        session.commit()
        listener = ClassBasedListener()
        listener_manager(listener)
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [{"dag_run_id": DAG1_RUN2_ID, "state": state, "note": new_note}],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == [f"{DAG1_ID}.{DAG1_RUN2_ID}"]
        assert body["update"]["errors"] == []
        assert listener.state == [state]
        assert listener.dag_run_note_at_listener == expected_note

    @mock.patch("airflow.api_fastapi.core_api.services.public.dag_run.get_dag_for_run", autospec=True)
    def test_bulk_update_dag_not_found_keeps_note_and_state(self, mock_get_dag_for_run, test_client, session):
        mock_get_dag_for_run.side_effect = HTTPException(
            status.HTTP_404_NOT_FOUND, f"The Dag with ID: `{DAG1_ID}` was not found"
        )
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN2_ID)
        )
        dag_run.note = ("old note", "not_test")
        session.commit()
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [{"dag_run_id": DAG1_RUN2_ID, "state": "success", "note": "new note"}],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == []
        assert body["update"]["errors"] == [
            {"error": f"The Dag with ID: `{DAG1_ID}` was not found", "status_code": 404}
        ]
        session.expire_all()
        dag_run = session.scalar(
            select(DagRun).where(DagRun.dag_id == DAG1_ID, DagRun.run_id == DAG1_RUN2_ID)
        )
        assert dag_run.note == "old note"
        assert dag_run.state == DAG1_RUN2_STATE

    def test_bulk_update_not_found_fails(self, test_client, session):
        """FAIL semantics: a single missing run fails the whole action and nothing is updated."""
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "update",
                        "entities": [
                            {"dag_run_id": DAG1_RUN1_ID, "state": "failed"},
                            {"dag_run_id": "non_existent_run", "state": "failed"},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == []
        assert len(body["update"]["errors"]) == 1
        assert body["update"]["errors"][0]["status_code"] == 404
        assert "non_existent_run" in body["update"]["errors"][0]["error"]
        session.expire_all()
        # The matched run must keep its original state when another entity is missing.
        dag_run = session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN1_ID))
        assert dag_run.state == DAG1_RUN1_STATE

    def test_bulk_update_not_found_skip(self, test_client, session):
        """SKIP semantics: missing runs are ignored and matched runs are still updated."""
        response = test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "update",
                        "action_on_non_existence": "skip",
                        "entities": [
                            {"dag_run_id": DAG1_RUN1_ID, "state": "failed"},
                            {"dag_run_id": "non_existent_run", "state": "failed"},
                        ],
                    }
                ]
            },
        )
        assert response.status_code == 200
        body = response.json()
        assert body["update"]["success"] == [f"{DAG1_ID}.{DAG1_RUN1_ID}"]
        assert body["update"]["errors"] == []
        session.expire_all()
        dag_run = session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN1_ID))
        assert dag_run.state == DagRunState.FAILED

    def test_bulk_delete_rejects_unauthorized_dag_ids_from_request_body(self, test_client, session):
        """A 403 at the route level if any entity references a Dag the user can't access."""
        restricted_bundle_name = "restricted-bundle-delete"
        restricted_team_name = "restricted-team-delete"
        restricted_bundle = DagBundleModel(name=restricted_bundle_name)
        restricted_team = Team(name=restricted_team_name)
        restricted_bundle.teams.append(restricted_team)
        session.add_all([restricted_bundle, restricted_team])
        session.flush()
        # Restrict DAG2 by attaching it to a team-scoped bundle the limited user has no access to.
        session.execute(
            update(DagModel).where(DagModel.dag_id == DAG2_ID).values(bundle_name=restricted_bundle_name)
        )
        session.commit()

        auth_manager = test_client.app.state.auth_manager
        token = auth_manager._get_token_signer().generate(
            auth_manager.serialize_user(
                SimpleAuthManagerUser(username="limited-user", role="user", teams=[]),
            )
        )
        response = test_client.patch(
            self.WILDCARD_ENDPOINT,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": [
                            {"dag_id": DAG1_ID, "dag_run_id": DAG1_RUN1_ID},
                            {"dag_id": DAG2_ID, "dag_run_id": DAG2_RUN1_ID},
                        ],
                    }
                ]
            },
            headers={"Authorization": f"Bearer {token}"},
        )

        assert response.status_code == 403
        session.expire_all()
        assert session.scalar(select(DagRun).where(DagRun.run_id == DAG1_RUN1_ID)) is not None
        assert session.scalar(select(DagRun).where(DagRun.run_id == DAG2_RUN1_ID)) is not None

    def test_bulk_should_respond_401(self, unauthenticated_test_client):
        response = unauthenticated_test_client.patch(self.ENDPOINT_URL, json={"actions": []})
        assert response.status_code == 401

    def test_bulk_should_respond_403(self, unauthorized_test_client):
        """An authenticated user with no Dag permissions gets a 403 at the route level."""
        response = unauthorized_test_client.patch(
            self.ENDPOINT_URL,
            json={
                "actions": [
                    {
                        "action": "delete",
                        "entities": [DAG1_RUN1_ID],
                    }
                ]
            },
        )
        assert response.status_code == 403
