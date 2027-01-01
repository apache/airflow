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

import copy
from datetime import datetime, timedelta
from unittest import mock

import pytest
from sqlalchemy import delete, select, update

from airflow._shared.timezones import timezone
from airflow.assets.manager import AssetManager
from airflow.models.asset import AssetActive, AssetEvent, AssetModel
from airflow.models.callback import Callback
from airflow.models.dag import DagModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.deadline import Deadline
from airflow.models.deadline_alert import DeadlineAlert
from airflow.models.serialized_dag import SerializedDagModel
from airflow.sdk import DAG, Asset, AssetDeadline, AsyncCallback
from airflow.sdk.bases.operator import BaseOperator
from airflow.sdk.definitions.deadline import DeadlineAlert as DagDeadlineAlert, DeadlineReference
from airflow.serialization.decoders import _decode_deadline_callback
from airflow.serialization.encoders import encode_asset_deadline
from airflow.serialization.serialized_objects import DagSerialization, LazyDeserializedDAG
from airflow.utils.sqlalchemy import PROHIBIT_COMMIT_ERROR_MESSAGE, with_row_locks
from airflow.utils.state import CallbackState

pytestmark = pytest.mark.db_test


async def _sample_callback(**context):
    pass


async def _resolve_callback(**context):
    pass


class _DummyOperator(BaseOperator):
    def execute(self, context):
        pass


class TestAssetDeadlineLifecycle:
    def test_proactive_interval_scheduling_and_pruning_on_event(self, session):
        asset_model = AssetModel(name="orders_daily", uri="s3://bucket/orders_daily", active=AssetActive())
        session.add(asset_model)
        session.flush()

        sdk_dl = AssetDeadline(
            interval=timedelta(hours=6), callback=AsyncCallback(_sample_callback), name="sla_6h"
        )
        encoded = encode_asset_deadline(sdk_dl)

        t0 = timezone.utcnow() - timedelta(hours=1)
        alert = DeadlineAlert(
            asset_id=asset_model.id,
            is_producer=True,
            name="sla_6h",
            reference=encoded["reference"],
            cron=None,
            interval=encoded["interval"],
            callback_def=encoded["callback"],
        )
        alert.created_at = t0
        session.add(alert)
        session.flush()

        created = Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id, now=t0)
        assert created == 1
        assert Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id, now=t0) == 0

        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert len(deadlines) == 1
        assert deadlines[0].deadline_time == t0 + timedelta(hours=6)
        assert not deadlines[0].missed
        assert not deadlines[0].is_late

        AssetManager.register_asset_change(
            asset=Asset(name="orders_daily", uri="s3://bucket/orders_daily"),
            session=session,
        )
        remaining = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert len(remaining) == 1
        assert remaining[0].deadline_time > t0 + timedelta(hours=6)

    def test_late_recovery_and_on_resolve_callback(self, session):
        asset_model = AssetModel(name="late_asset", uri="s3://bucket/late_asset", active=AssetActive())
        session.add(asset_model)
        session.flush()

        sdk_dl = AssetDeadline(
            interval=timedelta(hours=2),
            callback=AsyncCallback(_sample_callback),
            on_resolve=AsyncCallback(_resolve_callback),
            name="recoverable_sla",
        )
        encoded = encode_asset_deadline(sdk_dl)
        alert = DeadlineAlert(
            asset_id=asset_model.id,
            is_producer=True,
            name="recoverable_sla",
            reference=encoded["reference"],
            cron=None,
            interval=encoded["interval"],
            callback_def=encoded["callback"],
            on_resolve_callback_def=encoded["on_resolve"],
        )
        session.add(alert)
        session.flush()

        cb_def = _decode_deadline_callback(alert.callback_def)
        dl = Deadline(
            deadline_time=timezone.utcnow() - timedelta(minutes=15),
            callback=cb_def,
            asset_id=asset_model.id,
            deadline_alert_id=alert.id,
        )
        session.add(dl)
        session.flush()

        dl.handle_miss(session=session)
        session.flush()
        assert dl.missed is True
        assert dl.resolved_at is None
        assert dl.is_late is True

        AssetManager.register_asset_change(
            asset=Asset(name="late_asset", uri="s3://bucket/late_asset"),
            session=session,
        )
        session.refresh(dl)
        assert dl.missed is True
        assert dl.resolved_at is not None
        assert dl.is_late is False

        callbacks = session.scalars(select(Callback)).all()
        resolve_cbs = [c for c in callbacks if "_resolve_callback" in c.data.get("path", "")]
        assert len(resolve_cbs) == 1
        assert resolve_cbs[0].state == CallbackState.QUEUED
        assert resolve_cbs[0].data["kwargs"]["context"]["resolved"] is True
        assert resolve_cbs[0].trigger is not None
        trigger_kwargs = resolve_cbs[0].trigger.kwargs["callback_kwargs"]
        assert trigger_kwargs["context"]["resolved"] is True
        assert trigger_kwargs["context"]["asset"]["name"] == "late_asset"

    def test_partitioned_discovery_pruning_and_handle_miss_context(self, session):
        asset_model = AssetModel(name="events_part", uri="s3://bucket/events_part", active=AssetActive())
        session.add(asset_model)
        session.flush()

        sdk_dl = AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback))
        encoded = encode_asset_deadline(sdk_dl)
        alert = DeadlineAlert(
            asset_id=asset_model.id,
            is_producer=True,
            reference=encoded["reference"],
            cron="0 9 * * *",
            interval=None,
            callback_def=encoded["callback"],
        )
        session.add(alert)
        session.flush()

        cb_def = _decode_deadline_callback(alert.callback_def)
        due_time = timezone.utcnow() + timedelta(hours=2)
        d1 = Deadline(
            deadline_time=due_time,
            callback=cb_def,
            asset_id=asset_model.id,
            partition_key="2026-11-13",
            deadline_alert_id=alert.id,
        )
        d2 = Deadline(
            deadline_time=due_time,
            callback=cb_def,
            asset_id=asset_model.id,
            partition_key="2026-11-14",
            deadline_alert_id=alert.id,
        )
        session.add_all([d1, d2])
        session.flush()

        AssetManager.register_asset_change(
            asset=Asset(name="events_part", uri="s3://bucket/events_part"),
            partition_key="2026-11-13",
            session=session,
        )
        assert session.get(Deadline, d1.id) is None
        assert session.get(Deadline, d2.id) is not None

        d2.handle_miss(session=session)
        session.flush()
        assert d2.missed is True
        assert d2.callback.state == CallbackState.QUEUED
        assert d2.callback.trigger is not None
        ctx = d2.callback.data["kwargs"]["context"]
        assert ctx["partition_key"] == "2026-11-14"
        assert ctx["missing_partition_keys"] == ["2026-11-14"]

    def test_per_dag_ownership_with_pooled_deadline_evaluation(self, session):
        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add_all(
            [
                DagModel(dag_id="consumer_dag", bundle_name="dags-folder", is_stale=False),
                DagModel(dag_id="producer_dag", bundle_name="dags-folder", is_stale=False),
            ]
        )
        asset_model = AssetModel(name="shared_asset", uri="s3://bucket/shared_asset", active=AssetActive())
        session.add(asset_model)
        session.flush()

        shared_dl = AssetDeadline(
            cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="shared_sla"
        )
        shared_asset = Asset(name="shared_asset", uri="s3://bucket/shared_asset", deadline=shared_dl)

        with DAG(
            dag_id="consumer_dag", schedule=[shared_asset], start_date=datetime(2026, 1, 1)
        ) as consumer_dag:
            _DummyOperator(task_id="consume")

        with DAG(dag_id="producer_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as producer_dag:
            _DummyOperator(task_id="produce", outlets=[shared_asset])

        ser_consumer = LazyDeserializedDAG(data=DagSerialization.to_dict(consumer_dag))
        ser_producer = LazyDeserializedDAG(data=DagSerialization.to_dict(producer_dag))

        SerializedDagModel.write_dag(ser_consumer, bundle_name="dags-folder", session=session)
        SerializedDagModel.write_dag(ser_producer, bundle_name="dags-folder", session=session)

        alerts = session.scalars(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)).all()
        assert len(alerts) == 2
        assert {a.is_producer for a in alerts} == {False, True}

        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert len(deadlines) == 1

    def test_expected_partition_scheduled_before_any_event_arrives(self, session):
        """An expected partition key from a producer's CronPartitionTimetable gets a deadline before arrival."""
        from airflow.sdk import CronPartitionTimetable

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="partitioned_producer", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(name="daily_part", uri="s3://bucket/daily_part", active=AssetActive())
        session.add(asset_model)
        session.flush()

        dl_def = AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="part_sla")
        part_asset = Asset(name="daily_part", uri="s3://bucket/daily_part", deadline=dl_def)

        with DAG(
            dag_id="partitioned_producer",
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC", key_format="%Y-%m-%d"),
            start_date=datetime(2026, 1, 1),
        ) as producer_dag:
            _DummyOperator(task_id="produce", outlets=[part_asset])

        ser_producer = LazyDeserializedDAG(data=DagSerialization.to_dict(producer_dag))
        SerializedDagModel.write_dag(ser_producer, bundle_name="dags-folder", session=session)
        session.flush()

        # Clear the deadline scheduled at write_dag time (for utcnow) to test an explicit window.
        session.execute(delete(Deadline).where(Deadline.asset_id == asset_model.id))
        alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id))
        assert alert is not None
        window_now = timezone.datetime(2026, 11, 15, 8, 0, 0)
        alert.created_at = timezone.datetime(2026, 11, 15, 7, 0, 0)
        session.flush()

        created = Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id, now=window_now)
        assert created == 1

        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert len(deadlines) == 1
        assert deadlines[0].partition_key == "2026-11-15"
        assert deadlines[0].deadline_time == timezone.datetime(2026, 11, 15, 9, 0, 0)

    def test_historical_delivered_partitions_not_rescheduled_on_subsequent_windows(self, session):
        """Delivered historical AssetEvent.partition_key values must not be re-scheduled on later windows."""
        from airflow.models.asset import AssetEvent
        from airflow.sdk import CronPartitionTimetable

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="hist_part_producer", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(name="hist_part", uri="s3://bucket/hist_part", active=AssetActive())
        session.add(asset_model)
        session.flush()

        # Seed previously delivered historical partitions.
        session.add_all(
            [
                AssetEvent(
                    asset_id=asset_model.id,
                    partition_key="2026-11-13",
                    timestamp=timezone.datetime(2026, 11, 13, 8, 30, 0),
                ),
                AssetEvent(
                    asset_id=asset_model.id,
                    partition_key="2026-11-14",
                    timestamp=timezone.datetime(2026, 11, 14, 8, 30, 0),
                ),
            ]
        )
        session.flush()

        dl_def = AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="hist_sla")
        part_asset = Asset(name="hist_part", uri="s3://bucket/hist_part", deadline=dl_def)

        with DAG(
            dag_id="hist_part_producer",
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC", key_format="%Y-%m-%d"),
            start_date=datetime(2026, 1, 1),
        ) as producer_dag:
            _DummyOperator(task_id="produce", outlets=[part_asset])

        ser_producer = LazyDeserializedDAG(data=DagSerialization.to_dict(producer_dag))
        SerializedDagModel.write_dag(ser_producer, bundle_name="dags-folder", session=session)
        session.flush()
        session.execute(delete(Deadline).where(Deadline.asset_id == asset_model.id))
        session.flush()

        # On 2026-11-15 before 09:00, only 2026-11-15 is expected — never 2026-11-13 or 2026-11-14.
        created = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=asset_model.id,
            now=timezone.datetime(2026, 11, 15, 8, 0, 0),
        )
        assert created == 1
        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert [(d.partition_key, d.deadline_time) for d in deadlines] == [
            ("2026-11-15", timezone.datetime(2026, 11, 15, 9, 0, 0))
        ]

        # Once 2026-11-15 arrives, advancing to the 2026-11-16 window schedules only 2026-11-16.
        session.add(
            AssetEvent(
                asset_id=asset_model.id,
                partition_key="2026-11-15",
                timestamp=timezone.datetime(2026, 11, 15, 8, 45, 0),
            )
        )
        session.flush()

        created_next = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=asset_model.id,
            now=timezone.datetime(2026, 11, 16, 8, 0, 0),
        )
        assert created_next == 1
        all_deadlines = session.scalars(
            select(Deadline).where(Deadline.asset_id == asset_model.id).order_by(Deadline.deadline_time.asc())
        ).all()
        assert [(d.partition_key, d.deadline_time) for d in all_deadlines] == [
            ("2026-11-15", timezone.datetime(2026, 11, 15, 9, 0, 0)),
            ("2026-11-16", timezone.datetime(2026, 11, 16, 9, 0, 0)),
        ]

    def test_partition_mapper_on_partitioned_asset_producer_resolves_expected_key(self, session):
        """A PartitionedAssetTimetable producer maps upstream timetable keys through its PartitionMapper."""
        from airflow.models.asset import TaskOutletAssetReference
        from airflow.sdk import CronPartitionTimetable, PartitionedAssetTimetable, StartOfMonthMapper

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add_all(
            [
                DagModel(dag_id="raw_daily_producer", bundle_name="dags-folder", is_stale=False),
                DagModel(dag_id="monthly_rollup_producer", bundle_name="dags-folder", is_stale=False),
            ]
        )
        raw_model = AssetModel(name="raw_daily", uri="s3://bucket/raw_daily", active=AssetActive())
        monthly_model = AssetModel(name="monthly_agg", uri="s3://bucket/monthly_agg", active=AssetActive())
        session.add_all([raw_model, monthly_model])
        session.flush()

        raw_asset = Asset(name="raw_daily", uri="s3://bucket/raw_daily")
        monthly_dl = AssetDeadline(
            cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="month_sla"
        )
        monthly_asset = Asset(name="monthly_agg", uri="s3://bucket/monthly_agg", deadline=monthly_dl)

        with DAG(
            dag_id="raw_daily_producer",
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC", key_format="%Y-%m-%d"),
            start_date=datetime(2026, 1, 1),
        ) as raw_dag:
            _DummyOperator(task_id="produce_raw", outlets=[raw_asset])

        with DAG(
            dag_id="monthly_rollup_producer",
            schedule=PartitionedAssetTimetable(
                assets=raw_asset,
                partition_mapper_config={raw_asset: StartOfMonthMapper(input_format="%Y-%m-%d")},
            ),
            start_date=datetime(2026, 1, 1),
        ) as monthly_dag:
            _DummyOperator(task_id="produce_monthly", outlets=[monthly_asset])

        session.add(
            TaskOutletAssetReference(
                asset_id=raw_model.id, dag_id="raw_daily_producer", task_id="produce_raw"
            )
        )
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(raw_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(monthly_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        session.execute(delete(Deadline).where(Deadline.asset_id == monthly_model.id))
        alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.asset_id == monthly_model.id))
        assert alert is not None
        alert.created_at = timezone.datetime(2026, 11, 15, 7, 0, 0)
        session.flush()

        created = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=monthly_model.id,
            now=timezone.datetime(2026, 11, 15, 8, 0, 0),
        )
        assert created == 1
        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == monthly_model.id)).all()
        assert len(deadlines) == 1
        assert deadlines[0].partition_key == "2026-11"

    def test_unpartitioned_producer_falls_back_to_none_partition_key(self, session):
        """An unpartitioned producer Dag schedules a single deadline with partition_key=None."""
        from airflow.models.asset import AssetEvent

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="unpart_producer", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(name="unpart_asset", uri="s3://bucket/unpart_asset", active=AssetActive())
        session.add(asset_model)
        session.flush()

        session.add(
            AssetEvent(
                asset_id=asset_model.id,
                partition_key="legacy-manual-key",
                timestamp=timezone.datetime(2026, 11, 14, 8, 0, 0),
            )
        )
        session.flush()

        dl_def = AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="unpart_sla")
        unpart_asset = Asset(name="unpart_asset", uri="s3://bucket/unpart_asset", deadline=dl_def)

        with DAG(
            dag_id="unpart_producer",
            schedule="@daily",
            start_date=datetime(2026, 1, 1),
        ) as producer_dag:
            _DummyOperator(task_id="produce", outlets=[unpart_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(producer_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()
        session.execute(delete(Deadline).where(Deadline.asset_id == asset_model.id))
        session.flush()

        created = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=asset_model.id,
            now=timezone.datetime(2026, 11, 15, 8, 0, 0),
        )
        assert created == 1
        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert len(deadlines) == 1
        assert deadlines[0].partition_key is None

    def test_coincident_producer_and_deadline_tick_expects_strictly_previous_partition(self, session):
        """A deadline landing on a producer cron tick expects the strictly previous partition."""
        from airflow.sdk import CronPartitionTimetable

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="coincident_producer", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(
            name="coincident_part", uri="s3://bucket/coincident_part", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        dl_def = AssetDeadline(
            cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="coincident_sla"
        )
        part_asset = Asset(name="coincident_part", uri="s3://bucket/coincident_part", deadline=dl_def)

        with DAG(
            dag_id="coincident_producer",
            schedule=CronPartitionTimetable("0 9 * * *", timezone="UTC", key_format="%Y-%m-%d"),
            start_date=datetime(2026, 1, 1),
        ) as producer_dag:
            _DummyOperator(task_id="produce", outlets=[part_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(producer_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        session.execute(delete(Deadline).where(Deadline.asset_id == asset_model.id))
        alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id))
        assert alert is not None
        alert.created_at = timezone.datetime(2026, 11, 15, 7, 0, 0)
        session.flush()

        created = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=asset_model.id,
            now=timezone.datetime(2026, 11, 15, 8, 0, 0),
        )
        assert created == 1
        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert [(d.partition_key, d.deadline_time) for d in deadlines] == [
            ("2026-11-14", timezone.datetime(2026, 11, 15, 9, 0, 0))
        ]

    def test_missing_variable_interval_skipped_gracefully_during_schedule_and_prune(self, session):
        """Missing VariableInterval is skipped without raising during scheduling or asset event pruning."""
        from airflow.sdk.definitions.deadline import VariableInterval

        broken_asset = AssetModel(name="broken_var_asset", uri="s3://bucket/broken_var", active=AssetActive())
        valid_asset = AssetModel(name="valid_var_asset", uri="s3://bucket/valid_var", active=AssetActive())
        session.add_all([broken_asset, valid_asset])
        session.flush()

        t0 = timezone.utcnow() - timedelta(minutes=10)
        broken_encoded = encode_asset_deadline(
            AssetDeadline(
                interval=VariableInterval("nonexistent_deadline_var"),
                callback=AsyncCallback(_sample_callback),
                name="broken_sla",
            )
        )
        valid_encoded = encode_asset_deadline(
            AssetDeadline(
                interval=timedelta(hours=1),
                callback=AsyncCallback(_sample_callback),
                name="valid_sla",
            )
        )

        broken_alert = DeadlineAlert(
            asset_id=broken_asset.id,
            is_producer=True,
            name="broken_sla",
            reference=broken_encoded["reference"],
            cron=None,
            interval=broken_encoded["interval"],
            callback_def=broken_encoded["callback"],
        )
        broken_alert.created_at = t0
        valid_alert = DeadlineAlert(
            asset_id=valid_asset.id,
            is_producer=True,
            name="valid_sla",
            reference=valid_encoded["reference"],
            cron=None,
            interval=valid_encoded["interval"],
            callback_def=valid_encoded["callback"],
        )
        valid_alert.created_at = t0
        session.add_all([broken_alert, valid_alert])
        session.flush()

        # Scheduling skips the broken alert and still schedules the valid one.
        assert Deadline.schedule_asset_deadlines(session=session, asset_id=broken_asset.id, now=t0) == 0
        assert Deadline.schedule_asset_deadlines(session=session, now=t0) == 1
        assert session.scalar(select(Deadline).where(Deadline.asset_id == broken_asset.id)) is None
        assert session.scalar(select(Deadline).where(Deadline.asset_id == valid_asset.id)) is not None

        # Registering an asset event triggers prune_asset_deadlines -> schedule_asset_deadlines; must not raise.
        AssetManager.register_asset_change(
            asset=Asset(name="broken_var_asset", uri="s3://bucket/broken_var"),
            session=session,
        )
        assert session.scalar(select(Deadline).where(Deadline.asset_id == broken_asset.id)) is None

    @mock.patch(
        "airflow.serialization.definitions.deadline.SerializedVariableInterval.resolve",
        autospec=True,
        side_effect=RuntimeError(PROHIBIT_COMMIT_ERROR_MESSAGE),
    )
    def test_prohibit_commit_error_reraised_on_interval_resolution(self, _mock_resolve, session):
        """RuntimeError from prohibit_commit must propagate instead of being swallowed."""
        from airflow.sdk.definitions.deadline import VariableInterval

        asset_model = AssetModel(name="commit_guard_asset", uri="s3://bucket/cg_asset", active=AssetActive())
        session.add(asset_model)
        session.flush()

        encoded = encode_asset_deadline(
            AssetDeadline(
                interval=VariableInterval("any_var"),
                callback=AsyncCallback(_sample_callback),
                name="cg_sla",
            )
        )
        alert = DeadlineAlert(
            asset_id=asset_model.id,
            is_producer=True,
            name="cg_sla",
            reference=encoded["reference"],
            cron=None,
            interval=encoded["interval"],
            callback_def=encoded["callback"],
        )
        session.add(alert)
        session.flush()

        with pytest.raises(RuntimeError, match=PROHIBIT_COMMIT_ERROR_MESSAGE):
            Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id)

    @mock.patch("airflow.models.deadline.with_row_locks", autospec=True, side_effect=with_row_locks)
    def test_schedule_asset_deadlines_locks_alert_rows(self, mock_with_row_locks, session):
        """schedule_asset_deadlines must lock DeadlineAlert rows with skip_locked=True, key_share=False."""
        asset_model = AssetModel(name="locked_asset", uri="s3://bucket/locked_asset", active=AssetActive())
        session.add(asset_model)
        session.flush()

        encoded = encode_asset_deadline(
            AssetDeadline(
                interval=timedelta(hours=1), callback=AsyncCallback(_sample_callback), name="lock_sla"
            )
        )
        alert = DeadlineAlert(
            asset_id=asset_model.id,
            is_producer=True,
            name="lock_sla",
            reference=encoded["reference"],
            cron=None,
            interval=encoded["interval"],
            callback_def=encoded["callback"],
        )
        session.add(alert)
        session.flush()

        Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id)
        mock_with_row_locks.assert_called_once_with(
            mock.ANY,
            of=DeadlineAlert,
            session=session,
            skip_locked=True,
            key_share=False,
        )

    def test_frequent_deadline_cron_does_not_retrigger_for_already_landed_partition(self, session):
        """A deadline cron faster than the producer must not schedule a deadline for a landed partition."""
        from airflow.models.asset import AssetEvent
        from airflow.sdk import CronPartitionTimetable

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="every_3m_producer", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(name="freq_part", uri="s3://bucket/freq_part", active=AssetActive())
        session.add(asset_model)
        session.flush()

        dl_def = AssetDeadline(cron="* * * * *", callback=AsyncCallback(_sample_callback), name="freq_sla")
        part_asset = Asset(name="freq_part", uri="s3://bucket/freq_part", deadline=dl_def)

        with DAG(
            dag_id="every_3m_producer",
            schedule=CronPartitionTimetable("*/3 * * * *", timezone="UTC", key_format="%Y-%m-%dT%H:%M"),
            start_date=datetime(2026, 1, 1),
        ) as producer_dag:
            _DummyOperator(task_id="produce", outlets=[part_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(producer_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()
        session.execute(delete(Deadline).where(Deadline.asset_id == asset_model.id))
        session.flush()

        # Partition 00:00 landed at 00:00:10.
        session.add(
            AssetEvent(
                asset_id=asset_model.id,
                partition_key="2026-11-15T00:00",
                timestamp=timezone.datetime(2026, 11, 15, 0, 0, 10),
            )
        )
        session.flush()

        # At 00:01:30, next deadline tick is 00:02:00 (prev_dt=00:01:00). Partition 00:00 already landed.
        created = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=asset_model.id,
            now=timezone.datetime(2026, 11, 15, 0, 1, 30),
        )
        assert created == 0
        assert session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all() == []

        # At 00:03:30 (deadline 00:04:00), partition 00:03 has NOT arrived yet, so it IS scheduled.
        created_next = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=asset_model.id,
            now=timezone.datetime(2026, 11, 15, 0, 3, 30),
        )
        assert created_next == 1
        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert [(d.partition_key, d.deadline_time) for d in deadlines] == [
            ("2026-11-15T00:03", timezone.datetime(2026, 11, 15, 0, 4, 0))
        ]


class TestPartitionedAssetTimetableRunDeadline:
    def test_multi_asset_run_deadline_stored_at_dag_level(self, session):
        from airflow.sdk import DAG, Asset, PartitionedAssetTimetable
        from airflow.sdk.bases.operator import BaseOperator

        class _DummyOperator(BaseOperator):
            def execute(self, context):
                pass

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="multi_asset_consumer", bundle_name="dags-folder", is_stale=False))
        orders = AssetModel(name="orders_daily", uri="s3://bucket/orders_daily", active=AssetActive())
        customers = AssetModel(
            name="customers_daily", uri="s3://bucket/customers_daily", active=AssetActive()
        )
        session.add_all([orders, customers])
        session.flush()

        sdk_orders = Asset(name="orders_daily", uri="s3://bucket/orders_daily")
        sdk_customers = Asset(name="customers_daily", uri="s3://bucket/customers_daily")
        run_dl = AssetDeadline(
            interval=timedelta(hours=8), callback=AsyncCallback(_sample_callback), name="run_sla"
        )

        with DAG(
            dag_id="multi_asset_consumer",
            schedule=PartitionedAssetTimetable(assets=sdk_orders & sdk_customers, run_deadline=run_dl),
            start_date=datetime(2026, 1, 1),
        ) as dag:
            _DummyOperator(task_id="join_assets")

        ser_dag = LazyDeserializedDAG(data=DagSerialization.to_dict(dag))
        SerializedDagModel.write_dag(ser_dag, bundle_name="dags-folder", session=session)
        session.flush()

        alerts = session.scalars(select(DeadlineAlert).where(DeadlineAlert.name == "run_sla")).all()
        assert len(alerts) == 1
        assert alerts[0].asset_id is None
        assert alerts[0].serialized_dag_id is not None
        assert alerts[0].is_producer is False

    def test_run_deadline_handle_miss_without_dagrun(self, session):
        """handle_miss on a run_deadline (asset_id=None, dagrun_id=None) queues callback without crashing."""
        from airflow.sdk import DAG, Asset, PartitionedAssetTimetable

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="run_deadline_miss_dag", bundle_name="dags-folder", is_stale=False))
        orders = AssetModel(name="rd_orders", uri="s3://bucket/rd_orders", active=AssetActive())
        session.add(orders)
        session.flush()

        sdk_orders = Asset(name="rd_orders", uri="s3://bucket/rd_orders")
        run_dl = AssetDeadline(
            interval=timedelta(hours=4), callback=AsyncCallback(_sample_callback), name="run_miss_sla"
        )

        with DAG(
            dag_id="run_deadline_miss_dag",
            schedule=PartitionedAssetTimetable(assets=sdk_orders, run_deadline=run_dl),
            start_date=datetime(2026, 1, 1),
        ) as dag:
            _DummyOperator(task_id="consume")

        ser_dag = LazyDeserializedDAG(data=DagSerialization.to_dict(dag))
        SerializedDagModel.write_dag(ser_dag, bundle_name="dags-folder", session=session)
        session.flush()

        dl = session.scalar(select(Deadline).where(Deadline.asset_id.is_(None), Deadline.dagrun_id.is_(None)))
        assert dl is not None

        dl.handle_miss(session=session)
        session.flush()

        assert dl.missed is True
        assert dl.callback.state == CallbackState.QUEUED
        assert dl.callback.trigger is not None
        assert dl.callback.trigger.dag_id == "run_deadline_miss_dag"
        ctx = dl.callback.data["kwargs"]["context"]
        assert ctx["dag_id"] == "run_deadline_miss_dag"
        assert ctx["deadline"]["id"] == str(dl.id)
        trigger_kwargs = dl.callback.trigger.kwargs["callback_kwargs"]
        assert trigger_kwargs["context"]["dag_id"] == "run_deadline_miss_dag"

    def test_partitioned_run_deadline_satisfied_by_partitioned_dagrun(self, session):
        """Partitioned DagRun with logical_date=None satisfies run_deadline for its partition_key."""
        from airflow.models.dagrun import DagRun
        from airflow.sdk import DAG, Asset, CronPartitionTimetable, PartitionedAssetTimetable
        from airflow.sdk.bases.operator import BaseOperator
        from airflow.utils.state import DagRunState
        from airflow.utils.types import DagRunTriggeredByType, DagRunType

        class _DummyOperator(BaseOperator):
            def execute(self, context):
                pass

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="part_prod_for_rd", bundle_name="dags-folder", is_stale=False))
        session.add(DagModel(dag_id="part_cons_with_rd", bundle_name="dags-folder", is_stale=False))
        from airflow.models.asset import TaskOutletAssetReference

        orders = AssetModel(name="part_rd_orders", uri="s3://bucket/part_rd_orders", active=AssetActive())
        session.add(orders)
        session.flush()
        session.add(
            TaskOutletAssetReference(asset_id=orders.id, dag_id="part_prod_for_rd", task_id="produce")
        )
        session.flush()

        sdk_orders = Asset(name="part_rd_orders", uri="s3://bucket/part_rd_orders")

        with DAG(
            dag_id="part_prod_for_rd",
            schedule=CronPartitionTimetable("0 8 * * *", timezone="UTC"),
            start_date=datetime(2026, 1, 1),
        ) as prod_dag:
            _DummyOperator(task_id="produce", outlets=[sdk_orders])

        run_dl = AssetDeadline(
            cron="0 10 * * *", callback=AsyncCallback(_sample_callback), name="part_run_sla"
        )
        with DAG(
            dag_id="part_cons_with_rd",
            schedule=PartitionedAssetTimetable(assets=sdk_orders, run_deadline=run_dl),
            start_date=datetime(2026, 1, 1),
        ) as cons_dag:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(prod_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(cons_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        dl = session.scalar(select(Deadline).where(Deadline.asset_id.is_(None), Deadline.dagrun_id.is_(None)))
        assert dl is not None
        assert dl.partition_key is not None
        part_key = dl.partition_key

        # Simulate a partitioned asset-triggered DagRun (logical_date=None, matching partition_key)
        dr = DagRun(
            dag_id="part_cons_with_rd",
            run_id=f"asset_triggered__{part_key}",
            run_type=DagRunType.ASSET_TRIGGERED,
            triggered_by=DagRunTriggeredByType.ASSET,
            logical_date=None,
            partition_key=part_key,
            state=DagRunState.QUEUED,
        )
        dr.created_at = dl.deadline_time - timedelta(minutes=15)
        session.add(dr)
        session.flush()

        # handle_miss sees the matching partitioned DagRun and deletes the deadline without queuing a miss
        dl.handle_miss(session=session)
        session.flush()

        assert session.get(Deadline, dl.id) is None

    def test_pooled_alerts_do_not_duplicate_deadline_after_dag_edit(self, session):
        """Editing one pooled producer Dag does not cause the sibling alert to create a duplicate deadline."""
        from airflow.sdk import DAG, Asset
        from airflow.sdk.bases.operator import BaseOperator

        class _DummyOperator(BaseOperator):
            def execute(self, context):
                pass

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="pool_prod_a", bundle_name="dags-folder", is_stale=False))
        session.add(DagModel(dag_id="pool_prod_b", bundle_name="dags-folder", is_stale=False))
        shared_asset = AssetModel(
            name="pooled_edit_asset", uri="s3://bucket/pooled_edit", active=AssetActive()
        )
        session.add(shared_asset)
        session.flush()

        cb = AsyncCallback(_sample_callback)
        asset_with_dl = Asset(
            name="pooled_edit_asset",
            uri="s3://bucket/pooled_edit",
            deadline=AssetDeadline(interval=timedelta(hours=2), callback=cb, name="shared_contract"),
        )

        with DAG(dag_id="pool_prod_a", schedule=None, start_date=datetime(2026, 1, 1)) as dag_a_v1:
            _DummyOperator(task_id="task_v1", outlets=[asset_with_dl])
        with DAG(dag_id="pool_prod_b", schedule=None, start_date=datetime(2026, 1, 1)) as dag_b:
            _DummyOperator(task_id="task_b", outlets=[asset_with_dl])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_a_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_b)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        initial_dls = session.scalars(select(Deadline).where(Deadline.asset_id == shared_asset.id)).all()
        assert len(initial_dls) == 1
        target_time = initial_dls[0].deadline_time

        # Edit pool_prod_a's task so it creates a new SerializedDagModel version & new DeadlineAlert
        with DAG(dag_id="pool_prod_a", schedule=None, start_date=datetime(2026, 1, 1)) as dag_a_v2:
            _DummyOperator(task_id="task_v2_edited", outlets=[asset_with_dl])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_a_v2)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        # Re-run scheduling pass even with alerts ordered in reverse (pool_prod_b first)
        Deadline.schedule_asset_deadlines(
            session=session, asset_id=shared_asset.id, now=target_time - timedelta(minutes=5)
        )
        session.flush()

        final_dls = session.scalars(select(Deadline).where(Deadline.asset_id == shared_asset.id)).all()
        assert len(final_dls) == 1

    def test_partition_mapper_config_with_asset_deadline_serializes_roundtrip(self, session):
        """Asset with deadline as partition_mapper_config key survives serialization and deserialization."""
        from airflow.sdk import PartitionedAssetTimetable, StartOfMonthMapper

        dl = AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="keyed_sla")
        keyed_asset = Asset(name="keyed_asset", uri="s3://bucket/keyed_asset", deadline=dl)

        with DAG(
            dag_id="keyed_mapper_dag",
            schedule=PartitionedAssetTimetable(
                assets=keyed_asset,
                partition_mapper_config={keyed_asset: StartOfMonthMapper(input_format="%Y-%m-%d")},
            ),
            start_date=datetime(2026, 1, 1),
        ) as dag:
            _DummyOperator(task_id="run")

        serialized = DagSerialization.to_dict(dag)
        deserialized = DagSerialization.from_dict(serialized)
        assert deserialized.timetable.partition_mapper_config


class TestAssetDeadlineSyncAndMissChecks:
    def test_decode_asset_deadline_rejects_sync_callback(self):
        from airflow.sdk import SyncCallback
        from airflow.sdk.serde import serialize
        from airflow.serialization.decoders import decode_asset_deadline

        payload = {
            "name": "bad",
            "cron": "0 9 * * *",
            "interval": None,
            "callback": serialize(SyncCallback("unit.models.test_asset_deadline._sample_callback")),
        }
        with pytest.raises(ValueError, match="AssetDeadline callback must be `AsyncCallback`"):
            decode_asset_deadline(payload)

    def test_inplace_write_dag_syncs_and_removes_stale_alerts(self, session):
        """In-place SerializedDagModel.write_dag syncs new/changed/removed AssetDeadlines."""
        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="inplace_sync_dag", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(name="inplace_asset", uri="s3://bucket/inplace_asset", active=AssetActive())
        session.add(asset_model)
        session.flush()

        # 1. Initial write with cron 09:00.
        dl_v1 = AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="sla_v1")
        asset_v1 = Asset(name="inplace_asset", uri="s3://bucket/inplace_asset", deadline=dl_v1)
        with DAG(dag_id="inplace_sync_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as dag_v1:
            _DummyOperator(task_id="produce", outlets=[asset_v1])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()
        alerts = session.scalars(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)).all()
        assert len(alerts) == 1
        assert alerts[0].cron == "0 9 * * *"
        assert session.scalar(select(Deadline).where(Deadline.asset_id == asset_model.id)) is not None

        # 2. In-place update (no TaskInstances) changes cron to 10:00.
        dl_v2 = AssetDeadline(cron="0 10 * * *", callback=AsyncCallback(_sample_callback), name="sla_v2")
        asset_v2 = Asset(name="inplace_asset", uri="s3://bucket/inplace_asset", deadline=dl_v2)
        with DAG(dag_id="inplace_sync_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as dag_v2:
            _DummyOperator(task_id="produce", outlets=[asset_v2])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v2)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()
        alerts = session.scalars(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)).all()
        assert len(alerts) == 1
        assert alerts[0].cron == "0 10 * * *"
        pending_deadlines = session.scalars(
            select(Deadline).where(Deadline.asset_id == asset_model.id, ~Deadline.missed)
        ).all()
        assert len(pending_deadlines) == 1
        assert pending_deadlines[0].deadline_alert_id == alerts[0].id

        # Also add a historical missed deadline to verify it is NOT deleted when the alert is removed.
        missed_dl = Deadline(
            deadline_time=timezone.utcnow() - timedelta(hours=1),
            callback=AsyncCallback(_sample_callback),
            asset_id=asset_model.id,
            deadline_alert_id=alerts[0].id,
        )
        missed_dl.missed = True
        session.add(missed_dl)
        session.flush()

        # 3. In-place update removes the AssetDeadline completely while missed_dl is unresolved.
        v2_alert_id = alerts[0].id
        asset_v3 = Asset(name="inplace_asset", uri="s3://bucket/inplace_asset")
        with DAG(dag_id="inplace_sync_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as dag_v3:
            _DummyOperator(task_id="produce", outlets=[asset_v3])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v3)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()
        retired_alerts = session.scalars(
            select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)
        ).all()
        assert len(retired_alerts) == 1
        assert retired_alerts[0].id == v2_alert_id
        assert retired_alerts[0].is_retired is True
        assert (
            session.scalars(
                select(Deadline).where(Deadline.asset_id == asset_model.id, ~Deadline.missed)
            ).all()
            == []
        )
        assert Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id) == 0
        persisted_missed = session.get(Deadline, missed_dl.id)
        assert persisted_missed is not None
        assert persisted_missed.deadline_alert_id == v2_alert_id

        # Once resolved, a subsequent sync still retains the retired alert row for attribution.
        persisted_missed.resolved_at = timezone.utcnow()
        session.flush()
        SerializedDagModel._sync_asset_deadlines(
            dag=LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v3)),
            serialized_dag=session.scalar(
                select(SerializedDagModel).where(SerializedDagModel.dag_id == "inplace_sync_dag")
            ),
            session=session,
        )
        session.flush()
        retained_alerts = session.scalars(
            select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)
        ).all()
        assert len(retained_alerts) == 1
        assert retained_alerts[0].id == v2_alert_id
        assert retained_alerts[0].is_retired is True
        persisted_missed = session.get(Deadline, missed_dl.id)
        assert persisted_missed is not None
        assert persisted_missed.deadline_alert_id == v2_alert_id

    def test_new_version_write_and_latest_version_scheduling(self, session):
        """New Dag versions clean up removed alerts and scheduling ignores non-latest SerializedDagModel alerts."""
        from airflow.utils.state import DagRunState
        from airflow.utils.types import DagRunTriggeredByType, DagRunType

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="versioned_sync_dag", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(
            name="versioned_asset", uri="s3://bucket/versioned_asset", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        dl_v1 = AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="v1_sla")
        asset_v1 = Asset(name="versioned_asset", uri="s3://bucket/versioned_asset", deadline=dl_v1)
        with DAG(dag_id="versioned_sync_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as dag_v1:
            _DummyOperator(task_id="produce", outlets=[asset_v1])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        v1_sdag = session.scalar(
            select(SerializedDagModel).where(SerializedDagModel.dag_id == "versioned_sync_dag")
        )
        assert v1_sdag is not None
        assert (
            len(session.scalars(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)).all())
            == 1
        )

        # Create a run on v1 so writing dag_v2 inserts a new version rather than updating v1 in-place.
        logical_date = timezone.datetime(2026, 1, 2)
        v1_sdag.dag.create_dagrun(
            run_id="run_v1",
            logical_date=logical_date,
            run_after=logical_date,
            state=DagRunState.RUNNING,
            run_type=DagRunType.MANUAL,
            triggered_by=DagRunTriggeredByType.TEST,
            session=session,
        )
        session.flush()

        # Create a new Dag version without the AssetDeadline.
        asset_v2 = Asset(name="versioned_asset", uri="s3://bucket/versioned_asset")
        with DAG(dag_id="versioned_sync_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as dag_v2:
            _DummyOperator(task_id="produce", outlets=[asset_v2])
            _DummyOperator(task_id="extra")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v2)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        # Old v1 alert and its pending deadline are cleaned up.
        assert (
            session.scalars(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)).all() == []
        )
        assert session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all() == []

        # Even if a stale DeadlineAlert row remains attached to non-latest v1_sdag, schedule_asset_deadlines skips it.
        encoded_stale = encode_asset_deadline(dl_v1)
        stale_alert = DeadlineAlert(
            serialized_dag_id=v1_sdag.id,
            asset_id=asset_model.id,
            is_producer=True,
            name="stale_v1_sla",
            reference=encoded_stale["reference"],
            cron="0 9 * * *",
            interval=None,
            callback_def=encoded_stale["callback"],
        )
        session.add(stale_alert)
        session.flush()

        assert Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id) == 0
        assert session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all() == []

    @pytest.mark.parametrize(
        ("partition_key", "event_offset", "expect_satisfied"),
        [
            pytest.param(None, timedelta(minutes=-30), True, id="unpartitioned_in_cron_window"),
            pytest.param(None, timedelta(hours=-25), False, id="unpartitioned_before_prev_cron"),
            pytest.param(None, timedelta(minutes=5), False, id="unpartitioned_after_deadline"),
            pytest.param("2026-11-15", timedelta(minutes=-10), True, id="partitioned_matching_key"),
            pytest.param("2026-11-15", timedelta(minutes=5), False, id="partitioned_after_deadline"),
        ],
    )
    def test_handle_miss_checks_satisfying_cron_asset_event(
        self, session, partition_key, event_offset, expect_satisfied
    ):
        """handle_miss deletes pending cron asset deadline when matching AssetEvent already landed."""
        from airflow.models.asset import AssetEvent

        asset_model = AssetModel(
            name=f"cron_check_{partition_key}_{event_offset.total_seconds()}",
            uri=f"s3://bucket/cron_check_{partition_key}_{event_offset.total_seconds()}",
            active=AssetActive(),
        )
        session.add(asset_model)
        session.flush()

        encoded = encode_asset_deadline(
            AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="cron_check")
        )
        alert = DeadlineAlert(
            asset_id=asset_model.id,
            is_producer=True,
            name="cron_check",
            reference=encoded["reference"],
            cron="0 9 * * *",
            interval=None,
            callback_def=encoded["callback"],
        )
        session.add(alert)
        session.flush()

        due_time = timezone.datetime(2026, 11, 15, 9, 0, 0)
        dl = Deadline(
            deadline_time=due_time,
            callback=_decode_deadline_callback(alert.callback_def),
            asset_id=asset_model.id,
            partition_key=partition_key,
            deadline_alert_id=alert.id,
        )
        session.add(dl)
        session.flush()

        session.add(
            AssetEvent(
                asset_id=asset_model.id,
                partition_key=partition_key,
                timestamp=due_time + event_offset,
            )
        )
        session.flush()

        dl_id = dl.id
        dl.handle_miss(session=session)
        session.flush()

        persisted = session.get(Deadline, dl_id)
        if expect_satisfied:
            assert persisted is None
            assert session.scalars(select(Callback)).all() == []
        else:
            assert persisted is not None
            assert persisted.missed is True
            assert persisted.callback.state == CallbackState.QUEUED

    def test_handle_miss_interval_ignores_anchor_event_and_accepts_new_event(self, session):
        """handle_miss ignores the anchor AssetEvent at (deadline_time - interval) and deletes on a new event."""
        from airflow.models.asset import AssetEvent

        asset_model = AssetModel(
            name="interval_check", uri="s3://bucket/interval_check", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        t_anchor = timezone.datetime(2026, 11, 15, 6, 0, 0)
        due_time = t_anchor + timedelta(hours=2)
        encoded = encode_asset_deadline(
            AssetDeadline(interval=timedelta(hours=2), callback=AsyncCallback(_sample_callback))
        )
        alert = DeadlineAlert(
            asset_id=asset_model.id,
            is_producer=True,
            reference=encoded["reference"],
            cron=None,
            interval=encoded["interval"],
            callback_def=encoded["callback"],
        )
        session.add(alert)
        session.flush()

        # Only the anchor event exists: must NOT satisfy the deadline.
        session.add(AssetEvent(asset_id=asset_model.id, timestamp=t_anchor))
        dl_missed = Deadline(
            deadline_time=due_time,
            callback=_decode_deadline_callback(alert.callback_def),
            asset_id=asset_model.id,
            deadline_alert_id=alert.id,
        )
        session.add(dl_missed)
        session.flush()

        dl_missed.handle_miss(session=session)
        session.flush()
        assert dl_missed.missed is True

        # A new event inside (t_anchor, due_time] satisfies a second deadline.
        session.add(AssetEvent(asset_id=asset_model.id, timestamp=t_anchor + timedelta(hours=1)))
        dl_satisfied = Deadline(
            deadline_time=due_time,
            callback=_decode_deadline_callback(alert.callback_def),
            asset_id=asset_model.id,
            deadline_alert_id=alert.id,
        )
        session.add(dl_satisfied)
        session.flush()

        satisfied_id = dl_satisfied.id
        dl_satisfied.handle_miss(session=session)
        session.flush()
        assert session.get(Deadline, satisfied_id) is None

    @mock.patch("airflow.models.deadline.with_row_locks", autospec=True, side_effect=with_row_locks)
    def test_prune_asset_deadlines_locks_late_deadlines(self, mock_with_row_locks, session):
        """prune_asset_deadlines must lock late_deadlines with skip_locked=True, key_share=False."""
        from airflow.models.asset import AssetEvent

        asset_model = AssetModel(
            name="late_lock_asset", uri="s3://bucket/late_lock_asset", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        event = AssetEvent(asset_id=asset_model.id, timestamp=timezone.utcnow())
        session.add(event)
        session.flush()

        Deadline.prune_asset_deadlines(session=session, asset_event=event)
        mock_with_row_locks.assert_any_call(
            mock.ANY,
            of=Deadline,
            session=session,
            skip_locked=True,
            key_share=False,
        )

    def test_inplace_dag_deadline_update_preserves_asset_and_run_alerts(self, session):
        """Editing or removing a Dag's own deadline= in-place preserves asset and run_deadline alerts and Deadlines."""
        from airflow.sdk import PartitionedAssetTimetable

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="inplace_preserve_assets_dag", bundle_name="dags-folder", is_stale=False))
        in_asset_model = AssetModel(
            name="inplace_in_asset", uri="s3://bucket/inplace_in_asset", active=AssetActive()
        )
        out_asset_model = AssetModel(
            name="inplace_out_asset", uri="s3://bucket/inplace_out_asset", active=AssetActive()
        )
        session.add_all([in_asset_model, out_asset_model])
        session.flush()

        in_asset = Asset(name="inplace_in_asset", uri="s3://bucket/inplace_in_asset")
        out_asset = Asset(
            name="inplace_out_asset",
            uri="s3://bucket/inplace_out_asset",
            deadline=AssetDeadline(
                cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="out_sla"
            ),
        )
        run_dl = AssetDeadline(cron="0 10 * * *", callback=AsyncCallback(_sample_callback), name="run_sla")

        with DAG(
            dag_id="inplace_preserve_assets_dag",
            schedule=PartitionedAssetTimetable(assets=in_asset, run_deadline=run_dl),
            start_date=datetime(2026, 1, 1),
            deadline=DagDeadlineAlert(
                reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                interval=timedelta(hours=1),
                callback=AsyncCallback(_sample_callback),
                name="dag_v1_sla",
            ),
        ) as dag_v1:
            _DummyOperator(task_id="produce", outlets=[out_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        dag_alert_v1 = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == "dag_v1_sla"))
        asset_alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == "out_sla"))
        run_alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == "run_sla"))
        assert dag_alert_v1 is not None
        assert asset_alert is not None
        assert run_alert is not None

        asset_deadline = session.scalar(select(Deadline).where(Deadline.deadline_alert_id == asset_alert.id))
        run_deadline = session.scalar(select(Deadline).where(Deadline.deadline_alert_id == run_alert.id))
        assert asset_deadline is not None
        assert run_deadline is not None

        dag_alert_v1_id = dag_alert_v1.id
        asset_alert_id = asset_alert.id
        run_alert_id = run_alert.id
        asset_deadline_id = asset_deadline.id
        run_deadline_id = run_deadline.id

        # Edit Dag-level deadline= in-place (no TaskInstances).
        with DAG(
            dag_id="inplace_preserve_assets_dag",
            schedule=PartitionedAssetTimetable(assets=in_asset, run_deadline=run_dl),
            start_date=datetime(2026, 1, 1),
            deadline=DagDeadlineAlert(
                reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                interval=timedelta(hours=2),
                callback=AsyncCallback(_sample_callback),
                name="dag_v2_sla",
            ),
        ) as dag_v2:
            _DummyOperator(task_id="produce", outlets=[out_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v2)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        assert session.get(DeadlineAlert, dag_alert_v1_id) is None
        dag_alert_v2 = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == "dag_v2_sla"))
        assert dag_alert_v2 is not None
        dag_alert_v2_id = dag_alert_v2.id

        preserved_asset_alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == "out_sla"))
        preserved_run_alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.name == "run_sla"))
        assert preserved_asset_alert is not None
        assert preserved_asset_alert.id == asset_alert_id
        assert preserved_run_alert is not None
        assert preserved_run_alert.id == run_alert_id

        preserved_asset_dl = session.get(Deadline, asset_deadline_id)
        preserved_run_dl = session.get(Deadline, run_deadline_id)
        assert preserved_asset_dl is not None
        assert preserved_asset_dl.deadline_alert_id == asset_alert_id
        assert preserved_run_dl is not None
        assert preserved_run_dl.deadline_alert_id == run_alert_id

        # Removing Dag-level deadline= in-place deletes Dag-level alert while still preserving asset alerts.
        with DAG(
            dag_id="inplace_preserve_assets_dag",
            schedule=PartitionedAssetTimetable(assets=in_asset, run_deadline=run_dl),
            start_date=datetime(2026, 1, 1),
        ) as dag_v3:
            _DummyOperator(task_id="produce", outlets=[out_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v3)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        assert session.get(DeadlineAlert, dag_alert_v2_id) is None
        assert session.get(DeadlineAlert, asset_alert_id) is not None
        assert session.get(DeadlineAlert, run_alert_id) is not None
        assert session.get(Deadline, asset_deadline_id) is not None
        assert session.get(Deadline, run_deadline_id) is not None

    @pytest.mark.parametrize(
        "run_deadline",
        [
            pytest.param(
                AssetDeadline(cron="0 10 * * *", callback=AsyncCallback(_sample_callback), name="run_cron"),
                id="asset_schedule_deadline",
            ),
            pytest.param(
                AssetDeadline(
                    interval=timedelta(hours=4),
                    callback=AsyncCallback(_sample_callback),
                    name="run_interval",
                ),
                id="asset_last_event_deadline",
            ),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats.incr", autospec=True)
    def test_create_dagrun_skips_asset_and_run_deadline_alerts(
        self, mock_stats_incr, run_deadline, session, caplog
    ):
        """Creating a DagRun on a Dag with both deadline= and asset/run_deadline alerts skips asset alerts cleanly."""
        from airflow.sdk import PartitionedAssetTimetable
        from airflow.utils.state import DagRunState
        from airflow.utils.types import DagRunTriggeredByType, DagRunType

        dag_id = f"mixed_deadlines_{run_deadline.name}"
        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id=dag_id, bundle_name="dags-folder", is_stale=False))
        in_asset_model = AssetModel(
            name=f"in_{run_deadline.name}", uri=f"s3://bucket/in_{run_deadline.name}", active=AssetActive()
        )
        out_asset_model = AssetModel(
            name=f"out_{run_deadline.name}", uri=f"s3://bucket/out_{run_deadline.name}", active=AssetActive()
        )
        session.add_all([in_asset_model, out_asset_model])
        session.flush()

        in_asset = Asset(name=f"in_{run_deadline.name}", uri=f"s3://bucket/in_{run_deadline.name}")
        out_asset = Asset(
            name=f"out_{run_deadline.name}",
            uri=f"s3://bucket/out_{run_deadline.name}",
            deadline=AssetDeadline(
                cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="out_sla"
            ),
        )

        with DAG(
            dag_id=dag_id,
            schedule=PartitionedAssetTimetable(assets=in_asset, run_deadline=run_deadline),
            start_date=datetime(2026, 1, 1),
            deadline=DagDeadlineAlert(
                reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                interval=timedelta(hours=1),
                callback=AsyncCallback(_sample_callback),
                name="dagrun_sla",
            ),
        ) as dag:
            _DummyOperator(task_id="produce", outlets=[out_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        sdag = session.scalar(select(SerializedDagModel).where(SerializedDagModel.dag_id == dag_id))
        assert sdag is not None
        assert len(sdag.deadline_alerts) == 3

        dagrun_alert = next(a for a in sdag.deadline_alerts if a.name == "dagrun_sla")
        logical_date = timezone.datetime(2026, 1, 2, 12, 0, 0)

        with caplog.at_level("WARNING", logger="airflow.serialization.definitions.dag"):
            dag_run = sdag.dag.create_dagrun(
                run_id=f"manual_{run_deadline.name}",
                logical_date=logical_date,
                run_after=logical_date,
                state=DagRunState.QUEUED,
                run_type=DagRunType.MANUAL,
                triggered_by=DagRunTriggeredByType.TEST,
                session=session,
            )
            session.flush()

        assert dag_run is not None
        run_deadlines = session.scalars(select(Deadline).where(Deadline.dagrun_id == dag_run.id)).all()
        assert len(run_deadlines) == 1
        assert run_deadlines[0].deadline_alert_id == dagrun_alert.id
        assert "skipping deadline alert because creating its deadline failed" not in caplog
        incr_stats = [call.args[0] for call in mock_stats_incr.call_args_list if call.args]
        assert "deadline_alerts.deadline_creation_failed" not in incr_stats
        mock_stats_incr.assert_any_call("deadline_alerts.deadline_created", tags={"dag_id": dag_id})

    def test_consumer_cron_edit_with_unresolved_late_window_preserves_attribution_and_on_resolve(
        self, session, time_machine
    ):
        """Editing a consumer's cron reassigns unresolved late deadlines, fires on_resolve, and stops old cron."""
        from airflow.models.asset import AssetEvent

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="consumer_cron_edit_dag", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(
            name="consumer_edit_asset", uri="s3://bucket/consumer_edit_asset", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        t0 = timezone.datetime(2026, 11, 15, 8, 0, 0)
        time_machine.move_to(t0, tick=False)

        dl_v1 = AssetDeadline(
            cron="0 9 * * *",
            callback=AsyncCallback(_sample_callback),
            on_resolve=AsyncCallback(_resolve_callback),
            name="consumer_sla",
        )
        with DAG(
            dag_id="consumer_cron_edit_dag",
            schedule=Asset(name="consumer_edit_asset", uri="s3://bucket/consumer_edit_asset", deadline=dl_v1),
            start_date=datetime(2026, 1, 1),
        ) as dag_v1:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        alert_v1 = session.scalar(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id))
        assert alert_v1 is not None
        assert alert_v1.is_producer is False

        pending_v1 = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert len(pending_v1) == 1
        assert pending_v1[0].deadline_time == timezone.datetime(2026, 11, 15, 9, 0, 0)

        # Miss the 09:00 window and schedule the next 09:00 window as pending.
        t_miss = timezone.datetime(2026, 11, 15, 9, 5, 0)
        time_machine.move_to(t_miss, tick=False)
        late_dl = pending_v1[0]
        late_dl.handle_miss(session=session)
        session.flush()
        assert late_dl.missed is True
        assert late_dl.resolved_at is None
        assert late_dl.deadline_alert is alert_v1

        Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id, now=t_miss)
        session.flush()
        old_pending = session.scalar(
            select(Deadline).where(Deadline.asset_id == asset_model.id, ~Deadline.missed)
        )
        assert old_pending is not None
        assert old_pending.deadline_time == timezone.datetime(2026, 11, 16, 9, 0, 0)

        # Edit the consumer's cron to 10:00 while late_dl is still unresolved.
        t_edit = timezone.datetime(2026, 11, 15, 9, 10, 0)
        time_machine.move_to(t_edit, tick=False)
        dl_v2 = AssetDeadline(
            cron="0 10 * * *",
            callback=AsyncCallback(_sample_callback),
            on_resolve=AsyncCallback(_resolve_callback),
            name="consumer_sla",
        )
        with DAG(
            dag_id="consumer_cron_edit_dag",
            schedule=Asset(name="consumer_edit_asset", uri="s3://bucket/consumer_edit_asset", deadline=dl_v2),
            start_date=datetime(2026, 1, 1),
        ) as dag_v2:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v2)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        alerts = session.scalars(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id)).all()
        assert len(alerts) == 1
        alert_v2 = alerts[0]
        assert alert_v2.cron == "0 10 * * *"
        assert alert_v2.is_retired is False

        # Old pending 09:00 window was removed; only the new 10:00 window is scheduled.
        assert session.get(Deadline, old_pending.id) is None
        new_pending = session.scalars(
            select(Deadline).where(Deadline.asset_id == asset_model.id, ~Deadline.missed)
        ).all()
        assert [d.deadline_time for d in new_pending] == [timezone.datetime(2026, 11, 15, 10, 0, 0)]
        assert new_pending[0].deadline_alert_id == alert_v2.id

        # Unresolved late window was reassigned to alert_v2.
        session.refresh(late_dl)
        assert late_dl.deadline_alert_id == alert_v2.id
        assert late_dl.is_late is True

        # Ensure subsequent scheduling does not schedule anything on the old 09:00 cron.
        assert Deadline.schedule_asset_deadlines(session=session, asset_id=asset_model.id, now=t_edit) == 0

        # Next AssetEvent resolves late_dl and enqueues the on_resolve callback.
        t_resolve = timezone.datetime(2026, 11, 15, 9, 30, 0)
        event = AssetEvent(asset_id=asset_model.id, timestamp=t_resolve)
        session.add(event)
        session.flush()
        Deadline.prune_asset_deadlines(session=session, asset_event=event)
        session.flush()

        session.refresh(late_dl)
        assert late_dl.resolved_at == t_resolve
        callbacks = session.scalars(select(Callback)).all()
        assert any(
            cb.data.get("path") == f"{_resolve_callback.__module__}.{_resolve_callback.__qualname__}"
            and cb.data.get("kwargs", {}).get("context", {}).get("resolved") is True
            for cb in callbacks
        )

    def test_consumer_alert_removal_with_unresolved_late_window_retires_alert_and_fires_on_resolve(
        self, session, time_machine
    ):
        """Full removal of a consumer alert retires it without scheduling new windows and preserves on_resolve."""
        from airflow.models.asset import AssetEvent

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="consumer_remove_dag", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(
            name="consumer_remove_asset", uri="s3://bucket/consumer_remove_asset", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        t0 = timezone.datetime(2026, 11, 15, 8, 0, 0)
        time_machine.move_to(t0, tick=False)

        dl_v1 = AssetDeadline(
            cron="0 9 * * *",
            callback=AsyncCallback(_sample_callback),
            on_resolve=AsyncCallback(_resolve_callback),
            name="consumer_remove_sla",
        )
        with DAG(
            dag_id="consumer_remove_dag",
            schedule=Asset(
                name="consumer_remove_asset", uri="s3://bucket/consumer_remove_asset", deadline=dl_v1
            ),
            start_date=datetime(2026, 1, 1),
        ) as dag_v1:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        late_dl = session.scalar(select(Deadline).where(Deadline.asset_id == asset_model.id))
        assert late_dl is not None
        alert_id = late_dl.deadline_alert_id

        time_machine.move_to(timezone.datetime(2026, 11, 15, 9, 5, 0), tick=False)
        late_dl.handle_miss(session=session)
        session.flush()

        # Completely remove the deadline from the consumer Dag.
        with DAG(
            dag_id="consumer_remove_dag",
            schedule=Asset(name="consumer_remove_asset", uri="s3://bucket/consumer_remove_asset"),
            start_date=datetime(2026, 1, 1),
        ) as dag_v2:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v2)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        retired_alert = session.get(DeadlineAlert, alert_id)
        assert retired_alert is not None
        assert retired_alert.is_retired is True
        sdag = session.get(SerializedDagModel, retired_alert.serialized_dag_id)
        assert sdag is not None
        assert sdag.dag_id == "consumer_remove_dag"
        assert (
            Deadline.schedule_asset_deadlines(
                session=session, asset_id=asset_model.id, now=timezone.datetime(2026, 11, 15, 9, 10, 0)
            )
            == 0
        )

        assert late_dl.deadline_alert_id == alert_id

        # Next AssetEvent resolves it and triggers on_resolve.
        t_resolve = timezone.datetime(2026, 11, 15, 9, 30, 0)
        event = AssetEvent(asset_id=asset_model.id, timestamp=t_resolve)
        session.add(event)
        session.flush()
        Deadline.prune_asset_deadlines(session=session, asset_event=event)
        session.flush()

        session.refresh(late_dl)
        assert late_dl.resolved_at == t_resolve
        callbacks = session.scalars(select(Callback)).all()
        assert any(
            cb.data.get("path") == f"{_resolve_callback.__module__}.{_resolve_callback.__qualname__}"
            and cb.data.get("kwargs", {}).get("context", {}).get("resolved") is True
            for cb in callbacks
        )

    def test_resolved_windows_retain_alert_attribution_on_cron_change(self, session, time_machine):
        """Resolved deadlines keep their deadline_alert_id when the alert is edited, retired, or replaced."""
        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id="resolved_attr_dag", bundle_name="dags-folder", is_stale=False))
        asset_model = AssetModel(
            name="resolved_attr_asset", uri="s3://bucket/resolved_attr_asset", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        t0 = timezone.datetime(2026, 11, 15, 8, 0, 0)
        time_machine.move_to(t0, tick=False)

        dl_v1 = AssetDeadline(
            cron="0 9 * * *",
            callback=AsyncCallback(_sample_callback),
            on_resolve=AsyncCallback(_resolve_callback),
            name="attr_sla",
        )
        with DAG(
            dag_id="resolved_attr_dag",
            schedule=Asset(name="resolved_attr_asset", uri="s3://bucket/resolved_attr_asset", deadline=dl_v1),
            start_date=datetime(2026, 1, 1),
        ) as dag_v1:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        alert_v1 = session.scalar(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id))
        assert alert_v1 is not None
        alert_v1_id = alert_v1.id

        resolved_dl = session.scalar(select(Deadline).where(Deadline.asset_id == asset_model.id))
        assert resolved_dl is not None
        resolved_dl.missed = True
        resolved_dl.resolved_at = timezone.datetime(2026, 11, 15, 9, 30, 0)
        session.flush()

        # Part 1: edit cron to 10:00 while only resolved_dl references alert_v1.
        time_machine.move_to(timezone.datetime(2026, 11, 15, 9, 35, 0), tick=False)
        dl_v2 = AssetDeadline(
            cron="0 10 * * *",
            callback=AsyncCallback(_sample_callback),
            on_resolve=AsyncCallback(_resolve_callback),
            name="attr_sla",
        )
        with DAG(
            dag_id="resolved_attr_dag",
            schedule=Asset(name="resolved_attr_asset", uri="s3://bucket/resolved_attr_asset", deadline=dl_v2),
            start_date=datetime(2026, 1, 1),
        ) as dag_v2:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v2)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        session.refresh(resolved_dl)
        old_alert = session.get(DeadlineAlert, alert_v1_id)
        assert old_alert is not None
        assert old_alert.is_retired is True
        assert resolved_dl.deadline_alert_id == alert_v1_id

        # Edit cron back to 09:00; resolved deadline still retains its alert attribution.
        time_machine.move_to(timezone.datetime(2026, 11, 15, 9, 40, 0), tick=False)
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v1)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        session.refresh(resolved_dl)
        assert session.get(DeadlineAlert, alert_v1_id) is not None
        assert resolved_dl.deadline_alert_id == alert_v1_id

        # Part 2: stale alert has BOTH an unresolved late deadline and a resolved deadline,
        # and a replacement alert exists.
        active_alert_v1 = session.get(DeadlineAlert, alert_v1_id)
        assert active_alert_v1 is not None
        unresolved_dl = Deadline(
            deadline_time=timezone.datetime(2026, 11, 15, 9, 0, 0),
            callback=_decode_deadline_callback(active_alert_v1.callback_def),
            asset_id=asset_model.id,
            deadline_alert_id=alert_v1_id,
        )
        unresolved_dl.missed = True
        unresolved_dl.resolved_at = None
        session.add(unresolved_dl)
        session.flush()

        time_machine.move_to(timezone.datetime(2026, 11, 15, 9, 45, 0), tick=False)
        dl_v3 = AssetDeadline(
            cron="0 11 * * *",
            callback=AsyncCallback(_sample_callback),
            on_resolve=AsyncCallback(_resolve_callback),
            name="attr_sla",
        )
        with DAG(
            dag_id="resolved_attr_dag",
            schedule=Asset(name="resolved_attr_asset", uri="s3://bucket/resolved_attr_asset", deadline=dl_v3),
            start_date=datetime(2026, 1, 1),
        ) as dag_v3:
            _DummyOperator(task_id="consume")

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(dag_v3)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()

        replacement_alert = session.scalar(
            select(DeadlineAlert).where(
                DeadlineAlert.asset_id == asset_model.id,
                DeadlineAlert.cron == "0 11 * * *",
            )
        )
        assert replacement_alert is not None
        session.refresh(unresolved_dl)
        session.refresh(resolved_dl)
        retired_v1 = session.get(DeadlineAlert, alert_v1_id)
        assert unresolved_dl.deadline_alert_id == replacement_alert.id
        assert retired_v1 is not None
        assert retired_v1.is_retired is True
        assert resolved_dl.deadline_alert_id == alert_v1_id

    def test_static_partition_key_cron_deadline_misses_each_window_after_initial_event(self, session):
        """Static partition keys keep per-tick prev_dt bounds; time-based keys still skip prev_dt."""
        from airflow.models.asset import AssetEvent
        from airflow.models.dagrun import DagRun
        from airflow.sdk import AllowedKeyMapper, CronPartitionTimetable, PartitionedAssetTimetable
        from airflow.utils.state import DagRunState
        from airflow.utils.types import DagRunTriggeredByType, DagRunType

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add_all(
            [
                DagModel(dag_id="static_part_consumer", bundle_name="dags-folder", is_stale=False),
                DagModel(dag_id="tb_part_producer", bundle_name="dags-folder", is_stale=False),
            ]
        )
        static_asset_model = AssetModel(
            name="static_part_asset", uri="s3://bucket/static_part_asset", active=AssetActive()
        )
        tb_asset_model = AssetModel(
            name="tb_part_asset", uri="s3://bucket/tb_part_asset", active=AssetActive()
        )
        session.add_all([static_asset_model, tb_asset_model])
        session.flush()

        static_asset = Asset(
            name="static_part_asset",
            uri="s3://bucket/static_part_asset",
            deadline=AssetDeadline(
                cron="* * * * *", callback=AsyncCallback(_sample_callback), name="static_asset_sla"
            ),
        )
        run_dl = AssetDeadline(
            cron="* * * * *", callback=AsyncCallback(_sample_callback), name="static_run_sla"
        )
        with DAG(
            dag_id="static_part_consumer",
            schedule=PartitionedAssetTimetable(
                assets=static_asset,
                partition_mapper_config={static_asset: AllowedKeyMapper(["us"])},
                run_deadline=run_dl,
            ),
            start_date=datetime(2026, 1, 1),
        ) as static_dag:
            _DummyOperator(task_id="consume")

        tb_asset = Asset(
            name="tb_part_asset",
            uri="s3://bucket/tb_part_asset",
            deadline=AssetDeadline(
                cron="* * * * *", callback=AsyncCallback(_sample_callback), name="tb_asset_sla"
            ),
        )
        with DAG(
            dag_id="tb_part_producer",
            schedule=CronPartitionTimetable("*/3 * * * *", timezone="UTC", key_format="%Y-%m-%dT%H:%M"),
            start_date=datetime(2026, 1, 1),
        ) as tb_dag:
            _DummyOperator(task_id="produce", outlets=[tb_asset])

        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(static_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        SerializedDagModel.write_dag(
            LazyDeserializedDAG(data=DagSerialization.to_dict(tb_dag)),
            bundle_name="dags-folder",
            session=session,
        )
        session.flush()
        session.execute(delete(Deadline).where(Deadline.asset_id == static_asset_model.id))
        session.execute(delete(Deadline).where(Deadline.asset_id.is_(None), Deadline.dagrun_id.is_(None)))
        session.execute(delete(Deadline).where(Deadline.asset_id == tb_asset_model.id))
        session.flush()

        for alert in session.scalars(
            select(DeadlineAlert).where(DeadlineAlert.name.in_(["static_asset_sla", "static_run_sla"]))
        ).all():
            alert.created_at = timezone.datetime(2026, 11, 15, 0, 0, 0)
        session.flush()

        # Tick 1 (00:00:00 -> 00:01:00]: deliver one "us" event and one "us" DagRun at 00:00:30.
        session.add(
            AssetEvent(
                asset_id=static_asset_model.id,
                partition_key="us",
                timestamp=timezone.datetime(2026, 11, 15, 0, 0, 30),
            )
        )
        tick1_run = DagRun(
            dag_id="static_part_consumer",
            run_id="asset_triggered__us_tick1",
            run_type=DagRunType.ASSET_TRIGGERED,
            triggered_by=DagRunTriggeredByType.ASSET,
            logical_date=None,
            partition_key="us",
            state=DagRunState.QUEUED,
        )
        tick1_run.created_at = timezone.datetime(2026, 11, 15, 0, 0, 30)
        session.add(tick1_run)
        session.flush()

        # Tick 2 (00:01:00 -> 00:02:00] and Tick 3 (00:02:00 -> 00:03:00]: nothing arrives; both must schedule & miss.
        for now_dt, due_dt in (
            (timezone.datetime(2026, 11, 15, 0, 1, 10), timezone.datetime(2026, 11, 15, 0, 2, 0)),
            (timezone.datetime(2026, 11, 15, 0, 2, 10), timezone.datetime(2026, 11, 15, 0, 3, 0)),
        ):
            Deadline.schedule_asset_deadlines(session=session, asset_id=static_asset_model.id, now=now_dt)
            Deadline.schedule_asset_deadlines(session=session, now=now_dt)
            session.flush()

            asset_dl = session.scalar(
                select(Deadline).where(
                    Deadline.asset_id == static_asset_model.id,
                    Deadline.deadline_time == due_dt,
                )
            )
            run_dl_row = session.scalar(
                select(Deadline).where(
                    Deadline.asset_id.is_(None),
                    Deadline.dagrun_id.is_(None),
                    Deadline.deadline_time == due_dt,
                )
            )
            assert asset_dl is not None, f"expected static asset deadline for {due_dt}"
            assert asset_dl.partition_key == "us"
            assert run_dl_row is not None, f"expected static run_deadline for {due_dt}"
            assert run_dl_row.partition_key == "us"

            asset_dl.handle_miss(session=session)
            run_dl_row.handle_miss(session=session)
            session.flush()
            assert asset_dl.missed is True
            assert run_dl_row.missed is True

        # Time-based CronPartitionTimetable producer still skips prev_dt for already-landed partition.
        session.add(
            AssetEvent(
                asset_id=tb_asset_model.id,
                partition_key="2026-11-15T00:00",
                timestamp=timezone.datetime(2026, 11, 15, 0, 0, 10),
            )
        )
        session.flush()
        created_tb = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=tb_asset_model.id,
            now=timezone.datetime(2026, 11, 15, 0, 1, 30),
        )
        assert created_tb == 0

    def test_stale_producer_dag_alerts_are_skipped_while_paused_producer_and_consumers_still_alert(
        self, session
    ):
        """Stale Dags are ignored in scheduling and partition discovery; paused non-stale Dags still alert."""
        from airflow.sdk import CronPartitionTimetable

        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        stale_prod_dm = DagModel(dag_id="stale_prod_dag", bundle_name="dags-folder", is_stale=False)
        paused_prod_dm = DagModel(
            dag_id="paused_prod_dag", bundle_name="dags-folder", is_paused=True, is_stale=False
        )
        active_cons_dm = DagModel(dag_id="active_cons_dag", bundle_name="dags-folder", is_stale=False)
        session.add_all([stale_prod_dm, paused_prod_dm, active_cons_dm])
        asset_model = AssetModel(
            name="stale_check_asset", uri="s3://bucket/stale_check_asset", active=AssetActive()
        )
        session.add(asset_model)
        session.flush()

        stale_asset = Asset(
            name="stale_check_asset",
            uri="s3://bucket/stale_check_asset",
            deadline=AssetDeadline(
                cron="0 8 * * *", callback=AsyncCallback(_sample_callback), name="stale_prod_sla"
            ),
        )
        paused_asset = Asset(
            name="stale_check_asset",
            uri="s3://bucket/stale_check_asset",
            deadline=AssetDeadline(
                cron="0 9 * * *", callback=AsyncCallback(_sample_callback), name="paused_prod_sla"
            ),
        )
        cons_asset = Asset(
            name="stale_check_asset",
            uri="s3://bucket/stale_check_asset",
            deadline=AssetDeadline(
                cron="0 10 * * *", callback=AsyncCallback(_sample_callback), name="active_cons_sla"
            ),
        )

        with DAG(
            dag_id="stale_prod_dag",
            schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC", key_format="%Y-%m-%d"),
            start_date=datetime(2026, 1, 1),
        ) as stale_prod_dag:
            _DummyOperator(task_id="produce", outlets=[stale_asset])

        with DAG(
            dag_id="paused_prod_dag",
            schedule="@daily",
            start_date=datetime(2026, 1, 1),
        ) as paused_prod_dag:
            _DummyOperator(task_id="produce", outlets=[paused_asset])

        with DAG(
            dag_id="active_cons_dag",
            schedule=cons_asset,
            start_date=datetime(2026, 1, 1),
        ) as active_cons_dag:
            _DummyOperator(task_id="consume")

        for dag in (stale_prod_dag, paused_prod_dag, active_cons_dag):
            SerializedDagModel.write_dag(
                LazyDeserializedDAG(data=DagSerialization.to_dict(dag)),
                bundle_name="dags-folder",
                session=session,
            )
        session.flush()

        # Simulate removal of stale_prod_dag's file.
        stale_prod_dm.is_stale = True
        session.execute(delete(Deadline).where(Deadline.asset_id == asset_model.id))
        session.flush()

        # Partition discovery must ignore the stale producer's CronPartitionTimetable.
        discovered = Deadline._discover_asset_partition_keys(
            session=session,
            asset_id=asset_model.id,
            deadline_time=timezone.datetime(2026, 11, 15, 9, 0, 0),
        )
        assert discovered == [None]

        # Scheduling must skip stale_prod_sla and still schedule paused_prod_sla and active_cons_sla.
        created = Deadline.schedule_asset_deadlines(
            session=session,
            asset_id=asset_model.id,
            now=timezone.datetime(2026, 11, 15, 7, 0, 0),
        )
        assert created == 2
        scheduled_names = set(
            session.scalars(
                select(DeadlineAlert.name)
                .join(Deadline, Deadline.deadline_alert_id == DeadlineAlert.id)
                .where(Deadline.asset_id == asset_model.id)
            ).all()
        )
        assert scheduled_names == {"paused_prod_sla", "active_cons_sla"}


def _register_asset(session, name: str) -> AssetModel:
    asset_model = AssetModel(name=name, uri=f"s3://bucket/{name}")
    session.add(asset_model)
    session.flush()
    session.add(AssetActive.for_asset(asset_model))
    session.flush()
    session.expire(asset_model)
    return asset_model


def _write_dag(session, dag: DAG) -> None:
    if session.get(DagModel, dag.dag_id) is None:
        session.merge(DagBundleModel(name="dags-folder"))
        session.flush()
        session.add(DagModel(dag_id=dag.dag_id, bundle_name="dags-folder", is_stale=False))
        session.flush()
    SerializedDagModel.write_dag(
        LazyDeserializedDAG(data=DagSerialization.to_dict(dag)), bundle_name="dags-folder", session=session
    )
    session.flush()


def _pin_dag_version(session, dag_id: str) -> None:
    """Give the latest Dag version a task instance, so that the next changed write creates a new version."""
    from airflow.models.dag_version import DagVersion
    from airflow.models.dagrun import DagRun
    from airflow.models.taskinstance import TaskInstance
    from airflow.utils.state import DagRunState
    from airflow.utils.types import DagRunTriggeredByType, DagRunType

    version = DagVersion.get_latest_version(dag_id, session=session)
    serialized_dag = SerializedDagModel.get(dag_id, session=session)
    assert version is not None
    assert serialized_dag is not None
    run = DagRun(
        dag_id=dag_id,
        run_id=f"run_v{version.version_number}",
        run_type=DagRunType.MANUAL,
        triggered_by=DagRunTriggeredByType.TEST,
        logical_date=None,
        state=DagRunState.SUCCESS,
    )
    session.add(run)
    session.flush()
    session.add(TaskInstance(serialized_dag.dag.tasks[0], run_id=run.run_id, dag_version_id=version.id))
    session.flush()


def _get_pending(session, asset_id: int | None) -> list[tuple[str | None, datetime]]:
    return sorted(
        (
            (deadline.partition_key, deadline.deadline_time)
            for deadline in session.scalars(
                select(Deadline).where(
                    Deadline.asset_id == asset_id, Deadline.dagrun_id.is_(None), ~Deadline.missed
                )
            )
        ),
        key=str,
    )


class TestAssetDeadlineSchedulingFailures:
    @pytest.mark.parametrize(
        ("cron", "interval_seconds"),
        [
            pytest.param("0 0 30 2 *", None, id="cron_without_next_date"),
            pytest.param(None, 999_999_999_999, id="interval_overflows_datetime"),
        ],
    )
    def test_unschedulable_alert_does_not_block_other_alerts(self, session, cron, interval_seconds):
        from airflow.models.variable import Variable
        from airflow.sdk.definitions.deadline import VariableInterval

        bad_asset, good_asset = _register_asset(session, "bad"), _register_asset(session, "good")
        encoded = encode_asset_deadline(
            AssetDeadline(
                interval=VariableInterval("long_interval"), callback=AsyncCallback(_sample_callback)
            )
        )
        if interval_seconds is not None:
            session.add(Variable(key="long_interval", val=str(interval_seconds)))
        session.add(
            DeadlineAlert(
                asset_id=bad_asset.id,
                cron=cron,
                interval=None if cron else encoded["interval"],
                callback_def=encoded["callback"],
            )
        )
        session.flush()
        session.add(DeadlineAlert(asset_id=good_asset.id, cron="0 9 * * *", callback_def=encoded["callback"]))
        session.flush()

        Deadline.schedule_asset_deadlines(session=session)

        assert _get_pending(session, bad_asset.id) == []
        assert len(_get_pending(session, good_asset.id)) == 1

    def test_partition_mapper_error_does_not_fail_asset_event(self, session):
        from airflow.partition_mappers.identity import IdentityMapper
        from airflow.sdk import CronPartitionTimetable, PartitionedAssetTimetable

        _register_asset(session, "raw")
        _register_asset(session, "agg")
        raw = Asset(
            name="raw",
            uri="s3://bucket/raw",
            deadline=AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback)),
        )
        agg = Asset(
            name="agg",
            uri="s3://bucket/agg",
            deadline=AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback)),
        )
        with DAG("raw_dag", schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC")) as raw_dag:
            _DummyOperator(task_id="produce", outlets=[raw])
        with DAG("agg_dag", schedule=PartitionedAssetTimetable(assets=raw)) as agg_dag:
            _DummyOperator(task_id="produce", outlets=[agg])
        _write_dag(session, raw_dag)
        _write_dag(session, agg_dag)

        with mock.patch.object(
            IdentityMapper, "to_downstream", autospec=True, side_effect=KeyError("region")
        ) as to_downstream:
            event = AssetManager.register_asset_change(asset=agg, session=session)

        to_downstream.assert_called()
        assert event is not None

    def test_unloadable_producer_does_not_fail_miss(self, session, time_machine):
        """The scheduler loop handles misses, so an error there would stop the scheduler."""
        from airflow.sdk import CronPartitionTimetable, PartitionedAssetTimetable

        t0 = timezone.datetime(2026, 11, 15)
        deadline = AssetDeadline(cron="30 * * * *", callback=AsyncCallback(_sample_callback))
        _register_asset(session, "unloadable")
        asset = Asset(name="unloadable", uri="s3://bucket/unloadable", deadline=deadline)
        time_machine.move_to(t0, tick=False)
        with DAG("producer", schedule=CronPartitionTimetable("0 * * * *", timezone="UTC")) as producer:
            _DummyOperator(task_id="produce", outlets=[asset])
        with DAG(
            "consumer", schedule=PartitionedAssetTimetable(assets=asset, run_deadline=deadline)
        ) as consumer:
            _DummyOperator(task_id="consume")
        _write_dag(session, producer)
        _write_dag(session, consumer)
        deadlines = session.scalars(select(Deadline)).all()
        assert sorted(d.asset_id is None for d in deadlines) == [False, True]
        assert all(d.partition_key is not None for d in deadlines)
        serialized_producer = SerializedDagModel.get("producer", session=session)
        assert serialized_producer is not None
        data = copy.deepcopy(serialized_producer.data)
        data["dag"]["timetable"]["__type"] = "removed_plugin.Timetable"
        session.execute(
            update(SerializedDagModel)
            .where(SerializedDagModel.dag_id == "producer")
            .values({SerializedDagModel._data: data})
            .execution_options(synchronize_session=False)
        )
        session.expunge_all()

        time_machine.move_to(t0 + timedelta(hours=1), tick=False)
        for pending in session.scalars(select(Deadline)).all():
            pending.handle_miss(session)

        assert [d.missed for d in session.scalars(select(Deadline))] == [True, True]


class TestAssetDeadlineIntervalAnchors:
    T0 = timezone.datetime(2026, 11, 15)

    def test_new_dag_versions_keep_one_pending_deadline(self, session, time_machine):
        asset_model = _register_asset(session, "versioned")
        asset = Asset(
            name="versioned",
            uri="s3://bucket/versioned",
            deadline=AssetDeadline(interval=timedelta(hours=6), callback=AsyncCallback(_sample_callback)),
        )
        for version in range(3):
            time_machine.move_to(self.T0 + timedelta(hours=version), tick=False)
            with DAG("versioned_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as dag:
                _DummyOperator(task_id=f"produce_v{version}", outlets=[asset])
            _write_dag(session, dag)
            _pin_dag_version(session, "versioned_dag")

        assert _get_pending(session, asset_model.id) == [(None, self.T0 + timedelta(hours=6))]

    def test_pooled_alerts_anchor_on_oldest_alert(self, session):
        asset_model = _register_asset(session, "pooled")
        encoded = encode_asset_deadline(
            AssetDeadline(interval=timedelta(hours=6), callback=AsyncCallback(_sample_callback))
        )
        for created_at in (self.T0 + timedelta(hours=1), self.T0):
            session.add(
                DeadlineAlert(
                    asset_id=asset_model.id,
                    interval=encoded["interval"],
                    callback_def=encoded["callback"],
                    created_at=created_at,
                )
            )
            session.flush()

        Deadline.schedule_asset_deadlines(session=session, now=self.T0 + timedelta(hours=1))

        assert _get_pending(session, asset_model.id) == [(None, self.T0 + timedelta(hours=6))]

    @pytest.mark.parametrize(
        ("new_seconds", "expected_hours"),
        [pytest.param(3600, 1, id="shorter"), pytest.param(10800, 3, id="longer")],
    )
    def test_changed_variable_interval_replaces_pending_deadline(
        self, session, time_machine, new_seconds, expected_hours
    ):
        from airflow.models.variable import Variable
        from airflow.sdk.definitions.deadline import VariableInterval

        time_machine.move_to(self.T0, tick=False)
        asset_model = _register_asset(session, "variable")
        Variable.set("variable_interval", "7200", session=session)
        encoded = encode_asset_deadline(
            AssetDeadline(
                interval=VariableInterval("variable_interval"), callback=AsyncCallback(_sample_callback)
            )
        )
        session.add(
            DeadlineAlert(
                asset_id=asset_model.id, interval=encoded["interval"], callback_def=encoded["callback"]
            )
        )
        session.flush()
        Deadline.schedule_asset_deadlines(session=session)
        assert _get_pending(session, asset_model.id) == [(None, self.T0 + timedelta(hours=2))]

        Variable.set("variable_interval", str(new_seconds), session=session)
        Deadline.schedule_asset_deadlines(session=session)

        assert _get_pending(session, asset_model.id) == [(None, self.T0 + timedelta(hours=expected_hours))]

    def test_static_partition_keys_are_anchored_separately(self, session, time_machine):
        """A partition that keeps landing must not add deadlines for one that never does."""
        from airflow.models.dagrun import DagRun
        from airflow.sdk import AllowedKeyMapper, PartitionedAssetTimetable
        from airflow.utils.state import DagRunState
        from airflow.utils.types import DagRunTriggeredByType, DagRunType

        asset_model = _register_asset(session, "regional")
        deadline = AssetDeadline(interval=timedelta(hours=6), callback=AsyncCallback(_sample_callback))
        asset = Asset(name="regional", uri="s3://bucket/regional", deadline=deadline)
        time_machine.move_to(self.T0, tick=False)
        with DAG(
            "regional_dag",
            schedule=PartitionedAssetTimetable(
                assets=asset,
                partition_mapper_config={asset: AllowedKeyMapper(["us", "eu"])},
                run_deadline=deadline,
            ),
        ) as dag:
            _DummyOperator(task_id="consume")
        _write_dag(session, dag)

        for hour in (1, 2, 3):
            time_machine.move_to(self.T0 + timedelta(hours=hour), tick=False)
            AssetManager.register_asset_change(asset=asset, partition_key="us", session=session)
            run = DagRun(
                dag_id="regional_dag",
                run_id=f"us_{hour}",
                run_type=DagRunType.ASSET_TRIGGERED,
                triggered_by=DagRunTriggeredByType.ASSET,
                logical_date=None,
                partition_key="us",
                state=DagRunState.QUEUED,
            )
            session.add(run)
            session.flush()
            Deadline.prune_run_deadlines(session=session, dagrun=run)

        expected = [("eu", self.T0 + timedelta(hours=6)), ("us", self.T0 + timedelta(hours=9))]
        assert _get_pending(session, asset_model.id) == expected
        assert _get_pending(session, None) == expected

    def test_time_based_partitions_share_one_unkeyed_deadline(self, session, time_machine):
        """The partition due at the deadline may land after it although the asset is never stale."""
        from airflow.sdk import CronPartitionTimetable

        asset_model = _register_asset(session, "hourly")
        asset = Asset(
            name="hourly",
            uri="s3://bucket/hourly",
            deadline=AssetDeadline(interval=timedelta(hours=2), callback=AsyncCallback(_sample_callback)),
        )
        time_machine.move_to(self.T0, tick=False)
        with DAG(
            "hourly_dag", schedule=CronPartitionTimetable("0 * * * *", timezone="UTC", key_format="%H")
        ) as dag:
            _DummyOperator(task_id="produce", outlets=[asset])
        _write_dag(session, dag)

        landed_at = self.T0 + timedelta(minutes=5)
        time_machine.move_to(landed_at, tick=False)
        AssetManager.register_asset_change(asset=asset, partition_key="00", session=session)

        assert _get_pending(session, asset_model.id) == [(None, landed_at + timedelta(hours=2))]

    def test_time_based_partitions_share_one_unkeyed_run_deadline(self, session, time_machine):
        from airflow.sdk import CronPartitionTimetable, PartitionedAssetTimetable
        from airflow.utils.state import DagRunState
        from airflow.utils.types import DagRunTriggeredByType, DagRunType

        _register_asset(session, "hourly_input")
        asset = Asset(name="hourly_input", uri="s3://bucket/hourly_input")
        time_machine.move_to(self.T0, tick=False)
        with DAG("hourly_producer", schedule=CronPartitionTimetable("0 * * * *", timezone="UTC")) as producer:
            _DummyOperator(task_id="produce", outlets=[asset])
        with DAG(
            "hourly_consumer",
            schedule=PartitionedAssetTimetable(
                assets=asset,
                run_deadline=AssetDeadline(
                    interval=timedelta(hours=2), callback=AsyncCallback(_sample_callback)
                ),
            ),
        ) as consumer:
            _DummyOperator(task_id="consume")
        _write_dag(session, producer)
        _write_dag(session, consumer)

        run_at = self.T0 + timedelta(minutes=5)
        time_machine.move_to(run_at, tick=False)
        serialized_dag = SerializedDagModel.get("hourly_consumer", session=session)
        assert serialized_dag is not None
        serialized_dag.dag.create_dagrun(
            run_id="run",
            run_type=DagRunType.ASSET_TRIGGERED,
            state=DagRunState.QUEUED,
            run_after=run_at,
            triggered_by=DagRunTriggeredByType.ASSET,
            partition_key="2026-11-15T00:00:00",
            session=session,
        )
        session.flush()

        assert _get_pending(session, None) == [(None, run_at + timedelta(hours=2))]


class TestAssetDeadlineDiscovery:
    def test_mapped_producer_registers_alert(self, session):
        asset_model = _register_asset(session, "mapped")
        asset = Asset(
            name="mapped",
            uri="s3://bucket/mapped",
            deadline=AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback)),
        )
        with DAG("mapped_dag", schedule="@daily", start_date=datetime(2026, 1, 1)) as dag:
            _DummyOperator.partial(task_id="produce", outlets=[asset]).expand(doc=["a", "b"])
        _write_dag(session, dag)

        alert = session.scalar(select(DeadlineAlert).where(DeadlineAlert.asset_id == asset_model.id))
        assert alert is not None
        assert alert.is_producer

    @pytest.mark.parametrize(
        ("get_mappers", "expected"),
        [
            pytest.param(lambda fixed, day: (fixed("us"), fixed("v1")), True, id="all_static"),
            pytest.param(lambda fixed, day: (fixed("us"), day()), False, id="one_time_based"),
        ],
    )
    def test_product_mapper_is_static_when_all_children_are(self, get_mappers, expected):
        from airflow.models.deadline import _is_static_mapper
        from airflow.partition_mappers.fixed_key import FixedKeyMapper
        from airflow.partition_mappers.product import ProductMapper
        from airflow.partition_mappers.temporal import StartOfDayMapper

        assert _is_static_mapper(ProductMapper(*get_mappers(FixedKeyMapper, StartOfDayMapper))) is expected

    def test_retired_alert_does_not_keep_dag_as_producer(self, session, time_machine):
        from airflow.sdk import CronPartitionTimetable

        asset_model = _register_asset(session, "moved")
        asset = Asset(
            name="moved",
            uri="s3://bucket/moved",
            deadline=AssetDeadline(cron="0 9 * * *", callback=AsyncCallback(_sample_callback)),
        )
        time_machine.move_to(timezone.datetime(2026, 11, 15, 8), tick=False)
        schedule = CronPartitionTimetable("0 0 * * *", timezone="UTC", key_format="%Y-%m-%d")
        with DAG("old_producer", schedule=schedule) as old_dag:
            _DummyOperator(task_id="produce", outlets=[asset])
        _write_dag(session, old_dag)
        time_machine.move_to(timezone.datetime(2026, 11, 15, 10), tick=False)
        session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).one().handle_miss(
            session
        )

        with DAG("old_producer", schedule=schedule) as old_dag_without_outlet:
            _DummyOperator(task_id="produce")
        _write_dag(session, old_dag_without_outlet)
        with DAG("new_producer", schedule="@daily", start_date=datetime(2026, 1, 1)) as new_dag:
            _DummyOperator(task_id="produce", outlets=[asset])
        _write_dag(session, new_dag)

        assert _get_pending(session, asset_model.id) == [(None, timezone.datetime(2026, 11, 16, 9))]

    def test_landed_time_based_partition_satisfies_later_window(self, session, time_machine):
        from airflow.sdk import CronPartitionTimetable

        t0 = timezone.datetime(2026, 11, 15)
        asset_model = _register_asset(session, "daily")
        asset = Asset(
            name="daily",
            uri="s3://bucket/daily",
            deadline=AssetDeadline(cron="30 * * * *", callback=AsyncCallback(_sample_callback)),
        )
        time_machine.move_to(t0, tick=False)
        with DAG("daily_dag", schedule=CronPartitionTimetable("0 0 * * *", timezone="UTC")) as dag:
            _DummyOperator(task_id="produce", outlets=[asset])
        _write_dag(session, dag)
        deadline = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).one()
        session.add(
            AssetEvent(
                asset_id=asset_model.id,
                partition_key=deadline.partition_key,
                timestamp=t0 + timedelta(minutes=10),
            )
        )
        deadline.deadline_time = t0 + timedelta(hours=5, minutes=30)
        session.flush()

        time_machine.move_to(t0 + timedelta(hours=6), tick=False)
        deadline.handle_miss(session)

        assert session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all() == []


class TestAssetDeadlineSharedRules:
    """Several Dags that declare the same rule for an asset share its deadlines."""

    T0 = timezone.datetime(2026, 11, 15)

    def _write_consumers(self, session, *dag_ids: str) -> AssetModel:
        asset_model = _register_asset(session, "shared")
        asset = Asset(
            name="shared",
            uri="s3://bucket/shared",
            deadline=AssetDeadline(interval=timedelta(hours=6), callback=AsyncCallback(_sample_callback)),
        )
        for dag_id in dag_ids:
            with DAG(dag_id, schedule=[asset]) as dag:
                _DummyOperator(task_id="consume")
            _write_dag(session, dag)
        return asset_model

    @pytest.mark.parametrize("is_deleted", [False, True], ids=["stale", "deleted"])
    @pytest.mark.parametrize(
        ("dag_ids", "expected_missed"),
        [
            pytest.param(["removed"], 0, id="only_dag_removed"),
            pytest.param(["removed", "kept"], 1, id="another_dag_keeps_rule"),
        ],
    )
    def test_removed_dag_does_not_alert(self, session, time_machine, dag_ids, expected_missed, is_deleted):
        from airflow.api.common.delete_dag import delete_dag

        time_machine.move_to(self.T0, tick=False)
        asset_model = self._write_consumers(session, *dag_ids)
        removed_dag = session.get(DagModel, "removed")
        assert removed_dag is not None
        removed_dag.is_stale = True
        session.flush()
        if is_deleted:
            delete_dag("removed", session=session)
            session.expire_all()

        time_machine.move_to(self.T0 + timedelta(hours=7), tick=False)
        Deadline.schedule_asset_deadlines(session=session)
        for deadline in session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all():
            deadline.handle_miss(session)
        session.flush()

        deadlines = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all()
        assert [deadline.missed for deadline in deadlines] == [True] * expected_missed

    @pytest.mark.parametrize("removal", ["stale", "deleted", "rule_dropped"])
    def test_remaining_dag_takes_over_missed_deadline(self, session, time_machine, removal):
        """The shared rule already alerted for this window, so it must not alert again."""
        from airflow.api.common.delete_dag import delete_dag

        time_machine.move_to(self.T0, tick=False)
        asset_model = self._write_consumers(session, "removed", "kept")
        alert_ids = dict(
            session.execute(
                select(SerializedDagModel.dag_id, DeadlineAlert.id).join(
                    DeadlineAlert, DeadlineAlert.serialized_dag_id == SerializedDagModel.id
                )
            ).all()
        )
        missed_at = self.T0 + timedelta(hours=7)
        time_machine.move_to(missed_at, tick=False)
        missed = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).one()
        missed.deadline_alert_id = alert_ids["removed"]
        session.flush()
        missed.handle_miss(session)
        session.flush()

        if removal == "rule_dropped":
            with DAG("removed", schedule=[Asset(name="shared", uri="s3://bucket/shared")]) as dag:
                _DummyOperator(task_id="consume")
            _write_dag(session, dag)
        else:
            removed_dag = session.get(DagModel, "removed")
            assert removed_dag is not None
            removed_dag.is_stale = True
            session.flush()
            if removal == "deleted":
                delete_dag("removed", session=session)
                session.expire_all()
        Deadline.schedule_asset_deadlines(session=session)

        deadline = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).one()
        assert deadline.missed
        assert deadline.deadline_alert_id == alert_ids["kept"]

    @pytest.mark.parametrize("is_deleted", [False, True], ids=["stale", "deleted"])
    @pytest.mark.parametrize(
        "callback",
        [
            pytest.param(AsyncCallback(_resolve_callback), id="other_callback"),
            pytest.param(AsyncCallback(_sample_callback, {"channel": "ops"}), id="other_arguments"),
        ],
    )
    def test_other_rule_does_not_take_over_missed_deadline(self, session, time_machine, callback, is_deleted):
        from airflow.api.common.delete_dag import delete_dag

        time_machine.move_to(self.T0, tick=False)
        asset_model = self._write_consumers(session, "removed")
        time_machine.move_to(self.T0 + timedelta(hours=7), tick=False)
        missed = session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).one()
        missed.handle_miss(session)
        encoded = encode_asset_deadline(AssetDeadline(interval=timedelta(hours=6), callback=callback))
        session.add(
            DeadlineAlert(
                asset_id=asset_model.id,
                interval=encoded["interval"],
                callback_def=encoded["callback"],
                created_at=self.T0,
            )
        )
        removed_dag = session.get(DagModel, "removed")
        assert removed_dag is not None
        removed_dag.is_stale = True
        session.flush()
        if is_deleted:
            delete_dag("removed", session=session)
            session.expire_all()

        assert Deadline.schedule_asset_deadlines(session=session) == 1
        assert _get_pending(session, asset_model.id) == [(None, self.T0 + timedelta(hours=6))]

    def test_late_event_keeps_overdue_deadline(self, session, time_machine):
        """The scheduler may not have handled a miss yet when the event arrives."""
        time_machine.move_to(self.T0, tick=False)
        asset_model = self._write_consumers(session, "consumer")
        event_at = self.T0 + timedelta(hours=7)
        time_machine.move_to(event_at, tick=False)

        AssetManager.register_asset_change(
            asset=Asset(name="shared", uri="s3://bucket/shared"), session=session
        )

        assert {deadline_time for _, deadline_time in _get_pending(session, asset_model.id)} == {
            self.T0 + timedelta(hours=6),
            event_at + timedelta(hours=6),
        }

    def test_rule_is_skipped_while_another_transaction_locks_one_of_its_alerts(self, session, time_machine):
        time_machine.move_to(self.T0, tick=False)
        asset_model = self._write_consumers(session, "first", "second")
        session.execute(delete(Deadline).where(Deadline.asset_id == asset_model.id))
        locked_elsewhere = session.scalars(
            select(DeadlineAlert.id).where(DeadlineAlert.asset_id == asset_model.id)
        ).first()

        with mock.patch(
            "airflow.models.deadline.with_row_locks",
            autospec=True,
            side_effect=lambda query, **kwargs: query.where(DeadlineAlert.id != locked_elsewhere),
        ):
            assert Deadline.schedule_asset_deadlines(session=session) == 0

        assert Deadline.schedule_asset_deadlines(session=session) == 1

    def test_retired_rule_does_not_alert(self, session, time_machine):
        time_machine.move_to(self.T0, tick=False)
        asset_model = self._write_consumers(session, "consumer")
        session.scalars(select(DeadlineAlert)).one().is_retired = True
        session.flush()

        time_machine.move_to(self.T0 + timedelta(hours=7), tick=False)
        session.scalars(select(Deadline)).one().handle_miss(session)

        assert session.scalars(select(Deadline).where(Deadline.asset_id == asset_model.id)).all() == []

    def test_dag_run_deadline_alerts_are_not_locked(self, session):
        with DAG(
            "plain",
            schedule=None,
            deadline=DagDeadlineAlert(
                reference=DeadlineReference.DAGRUN_QUEUED_AT,
                interval=timedelta(hours=1),
                callback=AsyncCallback(_sample_callback),
            ),
        ) as dag:
            _DummyOperator(task_id="task")
        _write_dag(session, dag)
        asset_model = self._write_consumers(session, "consumer")

        with mock.patch(
            "airflow.models.deadline.with_row_locks", autospec=True, side_effect=with_row_locks
        ) as locked:
            Deadline.schedule_asset_deadlines(session=session)

        asset_alert_ids = session.scalars(
            select(DeadlineAlert.id).where(DeadlineAlert.asset_id == asset_model.id)
        ).all()
        (query,) = locked.call_args.args
        assert session.scalars(query.with_only_columns(DeadlineAlert.id)).all() == asset_alert_ids


class TestRunDeadlineResolution:
    T0 = timezone.datetime(2026, 11, 15)

    @pytest.fixture
    def run_deadline(self, session, time_machine) -> Deadline:
        from airflow.sdk import PartitionedAssetTimetable

        _register_asset(session, "input")
        time_machine.move_to(self.T0, tick=False)
        with DAG(
            "run_deadline_dag",
            schedule=PartitionedAssetTimetable(
                assets=Asset(name="input", uri="s3://bucket/input"),
                run_deadline=AssetDeadline(
                    interval=timedelta(hours=1),
                    callback=AsyncCallback(_sample_callback),
                    on_resolve=AsyncCallback(_resolve_callback),
                ),
            ),
        ) as dag:
            _DummyOperator(task_id="consume")
        _write_dag(session, dag)
        return session.scalars(
            select(Deadline).where(Deadline.asset_id.is_(None), Deadline.dagrun_id.is_(None))
        ).one()

    def _create_run(self, session) -> None:
        from airflow.utils.state import DagRunState
        from airflow.utils.types import DagRunTriggeredByType, DagRunType

        serialized_dag = SerializedDagModel.get("run_deadline_dag", session=session)
        assert serialized_dag is not None
        serialized_dag.dag.create_dagrun(
            run_id="run",
            run_type=DagRunType.ASSET_TRIGGERED,
            state=DagRunState.QUEUED,
            run_after=timezone.utcnow(),
            triggered_by=DagRunTriggeredByType.ASSET,
            session=session,
        )
        session.flush()

    @mock.patch.object(Deadline, "schedule_asset_deadlines", autospec=True)
    def test_dag_sync_schedules_only_its_own_run_deadline(self, schedule, session, run_deadline):
        from airflow.sdk import PartitionedAssetTimetable

        schedule.reset_mock()
        with DAG(
            "run_deadline_dag",
            schedule=PartitionedAssetTimetable(
                assets=Asset(name="input", uri="s3://bucket/input"),
                run_deadline=AssetDeadline(
                    interval=timedelta(hours=3), callback=AsyncCallback(_sample_callback)
                ),
            ),
        ) as dag:
            _DummyOperator(task_id="consume")
        _write_dag(session, dag)

        assert schedule.mock_calls == [mock.call(session=session, dag_id="run_deadline_dag")]

    def test_late_run_resolves_deadline(self, session, time_machine, run_deadline):
        late_at = self.T0 + timedelta(hours=2)
        time_machine.move_to(late_at, tick=False)
        run_deadline.handle_miss(session)
        session.flush()

        self._create_run(session)

        assert run_deadline.missed
        assert run_deadline.resolved_at == late_at
        (callback,) = (
            callback
            for callback in session.scalars(select(Callback))
            if callback.data["path"].endswith("_resolve_callback")
        )
        assert callback.state == CallbackState.QUEUED
        assert callback.data["kwargs"]["context"] == {
            "dag_id": "run_deadline_dag",
            "partition_key": None,
            "resolved": True,
            "resolved_at": late_at.isoformat(),
            "deadline": {
                "id": str(run_deadline.id),
                "deadline_time": (self.T0 + timedelta(hours=1)).isoformat(),
            },
        }

    def test_run_in_time_replaces_pending_deadline(self, session, time_machine, run_deadline):
        run_at = self.T0 + timedelta(minutes=30)
        time_machine.move_to(run_at, tick=False)

        self._create_run(session)

        assert _get_pending(session, None) == [(None, run_at + timedelta(hours=1))]

    def test_schedule_only_run_deadline_of_given_dag(self, session, run_deadline):
        session.delete(run_deadline)
        session.flush()

        assert Deadline.schedule_asset_deadlines(session=session, dag_id="other_dag") == 0
        assert Deadline.schedule_asset_deadlines(session=session, dag_id="run_deadline_dag") == 1
