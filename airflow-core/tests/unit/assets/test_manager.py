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

import concurrent.futures
import contextlib
import logging
import threading
from collections import Counter
from typing import TYPE_CHECKING
from unittest import mock

import pytest
from sqlalchemy import event, exc, func, insert, select
from sqlalchemy.dialects import mysql, postgresql, sqlite
from sqlalchemy.orm import Session, joinedload

from airflow import settings
from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
from airflow._shared.timezones import timezone
from airflow.assets.manager import (
    AssetEventConsumerConflict,
    AssetEventConsumerInactive,
    AssetEventConsumerNotEligible,
    AssetManager,
)
from airflow.models.asset import (
    AssetAliasModel,
    AssetDagRunQueue,
    AssetEvent,
    AssetModel,
    AssetPartitionDagRun,
    DagScheduleAssetAliasReference,
    DagScheduleAssetNameReference,
    DagScheduleAssetReference,
    DagScheduleAssetUriReference,
    PartitionedAssetKeyLog,
    alias_association_table,
)
from airflow.models.dag import DagModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.log import Log
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.taskinstance import TaskInstance
from airflow.models.team import Team
from airflow.models.trigger import Trigger
from airflow.partition_mappers.allowed_key import AllowedKeyMapper
from airflow.partition_mappers.identity import IdentityMapper
from airflow.partition_mappers.temporal import FanOutMapper, StartOfWeekMapper
from airflow.partition_mappers.window import WeekWindow
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import PartitionedAtRuntime
from airflow.sdk.definitions.asset import Asset, AssetAlias
from airflow.sdk.definitions.timetables.assets import PartitionedAssetTimetable
from airflow.timetables.base import compute_rollup_fingerprint
from airflow.utils.session import create_session

from tests_common.test_utils.asserts import capture_orm_selects
from tests_common.test_utils.config import conf_vars
from unit.listeners import asset_listener

if TYPE_CHECKING:
    from collections.abc import Iterator

pytestmark = pytest.mark.db_test


pytest.importorskip("pydantic", minversion="2.0.0")


@pytest.fixture(autouse=True)
def clear_assets():
    from tests_common.test_utils.db import clear_db_assets

    clear_db_assets()
    yield
    clear_db_assets()


@pytest.fixture
def clear_teams():
    from tests_common.test_utils.db import clear_db_teams

    clear_db_teams()
    yield
    clear_db_teams()


@pytest.fixture
def mock_task_instance():
    # TODO: Fixme - some mock_task_instance is needed here
    return None


_map_allowed_key = AllowedKeyMapper.to_downstream


def _map_allowed_key_lazily(mapper: AllowedKeyMapper, key: str) -> Iterator[str]:
    yield _map_allowed_key(mapper, key)


class TestAssetManager:
    def test_register_asset_change_asset_doesnt_exist(self, mock_task_instance):
        mock_task_instance = mock.Mock()
        asset = Asset(uri="asset_doesnt_exist", name="not exist")

        mock_session = mock.Mock(spec=Session)
        # Gotta mock up the query results
        mock_session.scalar.return_value = None

        asset_manger = AssetManager()
        asset_manger.register_asset_change(
            task_instance=mock_task_instance, asset=asset, session=mock_session
        )

        # Ensure that we have ignored the asset and _not_ created an AssetEvent or
        # AssetDagRunQueue rows
        mock_session.add.assert_not_called()
        mock_session.merge.assert_not_called()

    @pytest.mark.usefixtures("dag_maker", "testing_dag_bundle")
    def test_register_asset_change(self, session, mock_task_instance):
        asset_manager = AssetManager()

        asset = Asset(uri="test://asset1", name="test_asset_uri", group="asset")
        bundle_name = "testing"

        dag1 = DagModel(dag_id="dag1", is_stale=False, bundle_name=bundle_name)
        dag2 = DagModel(dag_id="dag2", is_stale=False, bundle_name=bundle_name)
        session.add_all([dag1, dag2])

        asm = AssetModel(uri="test://asset1/", name="test_asset_uri", group="asset")
        session.add(asm)
        asm.scheduled_dags = [DagScheduleAssetReference(dag_id=dag.dag_id) for dag in (dag1, dag2)]
        session.flush()

        asset_manager.register_asset_change(task_instance=mock_task_instance, asset=asset, session=session)
        session.flush()

        # Ensure we've created an asset
        assert (
            session.scalar(select(func.count()).select_from(AssetEvent).where(AssetEvent.asset_id == asm.id))
            == 1
        )
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 2

    @pytest.mark.usefixtures("testing_dag_bundle")
    @pytest.mark.parametrize("reference_kind", ["asset", "alias", "name", "uri"])
    def test_register_asset_change_limits_existing_consumers(self, session, reference_kind):
        asset = AssetModel(uri="test://scoped-event", name="scoped-event", group="asset")
        consumers = [
            DagModel(dag_id=dag_id, bundle_name="testing", is_paused=False, is_stale=False)
            for dag_id in ("scoped_consumer", "sibling_consumer")
        ]
        session.add_all([asset, *consumers])
        source_alias_names = ()
        if reference_kind == "asset":
            asset.scheduled_dags = [DagScheduleAssetReference(dag_id=dag.dag_id) for dag in consumers]
        elif reference_kind == "alias":
            alias = AssetAliasModel(name="scoped-alias", group="asset")
            alias.scheduled_dags = [DagScheduleAssetAliasReference(dag_id=dag.dag_id) for dag in consumers]
            session.add(alias)
            source_alias_names = [alias.name]
        else:
            reference_type, field, value = (
                (DagScheduleAssetNameReference, "name", asset.name)
                if reference_kind == "name"
                else (DagScheduleAssetUriReference, "uri", asset.uri)
            )
            session.add_all(reference_type(dag_id=dag.dag_id, **{field: value}) for dag in consumers)
        session.flush()

        event = AssetManager.register_asset_change(
            asset=asset,
            consumer_dag_id="scoped_consumer",
            source_alias_names=source_alias_names,
            session=session,
        )
        session.flush()

        assert event is not None
        assert set(session.scalars(select(AssetDagRunQueue.target_dag_id))) == {"scoped_consumer"}
        assert set(session.scalars(select(AssetDagRunQueue.asset_event_id))) == {event.id}
        assert session.scalars(select(AssetEvent.id)).all() == [event.id]

    @staticmethod
    def _sync_unpartitioned_consumer(dag_maker, session, schedule) -> AssetModel:
        """Sync ``scoped-consumer`` with the schedule, and return an asset for the schedule to refer to."""
        asset_model = AssetModel(name="scoped-event", uri="test://scoped/event", group="asset")
        session.add(asset_model)
        session.commit()
        with dag_maker(
            dag_id="scoped-consumer", schedule=schedule, is_paused_upon_creation=False, session=session
        ):
            EmptyOperator(task_id="consume")
        session.commit()
        return asset_model

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle")
    @pytest.mark.parametrize(
        ("scheduled_on", "source_alias_names"),
        [
            pytest.param(Asset(name="scoped-event", uri="test://scoped/event"), [], id="asset"),
            pytest.param(Asset.ref(name="scoped-event"), [], id="name_ref"),
            pytest.param(Asset.ref(uri="test://scoped/event"), [], id="uri_ref"),
            pytest.param(AssetAlias("scoped-alias"), ["scoped-alias"], id="alias"),
        ],
    )
    def test_register_asset_change_accepts_scoped_event_for_serialized_schedule(
        self, session, dag_maker, scheduled_on, source_alias_names
    ):
        asset_model = self._sync_unpartitioned_consumer(
            dag_maker, session, Asset(name="other-asset") & scheduled_on
        )

        event = AssetManager.register_asset_change(
            asset=asset_model,
            consumer_dag_id="scoped-consumer",
            source_alias_names=source_alias_names,
            session=session,
        )
        session.flush()

        rows = session.execute(select(AssetDagRunQueue.target_dag_id, AssetDagRunQueue.asset_event_id)).all()
        assert [tuple(row) for row in rows] == [("scoped-consumer", event.id)]

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle")
    @pytest.mark.parametrize("consumer_dag_id", ["scoped-consumer", None], ids=["scoped", "unscoped"])
    @pytest.mark.parametrize(
        ("old_schedule", "added_reference"),
        [
            pytest.param([Asset(name="other-asset")], "asset", id="asset"),
            pytest.param([Asset(name="other-asset")], "name", id="name_ref"),
            pytest.param([Asset(name="other-asset")], "uri", id="uri_ref"),
            pytest.param([Asset(name="other-asset")], "alias", id="alias"),
            # The event is not emitted through the alias of the old definition.
            pytest.param([AssetAlias("old-alias")], "asset", id="asset_replacing_alias"),
            pytest.param(None, "asset", id="no_schedule_before"),
        ],
    )
    def test_register_asset_change_for_unpartitioned_schedule_not_yet_serialized(
        self, session, dag_maker, old_schedule, added_reference, consumer_dag_id
    ):
        asset_model = self._sync_unpartitioned_consumer(dag_maker, session, old_schedule)
        # A reference that is newer than the serialized Dag.
        source_alias_names = []
        if added_reference == "asset":
            session.add(DagScheduleAssetReference(dag_id="scoped-consumer", asset_id=asset_model.id))
        elif added_reference == "name":
            session.add(DagScheduleAssetNameReference(dag_id="scoped-consumer", name=asset_model.name))
        elif added_reference == "uri":
            session.add(DagScheduleAssetUriReference(dag_id="scoped-consumer", uri=asset_model.uri))
        else:
            alias = AssetAliasModel(name="added-alias", group="asset")
            alias.scheduled_dags = [DagScheduleAssetAliasReference(dag_id="scoped-consumer")]
            session.add(alias)
            source_alias_names = [alias.name]
        session.commit()
        callbacks = []

        with (
            pytest.raises(
                AssetEventConsumerConflict, match="does not match its current schedule on this asset yet"
            )
            if consumer_dag_id
            else contextlib.nullcontext()
        ):
            AssetManager.register_asset_change(
                asset=asset_model,
                consumer_dag_id=consumer_dag_id,
                source_alias_names=source_alias_names,
                callback_sink=callbacks,
                session=session,
            )
        session.flush()

        # An event for every consumer is still queued.
        expected_count = 0 if consumer_dag_id else 1
        assert session.scalar(select(func.count()).select_from(AssetEvent)) == expected_count
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == expected_count
        assert bool(callbacks) is (consumer_dag_id is None)

    @pytest.mark.usefixtures("testing_dag_bundle")
    @pytest.mark.parametrize(
        ("ineligible_reason", "error", "message"),
        [
            ("not_consuming", AssetEventConsumerNotEligible, "is not an eligible consumer"),
            ("paused", AssetEventConsumerInactive, "is paused"),
            ("draining", AssetEventConsumerInactive, "is draining"),
            ("stale", AssetEventConsumerInactive, "is stale"),
        ],
    )
    def test_register_asset_change_rejects_ineligible_consumer(
        self, session, ineligible_reason, error, message
    ):
        asset = AssetModel(uri="test://scoped-event", name="scoped-event", group="asset")
        consumer = DagModel(
            dag_id="ineligible_consumer",
            bundle_name="testing",
            is_paused=ineligible_reason == "paused",
            is_draining=ineligible_reason == "draining",
            is_stale=ineligible_reason == "stale",
        )
        session.add_all([asset, consumer])
        if ineligible_reason != "not_consuming":
            asset.scheduled_dags = [DagScheduleAssetReference(dag_id=consumer.dag_id)]
        session.flush()
        callbacks = []

        with (
            mock.patch("airflow.assets.manager.stats.incr", autospec=True) as mock_incr,
            pytest.raises(error, match=message) as ctx,
        ):
            AssetManager.register_asset_change(
                asset=asset,
                consumer_dag_id=consumer.dag_id,
                callback_sink=callbacks,
                session=session,
            )

        # The API picks the status code by class, so a subclass is not good enough.
        assert type(ctx.value) is error
        assert callbacks == []
        assert session.scalar(select(func.count()).select_from(AssetEvent)) == 0
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0
        mock_incr.assert_not_called()

    @conf_vars({("core", "multi_team"): "true"})
    def test_register_asset_change_does_not_override_consumer_team_filter(self, session):
        consumer_team = Team(name="scoped-consumer-team")
        bundle = DagBundleModel(name="scoped-consumer-bundle")
        bundle.teams.append(consumer_team)
        session.add(bundle)
        session.flush()
        consumer = DagModel(
            dag_id="team_filtered_consumer",
            bundle_name=bundle.name,
            is_paused=False,
            is_stale=False,
        )
        asset = AssetModel(uri="test://scoped-event", name="scoped-event", group="asset")
        asset.scheduled_dags = [DagScheduleAssetReference(dag_id=consumer.dag_id)]
        session.add_all([consumer, asset])
        session.flush()
        assert DagModel.get_team_name(consumer.dag_id, session=session) == consumer_team.name

        with pytest.raises(AssetEventConsumerNotEligible, match="is not an eligible consumer"):
            AssetManager.register_asset_change(
                asset=asset,
                consumer_dag_id=consumer.dag_id,
                source_is_api=True,
                api_user_teams={"another-team"},
                session=session,
            )

        assert session.scalar(select(func.count()).select_from(AssetEvent)) == 0
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0

    @pytest.mark.usefixtures("testing_dag_bundle")
    @pytest.mark.parametrize(
        ("partitioned", "partition_key", "message"),
        [
            (True, None, "requires a partition key"),
            (True, "", "requires a partition key"),
            (False, "partition-key", "does not accept a partition key"),
        ],
    )
    def test_register_asset_change_rejects_target_partition_mode_mismatch(
        self, session, partitioned, partition_key, message
    ):
        asset = AssetModel(uri="test://scoped-event", name="scoped-event", group="asset")
        consumer = DagModel(
            dag_id="mode_mismatch_consumer",
            bundle_name="testing",
            is_paused=False,
            is_stale=False,
            timetable_partitioned=partitioned,
        )
        asset.scheduled_dags = [DagScheduleAssetReference(dag_id=consumer.dag_id)]
        session.add_all([asset, consumer])
        session.flush()
        callbacks = []

        with pytest.raises(AssetEventConsumerNotEligible, match=message):
            AssetManager.register_asset_change(
                asset=asset,
                consumer_dag_id=consumer.dag_id,
                partition_key=partition_key,
                callback_sink=callbacks,
                session=session,
            )

        assert callbacks == []
        assert session.scalar(select(func.count()).select_from(AssetEvent)) == 0
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0

    @staticmethod
    def _sync_routing_consumer(dag_maker, session, mapper, **timetable_kwargs) -> AssetModel:
        asset = Asset(name="routing-asset")
        with dag_maker(
            dag_id="routing-consumer",
            schedule=PartitionedAssetTimetable(
                assets=asset, default_partition_mapper=mapper, **timetable_kwargs
            ),
            is_paused_upon_creation=False,
            session=session,
        ):
            EmptyOperator(task_id="consume")
        session.commit()
        return session.scalar(select(AssetModel).where(AssetModel.name == asset.name))

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_register_asset_change_rejects_scoped_event_while_serialized_dag_is_still_partitioned(
        self, session, dag_maker
    ):
        asset_model = self._sync_routing_consumer(dag_maker, session, IdentityMapper())
        # The Dag's row is newer than its serialized definition.
        session.get(DagModel, "routing-consumer").timetable_partitioned = False
        session.commit()

        with pytest.raises(AssetEventConsumerConflict, match="does not match its current schedule"):
            AssetManager.register_asset_change(
                asset=asset_model, consumer_dag_id="routing-consumer", session=session
            )

        assert session.scalar(select(func.count()).select_from(AssetEvent)) == 0
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows", "clear_audit_log_rows")
    @pytest.mark.parametrize("lazy", [False, True], ids=["eager", "lazy"])
    def test_unscoped_mapper_failure_keeps_event_and_writes_audit_log(self, session, dag_maker, lazy):
        asset_model = self._sync_routing_consumer(dag_maker, session, AllowedKeyMapper(["ok-key"]))
        patch_mapping = (
            mock.patch.object(AllowedKeyMapper, "to_downstream", new=_map_allowed_key_lazily)
            if lazy
            else contextlib.nullcontext()
        )

        with patch_mapping:
            event = AssetManager.register_asset_change(
                asset=asset_model.to_serialized(), partition_key="not-allowed", session=session
            )
        session.flush()

        assert session.scalars(select(AssetEvent.id)).all() == [event.id]
        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 0
        rows = session.execute(
            select(Log.event, Log.extra).where(Log.event == "failed to map partition_key")
        ).all()
        assert [tuple(row) for row in rows] == [
            (
                "failed to map partition_key",
                "Could not map partition_key 'not-allowed' for asset "
                f"(name='routing-asset', uri='{asset_model.uri}') in target Dag "
                "'routing-consumer'. This likely indicates that the partition "
                "mapper in the target Dag is misconfigured or does not support this "
                "partition key.\nValueError: Key 'not-allowed' not in allowed keys ['ok-key']",
            )
        ]

    @conf_vars({("scheduler", "partition_mapper_max_downstream_keys"): "2"})
    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    @pytest.mark.parametrize(
        ("mapper", "partition_key", "to_downstream", "message"),
        [
            pytest.param(
                AllowedKeyMapper(["ok-key"]),
                "not-allowed",
                None,
                "could not process partition key",
                id="mapper_error",
            ),
            pytest.param(
                AllowedKeyMapper(["ok-key"]),
                "not-allowed",
                _map_allowed_key_lazily,
                "could not process partition key",
                id="lazy_mapper_error",
            ),
            pytest.param(
                FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow()),
                "2024-06-03T00:00:00",
                None,
                "maps to 7 partitions",
                id="fan_out_exceeded",
            ),
            pytest.param(
                AllowedKeyMapper(["ok-key"]),
                "ok-key",
                lambda mapper, key: [],
                "produced no partitions",
                id="no_partitions",
            ),
        ],
    )
    def test_register_asset_change_rejects_unroutable_partition_key(
        self, session, dag_maker, mapper, partition_key, to_downstream, message
    ):
        asset_model = self._sync_routing_consumer(dag_maker, session, mapper)
        callbacks = []
        patch_mapping = (
            mock.patch.object(AllowedKeyMapper, "to_downstream", new=to_downstream)
            if to_downstream
            else contextlib.nullcontext()
        )

        with patch_mapping, pytest.raises(AssetEventConsumerNotEligible, match=message):
            AssetManager.register_asset_change(
                asset=asset_model.to_serialized(),
                consumer_dag_id="routing-consumer",
                partition_key=partition_key,
                callback_sink=callbacks,
                session=session,
            )

        assert callbacks == []
        assert session.scalar(select(func.count()).select_from(AssetEvent)) == 0
        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 0

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_register_asset_change_maps_scoped_partition_key_once(self, session, dag_maker):
        asset_model = self._sync_routing_consumer(dag_maker, session, IdentityMapper())

        with mock.patch.object(
            IdentityMapper, "to_downstream", autospec=True, side_effect=lambda mapper, key: key
        ) as mock_to_downstream:
            event = AssetManager.register_asset_change(
                asset=asset_model.to_serialized(),
                consumer_dag_id="routing-consumer",
                partition_key="k",
                session=session,
            )
            session.flush()

        mock_to_downstream.assert_called_once_with(mock.ANY, "k")
        apdr = session.scalars(select(AssetPartitionDagRun)).one()
        assert (apdr.target_dag_id, apdr.partition_key) == ("routing-consumer", "k")
        assert session.scalars(select(PartitionedAssetKeyLog.asset_event_id)).all() == [event.id]

    @staticmethod
    def _compute_routing_fingerprint(session) -> dict:
        serialized = SerializedDagModel.get_dag("routing-consumer", session=session)
        assert serialized is not None
        return compute_rollup_fingerprint(serialized.timetable)

    def _add_routing_apdr(
        self, session, partition_key, fingerprint, *, target_dag_id="routing-consumer", **kwargs
    ) -> AssetPartitionDagRun:
        """Add an APDR with a ``current``, ``old`` or ``null`` (SQL NULL) rollup fingerprint."""
        if fingerprint == "current":
            kwargs["rollup_fingerprint"] = self._compute_routing_fingerprint(session)
        elif fingerprint == "old":
            kwargs["rollup_fingerprint"] = {"old-asset|": {}}
        apdr = AssetPartitionDagRun(target_dag_id=target_dag_id, partition_key=partition_key, **kwargs)
        session.add(apdr)
        session.flush()
        return apdr

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    @pytest.mark.parametrize(
        ("mapped_keys", "pending_rows", "named_key"),
        [
            pytest.param("k", [("k", "old")], "k", id="definition_changed"),
            pytest.param("", [("", "old")], "", id="empty_key"),
            pytest.param("k", [("k", "null")], "k", id="no_fingerprint"),
            pytest.param("k", [("k", "current"), ("k", "old")], "k", id="latest_is_old"),
            pytest.param(
                ["k-3", "k-2", "k-1"],
                [("k-1", "current"), ("k-3", "old"), ("k-2", "old")],
                "k-2",
                id="fan_out",
            ),
        ],
    )
    @mock.patch.object(IdentityMapper, "to_downstream", autospec=True)
    def test_register_asset_change_rejects_scoped_event_joining_outdated_partition(
        self, mock_to_downstream, session, dag_maker, mapped_keys, pending_rows, named_key
    ):
        mock_to_downstream.return_value = mapped_keys
        asset_model = self._sync_routing_consumer(
            dag_maker, session, IdentityMapper(), batch_asset_events=True
        )
        pending_ids = {self._add_routing_apdr(session, key, fp).id for key, fp in pending_rows}
        callbacks = []

        with pytest.raises(
            AssetEventConsumerConflict, match=f"partition `{named_key}` from an earlier partition definition"
        ):
            AssetManager.register_asset_change(
                asset=asset_model.to_serialized(),
                consumer_dag_id="routing-consumer",
                partition_key="source-key",
                callback_sink=callbacks,
                session=session,
            )

        assert callbacks == []
        assert session.scalar(select(func.count()).select_from(AssetEvent)) == 0
        assert session.scalar(select(func.count()).select_from(PartitionedAssetKeyLog)) == 0
        assert set(session.scalars(select(AssetPartitionDagRun.id))) == pending_ids

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    @pytest.mark.parametrize(
        ("batching", "existing_rows", "already_ran", "joined_index"),
        [
            pytest.param(
                True,
                [("routing-consumer", "k", "old"), ("routing-consumer", "k", "current")],
                False,
                1,
                id="latest_is_current",
            ),
            pytest.param(False, [("routing-consumer", "k", "old")], False, None, id="batching_disabled"),
            pytest.param(True, [("routing-consumer", "k", "old")], True, None, id="already_ran"),
            pytest.param(
                True, [("routing-consumer", "other-key", "old")], False, None, id="other_key_outdated"
            ),
            pytest.param(True, [("other-consumer", "k", "old")], False, None, id="other_dag_outdated"),
        ],
    )
    def test_register_asset_change_accepts_scoped_event_not_joining_outdated_partition(
        self, session, dag_maker, batching, existing_rows, already_ran, joined_index
    ):
        run_fields = {}
        if already_ran:
            with dag_maker(dag_id="routing-producer", serialized=True):
                EmptyOperator(task_id="produce")
            run_fields["created_dag_run_id"] = dag_maker.create_dagrun().id
        asset_model = self._sync_routing_consumer(
            dag_maker, session, IdentityMapper(), batch_asset_events=batching
        )
        existing_ids = [
            self._add_routing_apdr(session, key, fp, target_dag_id=dag_id, **run_fields).id
            for dag_id, key, fp in existing_rows
        ]

        event = AssetManager.register_asset_change(
            asset=asset_model.to_serialized(),
            consumer_dag_id="routing-consumer",
            partition_key="k",
            session=session,
        )
        session.flush()

        key_log = session.scalars(select(PartitionedAssetKeyLog)).one()
        assert key_log.asset_event_id == event.id
        if joined_index is not None:
            assert key_log.asset_partition_dag_run_id == existing_ids[joined_index]
        else:
            assert key_log.asset_partition_dag_run_id not in existing_ids
            new_apdr = session.get(AssetPartitionDagRun, key_log.asset_partition_dag_run_id)
            assert new_apdr.rollup_fingerprint == self._compute_routing_fingerprint(session)

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    @pytest.mark.parametrize(
        "asset_ref",
        [
            pytest.param(Asset.ref(name="routing-asset"), id="name_ref"),
            pytest.param(Asset.ref(uri="test://routing/asset"), id="uri_ref"),
        ],
    )
    def test_register_asset_change_accepts_scoped_event_for_asset_ref(self, session, dag_maker, asset_ref):
        asset_model = AssetModel(name="routing-asset", uri="test://routing/asset", group="asset")
        session.add(asset_model)
        session.commit()
        with dag_maker(
            dag_id="routing-consumer",
            schedule=PartitionedAssetTimetable(assets=asset_ref, default_partition_mapper=IdentityMapper()),
            is_paused_upon_creation=False,
            session=session,
        ):
            EmptyOperator(task_id="consume")
        session.commit()

        event = AssetManager.register_asset_change(
            asset=asset_model.to_serialized(),
            consumer_dag_id="routing-consumer",
            partition_key="k",
            session=session,
        )
        session.flush()

        assert session.scalars(select(PartitionedAssetKeyLog.asset_event_id)).all() == [event.id]

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_register_asset_change_queues_unscoped_event_for_asset_not_yet_serialized(
        self, session, dag_maker
    ):
        self._sync_routing_consumer(dag_maker, session, IdentityMapper())
        # A reference that is newer than the serialized Dag.
        added_asset = AssetModel(name="added-asset", uri="test://added/asset", group="asset")
        added_asset.scheduled_dags = [DagScheduleAssetReference(dag_id="routing-consumer")]
        session.add(added_asset)
        session.commit()

        event = AssetManager.register_asset_change(
            asset=added_asset.to_serialized(), partition_key="k", session=session
        )
        session.flush()

        assert session.scalars(select(AssetEvent.id)).all() == [event.id]
        assert session.scalars(select(PartitionedAssetKeyLog.target_dag_id)).all() == ["routing-consumer"]

    def test_register_asset_change_with_alias(
        self, session, dag_maker, mock_task_instance, testing_dag_bundle
    ):
        bundle_name = "testing"

        consumer_dag_1 = DagModel(
            dag_id="conumser_1", bundle_name=bundle_name, is_stale=False, fileloc="dag1.py"
        )
        consumer_dag_2 = DagModel(
            dag_id="conumser_2", bundle_name=bundle_name, is_stale=False, fileloc="dag2.py"
        )
        session.add_all([consumer_dag_1, consumer_dag_2])

        asm = AssetModel(uri="test://asset1/", name="test_asset_uri", group="asset")
        session.add(asm)

        asam = AssetAliasModel(name="test_alias_name", group="test")
        session.add(asam)
        asam.scheduled_dags = [
            DagScheduleAssetAliasReference(alias_id=asam.id, dag_id=dag.dag_id)
            for dag in (consumer_dag_1, consumer_dag_2)
        ]
        session.flush()

        asset = Asset(uri="test://asset1", name="test_asset_uri")
        asset_manager = AssetManager()
        asset_manager.register_asset_change(
            task_instance=mock_task_instance,
            asset=asset,
            source_alias_names=["test_alias_name"],
            session=session,
        )
        session.flush()

        # Ensure we've created an asset
        assert (
            session.scalar(select(func.count()).select_from(AssetEvent).where(AssetEvent.asset_id == asm.id))
            == 1
        )
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 2

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_add_asset_alias_association_tolerates_concurrent_link(self, session):
        """Another writer links the same alias to the asset after we read its aliases."""
        session.add(AssetModel(uri="test://race/", name="race_asset", group="asset"))
        session.commit()

        def _load(s):
            return s.scalar(
                select(AssetModel)
                .where(AssetModel.name == "race_asset")
                .options(joinedload(AssetModel.aliases))
            )

        stale = _load(session)
        assert stale.aliases == []

        if TYPE_CHECKING:
            assert settings.Session
            assert settings.Session.session_factory
        other = settings.Session.session_factory()
        try:
            AssetManager._add_asset_alias_association(["race_alias"], _load(other), session=other)
            other.commit()
        finally:
            other.close()

        AssetManager._add_asset_alias_association(["race_alias"], stale, session=session)
        session.flush()

        assert [a.name for a in stale.aliases] == ["race_alias"]
        assert session.scalar(select(func.count()).select_from(alias_association_table)) == 1

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_add_asset_alias_association_tolerates_concurrent_alias_create(self, session):
        """Another writer creates the same alias after our lookup missed it."""
        asset = AssetModel(uri="test://race/", name="race_asset", group="asset")
        session.add(asset)
        session.commit()

        if TYPE_CHECKING:
            assert settings.Session
            assert settings.Session.session_factory
        real_scalars = session.scalars
        calls = 0

        def _lookup_then_create_alias(*args, **kwargs):
            nonlocal calls
            calls += 1
            result = list(real_scalars(*args, **kwargs))
            if calls == 1:
                other = settings.Session.session_factory()
                try:
                    other.add(AssetAliasModel(name="race_alias"))
                    other.commit()
                finally:
                    other.close()
            return result

        with mock.patch.object(session, "scalars", side_effect=_lookup_then_create_alias, autospec=True):
            AssetManager._add_asset_alias_association(["race_alias"], asset, session=session)
        session.flush()

        assert calls == 2
        assert [a.name for a in asset.aliases] == ["race_alias"]
        assert session.scalar(select(func.count()).select_from(AssetAliasModel)) == 1

    @pytest.mark.parametrize("reference_kind", ["asset", "alias", "name", "uri"])
    def test_register_asset_change_does_not_queue_draining_dag(
        self, reference_kind, session, mock_task_instance, testing_dag_bundle
    ):
        asset = Asset(uri="test://draining", name="draining_asset")
        asset_model = AssetModel(uri=asset.uri, name=asset.name, group="asset")
        dag_model = DagModel(
            dag_id=f"draining_{reference_kind}",
            bundle_name="testing",
            is_draining=True,
            is_stale=False,
        )
        session.add_all([asset_model, dag_model])

        source_alias_names = ()
        if reference_kind == "asset":
            asset_model.scheduled_dags = [DagScheduleAssetReference(dag_id=dag_model.dag_id)]
        elif reference_kind == "alias":
            alias = AssetAliasModel(name="draining_alias", group="asset")
            alias.scheduled_dags = [
                DagScheduleAssetAliasReference(alias_id=alias.id, dag_id=dag_model.dag_id)
            ]
            session.add(alias)
            source_alias_names = [alias.name]
        elif reference_kind == "name":
            session.add(DagScheduleAssetNameReference(name=asset.name, dag_id=dag_model.dag_id))
        else:
            session.add(DagScheduleAssetUriReference(uri=asset.uri, dag_id=dag_model.dag_id))
        session.flush()

        AssetManager.register_asset_change(
            task_instance=mock_task_instance,
            asset=asset,
            source_alias_names=source_alias_names,
            session=session,
        )
        session.flush()

        assert session.scalar(select(func.count()).select_from(AssetEvent)) == 1
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0

    def test_register_asset_change_no_downstreams(self, session, mock_task_instance):
        asset_manager = AssetManager()

        asset = Asset(uri="test://asset1", name="never_consumed")
        asm = AssetModel(uri="test://asset1/", name="never_consumed", group="asset")
        session.add(asm)
        session.flush()

        asset_manager.register_asset_change(task_instance=mock_task_instance, asset=asset, session=session)
        session.flush()

        # Ensure we've created an asset
        assert (
            session.scalar(select(func.count()).select_from(AssetEvent).where(AssetEvent.asset_id == asm.id))
            == 1
        )
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0

    def test_register_asset_change_is_atomic_on_caller_session(self, session, mock_task_instance):
        """The AssetEvent is written on the caller's session: visible before commit, gone after rollback.

        Under the old side-session behaviour the event was committed independently and would be
        orphaned if the caller's transaction rolled back. Registration is now atomic with the caller.
        """
        asset_manager = AssetManager()

        asset = Asset(uri="test://atomic1", name="atomic_asset")
        asm = AssetModel(uri="test://atomic1/", name="atomic_asset", group="asset")
        session.add(asm)
        session.flush()

        event = asset_manager.register_asset_change(
            task_instance=mock_task_instance, asset=asset, session=session
        )
        session.flush()

        # The event is written on the caller's session and carries a real id before any commit.
        assert event is not None
        assert event.id is not None
        event_id = event.id
        assert session.get(AssetEvent, event_id) is not None

        # Rolling back the caller's transaction discards the event -> no orphan row.
        session.rollback()
        assert session.get(AssetEvent, event_id) is None

    def test_queue_dagruns_calls_nonpartitioned_helper(self):
        """`_queue_dagruns` delegates non-partitioned dags to the single non-partitioned helper."""
        dag = DagModel(dag_id="dag1")
        session = mock.MagicMock(spec=Session)
        event = mock.MagicMock()
        with (
            mock.patch.object(AssetManager, "_queue_partitioned_dags"),
            mock.patch.object(AssetManager, "_queue_dagruns_nonpartitioned") as mock_helper,
        ):
            AssetManager._queue_dagruns(
                asset_id=1,
                dags_to_queue={dag},
                partition_key=None,
                partition_date=None,
                event=event,
                task_instance=None,
                session=session,
            )
        mock_helper.assert_called_once_with(1, {dag}, event, session)

    @pytest.mark.parametrize("dialect_name", ["postgresql", "sqlite"])
    def test_queue_dagruns_nonpartitioned_insert_or_ignore(self, dialect_name):
        """On postgres/sqlite the helper emits INSERT ... ON CONFLICT DO NOTHING referencing the event."""
        dag = DagModel(dag_id="dag1")
        session = mock.MagicMock(spec=Session)
        event = AssetEvent(asset_id=1)
        event.id = 99
        with mock.patch("airflow.models.asset.get_dialect_name", return_value=dialect_name):
            AssetManager._queue_dagruns_nonpartitioned(
                asset_id=1, dags_to_queue={dag}, event=event, session=session
            )

        stmt, values = session.execute.call_args.args
        dialect = {"postgresql": postgresql.dialect(), "sqlite": sqlite.dialect()}[dialect_name]
        compiled = str(stmt.compile(dialect=dialect)).upper()
        assert "ON CONFLICT" in compiled
        assert "DO NOTHING" in compiled
        # One ADRQ row is inserted per (dag, event), carrying the denormalized asset_id
        # plus the referenced asset_event_id.
        assert values == [{"asset_id": 1, "target_dag_id": "dag1", "asset_event_id": 99}]

    def test_queue_dagruns_nonpartitioned_upsert_noop_on_mysql(self):
        """On MySQL the helper upserts with a no-op ON DUPLICATE KEY UPDATE (scoped to duplicate
        keys, unlike INSERT IGNORE) referencing the triggering event."""
        dag = DagModel(dag_id="dag1")
        session = mock.MagicMock(spec=Session)
        event = AssetEvent(asset_id=1)
        event.id = 99
        with mock.patch("airflow.models.asset.get_dialect_name", return_value="mysql"):
            AssetManager._queue_dagruns_nonpartitioned(
                asset_id=1, dags_to_queue={dag}, event=event, session=session
            )

        stmt, values = session.execute.call_args.args
        compiled = str(stmt.compile(dialect=mysql.dialect())).upper()
        assert "ON DUPLICATE KEY UPDATE ASSET_ID = ASSET_DAG_RUN_QUEUE.ASSET_ID" in compiled
        assert values == [{"asset_id": 1, "target_dag_id": "dag1", "asset_event_id": 99}]

    def test_register_asset_change_notifies_asset_listener(
        self, session, mock_task_instance, testing_dag_bundle, listener_manager
    ):
        asset_manager = AssetManager()
        asset_listener.clear()
        listener_manager(asset_listener)

        bundle_name = "testing"

        asset = Asset(uri="test://asset1", name="test_asset_1")
        dag1 = DagModel(dag_id="dag3", bundle_name=bundle_name)
        session.add(dag1)

        asm = AssetModel(uri="test://asset1/", name="test_asset_1", group="asset")
        session.add(asm)
        asm.scheduled_dags = [DagScheduleAssetReference(dag_id=dag1.dag_id)]
        session.flush()

        asset_event = asset_manager.register_asset_change(
            task_instance=mock_task_instance, asset=asset, session=session
        )
        session.flush()

        # Ensure the listener was notified
        assert len(asset_listener.changed) == 1
        assert asset_listener.changed[0].uri == asset.uri
        assert len(asset_listener.emitted) == 1
        emitted = asset_listener.emitted[0]
        assert emitted.id == asset_event.id
        assert emitted.timestamp == asset_event.timestamp
        assert emitted.asset_id == asm.id
        assert emitted.source_watcher_name is None
        assert emitted.source_trigger_classpath is None

    def test_register_asset_change_passes_source_asset_watcher_to_listener(self, session, listener_manager):
        asset_listener.clear()
        listener_manager(asset_listener)

        trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
        session.add(trigger)
        session.flush()
        asm = AssetModel(uri="test://asset1/", name="test_asset_1", group="asset")
        asm.add_trigger(trigger, "my_watcher")
        session.add(asm)
        session.flush()

        AssetManager.register_asset_change(
            asset=asm.to_serialized(), source_asset_watcher=asm.watchers[0], session=session
        )

        assert len(asset_listener.emitted) == 1
        emitted = asset_listener.emitted[0]
        assert emitted.source_watcher_name == "my_watcher"
        assert emitted.source_trigger_classpath == "airflow.triggers.testing.SuccessTrigger"

    def test_register_asset_change_defers_notifications_to_callback_sink(
        self, session, mock_task_instance, testing_dag_bundle, listener_manager
    ):
        asset_manager = AssetManager()
        asset_listener.clear()
        listener_manager(asset_listener)

        bundle_name = "testing"

        asset = Asset(uri="test://asset1", name="test_asset_1")
        dag1 = DagModel(dag_id="dag3", bundle_name=bundle_name)
        session.add(dag1)

        asm = AssetModel(uri="test://asset1/", name="test_asset_1", group="asset")
        session.add(asm)
        asm.scheduled_dags = [DagScheduleAssetReference(dag_id=dag1.dag_id)]
        session.flush()

        # When a callback_sink is supplied, listener notifications are collected into it
        # instead of firing inline, so the caller can run them after releasing the lock.
        callback_sink: list = []
        asset_manager.register_asset_change(
            task_instance=mock_task_instance,
            asset=asset,
            session=session,
            callback_sink=callback_sink,
        )
        session.flush()

        assert asset_listener.changed == []
        assert callback_sink

        # Running the collected callbacks fires the listeners.
        for callback in callback_sink:
            callback()
        assert len(asset_listener.changed) == 1
        assert asset_listener.changed[0].uri == asset.uri

    def test_create_assets_notifies_asset_listener(self, session, listener_manager):
        asset_manager = AssetManager()
        asset_listener.clear()
        listener_manager(asset_listener)

        asset = Asset(uri="test://asset1", name="test_asset_1")

        asms = asset_manager.create_assets([asset], session=session)

        # Ensure the listener was notified
        assert len(asset_listener.created) == 1
        assert len(asms) == 1
        assert asset_listener.created[0].uri == asset.uri == asms[0].uri

    @pytest.mark.usefixtures("dag_maker", "testing_dag_bundle", "clear_asset_partition_rows")
    def test_get_or_create_apdr_race_condition(self, session, caplog):
        testing_dag = DagModel(dag_id="testing_dag", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        session.commit()
        session.flush()
        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 0

        rollup_fingerprint = {"asset-1|test://asset1/": {"__type": "RollupMapper", "__var": {}}}

        def _get_or_create_apdr():
            if TYPE_CHECKING:
                assert settings.Session
                assert settings.Session.session_factory

            _session = settings.Session.session_factory()
            _session.begin()
            try:
                return AssetManager._get_or_create_apdr(
                    target_key="test_partition_key",
                    target_partition_date=None,
                    target_dag=testing_dag,
                    rollup_fingerprint=rollup_fingerprint,
                    allow_reuse=True,
                    session=_session,
                ).id
            finally:
                _session.commit()
                _session.close()

        thread_count = 100
        with caplog.at_level(logging.DEBUG):
            with concurrent.futures.ThreadPoolExecutor(max_workers=thread_count) as pool:
                ids = pool.map(lambda _: _get_or_create_apdr(), [None] * thread_count)

        # A thread either finds the row with its lookup, or loses the INSERT to the unique
        # constraint and reuses the winner's row; which one happens is a timing detail.
        msg_counts = Counter(r.msg for r in caplog.records)
        create_msg = "No existing APDR found. Create APDR for key test_partition_key dag_id testing_dag"
        found_msg = "Existing APDR found for key test_partition_key dag_id testing_dag"
        lost_race_msg = (
            "Another process created the APDR for key test_partition_key dag_id testing_dag first; reusing it"
        )
        assert msg_counts[create_msg] == 1
        assert msg_counts[found_msg] + msg_counts[lost_race_msg] == thread_count - 1

        assert len(set(ids)) == 1
        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 1

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_get_or_create_apdr_reuses_winner_after_losing_insert_and_keeps_unflushed_rows(self, session):
        """An APDR INSERT that loses to the unique constraint reuses the row that won.

        Rolling back the savepoint must not expunge rows the caller added before and has not
        flushed, such as the ``Log`` rows ``_queue_partitioned_dags`` adds between APDRs.
        """
        testing_dag = DagModel(dag_id="testing_dag_lost_race", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        session.commit()
        log_row = Log(event="added before the savepoint")
        session.add(log_row)
        real_lookup = AssetManager._get_latest_pending_apdr

        def lookup_misses_concurrent_insert(*, target_key, target_dag_id, session):
            # Another writer inserts the row right after this lookup, so the INSERT that
            # follows collides with it on the unique constraint.
            lookup.side_effect = real_lookup
            session.execute(
                insert(AssetPartitionDagRun).values(
                    target_dag_id=target_dag_id, partition_key=target_key, pending_partition_key=target_key
                )
            )
            return None

        with mock.patch.object(
            AssetManager,
            "_get_latest_pending_apdr",
            autospec=True,
            side_effect=lookup_misses_concurrent_insert,
        ) as lookup:
            apdr = AssetManager._get_or_create_apdr(
                target_key="2026-05-20",
                target_partition_date=None,
                target_dag=testing_dag,
                rollup_fingerprint={},
                allow_reuse=True,
                session=session,
            )

        assert lookup.call_count == 2
        assert apdr.pending_partition_key == "2026-05-20"
        assert session.scalars(
            select(AssetPartitionDagRun.id).where(AssetPartitionDagRun.target_dag_id == testing_dag.dag_id)
        ).all() == [apdr.id]
        session.flush()
        assert session.scalar(select(Log.event).where(Log.id == log_row.id)) == "added before the savepoint"

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_get_or_create_apdr_suppresses_conflicting_partition_date(self, session):
        """Two events resolving the same target key to different dates → suppress to None.

        Rather than an order-dependent first-event-wins, conflicting carried dates produce a
        deterministic ``None`` so the consumer DagRun is not stamped with a wrong, unstable date.
        """
        testing_dag = DagModel(dag_id="testing_dag_pd_conflict", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        session.commit()
        fp = {"asset-1|test://asset1/": {"__type": "IdentityMapper", "__var": {}}}

        first = AssetManager._get_or_create_apdr(
            target_key="2026-05-20",
            target_partition_date=timezone.parse("2026-05-20T00:00:00"),
            target_dag=testing_dag,
            rollup_fingerprint=fp,
            allow_reuse=True,
            session=session,
        )
        assert first.partition_date == timezone.parse("2026-05-20T00:00:00")

        # A second contributing event resolves the same key to a DIFFERENT date.
        second = AssetManager._get_or_create_apdr(
            target_key="2026-05-20",
            target_partition_date=timezone.parse("2026-05-21T00:00:00"),
            target_dag=testing_dag,
            rollup_fingerprint=fp,
            allow_reuse=True,
            session=session,
        )
        assert second.id == first.id  # same pending APDR
        assert second.partition_date is None  # conflict suppressed, deterministic

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_get_or_create_apdr_keeps_agreeing_partition_date(self, session):
        """A later event carrying the same (or no) date does not trip the conflict suppression."""
        testing_dag = DagModel(dag_id="testing_dag_pd_agree", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        session.commit()
        fp = {"asset-1|test://asset1/": {"__type": "IdentityMapper", "__var": {}}}
        source_date = timezone.parse("2026-05-20T00:00:00")

        kwargs = dict(
            target_key="2026-05-20",
            target_dag=testing_dag,
            rollup_fingerprint=fp,
            allow_reuse=True,
            session=session,
        )
        first = AssetManager._get_or_create_apdr(target_partition_date=source_date, **kwargs)
        # Same date agrees → kept.
        same = AssetManager._get_or_create_apdr(target_partition_date=source_date, **kwargs)
        assert same.id == first.id
        assert same.partition_date == source_date
        # A None-carrying event (e.g. a temporal mapper, resolved by the scheduler) is not a
        # conflict → the existing date is kept.
        with_none = AssetManager._get_or_create_apdr(target_partition_date=None, **kwargs)
        assert with_none.id == first.id
        assert with_none.partition_date == source_date

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_get_or_create_apdr_adopts_date_when_existing_is_none(self, session):
        """An APDR created with no date adopts a later event's carried date (not dropped)."""
        testing_dag = DagModel(dag_id="testing_dag_pd_adopt", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        session.commit()
        fp = {"asset-1|test://asset1/": {"__type": "IdentityMapper", "__var": {}}}
        source_date = timezone.parse("2026-05-20T00:00:00")

        kwargs = dict(
            target_key="2026-05-20",
            target_dag=testing_dag,
            rollup_fingerprint=fp,
            allow_reuse=True,
            session=session,
        )
        # First event carries no date (e.g. producer had no partition_date).
        first = AssetManager._get_or_create_apdr(target_partition_date=None, **kwargs)
        assert first.partition_date is None
        # A later identity event carries a real date → adopted, not silently dropped.
        adopted = AssetManager._get_or_create_apdr(target_partition_date=source_date, **kwargs)
        assert adopted.id == first.id
        assert adopted.partition_date == source_date

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_get_or_create_apdr_recovers_after_conflict(self, session):
        """Once a conflict has suppressed the date to None, a later event re-adopts a date."""
        testing_dag = DagModel(dag_id="testing_dag_pd_recover", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        session.commit()
        fp = {"asset-1|test://asset1/": {"__type": "IdentityMapper", "__var": {}}}
        date_1 = timezone.parse("2026-05-20T00:00:00")
        date_2 = timezone.parse("2026-05-21T00:00:00")

        kwargs = dict(
            target_key="2026-05-20",
            target_dag=testing_dag,
            rollup_fingerprint=fp,
            allow_reuse=True,
            session=session,
        )
        first = AssetManager._get_or_create_apdr(target_partition_date=date_1, **kwargs)
        assert first.partition_date == date_1
        # Conflicting date suppresses to None.
        conflicted = AssetManager._get_or_create_apdr(target_partition_date=date_2, **kwargs)
        assert conflicted.partition_date is None
        # A subsequent event re-adopts (suppression is not permanently sticky).
        recovered = AssetManager._get_or_create_apdr(target_partition_date=date_2, **kwargs)
        assert recovered.id == first.id
        assert recovered.partition_date == date_2

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_carry_partition_date_failure_degrades_to_none(self, session, dag_maker, mock_task_instance):
        """A mapper whose carry_partition_date raises must not abort the write.

        The consumer is still queued via partition_key; only the carried partition_date is lost
        (set to None), mirroring how a to_downstream failure is caught and handled in the loop.
        """
        asset_def = Asset(uri="s3://bucket/carry_raise", name="carry_raise")
        with dag_maker(
            dag_id="carry_raise_consumer",
            schedule=PartitionedAssetTimetable(
                assets=asset_def,
                partition_mapper_config={asset_def: IdentityMapper()},
            ),
            serialized=True,
        ):
            EmptyOperator(task_id="t")
        dag_maker.create_dagrun()
        dag_maker.sync_dagbag_to_db()

        with (
            mock.patch.object(IdentityMapper, "carry_partition_date", side_effect=RuntimeError("boom")),
            mock.patch("airflow.assets.manager.log") as mock_log,
        ):
            AssetManager.register_asset_change(
                task_instance=mock_task_instance,
                asset=asset_def,
                session=session,
                partition_key="2026-05-20",
                partition_date=timezone.parse("2026-05-20T00:00:00"),
            )
            session.flush()

        # Write not aborted: the consumer is still queued...
        apdr = session.scalar(select(AssetPartitionDagRun))
        assert apdr is not None
        # ...but the failed carry degraded to None instead of propagating.
        assert apdr.partition_date is None
        mock_log.exception.assert_called_once()

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    @pytest.mark.parametrize("allow_reuse", [True, False])
    def test_get_or_create_apdr_allow_reuse(self, session, allow_reuse):
        dag = DagModel(dag_id="reuse_test_dag", is_stale=False, bundle_name="testing")
        session.add(dag)
        session.flush()

        with capture_orm_selects("asset_partition_dag_run") as lookups:
            apdrs = [
                AssetManager._get_or_create_apdr(
                    target_key="key-1",
                    target_partition_date=None,
                    target_dag=dag,
                    rollup_fingerprint={},
                    allow_reuse=allow_reuse,
                    session=session,
                )
                for _ in range(2)
            ]

        # Two lookups, and the lock of the pending row the second one finds.
        assert len(lookups) == (3 if allow_reuse else 0)
        expected_count = 1 if allow_reuse else 2
        assert len({apdr.id for apdr in apdrs}) == expected_count
        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == expected_count
        assert all(apdr.created_dag_run_id is None for apdr in apdrs)
        # Only a reusable row takes part in the one-pending-row-per-key constraint.
        assert {apdr.pending_partition_key for apdr in apdrs} == {"key-1" if allow_reuse else None}

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_concurrent_events_from_different_assets_share_one_pending_apdr(self, dag_maker, session):
        """Events from two producer assets racing on one partition key accumulate on one APDR.

        If the second writer looks the key up before the first writer commits its APDR, it finds
        nothing and inserts its own. Two pending APDRs holding one event each can
        never satisfy ``asset_a & asset_b``, and the consumer Dag never runs.
        """
        asset_a = Asset(name="race-asset-a")
        asset_b = Asset(name="race-asset-b")
        with dag_maker(
            dag_id="race-consumer",
            schedule=PartitionedAssetTimetable(
                assets=asset_a & asset_b, default_partition_mapper=IdentityMapper()
            ),
            serialized=True,
        ):
            EmptyOperator(task_id="hi")
        dag_maker.sync_dagbag_to_db()
        session.commit()

        test_thread = threading.get_ident()
        second_writer_inserting_apdr = threading.Event()

        def on_execute(conn, cursor, statement, parameters, context, executemany):
            if threading.get_ident() != test_thread and statement.startswith(
                "INSERT INTO asset_partition_dag_run "
            ):
                second_writer_inserting_apdr.set()

        def run_second_writer():
            with create_session(scoped=False) as second:
                AssetManager.register_asset_change(asset=asset_b, partition_key="day-1", session=second)

        event.listen(settings.engine, "before_cursor_execute", on_execute)
        try:
            # The pool is outermost so that, on failure, ``first`` rolls back and releases its
            # lock before the pool joins the blocked second writer; otherwise the test hangs.
            with (
                concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool,
                create_session(scoped=False) as first,
            ):
                AssetManager.register_asset_change(asset=asset_a, partition_key="day-1", session=first)
                first.flush()
                second_done = pool.submit(run_second_writer)
                assert second_writer_inserting_apdr.wait(timeout=30)
                first.commit()
                second_done.result(timeout=30)
        finally:
            event.remove(settings.engine, "before_cursor_execute", on_execute)

        pending = session.scalars(
            select(AssetPartitionDagRun).where(AssetPartitionDagRun.target_dag_id == "race-consumer")
        ).all()
        assert len(pending) == 1
        logged_events = session.scalar(
            select(func.count())
            .select_from(PartitionedAssetKeyLog)
            .where(PartitionedAssetKeyLog.asset_partition_dag_run_id == pending[0].id)
        )
        assert logged_events == 2

    @pytest.mark.backend("postgres", "mysql")
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_concurrent_events_updating_one_pending_apdr_both_register(self, dag_maker, session):
        """Two writers that lock one pending APDR and then both update it must not deadlock.

        Shared locks on MySQL would: each writer's update waits for the other's shared lock.
        This guards the lock mode of ``_get_latest_pending_apdr``; an unlocked lookup passes too.
        """
        asset = Asset(name="update-race-asset")
        with dag_maker(
            dag_id="update-race-consumer",
            schedule=PartitionedAssetTimetable(assets=asset, batch_asset_events=True),
            serialized=True,
        ):
            EmptyOperator(task_id="hi")
        dag_maker.sync_dagbag_to_db()
        # The pending APDR carries no partition_date, so each writer below sets one on it.
        AssetManager.register_asset_change(asset=asset, partition_key="day-1", session=session)
        session.commit()

        both_locked = threading.Barrier(2)
        real_reconcile = AssetManager._reconcile_partition_date

        def reconcile_once_both_locked(**kwargs):
            # When the second writer waits on the first one's lock, the barrier times out.
            with contextlib.suppress(threading.BrokenBarrierError):
                both_locked.wait(timeout=5)
            real_reconcile(**kwargs)

        def write():
            with create_session(scoped=False) as writer_session:
                AssetManager.register_asset_change(
                    asset=asset,
                    partition_key="day-1",
                    partition_date=timezone.datetime(2026, 1, 1),
                    session=writer_session,
                )

        with mock.patch.object(
            AssetManager,
            "_reconcile_partition_date",
            autospec=True,
            side_effect=reconcile_once_both_locked,
        ):
            with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
                writers = [pool.submit(write) for _ in range(2)]
                for writer in writers:
                    writer.result(timeout=60)

        apdr = session.scalars(
            select(AssetPartitionDagRun).where(AssetPartitionDagRun.target_dag_id == "update-race-consumer")
        ).one()
        assert apdr.partition_date == timezone.datetime(2026, 1, 1)
        logged_events = session.scalar(
            select(func.count())
            .select_from(PartitionedAssetKeyLog)
            .where(PartitionedAssetKeyLog.asset_partition_dag_run_id == apdr.id)
        )
        assert logged_events == 3

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_get_or_create_apdr_inserts_again_when_winner_was_consumed(self, session, dag_maker):
        """A winner turned into a Dag run before the loser looks it up has freed the key, so the loser inserts anew."""
        with dag_maker(dag_id="consumed_winner_producer", serialized=True):
            EmptyOperator(task_id="hi")
        dag_run = dag_maker.create_dagrun()
        testing_dag = DagModel(dag_id="testing_dag_consumed_winner", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        winner = AssetPartitionDagRun(
            target_dag_id=testing_dag.dag_id, partition_key="k", pending_partition_key="k"
        )
        session.add(winner)
        session.commit()
        lookups = []

        def lookup_misses_then_consumes_winner(*, target_key, target_dag_id, session):
            if lookups:
                winner.created_dag_run_id = dag_run.id
                session.flush()
            lookups.append(target_key)
            return None

        with mock.patch.object(
            AssetManager,
            "_get_latest_pending_apdr",
            autospec=True,
            side_effect=lookup_misses_then_consumes_winner,
        ):
            apdr = AssetManager._get_or_create_apdr(
                target_key="k",
                target_partition_date=None,
                target_dag=testing_dag,
                rollup_fingerprint={},
                allow_reuse=True,
                session=session,
            )
        session.flush()

        assert apdr.id != winner.id
        assert apdr.pending_partition_key == "k"
        assert dict(
            session.execute(
                select(AssetPartitionDagRun.id, AssetPartitionDagRun.pending_partition_key).where(
                    AssetPartitionDagRun.target_dag_id == testing_dag.dag_id
                )
            ).all()
        ) == {winner.id: None, apdr.id: "k"}

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_get_or_create_apdr_reraises_when_insert_keeps_conflicting(self, session):
        testing_dag = DagModel(dag_id="testing_dag_no_winner", is_stale=False, bundle_name="testing")
        session.add(testing_dag)
        session.commit()
        session.add(
            AssetPartitionDagRun(
                target_dag_id=testing_dag.dag_id, partition_key="k", pending_partition_key="k"
            )
        )
        session.flush()

        with mock.patch.object(AssetManager, "_get_latest_pending_apdr", autospec=True, return_value=None):
            with pytest.raises(exc.IntegrityError):
                AssetManager._get_or_create_apdr(
                    target_key="k",
                    target_partition_date=None,
                    target_dag=testing_dag,
                    rollup_fingerprint={},
                    allow_reuse=True,
                    session=session,
                )

        assert (
            session.scalar(
                select(func.count())
                .select_from(AssetPartitionDagRun)
                .where(AssetPartitionDagRun.target_dag_id == testing_dag.dag_id)
            )
            == 1
        )

    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_queue_dagruns_creates_apdrs_in_dag_id_order(self, session, dag_maker):
        """Partitioned consumers get their APDRs in dag_id order whatever order the set iterates in."""
        asset = Asset(name="ordered-asset")
        for dag_id in ("z-consumer", "a-consumer"):
            with dag_maker(
                dag_id=dag_id,
                schedule=PartitionedAssetTimetable(assets=asset, default_partition_mapper=IdentityMapper()),
                serialized=True,
            ):
                EmptyOperator(task_id="hi")
        dag_maker.sync_dagbag_to_db()
        session.commit()

        class ReverseOrderSet(set):
            def __iter__(self):
                return iter(sorted(super().__iter__(), key=lambda d: d.dag_id, reverse=True))

        real_queue_dagruns = AssetManager._queue_dagruns

        def queue_dagruns_in_reverse_order(*, dags_to_queue, **kwargs):
            real_queue_dagruns(dags_to_queue=ReverseOrderSet(dags_to_queue), **kwargs)

        with mock.patch.object(
            AssetManager, "_queue_dagruns", autospec=True, side_effect=queue_dagruns_in_reverse_order
        ):
            AssetManager.register_asset_change(asset=asset, partition_key="day-1", session=session)
        session.flush()

        assert session.scalars(
            select(AssetPartitionDagRun.target_dag_id).order_by(AssetPartitionDagRun.id)
        ).all() == ["a-consumer", "z-consumer"]

    @pytest.mark.need_serialized_dag
    @pytest.mark.parametrize(
        ("consumer_dag_ids", "expected"),
        [
            pytest.param(
                ["fanout-consumer"],
                [("fanout-consumer", "k-1"), ("fanout-consumer", "k-2"), ("fanout-consumer", "k-3")],
                id="single-consumer",
            ),
            pytest.param(
                ["z-fanout-consumer", "a-fanout-consumer"],
                [
                    ("a-fanout-consumer", "k-1"),
                    ("a-fanout-consumer", "k-2"),
                    ("a-fanout-consumer", "k-3"),
                    ("z-fanout-consumer", "k-1"),
                    ("z-fanout-consumer", "k-2"),
                    ("z-fanout-consumer", "k-3"),
                ],
                id="multiple-consumers",
            ),
        ],
    )
    @pytest.mark.usefixtures("clear_asset_partition_rows")
    @mock.patch.object(IdentityMapper, "to_downstream", autospec=True, return_value=["k-3", "k-2", "k-1"])
    def test_partition_fanout_creates_apdrs_in_key_order(
        self, mock_to_downstream, session, dag_maker, consumer_dag_ids, expected
    ):
        asset = Asset(name="fanout-order-asset")
        for dag_id in consumer_dag_ids:
            with dag_maker(
                dag_id=dag_id,
                schedule=PartitionedAssetTimetable(assets=asset, batch_asset_events=True),
                session=session,
            ):
                EmptyOperator(task_id="consume")
        with dag_maker(
            dag_id="fanout-producer", schedule=PartitionedAtRuntime(), session=session
        ) as producer:
            EmptyOperator(task_id="emit", outlets=[asset])
        dag_run = dag_maker.create_dagrun(partition_key="source-key", session=session)
        [ti] = dag_run.get_task_instances(session=session)

        TaskInstance.register_asset_changes_in_db(
            ti=ti,
            task_outlets=[outlet.asprofile() for outlet in producer.get_task("emit").outlets],
            outlet_events=[],
            session=session,
        )
        session.flush()

        assert (
            session.execute(
                select(
                    AssetPartitionDagRun.target_dag_id, AssetPartitionDagRun.pending_partition_key
                ).order_by(AssetPartitionDagRun.id)
            ).all()
            == expected
        )
        assert (
            session.execute(
                select(
                    PartitionedAssetKeyLog.target_dag_id, PartitionedAssetKeyLog.target_partition_key
                ).order_by(PartitionedAssetKeyLog.id)
            ).all()
            == expected
        )
        assert mock_to_downstream.call_count == len(consumer_dag_ids)

    def test_assigning_created_dag_run_id_clears_pending_partition_key(self):
        apdr = AssetPartitionDagRun(target_dag_id="d", partition_key="k", pending_partition_key="k")

        apdr.created_dag_run_id = 123

        assert apdr.pending_partition_key is None

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_audit_log_rows")
    @pytest.mark.parametrize("source", ["watcher", "api", "run"])
    def test_missing_partition_key_audit_names_event_source(self, session, dag_maker, source):
        """The audit row names the watcher for a watcher's event, the event for a REST API one, else the run."""
        asset = Asset(name="missing-key-asset")
        with dag_maker(
            dag_id="missing-key-consumer",
            schedule=PartitionedAssetTimetable(assets=asset),
            session=session,
        ):
            EmptyOperator(task_id="t1")
        session.commit()

        asset_model = session.scalar(select(AssetModel).where(AssetModel.name == asset.name))
        watcher = None
        if source == "watcher":
            trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={"token": "hidden"})
            session.add(trigger)
            session.flush()
            asset_model.add_trigger(trigger, "my-watcher")
            session.flush()
            [watcher] = trigger.asset_watchers

        event = AssetManager.register_asset_change(
            asset=asset_model.to_serialized(),
            source_asset_watcher=watcher,
            source_is_api=source == "api",
            session=session,
        )
        session.flush()

        extra = session.scalars(select(Log.extra).where(Log.event == "missing partition key")).one()
        if source == "watcher":
            assert extra == (
                "Listening Dags are partition-aware but the asset watcher event has no partition key "
                f"(listening_dags=['missing-key-consumer'], asset_id={asset_model.id}, "
                "watcher_name=my-watcher, "
                "trigger_classpath=airflow.triggers.testing.SuccessTrigger)"
            )
        elif source == "api":
            assert event is not None
            assert extra == (
                "Listening Dags are partition-aware but the REST API asset event has no partition key "
                f"(listening_dags=['missing-key-consumer'], asset_id={asset_model.id}, "
                f"asset_event_id={event.id})"
            )
        else:
            assert extra == (
                "Listening Dags are partition-aware but the run has no partition key "
                f"(listening_dags=['missing-key-consumer'], asset_id={asset_model.id}, "
                "run_id=None, dag_id=None, task_id=None)"
            )

    @pytest.mark.need_serialized_dag
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows")
    def test_queue_partitioned_dags_stamps_rollup_fingerprint(self, session, dag_maker):
        """APDR created by _queue_partitioned_dags is stamped with the correct rollup fingerprint."""
        from airflow.sdk import Asset, HourWindow, RollupMapper, StartOfHourMapper
        from airflow.sdk.definitions.timetables.assets import PartitionedAssetTimetable
        from airflow.timetables.base import compute_rollup_fingerprint
        from airflow.timetables.simple import PartitionedAssetTimetable as CorePartitionedAssetTimetable

        asset_1 = Asset(name="asset-stamp-test")
        # sdk version — dag_maker serializes this to a core timetable.
        rollup_schedule = PartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
            ),
        )
        # core version — compute_rollup_fingerprint requires ``.partitioned = True``.
        core_rollup_schedule = CorePartitionedAssetTimetable(
            assets=asset_1,
            default_partition_mapper=RollupMapper(
                upstream_mapper=StartOfHourMapper(),
                window=HourWindow(),
            ),
        )
        with dag_maker(
            dag_id="rollup-consumer-stamp",
            schedule=rollup_schedule,
            session=session,
        ):
            from airflow.providers.standard.operators.empty import EmptyOperator

            EmptyOperator(task_id="t1")
        session.commit()

        expected_fp = compute_rollup_fingerprint(core_rollup_schedule)

        # Produce an asset event to trigger APDR creation. The producer is a
        # partition-at-runtime Dag so its run can carry a ``partition_key`` that
        # the emitted ``AssetEvent`` inherits.
        from airflow.models.taskinstance import TaskInstance
        from airflow.sdk import PartitionedAtRuntime

        with dag_maker(
            dag_id="stamp-producer", schedule=PartitionedAtRuntime(), session=session
        ) as producer_dag:
            from airflow.providers.standard.operators.empty import EmptyOperator

            EmptyOperator(task_id="hi", outlets=[asset_1])

        dr = dag_maker.create_dagrun(partition_key="2024-01-01T00:00:00", session=session)
        [ti] = dr.get_task_instances(session=session)
        session.commit()

        TaskInstance.register_asset_changes_in_db(
            ti=ti,
            task_outlets=[o.asprofile() for o in producer_dag.get_task("hi").outlets],
            outlet_events=[],
            session=session,
        )
        session.commit()

        apdr = session.scalar(
            select(AssetPartitionDagRun).where(
                AssetPartitionDagRun.target_dag_id == "rollup-consumer-stamp",
                AssetPartitionDagRun.created_dag_run_id.is_(None),
            )
        )
        assert apdr is not None, "APDR should have been created"
        assert apdr.rollup_fingerprint == expected_fp, (
            "APDR rollup_fingerprint must match compute_rollup_fingerprint(timetable)"
        )

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_register_asset_change_queues_stale_dag(self, session, mock_task_instance):
        asset_manager = AssetManager()
        bundle_name = "testing"

        # Setup an Asset
        asset_uri = "test://stale_asset/"
        asset_name = "test_stale_asset"
        asset_definition = Asset(uri=asset_uri, name=asset_name)

        asm = AssetModel(uri=asset_uri, name=asset_name, group="asset")
        session.add(asm)

        # Setup a Dag that is STALE but NOT PAUSED
        # We want stale Dags to still receive asset updates
        stale_dag = DagModel(dag_id="stale_dag", is_stale=True, is_paused=False, bundle_name=bundle_name)
        session.add(stale_dag)

        # Link the Stale Dag to the Asset
        asm.scheduled_dags = [DagScheduleAssetReference(dag_id=stale_dag.dag_id)]

        session.flush()

        # Register the asset change
        asset_manager.register_asset_change(
            task_instance=mock_task_instance, asset=asset_definition, session=session
        )
        session.flush()

        # Verify the stale Dag was NOT ignored
        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 1

        queued_id = session.scalar(select(AssetDagRunQueue.target_dag_id))
        assert queued_id == "stale_dag"

    @pytest.mark.usefixtures("testing_dag_bundle")
    def test_partitioned_asset_event_does_not_trigger_non_partitioned_dag(self, session, mock_task_instance):
        """partitioned asset events (events with partition key) must not queue non-partition-aware Dags."""
        asm = AssetModel(uri="test://asset/", name="test_asset", group="asset")
        session.add(asm)
        dag = DagModel(
            dag_id="consumer_dag", is_paused=False, bundle_name="testing", timetable_partitioned=False
        )
        session.add(dag)
        asm.scheduled_dags = [DagScheduleAssetReference(dag_id=dag.dag_id)]
        session.flush()

        AssetManager.register_asset_change(
            task_instance=mock_task_instance,
            asset=Asset(uri="test://asset/", name="test_asset"),
            session=session,
            partition_key="2024-01-01T00:00:00+00:00",
        )
        session.flush()

        assert session.scalar(select(func.count()).select_from(AssetDagRunQueue)) == 0

    @pytest.mark.parametrize(
        ("cap", "expect_trip"),
        [
            # WeekWindow always fans a weekly upstream out into 7 daily keys.
            pytest.param(2, True, id="way_over_cap"),
            # at-cap (cap == 7) and one-over (cap == 6) pin the boundary at
            # ``>`` not ``>=``; a flipped comparison would still pass way_over.
            pytest.param(7, False, id="at_cap_allowed"),
            pytest.param(6, True, id="one_over_cap_trips"),
        ],
    )
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows", "clear_audit_log_rows")
    def test_partition_fan_out_cap(self, session, dag_maker, mock_task_instance, cap, expect_trip):
        """The ``[scheduler] partition_mapper_max_downstream_keys`` cap gates fan-out.

        A WeekWindow fan-out of 7 daily keys is either queued in full (cap >= 7)
        or skipped entirely — no APDR queued, ``log.error`` fired, and a Log row
        written — when it exceeds the cap.
        """
        asset_def = Asset(uri=f"s3://bucket/weekly_{cap}", name=f"weekly_{cap}")
        mapper = FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow())
        dag_id = f"fan_out_dag_cap_{cap}"
        with dag_maker(
            dag_id=dag_id,
            schedule=PartitionedAssetTimetable(assets=asset_def, partition_mapper_config={asset_def: mapper}),
            serialized=True,
        ):
            EmptyOperator(task_id="t")
        dag_maker.create_dagrun()
        dag_maker.sync_dagbag_to_db()

        with (
            conf_vars({("scheduler", "partition_mapper_max_downstream_keys"): str(cap)}),
            mock.patch("airflow.assets.manager.log") as mock_log,
        ):
            AssetManager.register_asset_change(
                task_instance=mock_task_instance,
                asset=asset_def,
                session=session,
                partition_key="2024-06-03T00:00:00",
            )
            session.flush()

        apdr_count = session.scalar(select(func.count()).select_from(AssetPartitionDagRun))
        log_extras = session.scalars(select(Log.extra).where(Log.event == "partition fan-out exceeded")).all()
        if not expect_trip:
            assert apdr_count == 7
            assert log_extras == []
            mock_log.error.assert_not_called()
            return

        assert apdr_count == 0
        assert len(log_extras) == 1
        assert dag_id in log_extras[0]
        assert f"partition_mapper_max_downstream_keys={cap}" in log_extras[0]
        # The scheduler-log `log.error` line is a separate observable from the
        # DB Log row; pin its keyword fields so a rename / level flip is caught.
        mock_log.error.assert_called_once()
        error_call = mock_log.error.call_args
        assert error_call.kwargs["target_dag"] == dag_id
        assert error_call.kwargs["source_partition_key"] == "2024-06-03T00:00:00"
        assert error_call.kwargs["produced_keys"] == 7
        assert error_call.kwargs["max_downstream_keys"] == cap
        assert error_call.kwargs["cap_source"] == f"[scheduler] partition_mapper_max_downstream_keys={cap}"

    @conf_vars({("scheduler", "partition_mapper_max_downstream_keys"): "100"})
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows", "clear_audit_log_rows")
    def test_partition_fanout_per_mapper_override_stricter_than_global_trips(
        self, session, dag_maker, mock_task_instance
    ):
        """Per-mapper max_downstream_keys=3 trips even when the global cap is 100.

        Proves the per-mapper override takes precedence over a more permissive global.
        The Log.extra must mention 'max_downstream_keys=3' and must NOT mention
        'partition_mapper_max_downstream_keys' (i.e. the global cap name is absent from the message).
        """
        asset_def = Asset(uri="s3://bucket/per_mapper_strict", name="per_mapper_strict")
        # WeekWindow produces 7 daily keys; per-mapper cap of 3 must trip first.
        mapper = FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow(), max_downstream_keys=3)
        with dag_maker(
            dag_id="per_mapper_strict_dag",
            schedule=PartitionedAssetTimetable(assets=asset_def, partition_mapper_config={asset_def: mapper}),
            serialized=True,
        ):
            EmptyOperator(task_id="t")
        dag_maker.create_dagrun()
        dag_maker.sync_dagbag_to_db()

        with mock.patch("airflow.assets.manager.log") as mock_log:
            AssetManager.register_asset_change(
                task_instance=mock_task_instance,
                asset=asset_def,
                session=session,
                partition_key="2024-06-03T00:00:00",
            )
            session.flush()

        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 0
        log_extras = session.scalars(select(Log.extra).where(Log.event == "partition fan-out exceeded")).all()
        assert len(log_extras) == 1
        assert "max_downstream_keys=3" in log_extras[0]
        assert "partition_mapper_max_downstream_keys" not in log_extras[0]
        # Pin the scheduler-log error kwargs for the per-mapper path symmetrically
        # with the global-cap path in test_partition_fan_out_cap.
        mock_log.error.assert_called_once()
        error_call = mock_log.error.call_args
        assert error_call.kwargs["cap_source"] == "max_downstream_keys=3"

    @conf_vars({("scheduler", "partition_mapper_max_downstream_keys"): "3"})
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows", "clear_audit_log_rows")
    def test_partition_fanout_per_mapper_override_looser_than_global_permits(
        self, session, dag_maker, mock_task_instance
    ):
        """Per-mapper max_downstream_keys=10 permits 7 keys even when the global cap is 3.

        Proves the per-mapper override can relax, not just tighten, the cap.
        """
        asset_def = Asset(uri="s3://bucket/per_mapper_loose", name="per_mapper_loose")
        # Global cap of 3 would block the 7-key WeekWindow fanout, but per-mapper
        # max_downstream_keys=10 overrides it and all 7 rows must be queued.
        mapper = FanOutMapper(
            upstream_mapper=StartOfWeekMapper(), window=WeekWindow(), max_downstream_keys=10
        )
        with dag_maker(
            dag_id="per_mapper_loose_dag",
            schedule=PartitionedAssetTimetable(assets=asset_def, partition_mapper_config={asset_def: mapper}),
            serialized=True,
        ):
            EmptyOperator(task_id="t")
        dag_maker.create_dagrun()
        dag_maker.sync_dagbag_to_db()

        AssetManager.register_asset_change(
            task_instance=mock_task_instance,
            asset=asset_def,
            session=session,
            partition_key="2024-06-03T00:00:00",
        )
        session.flush()

        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 7
        assert (
            session.scalar(
                select(func.count()).select_from(Log).where(Log.event == "partition fan-out exceeded")
            )
            == 0
        )

    @conf_vars({("scheduler", "partition_mapper_max_downstream_keys"): "1"})
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows", "clear_audit_log_rows")
    def test_partition_fanout_per_mapper_at_cap_is_allowed(self, session, dag_maker, mock_task_instance):
        """Per-mapper max_downstream_keys=7 with a 7-key fanout: exactly at cap is allowed.

        Pairs with test_partition_fanout_per_mapper_one_over_cap_trips to pin the
        boundary at '>' (not '>=') on the per-mapper branch.
        """
        asset_def = Asset(uri="s3://bucket/per_mapper_at_cap", name="per_mapper_at_cap")
        mapper = FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow(), max_downstream_keys=7)
        with dag_maker(
            dag_id="per_mapper_at_cap_dag",
            schedule=PartitionedAssetTimetable(assets=asset_def, partition_mapper_config={asset_def: mapper}),
            serialized=True,
        ):
            EmptyOperator(task_id="t")
        dag_maker.create_dagrun()
        dag_maker.sync_dagbag_to_db()

        AssetManager.register_asset_change(
            task_instance=mock_task_instance,
            asset=asset_def,
            session=session,
            partition_key="2024-06-03T00:00:00",
        )
        session.flush()

        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 7
        assert (
            session.scalar(
                select(func.count()).select_from(Log).where(Log.event == "partition fan-out exceeded")
            )
            == 0
        )

    @conf_vars({("scheduler", "partition_mapper_max_downstream_keys"): "1"})
    @pytest.mark.usefixtures("testing_dag_bundle", "clear_asset_partition_rows", "clear_audit_log_rows")
    def test_partition_fanout_per_mapper_one_over_cap_trips(self, session, dag_maker, mock_task_instance):
        """Per-mapper max_downstream_keys=6 with a 7-key fanout: one over cap trips the guard.

        Pairs with test_partition_fanout_per_mapper_at_cap_is_allowed to lock the
        boundary: 7 keys at cap=7 is allowed, but 7 keys at cap=6 is not.
        """
        asset_def = Asset(uri="s3://bucket/per_mapper_over_cap", name="per_mapper_over_cap")
        mapper = FanOutMapper(upstream_mapper=StartOfWeekMapper(), window=WeekWindow(), max_downstream_keys=6)
        with dag_maker(
            dag_id="per_mapper_over_cap_dag",
            schedule=PartitionedAssetTimetable(assets=asset_def, partition_mapper_config={asset_def: mapper}),
            serialized=True,
        ):
            EmptyOperator(task_id="t")
        dag_maker.create_dagrun()
        dag_maker.sync_dagbag_to_db()

        AssetManager.register_asset_change(
            task_instance=mock_task_instance,
            asset=asset_def,
            session=session,
            partition_key="2024-06-03T00:00:00",
        )
        session.flush()

        assert session.scalar(select(func.count()).select_from(AssetPartitionDagRun)) == 0
        log_extras = session.scalars(select(Log.extra).where(Log.event == "partition fan-out exceeded")).all()
        assert len(log_extras) == 1
        assert "max_downstream_keys=6" in log_extras[0]


def _make_dag(dag_id: str) -> DagModel:
    dag = mock.Mock(spec=DagModel)
    dag.dag_id = dag_id
    return dag


def _make_asset_model(
    scheduled_dags: dict[str, list[str]] | None = None,
    allow_global: dict[str, bool] | None = None,
) -> AssetModel:
    """Create a mock AssetModel.

    :param scheduled_dags: mapping of dag_id -> allow_producer_teams for each consumer reference.
    :param allow_global: mapping of dag_id -> allow_global_producers for each consumer reference.
    """
    allow_global = allow_global or {}
    model = mock.Mock(spec=AssetModel)
    model.scheduled_dags = [
        mock.Mock(
            dag_id=dag_id,
            allow_producer_teams=teams,
            allow_global_producers=allow_global.get(dag_id, True),
        )
        for dag_id, teams in (scheduled_dags or {}).items()
    ]
    return model


class TestAssetMetricsTeamName:
    @pytest.mark.usefixtures("clear_teams")
    @pytest.mark.parametrize(
        ("multi_team", "expect_team_tag"),
        [
            pytest.param("true", True, id="with_team"),
            pytest.param("false", False, id="without_team"),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_asset_updates_respects_team_name(
        self, mock_get_backend, multi_team, expect_team_tag, session, dag_maker
    ):
        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        suffix = "with_team" if expect_team_tag else "without_team"

        team_name = f"team_asset_upd_{suffix}"
        team = Team(name=team_name)
        session.add(team)
        session.flush()

        bundle_name = f"bundle_asset_upd_{suffix}"
        bundle = DagBundleModel(name=bundle_name)
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        asset_name = f"metric_asset_{suffix}"
        asset = Asset(uri=f"test://{asset_name}", name=asset_name, group="asset")
        with dag_maker(dag_id=f"asset_dag_{suffix}", bundle_name=bundle_name, session=session):
            EmptyOperator(task_id="task1", outlets=[asset])

        ti = dag_maker.create_dagrun().task_instances[0]

        with conf_vars({("core", "multi_team"): multi_team}):
            AssetManager().register_asset_change(task_instance=ti, asset=asset, session=session)

        if expect_team_tag:
            mock_stats.incr.assert_any_call("asset.updates", tags={"team_name": team_name})
        else:
            mock_stats.incr.assert_any_call("asset.updates")


class TestFilterDagsByTeam:
    @conf_vars({("core", "multi_team"): "false"})
    def test_multi_team_disabled_returns_all_dags(self):
        """When multi_team is disabled, all DAGs are returned unchanged."""
        dags = {_make_dag("dag1"), _make_dag("dag2")}
        asset_model = _make_asset_model()

        result = AssetManager._filter_dags_by_team(
            dags_to_queue=dags,
            source_teams={"team_a"},
            asset_model=asset_model,
            source_is_api=False,
            session=mock.Mock(),
        )

        assert result == dags

    @conf_vars({("core", "multi_team"): "true"})
    def test_empty_dags_returns_empty(self):
        """Empty input returns empty output."""
        result = AssetManager._filter_dags_by_team(
            dags_to_queue=set(),
            source_teams={"team_a"},
            asset_model=_make_asset_model(),
            source_is_api=False,
            session=mock.Mock(),
        )

        assert result == set()

    @conf_vars({("core", "multi_team"): "true"})
    def test_same_team_allowed(self):
        """Producer Team A -> Consumer Team A: allowed."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_a"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams={"team_a"},
                asset_model=_make_asset_model(),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_cross_team_blocked_without_allow(self):
        """Producer Team A -> Consumer Team B with empty allow_producer_teams: blocked."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams={"team_a"},
                asset_model=_make_asset_model(scheduled_dags={"dag1": []}),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag not in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_cross_team_allowed_via_allow_producer_teams(self):
        """Producer Team A -> Consumer Team B with allow_producer_teams=["team_a"]: allowed."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams={"team_a"},
                asset_model=_make_asset_model(scheduled_dags={"dag1": ["team_a"]}),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_teamless_dag_producer_triggers_all(self):
        """Teamless DAG producer (not API) triggers all consumers including team-bound."""
        dag_team_b = _make_dag("dag1")
        dag_teamless = _make_dag("dag2")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag_team_b, dag_teamless},
                source_teams=set(),
                asset_model=_make_asset_model(),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag_team_b in result
        assert dag_teamless in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_teamless_consumer_accepts_any_source(self):
        """Teamless consumer accepts events from any source."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams={"team_a"},
                asset_model=_make_asset_model(),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_teamless_api_user_triggers_only_teamless_consumers(self):
        """Teamless API user can only trigger teamless consumers."""
        dag_with_team = _make_dag("dag1")
        dag_teamless = _make_dag("dag2")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag_with_team, dag_teamless},
                source_teams=set(),
                asset_model=_make_asset_model(),
                source_is_api=True,
                session=mock.Mock(),
            )

        assert dag_with_team not in result
        assert dag_teamless in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_api_user_same_team_allowed(self):
        """API user Team A -> Consumer Team A: allowed."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_a"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams={"team_a"},
                asset_model=_make_asset_model(),
                source_is_api=True,
                session=mock.Mock(),
            )

        assert dag in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_api_user_cross_team_via_allow_producer_teams(self):
        """API user Team A -> Consumer Team B with allow_producer_teams=["team_a"]: allowed."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams={"team_a"},
                asset_model=_make_asset_model(scheduled_dags={"dag1": ["team_a"]}),
                source_is_api=True,
                session=mock.Mock(),
            )

        assert dag in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_batch_team_resolution_called_once(self):
        """Batch team resolution is called once for N consumers, not N times."""
        dags = {_make_dag(f"dag{i}") for i in range(5)}

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={}) as mock_mapping:
            AssetManager._filter_dags_by_team(
                dags_to_queue=dags,
                source_teams={"team_a"},
                asset_model=_make_asset_model(),
                source_is_api=False,
                session=mock.Mock(),
            )

        mock_mapping.assert_called_once()

    @conf_vars({("core", "multi_team"): "true"})
    def test_both_teamless_allowed(self):
        """Both producer and consumer teamless: allowed."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams=set(),
                asset_model=_make_asset_model(),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_teamless_dag_producer_blocked_when_allow_global_false(self):
        """Teamless DAG producer is blocked when consumer's allow_global_producers=False."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams=set(),
                asset_model=_make_asset_model(scheduled_dags={"dag1": []}, allow_global={"dag1": False}),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag not in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_teamless_dag_producer_allowed_when_allow_global_true(self):
        """Teamless DAG producer allowed when consumer's allow_global_producers=True (default)."""
        dag = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag},
                source_teams=set(),
                asset_model=_make_asset_model(scheduled_dags={"dag1": []}, allow_global={"dag1": True}),
                source_is_api=False,
                session=mock.Mock(),
            )

        assert dag in result

    @conf_vars({("core", "multi_team"): "true"})
    def test_teamless_api_user_not_affected_by_allow_global(self):
        """Teamless API user behavior unchanged by allow_global — still blocked from team-bound consumers."""
        dag_with_team = _make_dag("dag1")

        with mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping", return_value={"dag1": "team_b"}):
            result = AssetManager._filter_dags_by_team(
                dags_to_queue={dag_with_team},
                source_teams=set(),
                asset_model=_make_asset_model(scheduled_dags={"dag1": []}, allow_global={"dag1": True}),
                source_is_api=True,
                session=mock.Mock(),
            )

        assert dag_with_team not in result

    @conf_vars({("core", "multi_team"): "true"})
    @pytest.mark.parametrize(
        (
            "team_mapping",
            "source_teams",
            "scheduled_dags",
            "allow_consumer_teams",
            "allow_global_consumers",
            "expected_in",
        ),
        [
            pytest.param(
                {"dag1": "team_b"},
                {"team_a"},
                {"dag1": ["team_a"]},
                ["team_a"],
                True,
                False,
                id="consumer_blocked_when_team_not_in_allow_consumer_teams",
            ),
            pytest.param(
                {"dag1": "team_b"},
                {"team_a"},
                {"dag1": ["team_a"]},
                ["team_a", "team_b"],
                True,
                True,
                id="consumer_allowed_when_team_in_allow_consumer_teams",
            ),
            pytest.param(
                {},
                {"team_a"},
                {},
                ["team_b"],
                True,
                True,
                id="teamless_consumer_passes_when_allow_global_consumers_true",
            ),
            pytest.param(
                {},
                {"team_a"},
                {},
                ["team_b"],
                False,
                False,
                id="teamless_consumer_blocked_when_allow_global_consumers_false",
            ),
            pytest.param(
                {"dag1": "team_b"},
                {"team_a"},
                {"dag1": []},
                ["team_b"],
                True,
                False,
                id="both_filters_must_pass_and_logic",
            ),
            pytest.param(
                {"dag1": "team_b"},
                {"team_a"},
                {"dag1": ["team_a"]},
                [],
                True,
                False,
                id="empty_allow_consumer_teams_blocks_all_teams",
            ),
            pytest.param(
                {"dag1": "team_b"},
                {"team_a"},
                {"dag1": ["team_a"]},
                None,
                True,
                True,
                id="none_allow_consumer_teams_means_no_consumer_filtering",
            ),
            pytest.param(
                {},
                {"team_a"},
                {},
                None,
                False,
                False,
                id="teamless_consumer_blocked_when_only_allow_global_false",
            ),
            pytest.param(
                {"dag1": "team_a"},
                {"team_a"},
                {"dag1": ["team_a"]},
                [],
                False,
                True,
                id="same_team_as_producer_always_allowed",
            ),
        ],
    )
    @mock.patch.object(DagModel, "get_dag_id_to_team_name_mapping")
    def test_consumer_team_filtering(
        self,
        mock_mapping,
        team_mapping,
        source_teams,
        scheduled_dags,
        allow_consumer_teams,
        allow_global_consumers,
        expected_in,
    ):
        dag = _make_dag("dag1")
        mock_mapping.return_value = team_mapping

        result = AssetManager._filter_dags_by_team(
            dags_to_queue={dag},
            source_teams=source_teams,
            asset_model=_make_asset_model(scheduled_dags=scheduled_dags)
            if scheduled_dags
            else _make_asset_model(),
            source_is_api=False,
            session=mock.Mock(),
            allow_consumer_teams=allow_consumer_teams,
            allow_global_consumers=allow_global_consumers,
        )

        assert (dag in result) == expected_in
