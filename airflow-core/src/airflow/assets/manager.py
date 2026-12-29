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

from collections.abc import Callable, Collection, Iterable
from functools import partial
from typing import TYPE_CHECKING, NamedTuple

import structlog
from sqlalchemy import exc, insert, or_, select
from sqlalchemy.orm import joinedload

from airflow._shared.observability.metrics import stats
from airflow.configuration import conf
from airflow.listeners.listener import get_listener_manager
from airflow.listeners.types import AssetEvent as ListenerAssetEvent
from airflow.models.asset import (
    AssetAliasModel,
    AssetEvent,
    AssetModel,
    AssetPartitionDagRun,
    DagScheduleAssetAliasReference,
    DagScheduleAssetNameReference,
    DagScheduleAssetReference,
    DagScheduleAssetUriReference,
    PartitionedAssetKeyLog,
    TaskOutletAssetReference,
    asset_alias_asset_event_association_table,
    insert_asset_dag_run_queue_rows,
)
from airflow.models.log import Log
from airflow.serialization.definitions.assets import (
    SerializedAssetNameRef,
    SerializedAssetUniqueKey,
    SerializedAssetUriRef,
)
from airflow.timetables.base import compute_rollup_fingerprint
from airflow.utils.helpers import is_container, prune_dict
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.sqlalchemy import get_dialect_name, with_row_locks

if TYPE_CHECKING:
    from datetime import datetime

    from sqlalchemy.orm.session import Session

    from airflow.models.asset import AssetWatcherModel
    from airflow.models.dag import DagModel
    from airflow.models.taskinstance import TaskInstance
    from airflow.partition_mappers.base import PartitionMapper
    from airflow.serialization.definitions.assets import (
        SerializedAsset,
        SerializedAssetAlias,
        SerializedAssetBase,
    )
    from airflow.timetables.simple import PartitionedAssetTimetable

log = structlog.get_logger(__name__)

_APDR_GET_OR_CREATE_ATTEMPTS = 2
_ALIAS_ASSOCIATION_ATTEMPTS = 2


class AssetEventConsumerNotEligible(ValueError):
    """The selected Dag cannot consume this asset event."""


class AssetEventConsumerConflict(AssetEventConsumerNotEligible):
    """Stored state of the selected Dag conflicts with this event; it may be accepted later."""


class AssetEventConsumerInactive(AssetEventConsumerNotEligible):
    """The selected Dag is paused, draining, or stale."""


class _PartitionTarget(NamedTuple):
    """Where a source partition key lands in one partitioned consumer Dag."""

    timetable: PartitionedAssetTimetable
    fingerprint: dict
    asset_model: AssetModel
    mapper: PartitionMapper
    target_keys: list[str]


class _PartitionTargetError(Exception):
    """A consumer Dag's partition mapper cannot route a source partition key."""

    def __init__(self, message: str, *, log_event: str, log_extra: str) -> None:
        super().__init__(message)
        self.log_event = log_event
        self.log_extra = log_extra


class AssetManager(LoggingMixin):
    """
    A pluggable class that manages operations for assets.

    The intent is to have one place to handle all Asset-related operations, so different
    Airflow deployments can use plugins that broadcast Asset events to each other.
    """

    @classmethod
    def create_assets(cls, assets: list[SerializedAsset], *, session: Session) -> list[AssetModel]:
        """Create new assets."""

        def _add_one(asset: SerializedAsset) -> AssetModel:
            model = AssetModel.from_serialized(asset)
            session.add(model)
            cls.notify_asset_created(asset=asset)
            return model

        return [_add_one(a) for a in assets]

    @classmethod
    def create_asset_aliases(
        cls,
        asset_aliases: list[SerializedAssetAlias],
        *,
        session: Session,
    ) -> list[AssetAliasModel]:
        """Create new asset aliases."""

        def _add_one(asset_alias: SerializedAssetAlias) -> AssetAliasModel:
            model = AssetAliasModel.from_serialized(asset_alias)
            session.add(model)
            cls.notify_asset_alias_created(asset_assets=asset_alias)
            return model

        return [_add_one(a) for a in asset_aliases]

    @classmethod
    def _add_asset_alias_association(
        cls,
        alias_names: Collection[str],
        asset_model: AssetModel,
        *,
        session: Session,
    ) -> None:
        # Tolerate a concurrent writer linking the same alias.
        for attempt in range(1, _ALIAS_ASSOCIATION_ATTEMPTS + 1):
            already_related = {m.name for m in asset_model.aliases}
            missing = [name for name in alias_names if name not in already_related]
            if not missing:
                return
            existing_aliases = {
                m.name: m
                for m in session.scalars(select(AssetAliasModel).where(AssetAliasModel.name.in_(missing)))
            }
            try:
                with session.begin_nested():
                    asset_model.aliases.extend(
                        existing_aliases.get(name, AssetAliasModel(name=name)) for name in missing
                    )
            except exc.IntegrityError:
                if attempt == _ALIAS_ASSOCIATION_ATTEMPTS:
                    raise
                cls.logger().debug(
                    "Another process linked aliases %s to asset %s first; retrying",
                    missing,
                    asset_model.uri,
                )

    @classmethod
    def _filter_dags_by_team(
        cls,
        dags_to_queue: set[DagModel],
        source_teams: set[str],
        asset_model: AssetModel,
        source_is_api: bool,
        *,
        session: Session,
        allow_consumer_teams: list[str] | None = None,
        allow_global_consumers: bool = True,
    ) -> set[DagModel]:
        """
        Filter consuming DAGs based on team membership when multi_team is enabled.

        Both producer-team filtering (consumer decides which producers it accepts) and
        consumer-team filtering (producer decides which consumers may receive its events)
        must pass for a DAG to be queued (logical AND).

        :param dags_to_queue: set of DagModel instances to potentially queue.
        :param source_teams: set of team names the source belongs to. Empty set means teamless.
        :param asset_model: the AssetModel whose scheduled_dags carry allow_producer_teams.
        :param source_is_api: True if the event was triggered via the REST API (not a DAG task).
        :param session: SQLAlchemy session.
        :param allow_consumer_teams: list of team names allowed to consume. None means no team-based filtering. Empty list means allowing only the team the Dag is in (if any).
        :param allow_global_consumers: whether teamless consumers are allowed.
        """
        if not conf.getboolean("core", "multi_team"):
            return dags_to_queue

        if not dags_to_queue:
            return dags_to_queue

        from airflow.models.dag import DagModel

        is_teamless_source = len(source_teams) == 0

        dag_ids = [dag.dag_id for dag in dags_to_queue]
        dag_id_to_team = DagModel.get_dag_id_to_team_name_mapping(dag_ids, session=session)

        # Build per-consumer allow_producer_teams and allow_global_producers from the schedule reference rows.
        dag_id_to_allow_teams: dict[str, list[str]] = {
            ref.dag_id: ref.allow_producer_teams or [] for ref in asset_model.scheduled_dags
        }
        dag_id_to_allow_global: dict[str, bool] = {
            ref.dag_id: ref.allow_global_producers for ref in asset_model.scheduled_dags
        }

        has_consumer_team_filter = allow_consumer_teams is not None or not allow_global_consumers

        filtered = set()
        for dag in dags_to_queue:
            consumer_team = dag_id_to_team.get(dag.dag_id)

            # --- Producer-team filtering (consumer-side control) ---
            producer_pass = False
            if consumer_team is None:
                # Teamless consumer accepts events from any source
                producer_pass = True
            elif is_teamless_source:
                if source_is_api:
                    # Teamless API user can only trigger teamless consumers
                    producer_pass = False
                else:
                    # Teamless DAG producer — check allow_global_producers
                    producer_pass = dag_id_to_allow_global.get(dag.dag_id, True)
            elif consumer_team in source_teams:
                # Same team
                producer_pass = True
            else:
                allow_producer_teams = dag_id_to_allow_teams.get(dag.dag_id, [])
                if source_teams & set(allow_producer_teams):
                    # Cross-team via allow_producer_teams
                    producer_pass = True

            if not producer_pass:
                continue

            # --- Consumer-team filtering (producer-side control) ---
            if has_consumer_team_filter:
                if consumer_team is None:
                    if not allow_global_consumers:
                        continue
                elif consumer_team not in source_teams:
                    if allow_consumer_teams is not None and consumer_team not in allow_consumer_teams:
                        continue

            filtered.add(dag)

        return filtered

    @classmethod
    def register_asset_change(
        cls,
        *,
        task_instance: TaskInstance | None = None,
        asset: SerializedAsset | AssetModel | SerializedAssetUniqueKey,
        extra=None,
        source_alias_names: Collection[str] = (),
        session: Session,
        partition_key: str | None = None,
        partition_date: datetime | None = None,
        source_is_api: bool = False,
        api_user_teams: set[str] | None = None,
        api_allow_consumer_teams: list[str] | None = None,
        api_allow_global_consumers: bool = True,
        consumer_dag_id: str | None = None,
        callback_sink: list[Callable[[], None]] | None = None,
        source_asset_watcher: AssetWatcherModel | None = None,
        **kwargs,
    ) -> AssetEvent | None:
        """
        Register asset related changes.

        For local assets, look them up, record the asset event, queue dagruns, and broadcast
        the asset event.

        When multi_team mode is enabled, team-based filtering is applied to determine which
        consumer Dags should be queued:
        - For Dag-produced events (task_instance is set), source teams are resolved automatically
          from the producing Dag's bundle. Consumer-team filtering is resolved from the
          TaskOutletAssetReference for the producing task.
        - For API-produced events (source_is_api=True), ``api_user_teams`` must be provided explicitly.
          Consumer-team filtering uses ``api_allow_consumer_teams`` and ``api_allow_global_consumers``.

        :param source_is_api: True if the event originates from the REST API rather than
            a Dag task execution.
        :param api_user_teams: Teams of the API user triggering the event. Only used when
            source_is_api=True. Ignored when task_instance is provided (teams are resolved
            from the Dag's bundle instead).
        :param api_allow_consumer_teams: Consumer teams allowed by an API-triggered event.
            Only used when source_is_api=True.
        :param api_allow_global_consumers: Whether teamless consumers are allowed for an
            API-triggered event. Only used when source_is_api=True. Defaults to True.
        :param consumer_dag_id: Restrict immediate queueing to this eligible consumer Dag.
            The event remains in asset history and listeners are still notified.
        :param callback_sink: If specified, registration callbacks are added
            into the list instead of executed inline.
        :param source_asset_watcher: The asset watcher whose trigger emitted the event, if any.
        """
        from airflow.models.dag import DagModel

        asset_model: AssetModel | None = session.scalar(
            select(AssetModel)
            .where(AssetModel.name == asset.name, AssetModel.uri == asset.uri)
            .options(
                joinedload(AssetModel.active),
                joinedload(AssetModel.aliases),
                joinedload(AssetModel.scheduled_dags).joinedload(DagScheduleAssetReference.dag),
            )
        )
        if not asset_model:
            cls.logger().warning("AssetModel %s not found; cannot create asset event.", asset)
            return None

        if not asset_model.active:
            cls.logger().warning("Emitting event for inactive AssetModel %s", asset)

        cls._add_asset_alias_association(
            alias_names=source_alias_names, asset_model=asset_model, session=session
        )

        dags_to_queue_from_asset = {
            ref.dag for ref in asset_model.scheduled_dags if not ref.dag.is_paused and not ref.dag.is_draining
        }

        dags_to_queue_from_asset_alias = set()
        if source_alias_names:
            asset_alias_models = (
                session.scalars(
                    select(AssetAliasModel)
                    .where(AssetAliasModel.name.in_(source_alias_names))
                    .options(
                        joinedload(AssetAliasModel.scheduled_dags).joinedload(
                            DagScheduleAssetAliasReference.dag
                        )
                    )
                )
                .unique()
                .all()
            )

            for asset_alias_model in asset_alias_models:
                dags_to_queue_from_asset_alias |= {
                    alias_ref.dag
                    for alias_ref in asset_alias_model.scheduled_dags
                    if not alias_ref.dag.is_paused and not alias_ref.dag.is_draining
                }
        else:
            asset_alias_models = []

        dags_to_queue_from_asset_ref = set(
            session.scalars(
                select(DagModel)
                .join(DagModel.schedule_asset_name_references, isouter=True)
                .join(DagModel.schedule_asset_uri_references, isouter=True)
                .where(
                    or_(
                        DagScheduleAssetNameReference.name == asset.name,
                        DagScheduleAssetUriReference.uri == asset.uri,
                    ),
                    DagModel.is_paused.is_(False),
                    DagModel.is_draining.is_(False),
                )
            )
        )

        team_name = None
        if task_instance and conf.getboolean("core", "multi_team"):
            from airflow.models.dag import DagModel

            team_name = DagModel.get_team_name(task_instance.dag_id, session=session)
        dags_to_queue = (
            dags_to_queue_from_asset | dags_to_queue_from_asset_alias | dags_to_queue_from_asset_ref
        )

        if conf.getboolean("core", "multi_team"):
            if task_instance:
                resolved_source_teams = {team_name} if team_name else set()
                # Resolve consumer-team filtering from the outlet reference
                outlet_ref = session.scalar(
                    select(TaskOutletAssetReference).where(
                        TaskOutletAssetReference.dag_id == task_instance.dag_id,
                        TaskOutletAssetReference.task_id == task_instance.task_id,
                        TaskOutletAssetReference.asset_id == asset_model.id,
                    )
                )
                resolved_consumer_teams = outlet_ref.allow_consumer_teams if outlet_ref else None
                resolved_global_consumers = outlet_ref.allow_global_consumers if outlet_ref else True
            else:
                resolved_source_teams = api_user_teams or set()
                resolved_consumer_teams = api_allow_consumer_teams
                resolved_global_consumers = api_allow_global_consumers
            dags_to_queue = cls._filter_dags_by_team(
                dags_to_queue=dags_to_queue,
                source_teams=resolved_source_teams,
                asset_model=asset_model,
                source_is_api=source_is_api,
                session=session,
                allow_consumer_teams=resolved_consumer_teams,
                allow_global_consumers=resolved_global_consumers,
            )

        resolved_target = None
        if consumer_dag_id is not None:
            consumer_dag, resolved_target = cls._select_scoped_consumer(
                dags_to_queue=dags_to_queue,
                consumer_dag_id=consumer_dag_id,
                asset_model=asset_model,
                source_alias_names=source_alias_names,
                partition_key=partition_key,
                session=session,
            )
            dags_to_queue = {consumer_dag}

        event_kwargs = {
            "asset_id": asset_model.id,
            "extra": extra or {},
            "partition_key": partition_key,
        }
        if task_instance:
            # TaskInstance imports the asset manager.
            from airflow.models.task_coordinates import get_public_map_index

            source_map_index = get_public_map_index(task_instance, session=session)
            event_kwargs.update(
                source_task_id=task_instance.task_id,
                source_dag_id=task_instance.dag_id,
                source_run_id=task_instance.run_id,
                source_map_index=source_map_index,
                source_task_instance_id=task_instance.id,
            )

        asset_event = AssetEvent(**event_kwargs)
        session.add(asset_event)
        session.flush()
        for asset_alias_model in asset_alias_models:
            session.execute(
                insert(asset_alias_asset_event_association_table).values(
                    alias_id=asset_alias_model.id, event_id=asset_event.id
                )
            )

        asset = asset_model.to_serialized()
        listener_asset_event = ListenerAssetEvent(
            asset=asset,
            extra=asset_event.extra,
            source_dag_id=asset_event.source_dag_id,
            source_task_id=asset_event.source_task_id,
            source_run_id=asset_event.source_run_id,
            source_map_index=asset_event.source_map_index,
            source_aliases=[aam.to_serialized() for aam in asset_alias_models],
            partition_key=partition_key,
            partition_date=partition_date,
            id=asset_event.id,
            timestamp=asset_event.timestamp,
            asset_id=asset_model.id,
        )
        if source_asset_watcher is not None:
            listener_asset_event.source_watcher_name = source_asset_watcher.name
            listener_asset_event.source_trigger_classpath = source_asset_watcher.trigger.classpath
        if callback_sink is None:
            cls.notify_asset_changed(asset=asset)
            cls.nofity_asset_event_emitted(asset_event=listener_asset_event)
        else:
            callback_sink.append(partial(cls.notify_asset_changed, asset=asset))
            callback_sink.append(partial(cls.nofity_asset_event_emitted, asset_event=listener_asset_event))

        stats.incr("asset.updates", tags=prune_dict({"team_name": team_name}))

        log.debug("asset event added", asset_event=asset_event, dags_to_queue=dags_to_queue)
        cls._queue_dagruns(
            asset_id=asset_model.id,
            dags_to_queue=dags_to_queue,
            partition_key=partition_key,
            partition_date=partition_date,
            event=asset_event,
            task_instance=task_instance,
            source_asset_watcher=source_asset_watcher,
            source_is_api=source_is_api,
            resolved_target=resolved_target,
            session=session,
        )
        return asset_event

    @classmethod
    def _select_scoped_consumer(
        cls,
        *,
        dags_to_queue: set[DagModel],
        consumer_dag_id: str,
        asset_model: AssetModel,
        source_alias_names: Collection[str],
        partition_key: str | None,
        session: Session,
    ) -> tuple[DagModel, _PartitionTarget | None]:
        """
        Pick the one consumer a scoped event is for, before the event is written.

        Raise ``AssetEventConsumerNotEligible`` if the event could not queue anything for that
        Dag. Its subclass ``AssetEventConsumerInactive`` means the Dag is paused, draining, or
        stale. Its subclass ``AssetEventConsumerConflict`` means the Dag's serialized definition
        does not match its schedule on the asset yet, or the event would join a pending partition of an
        earlier partition definition. For a partitioned consumer, also return the resolved
        partition target so the partition mapper runs only once.
        """
        # Both modules load TaskInstance (DagModel through DagRun), which imports the asset manager.
        from airflow.models.dag import DagModel
        from airflow.models.serialized_dag import SerializedDagModel

        consumer_dag = next((dag for dag in dags_to_queue if dag.dag_id == consumer_dag_id), None)
        if consumer_dag is None:
            # Paused and draining Dags never make it into ``dags_to_queue``; name those reasons.
            # The rest share one message so that team restrictions are not disclosed.
            excluded_dag = session.get(DagModel, consumer_dag_id)
            for state in ("paused", "draining"):
                if excluded_dag is not None and getattr(excluded_dag, f"is_{state}"):
                    raise AssetEventConsumerInactive(
                        f"Dag `{consumer_dag_id}` is {state}, so it cannot receive this asset event. Whether "
                        f"it is an eligible consumer is checked only once it is no longer {state}."
                    )
            raise AssetEventConsumerNotEligible(
                f"Dag `{consumer_dag_id}` is not an eligible consumer of this asset event"
            )
        # A stale Dag still receives ordinary fan-out, but a scoped event is a manual repair that
        # must not be accepted for a definition the scheduler is not currently processing.
        if consumer_dag.is_stale:
            raise AssetEventConsumerInactive(
                f"Dag `{consumer_dag_id}` is stale. Wait until it has been parsed again, "
                "then send the event again. If it stays stale, check for import errors, and that the "
                "Dag file still exists, defines this Dag, and belongs to a configured Dag bundle."
            )
        if consumer_dag.timetable_partitioned is not True:
            if partition_key is not None:
                raise AssetEventConsumerNotEligible(
                    f"Non-partitioned Dag `{consumer_dag_id}` does not accept a partition key"
                )
            # The scheduler would let an older serialized definition use up the event. Without any
            # serialized definition, it keeps the event queued until there is one.
            serialized_dag = SerializedDagModel.get_dag(consumer_dag_id, session=session)
            if serialized_dag is not None and (
                serialized_dag.timetable.partitioned
                or not cls._is_scheduled_on_asset(
                    serialized_dag.timetable.asset_condition,
                    asset_model,
                    source_alias_names=source_alias_names,
                )
            ):
                raise AssetEventConsumerConflict(
                    f"The serialized definition of Dag `{consumer_dag_id}` does not match its current schedule "
                    "on this asset yet. Wait until the latest definition is serialized, then send the event "
                    "again."
                )
            return consumer_dag, None
        if not partition_key:
            raise AssetEventConsumerNotEligible(
                f"Partitioned Dag `{consumer_dag_id}` requires a partition key"
            )
        try:
            target = cls._resolve_partition_target(
                asset_id=asset_model.id,
                target_dag=consumer_dag,
                partition_key=partition_key,
                global_cap=conf.getint("scheduler", "partition_mapper_max_downstream_keys"),
                session=session,
                require_declared_asset=True,
            )
        except _PartitionTargetError as err:
            raise AssetEventConsumerNotEligible(str(err)) from err
        if not target.target_keys:
            raise AssetEventConsumerNotEligible(
                f"The partition mapper of Dag `{consumer_dag_id}` produced no partitions for "
                f"partition key `{partition_key}`"
            )
        if target.timetable.batch_asset_events:
            outdated_key = cls._find_outdated_pending_key(
                target=target, target_dag_id=consumer_dag_id, session=session
            )
            # A mapper can produce an empty key.
            if outdated_key is not None:
                raise AssetEventConsumerConflict(
                    f"Dag `{consumer_dag_id}` still has pending inputs for partition `{outdated_key}` from an "
                    "earlier partition definition, and the scheduler will discard them. Clear every queued "
                    "asset event that feeds that partition, passing the key each event was sent with as "
                    "`partition_key`, or wait until the scheduler has discarded them, then send every input "
                    "of the partition again."
                )
        return consumer_dag, target

    @staticmethod
    def _is_scheduled_on_asset(
        condition: SerializedAssetBase, asset_model: AssetModel, *, source_alias_names: Collection[str] = ()
    ) -> bool:
        """
        Whether a serialized asset condition makes its Dag a consumer of an event for the asset.

        The condition can name the asset itself, refer to it by name or URI, or contain an alias
        that the event was emitted through.
        """
        asset_key = SerializedAssetUniqueKey.from_asset(asset_model)
        asset_refs = (SerializedAssetNameRef(asset_model.name), SerializedAssetUriRef(asset_model.uri))
        return (
            any(key == asset_key for key, _ in condition.iter_assets())
            or any(ref in asset_refs for ref in condition.iter_asset_refs())
            or any(name in source_alias_names for name, _ in condition.iter_asset_aliases())
        )

    @staticmethod
    def notify_asset_created(asset: SerializedAsset):
        """Run applicable notification actions when an asset is created."""
        try:
            get_listener_manager().hook.on_asset_created(asset=asset)
        except Exception:
            log.exception("error calling listener")

    @staticmethod
    def notify_asset_alias_created(asset_assets: SerializedAssetAlias):
        """Run applicable notification actions when an asset alias is created."""
        try:
            get_listener_manager().hook.on_asset_alias_created(asset_alias=asset_assets)
        except Exception:
            log.exception("error calling listener")

    @staticmethod
    def notify_asset_changed(asset: SerializedAsset) -> None:
        """Run applicable notification actions when an asset is changed."""
        try:
            get_listener_manager().hook.on_asset_changed(asset=asset)
        except Exception:
            log.exception("error calling listener")

    @staticmethod
    def nofity_asset_event_emitted(asset_event: ListenerAssetEvent) -> None:
        """Run applicable notification actions when an asset event is emitted."""
        try:
            get_listener_manager().hook.on_asset_event_emitted(asset_event=asset_event)
        except Exception:
            log.exception("error calling listener")

    @classmethod
    def _queue_dagruns(
        cls,
        *,
        asset_id: int,
        dags_to_queue: set[DagModel],
        partition_key: str | None,
        partition_date: datetime | None,
        event: AssetEvent,
        task_instance: TaskInstance | None,
        source_asset_watcher: AssetWatcherModel | None = None,
        source_is_api: bool = False,
        resolved_target: _PartitionTarget | None = None,
        session: Session,
    ) -> None:
        log.debug("Dags to queue", dags_to_queue=dags_to_queue)
        if not dags_to_queue:
            return None

        # An APDR INSERT that collides with another transaction's uncommitted row on the
        # pending-key unique constraint waits for it. Sorting keeps two events from inserting
        # rows for the same pair of Dags in opposite orders and deadlocking.
        partition_dags = sorted(
            (x for x in dags_to_queue if x.timetable_partitioned is True), key=lambda d: d.dag_id
        )
        cls._queue_partitioned_dags(
            asset_id=asset_id,
            partition_dags=partition_dags,
            event=event,
            partition_key=partition_key,
            partition_date=partition_date,
            task_instance=task_instance,
            source_asset_watcher=source_asset_watcher,
            source_is_api=source_is_api,
            resolved_target=resolved_target,
            session=session,
        )

        non_partitioned_dags = dags_to_queue.difference(partition_dags)  # don't double process
        if not non_partitioned_dags or partition_key is not None:
            return None

        return cls._queue_dagruns_nonpartitioned(asset_id, non_partitioned_dags, event, session)

    @classmethod
    def _queue_partitioned_dags(
        cls,
        *,
        asset_id: int,
        partition_dags: Iterable[DagModel],
        event: AssetEvent,
        partition_key: str | None,
        partition_date: datetime | None,
        task_instance: TaskInstance | None,
        source_asset_watcher: AssetWatcherModel | None = None,
        source_is_api: bool = False,
        resolved_target: _PartitionTarget | None = None,
        session: Session,
    ) -> None:
        """
        Queue the partition keys an event maps to in each partitioned consumer Dag.

        ``resolved_target`` is only given when ``partition_dags`` holds the single consumer it
        was resolved for.
        """
        if partition_dags and not partition_key:
            source: dict[str, str | int | None]
            if source_asset_watcher is not None:
                prefix = "Listening Dags are partition-aware but the asset watcher event has no partition key"
                source = {
                    "watcher_name": source_asset_watcher.name,
                    "trigger_classpath": source_asset_watcher.trigger.classpath,
                }
            elif source_is_api:
                # The audit row of the API call that created the event names its user.
                prefix = (
                    "Listening Dags are partition-aware but the REST API asset event has no partition key"
                )
                source = {"asset_event_id": event.id}
            else:
                prefix = "Listening Dags are partition-aware but the run has no partition key"
                source = {
                    "run_id": event.source_run_id,
                    "dag_id": event.source_dag_id,
                    "task_id": event.source_task_id,
                }
            listening_dags = [x.dag_id for x in partition_dags]
            log.warning(prefix, listening_dags=listening_dags, asset_id=asset_id, **source)
            source_text = ", ".join(f"{name}={value}" for name, value in source.items())
            msg = f"{prefix} (listening_dags={listening_dags}, asset_id={asset_id}, {source_text})"
            session.add(
                Log(
                    event="missing partition key",
                    extra=msg,
                    task_instance=task_instance,
                )
            )
            return

        global_cap = conf.getint("scheduler", "partition_mapper_max_downstream_keys")
        for target_dag in partition_dags:
            if TYPE_CHECKING:
                assert partition_key is not None
            try:
                target = resolved_target or cls._resolve_partition_target(
                    asset_id=asset_id,
                    target_dag=target_dag,
                    partition_key=partition_key,
                    global_cap=global_cap,
                    session=session,
                )
            except _PartitionTargetError as err:
                session.add(Log(event=err.log_event, extra=err.log_extra, task_instance=task_instance))
                continue
            timetable, fingerprint, asset_model, mapper, target_keys = target

            # The producer's partition_date (threaded in from its DagRun via
            # register_asset_change) is carried onto the APDR only by mappers that
            # opt in. IdentityMapper does, since its key carries no temporal meaning
            # for the scheduler to re-derive at run creation; temporal and composite
            # mappers return None here and are resolved from the key by the scheduler
            # via PartitionMapper.to_partition_date.
            target_partition_date: datetime | None
            try:
                target_partition_date = mapper.carry_partition_date(partition_date)
            except Exception:
                # A custom mapper override may raise. Mirror the to_downstream handling
                # above and degrade rather than abort the whole write: the consumer is
                # still queued via partition_key, just without a carried partition_date.
                log.exception(
                    "Partition mapper carry_partition_date failed; consumer partition_date will be None.",
                    partition_key=partition_key,
                    asset=asset_model,
                    target_dag=target_dag,
                )
                target_partition_date = None

            # Mappers can yield the same keys in different orders; acquire the pending-key
            # unique-index entries consistently within each fan-out.
            for target_key in sorted(target_keys):
                apdr = cls._get_or_create_apdr(
                    target_key=target_key,
                    target_partition_date=target_partition_date,
                    target_dag=target_dag,
                    rollup_fingerprint=fingerprint,
                    allow_reuse=timetable.batch_asset_events,
                    session=session,
                )
                log_record = PartitionedAssetKeyLog(
                    asset_id=asset_id,
                    asset_event_id=event.id,
                    asset_partition_dag_run_id=apdr.id,
                    source_partition_key=partition_key,
                    target_dag_id=target_dag.dag_id,
                    target_partition_key=target_key,
                )
                session.add(log_record)

    @classmethod
    def _resolve_partition_target(
        cls,
        *,
        asset_id: int,
        target_dag: DagModel,
        partition_key: str,
        global_cap: int,
        session: Session,
        require_declared_asset: bool = False,
    ) -> _PartitionTarget:
        """
        Map a source partition key into a consumer Dag's partition keys, without writing anything.

        Raise ``_PartitionTargetError`` if the mapper fails or exceeds its fan-out cap.
        With ``require_declared_asset``, raise ``AssetEventConsumerConflict`` if the serialized
        timetable does not schedule partitions on the asset.
        """
        # SerializedDagModel imports TaskInstance, which imports the asset manager.
        from airflow.models.serialized_dag import SerializedDagModel

        if not (serdag := SerializedDagModel.get(dag_id=target_dag.dag_id, session=session)):
            raise RuntimeError(f"Could not find serialized dag for dag_id={target_dag.dag_id}")

        timetable = serdag.dag.timetable
        if TYPE_CHECKING:
            assert isinstance(timetable, PartitionedAssetTimetable)

        fingerprint = compute_rollup_fingerprint(timetable)

        if (asset_model := session.scalar(select(AssetModel).where(AssetModel.id == asset_id))) is None:
            raise RuntimeError(f"Could not find asset for asset_id={asset_id}")

        # The asset references can be newer than the serialized Dag, which is what the scheduler evaluates.
        if require_declared_asset and not (
            timetable.partitioned and cls._is_scheduled_on_asset(timetable.asset_condition, asset_model)
        ):
            raise AssetEventConsumerConflict(
                f"The serialized definition of Dag `{target_dag.dag_id}` does not yet schedule partitions "
                "on this asset. Wait until the latest definition is serialized, then send the event again."
            )

        mapper = timetable.get_partition_mapper(name=asset_model.name, uri=asset_model.uri)
        try:
            # We'll need to catch every possible exception happen when mapping partition_key.
            target_key = mapper.to_downstream(partition_key)
            # A lazy iterable runs the mapper's code only when it is consumed.
            target_keys: list[str] = list(target_key) if is_container(target_key) else [target_key]
        except Exception as err:
            log.exception(
                "Could not map partition key for asset in target Dag. "
                "This likely indicates the target Dag's partition mapper "
                "is misconfigured, or does not support this partition key.",
                partition_key=partition_key,
                asset=asset_model,
                target_dag=target_dag,
            )
            log_extra = (
                f"Could not map partition_key '{partition_key}' for asset "
                f"(name='{asset_model.name}', uri='{asset_model.uri}') in target Dag "
                f"'{target_dag.dag_id}'. This likely indicates that the partition "
                f"mapper in the target Dag is misconfigured or does not support this "
                f"partition key.\n{type(err).__name__}: {err}"
            )
            raise _PartitionTargetError(
                f"The partition mapper of Dag `{target_dag.dag_id}` could not process partition key "
                f"`{partition_key}`. See the API server log for details.",
                log_event="failed to map partition_key",
                log_extra=log_extra,
            ) from err

        if (mapper_cap := mapper.max_downstream_keys) is not None:
            max_downstream_keys = mapper_cap
            cap_source = f"max_downstream_keys={mapper_cap}"
        else:
            max_downstream_keys = global_cap
            cap_source = f"[scheduler] partition_mapper_max_downstream_keys={global_cap}"

        if len(target_keys) > max_downstream_keys:
            log.error(
                "Partition mapper produced more downstream keys than allowed; skipping queue.",
                asset_id=asset_id,
                source_partition_key=partition_key,
                target_dag=target_dag.dag_id,
                produced_keys=len(target_keys),
                max_downstream_keys=max_downstream_keys,
                cap_source=cap_source,
            )
            raise _PartitionTargetError(
                f"Partition key `{partition_key}` maps to {len(target_keys)} partitions in Dag "
                f"`{target_dag.dag_id}`, exceeding {cap_source}",
                log_event="partition fan-out exceeded",
                log_extra=(
                    f"Partition mapper for asset (name='{asset_model.name}', "
                    f"uri='{asset_model.uri}') in target Dag '{target_dag.dag_id}' "
                    f"produced {len(target_keys)} downstream keys from "
                    f"partition_key='{partition_key}', exceeding "
                    f"{cap_source}. "
                    f"No Dag runs were queued for this event."
                ),
            )

        return _PartitionTarget(timetable, fingerprint, asset_model, mapper, target_keys)

    @classmethod
    def _get_or_create_apdr(
        cls,
        *,
        target_key: str,
        target_partition_date: datetime | None,
        target_dag: DagModel,
        rollup_fingerprint: dict,
        allow_reuse: bool,
        session: Session,
    ) -> AssetPartitionDagRun:
        """
        Get or create an APDR.

        When ``allow_reuse=True``, an existing pending APDR for the same
        ``(target_dag, partition_key)`` is reused — multiple events accumulate on one
        APDR. When ``allow_reuse=False`` (set when the timetable's ``batch_asset_events``
        is ``False``), a new APDR is always created so each event gets its own APDR
        and the scheduler produces one DagRun per event.

        With reuse, two processes handling events for the same (target_key, target_dag) pair
        may both find no pending APDR and both try to create one. The events can come from
        different producer assets, so nothing they share can be locked to serialize this
        short of the Dag row. Instead, a reusable APDR is created with ``pending_partition_key``
        set, the unique constraint on (target_dag_id, pending_partition_key) rejects the second
        INSERT, and the loser reuses the winner's row.

        ``rollup_fingerprint`` is the serialized mapper / window definition for all partitioned
        assets in the timetable at creation time; the scheduler discards APDRs whose stamp no
        longer matches the current timetable's fingerprint (mapper / window may have changed).
        """
        if allow_reuse and (
            pending_apdr := cls._get_latest_pending_apdr(
                target_key=target_key, target_dag_id=target_dag.dag_id, session=session
            )
        ):
            cls._reconcile_partition_date(
                apdr=pending_apdr,
                target_partition_date=target_partition_date,
                target_dag_id=target_dag.dag_id,
                target_key=target_key,
                session=session,
            )
            cls.logger().debug(
                "Existing APDR found for key %s dag_id %s",
                target_key,
                target_dag.dag_id,
                exc_info=True,
            )
            return pending_apdr

        build_apdr = partial(
            AssetPartitionDagRun,
            target_dag_id=target_dag.dag_id,
            created_dag_run_id=None,
            partition_key=target_key,
            pending_partition_key=target_key if allow_reuse else None,
            partition_date=target_partition_date,
            rollup_fingerprint=rollup_fingerprint,
        )
        if not allow_reuse:
            apdr = build_apdr()
            session.add(apdr)
            session.flush()
        else:
            # begin_nested() flushes the caller's pending rows before the savepoint starts, so
            # rolling it back on a conflict expunges only ``apdr``. The re-lookup after a
            # conflict sees the winner's row on MySQL only because it runs at READ COMMITTED
            # (settings.py), unlike its REPEATABLE READ default.
            for attempt in range(1, _APDR_GET_OR_CREATE_ATTEMPTS + 1):
                apdr = build_apdr()
                try:
                    with session.begin_nested():
                        session.add(apdr)
                except exc.IntegrityError:
                    winner = cls._get_latest_pending_apdr(
                        target_key=target_key, target_dag_id=target_dag.dag_id, session=session
                    )
                    if winner is None:
                        # The winner was already turned into a Dag run, which cleared its key and
                        # freed the constraint, so the INSERT can be run again.
                        if attempt == _APDR_GET_OR_CREATE_ATTEMPTS:
                            raise
                        continue
                    cls.logger().debug(
                        "Another process created the APDR for key %s dag_id %s first; reusing it",
                        target_key,
                        target_dag.dag_id,
                    )
                    cls._reconcile_partition_date(
                        apdr=winner,
                        target_partition_date=target_partition_date,
                        target_dag_id=target_dag.dag_id,
                        target_key=target_key,
                        session=session,
                    )
                    return winner
                break

        cls.logger().debug(
            "No existing APDR found. Create APDR for key %s dag_id %s",
            target_key,
            target_dag.dag_id,
            exc_info=True,
        )
        return apdr

    @staticmethod
    def _find_outdated_pending_key(
        *, target: _PartitionTarget, target_dag_id: str, session: Session
    ) -> str | None:
        """
        Return a target key whose reusable pending APDR has an outdated fingerprint, if any.

        The scheduler discards such an APDR together with every event linked to it. As in
        ``_get_latest_pending_apdr``, only the latest pending row of a key counts.

        The rows are not locked: a fingerprint never changes once stored, and a lock would not
        stop the Dag definition from changing, or another transaction from committing an
        outdated row, before the event is linked.
        """
        rows = session.execute(
            select(AssetPartitionDagRun.partition_key, AssetPartitionDagRun.rollup_fingerprint)
            .where(
                AssetPartitionDagRun.target_dag_id == target_dag_id,
                AssetPartitionDagRun.partition_key.in_(target.target_keys),
                AssetPartitionDagRun.created_dag_run_id.is_(None),
            )
            .order_by(AssetPartitionDagRun.id)
        )
        latest_fingerprints = {key: fingerprint for key, fingerprint in rows}
        return min(
            (key for key, fingerprint in latest_fingerprints.items() if fingerprint != target.fingerprint),
            default=None,
        )

    @staticmethod
    def _get_latest_pending_apdr(
        *, target_key: str, target_dag_id: str, session: Session
    ) -> AssetPartitionDagRun | None:
        """
        Return the latest pending APDR for (target_dag_id, target_key), if any.

        This also matches pending rows created while batching was disabled, which carry no
        ``pending_partition_key``, so a Dag that turns batching on keeps accumulating onto
        its most recent pending row.

        The row found is then locked by primary key until the caller's transaction ends, so
        the scheduler, which claims rows with ``FOR UPDATE SKIP LOCKED``, cannot turn it into
        a Dag run before the caller links its event to it. If the scheduler holds the row
        already, the lock waits for its commit and the re-checked ``created_dag_run_id``
        filter then drops the row, so the caller starts a new pending row instead of linking
        its event to a consumed one. Locking by primary key, rather than in the lookup,
        keeps a producer from waiting on another producer's uncommitted pending row.

        On PostgreSQL the lock is ``FOR KEY SHARE``: it conflicts with neither another
        producer's lock nor the ``FOR NO KEY UPDATE`` of ``_reconcile_partition_date``, so
        it adds no wait between producers. MySQL has no such mode, and two producers
        holding a shared lock would deadlock once both update the row, so there the lock is
        ``FOR UPDATE`` and producers of one pending row wait on each other. Two producers
        that lock several pending rows in different orders, for example by emitting the
        same assets in a different order, can then deadlock; MySQL aborts one of them.
        Without row-level locks (``[scheduler] use_row_level_locking = False``, or MariaDB)
        the race with the scheduler remains. SQLite has a single writer, which the caller
        already holds once it has written its asset event, so the race cannot happen there.
        """
        pending_apdr_id = session.scalar(
            select(AssetPartitionDagRun.id)
            .where(
                AssetPartitionDagRun.partition_key == target_key,
                AssetPartitionDagRun.target_dag_id == target_dag_id,
                AssetPartitionDagRun.created_dag_run_id.is_(None),
            )
            .order_by(AssetPartitionDagRun.id.desc())
            .limit(1)
        )
        if pending_apdr_id is None:
            return None
        return session.scalar(
            with_row_locks(
                select(AssetPartitionDagRun).where(
                    AssetPartitionDagRun.id == pending_apdr_id,
                    AssetPartitionDagRun.created_dag_run_id.is_(None),
                ),
                session=session,
                read=get_dialect_name(session) != "mysql",
            ).execution_options(populate_existing=True)
        )

    @staticmethod
    def _reconcile_partition_date(
        *,
        apdr: AssetPartitionDagRun,
        target_partition_date: datetime | None,
        target_dag_id: str,
        target_key: str,
        session: Session,
    ) -> None:
        """
        Reconcile the carried ``partition_date`` on a reused pending APDR.

        This is best-effort: a partitioned consumer's feeding assets are expected to agree
        on the partition's datetime. The carry only matters for ``IdentityMapper`` (whose key
        the scheduler cannot decode); temporal/composite feeds re-derive the date from the key
        at run creation regardless of what is stored here. Within that contract:

        - If the APDR carries no date yet (``None`` — created by an event that carried none),
          adopt the incoming date when this event carries one. There is nothing to conflict
          with, so a later identity event's date is not dropped.
        - If the APDR already carries a date and this event carries a **different** non-null
          one, the producing assets disagree; picking one would be order-dependent, so the
          carried date is suppressed to ``None`` (and re-adoptable by a later event).
        - Otherwise (the dates agree, or this event carries none) the existing value is kept.
        """
        existing_partition_date = apdr.partition_date
        if existing_partition_date is None:
            if target_partition_date is not None:
                apdr.partition_date = target_partition_date
                session.flush()
        elif target_partition_date is not None and existing_partition_date != target_partition_date:
            log.warning(
                "Conflicting partition_date carried for the same target key; "
                "suppressing it so the consumer DagRun's partition_date is None. "
                "The producing assets likely disagree on the partition's datetime.",
                target_dag_id=target_dag_id,
                target_key=target_key,
                existing_partition_date=existing_partition_date,
                incoming_partition_date=target_partition_date,
            )
            apdr.partition_date = None
            session.flush()

    @classmethod
    def _queue_dagruns_nonpartitioned(
        cls, asset_id: int, dags_to_queue: set[DagModel], event: AssetEvent, session: Session
    ) -> None:
        if not dags_to_queue:
            return
        values = [
            {"asset_id": asset_id, "target_dag_id": dag.dag_id, "asset_event_id": event.id}
            for dag in dags_to_queue
        ]
        insert_asset_dag_run_queue_rows(values, session=session)


def resolve_asset_manager() -> AssetManager:
    """Retrieve the asset manager."""
    _asset_manager_class = conf.getimport(
        section="core",
        key="asset_manager_class",
        fallback="airflow.assets.manager.AssetManager",
    )
    _asset_manager_kwargs = conf.getjson(
        section="core",
        key="asset_manager_kwargs",
        fallback={},
    )
    if TYPE_CHECKING:
        assert isinstance(_asset_manager_kwargs, dict)
    return _asset_manager_class(**_asset_manager_kwargs)


asset_manager = resolve_asset_manager()
