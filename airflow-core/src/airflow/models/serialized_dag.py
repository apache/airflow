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
"""Serialized DAG table in database."""

from __future__ import annotations

import copy
import logging
import zlib
from collections.abc import Callable, Iterable, Iterator, Sequence
from datetime import datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, NamedTuple
from uuid import UUID

import uuid6
from sqlalchemy import (
    JSON,
    ForeignKey,
    Index,
    LargeBinary,
    String,
    Uuid,
    delete,
    exists,
    select,
    tuple_,
    update,
)
from sqlalchemy.dialects.postgresql import ARRAY, JSONB
from sqlalchemy.orm import Mapped, backref, foreign, mapped_column, relationship
from sqlalchemy.sql.expression import func, literal

from airflow._shared.observability.metrics import stats
from airflow._shared.timezones import timezone
from airflow.configuration import conf
from airflow.models.asset import (
    AssetAliasModel,
    AssetModel,
)
from airflow.models.base import ID_LEN, Base
from airflow.models.dag import DagModel
from airflow.models.dag_version import DagVersion
from airflow.models.dagcode import DagCode
from airflow.models.dagrun import DagRun
from airflow.models.deadline_alert import DeadlineAlert as DeadlineAlertModel
from airflow.models.taskinstance import TaskInstance
from airflow.serialization.dag_dependency import DagDependency
from airflow.serialization.definitions.assets import SerializedAssetUniqueKey as UKey
from airflow.serialization.definitions.deadline import DeadlineAlertFields
from airflow.serialization.enums import Encoding
from airflow.serialization.serialized_objects import DagSerialization
from airflow.settings import json
from airflow.utils.hashlib_wrapper import md5
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import UtcDateTime, get_dialect_name

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.orm.attributes import InstrumentedAttribute
    from sqlalchemy.sql import Select
    from sqlalchemy.sql.elements import ColumnElement

    from airflow.sdk.importers import DagSourceCode  # noqa: SDK001
    from airflow.serialization.definitions.dag import SerializedDAG
    from airflow.serialization.serialized_objects import LazyDeserializedDAG


log = logging.getLogger(__name__)

# If set to True, serialized DAGs is compressed before writing to DB,
_COMPRESS_SERIALIZED_DAGS = conf.getboolean("core", "compress_serialized_dags", fallback=False)


class DagWriteMetadata(NamedTuple):
    """Pre-fetched metadata for write_dag to avoid per-DAG queries."""

    last_updated: datetime | None
    dag_hash: str | None
    dag_version: DagVersion | None


class _DagDependenciesResolver:
    """Resolver that resolves dag dependencies to include asset id and assets link to asset aliases."""

    def __init__(self, dag_id_dependencies: Sequence[tuple[str, dict]], session: Session) -> None:
        self.dag_id_dependencies = dag_id_dependencies
        self.session = session

        self.asset_key_to_id: dict[UKey, int] = {}
        self.asset_ref_name_to_asset_id_name: dict[str, tuple[int, str]] = {}
        self.asset_ref_uri_to_asset_id_name: dict[str, tuple[int, str]] = {}
        self.alias_names_to_asset_ids_names: dict[str, list[tuple[int, str]]] = {}

    def resolve(self) -> dict[str, list[DagDependency]]:
        asset_names_uris, asset_ref_names, asset_ref_uris, asset_alias_names = self.collect_asset_info()

        self.asset_key_to_id = self.collect_asset_key_to_ids(asset_names_uris)
        self.asset_ref_name_to_asset_id_name = self.collect_asset_name_ref_to_ids_names(asset_ref_names)
        self.asset_ref_uri_to_asset_id_name = self.collect_asset_uri_ref_to_ids_names(asset_ref_uris)
        self.alias_names_to_asset_ids_names = self.collect_alias_to_assets(asset_alias_names)

        dag_depdendencies_by_dag: dict[str, list[DagDependency]] = {}
        for dag_id, deps_data in self.dag_id_dependencies:
            dag_deps: list[DagDependency] = []
            for dep_data in deps_data or {}:
                dep_type = dep_data["dependency_type"]
                if dep_type == "asset":
                    dag_deps.append(self.resolve_asset_dag_dep(dep_data))
                elif dep_type == "asset-name-ref":
                    dag_deps.extend(self.resolve_asset_name_ref_dag_dep(dep_data))
                elif dep_type == "asset-uri-ref":
                    dag_deps.extend(self.resolve_asset_uri_ref_dag_dep(dep_data))
                elif dep_type == "asset-alias":
                    dag_deps.extend(self.resolve_asset_alias_dag_dep(dep_data))
                else:
                    # Replace asset_key with asset id if it's in source or target
                    for node_key in ("source", "target"):
                        if dep_data[node_key].startswith("asset:"):
                            unique_key = UKey.from_str(dep_data[node_key].split(":")[1])
                            asset_id = self.asset_key_to_id[unique_key]
                            dep_data[node_key] = f"asset:{asset_id}"
                            break

                    dep_id = dep_data["dependency_id"]
                    dag_deps.append(
                        DagDependency(
                            source=dep_data["source"],
                            target=dep_data["target"],
                            # handle the case that serialized_dag does not have label column (e.g., from 2.x)
                            label=dep_data.get("label", dep_id),
                            dependency_type=dep_data["dependency_type"],
                            dependency_id=dep_id,
                        )
                    )

            dag_depdendencies_by_dag[dag_id] = dag_deps
        return dag_depdendencies_by_dag

    def collect_asset_info(self) -> tuple[set, set, set, set]:
        asset_names_uris: set[tuple[str, str]] = set()
        asset_ref_names: set[str] = set()
        asset_ref_uris: set[str] = set()
        asset_alias_names: set[str] = set()
        for _, deps_data in self.dag_id_dependencies:
            for dep_data in deps_data or {}:
                dep_type = dep_data["dependency_type"]
                dep_id = dep_data["dependency_id"]
                if dep_type == "asset":
                    unique_key = UKey.from_str(dep_id)
                    asset_names_uris.add((unique_key.name, unique_key.uri))
                elif dep_type == "asset-name-ref":
                    asset_ref_names.add(dep_id)
                elif dep_type == "asset-uri-ref":
                    asset_ref_uris.add(dep_id)
                elif dep_type == "asset-alias":
                    asset_alias_names.add(dep_id)
        return asset_names_uris, asset_ref_names, asset_ref_uris, asset_alias_names

    def collect_asset_key_to_ids(self, asset_name_uris: set[tuple[str, str]]) -> dict[UKey, int]:
        return {
            UKey(name=name, uri=uri): asset_id
            for name, uri, asset_id in self.session.execute(
                select(AssetModel.name, AssetModel.uri, AssetModel.id).where(
                    tuple_(AssetModel.name, AssetModel.uri).in_(asset_name_uris)
                )
            )
        }

    def collect_asset_name_ref_to_ids_names(self, asset_ref_names: set[str]) -> dict[str, tuple[int, str]]:
        return {
            name: (asset_id, name)
            for name, asset_id in self.session.execute(
                select(AssetModel.name, AssetModel.id).where(
                    AssetModel.name.in_(asset_ref_names), AssetModel.active.has()
                )
            )
        }

    def collect_asset_uri_ref_to_ids_names(self, asset_ref_uris: set[str]) -> dict[str, tuple[int, str]]:
        return {
            uri: (asset_id, name)
            for uri, name, asset_id in self.session.execute(
                select(AssetModel.uri, AssetModel.name, AssetModel.id).where(
                    AssetModel.uri.in_(asset_ref_uris), AssetModel.active.has()
                )
            )
        }

    def collect_alias_to_assets(self, asset_alias_names: set[str]) -> dict[str, list[tuple[int, str]]]:
        return {
            aam.name: [(am.id, am.name) for am in aam.assets]
            for aam in self.session.scalars(
                select(AssetAliasModel).where(AssetAliasModel.name.in_(asset_alias_names))
            )
        }

    def resolve_asset_dag_dep(self, dep_data: dict) -> DagDependency:
        dep_id = dep_data["dependency_id"]
        unique_key = UKey.from_str(dep_id)
        return DagDependency(
            source=dep_data["source"],
            target=dep_data["target"],
            # handle the case that serialized_dag does not have label column (e.g., from 2.x)
            label=dep_data.get("label", unique_key.name),
            dependency_type=dep_data["dependency_type"],
            dependency_id=str(self.asset_key_to_id[unique_key]),
        )

    def resolve_asset_ref_dag_dep(
        self, dep_data: dict, ref_type: Literal["asset-name-ref", "asset-uri-ref"]
    ) -> Iterator[DagDependency]:
        if ref_type == "asset-name-ref":
            ref_to_asset_id_name = self.asset_ref_name_to_asset_id_name
        elif ref_type == "asset-uri-ref":
            ref_to_asset_id_name = self.asset_ref_uri_to_asset_id_name
        else:
            raise ValueError(
                f"ref_type {ref_type} is invalid. It should be either asset-name-ref or asset-uri-ref"
            )

        dep_id = dep_data["dependency_id"]
        is_source_ref = dep_data["source"] == ref_type
        if dep_id in ref_to_asset_id_name:
            # The asset ref can be resolved into a valid asset
            asset_id, asset_name = ref_to_asset_id_name[dep_id]
            yield DagDependency(
                source="asset" if is_source_ref else dep_data["source"],
                target=dep_data["target"] if is_source_ref else "asset",
                label=asset_name,
                dependency_type="asset",
                dependency_id=str(asset_id),
            )
        else:
            yield DagDependency(
                source=dep_data["source"],
                target=dep_data["target"],
                # handle the case that serialized_dag does not have label column (e.g., from 2.x)
                label=dep_data.get("label", dep_id),
                dependency_type=dep_data["dependency_type"],
                dependency_id=dep_id,
            )

    def resolve_asset_name_ref_dag_dep(self, dep_data: dict) -> Iterator[DagDependency]:
        return self.resolve_asset_ref_dag_dep(dep_data=dep_data, ref_type="asset-name-ref")

    def resolve_asset_uri_ref_dag_dep(self, dep_data: dict) -> Iterator[DagDependency]:
        return self.resolve_asset_ref_dag_dep(dep_data=dep_data, ref_type="asset-uri-ref")

    def resolve_asset_alias_dag_dep(self, dep_data: dict) -> Iterator[DagDependency]:
        dep_id = dep_data["dependency_id"]
        assets = self.alias_names_to_asset_ids_names[dep_id]
        if assets:
            for asset_id, asset_name in assets:
                is_source_alias = dep_data["source"] == "asset-alias"
                # asset
                yield DagDependency(
                    source="asset" if is_source_alias else f"asset-alias:{dep_id}",
                    target=f"asset-alias:{dep_id}" if is_source_alias else "asset",
                    label=asset_name,
                    dependency_type="asset",
                    dependency_id=str(asset_id),
                )
                # asset alias
                yield DagDependency(
                    source=f"asset:{asset_id}" if is_source_alias else dep_data["source"],
                    target=dep_data["target"] if is_source_alias else f"asset:{asset_id}",
                    label=dep_id,
                    dependency_type="asset-alias",
                    dependency_id=dep_id,
                )
        else:
            yield DagDependency(
                source=dep_data["source"],
                target=dep_data["target"],
                # handle the case that serialized_dag does not have label column (e.g., from 2.x)
                label=dep_data.get("label", dep_id),
                dependency_type=dep_data["dependency_type"],
                dependency_id=dep_id,
            )


class SerializedDagModel(Base):
    """
    A table for serialized DAGs.

    serialized_dag table is a snapshot of DAG files synchronized by scheduler.
    This feature is controlled by:

    * ``[core] min_serialized_dag_update_interval = 30`` (s):
      minimum interval between updates of a serialized Dag within the same bundle version,
      to reduce DB write rate. A new bundle version is always written.
    * ``[dag_processor] refresh_interval = 300`` (s):
      interval of deleting serialized DAGs in DB when the files are deleted, suggest
      to use a smaller interval such as 60
    * ``[core] compress_serialized_dags``:
      whether compressing the dag data to the Database.

    It is used by webserver to load dags
    because reading from database is lightweight compared to importing from files,
    it solves the webserver scalability issue.
    """

    __tablename__ = "serialized_dag"
    id: Mapped[UUID] = mapped_column(Uuid(), primary_key=True, default=uuid6.uuid7)
    dag_id: Mapped[str] = mapped_column(String(ID_LEN), nullable=False)
    _data: Mapped[dict | None] = mapped_column(
        "data", JSON().with_variant(JSONB, "postgresql"), nullable=True
    )
    _data_compressed: Mapped[bytes | None] = mapped_column("data_compressed", LargeBinary, nullable=True)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False, default=timezone.utcnow)
    last_updated: Mapped[datetime] = mapped_column(
        UtcDateTime, nullable=False, default=timezone.utcnow, onupdate=timezone.utcnow
    )
    dag_hash: Mapped[str] = mapped_column(String(32), nullable=False)

    dag_runs = relationship(
        DagRun,
        primaryjoin=dag_id == foreign(DagRun.dag_id),
        backref=backref("serialized_dag", uselist=False, innerjoin=True),
    )

    dag_model = relationship(
        DagModel,
        primaryjoin=dag_id == DagModel.dag_id,
        foreign_keys=dag_id,
        uselist=False,
        innerjoin=True,
        backref=backref("serialized_dag", uselist=False, innerjoin=True),
    )
    dag_version_id: Mapped[UUID] = mapped_column(
        Uuid(),
        ForeignKey("dag_version.id", ondelete="CASCADE"),
        nullable=False,
        unique=True,
    )
    dag_version = relationship("DagVersion", back_populates="serialized_dag")

    deadline_alerts = relationship(
        "DeadlineAlert",
        foreign_keys="DeadlineAlert.serialized_dag_id",
        cascade="all, delete-orphan",
        passive_deletes=True,
    )

    load_op_links = True
    __table_args__ = (Index("idx_serialized_dag_dag_id_created_at", dag_id, created_at),)

    def __init__(self, dag: LazyDeserializedDAG, *, _dag_hash: str | None = None) -> None:
        """
        Build a serialized Dag row.

        :param _dag_hash: hash of ``dag.data``, when the caller has already computed one. It has to
            match the data as it stands, or the next parse misreads whether the Dag changed.
        """
        self.dag_id = dag.dag_id
        dag_data = dag.data
        self.dag_hash = _dag_hash or SerializedDagModel.hash(dag_data)

        if _COMPRESS_SERIALIZED_DAGS:
            # partially ordered json data
            dag_data_json = json.dumps(dag_data, sort_keys=True).encode("utf-8")
            self._data = None
            self._data_compressed = zlib.compress(dag_data_json)
        else:
            self._data = dag_data
            self._data_compressed = None

        # serve as cache so no need to decompress and load, when accessing data field
        # when COMPRESS_SERIALIZED_DAGS is True
        self.__data_cache: dict[Any, Any] | None = dag_data

    def __repr__(self) -> str:
        return f"<SerializedDag: {self.dag_id}>"

    @classmethod
    def hash(cls, dag_data):
        """Hash the data to get the dag_hash."""
        dag_data = cls._sort_serialized_dag_dict(dag_data)
        data_ = dag_data.copy()
        # Remove fileloc from the hash so changes to fileloc
        # does not affect the hash. In 3.0+, a combination of
        # bundle_path and relative fileloc more correctly determines the
        # dag file location.
        data_["dag"].pop("fileloc", None)
        data_["dag"].pop("bundle_name", None)
        data_json = json.dumps(data_, sort_keys=True).encode("utf-8")
        return md5(data_json).hexdigest()

    @classmethod
    def _sort_serialized_dag_dict(cls, serialized_dag: Any):
        """Recursively sort json_dict and its nested dictionaries and lists."""
        if isinstance(serialized_dag, dict):
            return {k: cls._sort_serialized_dag_dict(v) for k, v in sorted(serialized_dag.items())}
        if isinstance(serialized_dag, (list, tuple)):
            if all(isinstance(i, dict) for i in serialized_dag):
                if all(
                    isinstance(i.get("__var", {}), Iterable) and "task_id" in i.get("__var", {})
                    for i in serialized_dag
                ):
                    return sorted(
                        [cls._sort_serialized_dag_dict(i) for i in serialized_dag],
                        key=lambda x: x["__var"]["task_id"],
                    )
            elif all(isinstance(item, str) for item in serialized_dag):
                return sorted(serialized_dag)
            return [cls._sort_serialized_dag_dict(i) for i in serialized_dag]
        return serialized_dag

    @classmethod
    def _generate_deadline_uuids(cls, dag_data: dict[str, Any]) -> dict[str, dict]:
        """
        Generate UUIDs for DeadlineAlerts and replace dicts with list[UUID] in dag_data.

        This modifies dag_data in place, replacing deadline alert definitions with UUID strings.
        Called before SerializedDagModel creation to ensure UUIDs are included in the hash.

        :param dag_data: The serialized DAG data dictionary
        :return: Mapping of UUID strings to deadline alert data dicts
        """
        uuid_mapping: dict[str, dict] = {}

        dag_deadline_data = dag_data.get("dag", {}).get("deadline")
        if not dag_deadline_data:
            return uuid_mapping

        for deadline_alert in dag_deadline_data:
            deadline_data = deadline_alert.get(Encoding.VAR, deadline_alert)

            deadline_uuid = str(uuid6.uuid7())
            uuid_mapping[deadline_uuid] = deadline_data

        dag_data["dag"]["deadline"] = list(uuid_mapping.keys())

        return uuid_mapping

    @classmethod
    def _resolve_deadline_references(
        cls, deadlines: list[str | dict], dag_id: str, session: Session
    ) -> list[dict]:
        """
        Swap deadline UUIDs for the alert definitions they point to.

        Stored Dag data only keeps the UUIDs of its deadline alerts, so a Dag rebuilt from it
        has no definitions to compare against.

        :param deadlines: The Dag's deadline alerts, as definitions or UUID references
        :param dag_id: The Dag the alerts are stored for
        :param session: ORM Session
        :return: The deadline alert definitions
        """
        stored_alerts = session.scalars(
            select(DeadlineAlertModel)
            .join(cls, DeadlineAlertModel.serialized_dag_id == cls.id)
            .where(
                cls.dag_id == dag_id,
                DeadlineAlertModel.id.in_(
                    [UUID(deadline) for deadline in deadlines if isinstance(deadline, str)]
                ),
            )
        )
        alerts = {str(alert.id): alert for alert in stored_alerts}
        definitions = []
        for deadline in deadlines:
            if not isinstance(deadline, str):
                definitions.append(deadline)
                continue
            if (alert := alerts.get(deadline)) is None:
                raise ValueError(f"Deadline alert {deadline} is not stored for this Dag")
            definitions.append(
                {
                    DeadlineAlertFields.NAME: alert.name,
                    DeadlineAlertFields.REFERENCE: alert.reference,
                    DeadlineAlertFields.INTERVAL: alert.interval,
                    DeadlineAlertFields.CALLBACK: alert.callback_def,
                }
            )
        return definitions

    @classmethod
    def _try_reuse_deadline_uuids(
        cls,
        existing_deadline_uuids: list[str],
        new_deadline_data: list[dict],
        session: Session,
    ) -> tuple[dict[str, dict], dict[str, dict[str, Any]]] | None:
        """
        Try to reuse existing deadline UUIDs if the deadline definitions haven't changed.

        Returns None if Deadline hashes are not all identical, indicating they need to be updated.

        :param existing_deadline_uuids: List of UUID strings from existing serialized Dag
        :param new_deadline_data: List of new deadline alert data dicts from the Dag
        :param session: Database session
        :return: Tuple of (uuid_mapping, row_updates) if all definitions match, None if any
            mismatch detected.  ``uuid_mapping`` maps UUID string → new deadline data dict.
            ``row_updates`` maps UUID string → the columns whose value **changed** relative to
            the existing DB row, so callers can issue targeted UPDATEs and reliably detect
            whether any DB write occurred.
        """
        # defensive check for old 3.1.x format
        if existing_deadline_uuids and not isinstance(existing_deadline_uuids[0], str):
            # this triggers _generate_deadline_uuids to create fresh UUIDs
            return None

        def _definitions_match(deadline_data: dict, existing: DeadlineAlertModel) -> bool:
            """Check if raw deadline data matches an existing DeadlineAlert's definition."""
            # The reference is compared on the fields the stored row already has: a field added to
            # the serialized form by an upgrade would otherwise mark every stored alert as changed,
            # orphaning the deadlines of running Dag runs. Such a row is refreshed in place below.
            new_reference = deadline_data[DeadlineAlertFields.REFERENCE]
            return (
                existing.reference is not None
                and all(new_reference.get(field) == value for field, value in existing.reference.items())
                and deadline_data[DeadlineAlertFields.INTERVAL] == existing.interval
                and deadline_data[DeadlineAlertFields.CALLBACK] == existing.callback_def
            )

        if len(existing_deadline_uuids) != len(new_deadline_data):
            return None

        existing_deadline_uuids_as_uuid = [UUID(uid) for uid in existing_deadline_uuids]
        existing_alerts = session.scalars(
            select(DeadlineAlertModel).where(DeadlineAlertModel.id.in_(existing_deadline_uuids_as_uuid))
        ).all()

        if len(existing_alerts) != len(existing_deadline_uuids):
            return None

        matched_uuids: set[UUID] = set()
        uuid_mapping: dict[str, dict] = {}
        row_updates: dict[str, dict[str, Any]] = {}

        for deadline_alert in new_deadline_data:
            deadline_data = deadline_alert.get(Encoding.VAR, deadline_alert)

            found_match = False
            for existing_alert in existing_alerts:
                if existing_alert.id in matched_uuids:
                    continue  # Already matched to another new deadline

                if _definitions_match(deadline_data, existing_alert):
                    # Found a match, reuse this UUID
                    uuid_str = str(existing_alert.id)
                    uuid_mapping[uuid_str] = deadline_data
                    matched_uuids.add(existing_alert.id)
                    found_match = True
                    updates: dict[str, Any] = {}
                    new_name = deadline_data.get(DeadlineAlertFields.NAME)
                    if new_name != existing_alert.name:
                        updates["name"] = new_name
                    new_reference = deadline_data[DeadlineAlertFields.REFERENCE]
                    if new_reference != existing_alert.reference:
                        updates["reference"] = new_reference
                    if updates:
                        row_updates[uuid_str] = updates
                    break

            if not found_match:
                # Any mismatch triggers full regeneration of all UUIDs. This is intentional:
                # deadlines may be interdependent (e.g. a custom DeadlineReference relative
                # to another deadline), so partial reuse would risk stale cross-references.
                return None

        return uuid_mapping, row_updates

    @classmethod
    def _create_deadline_alert_records(
        cls,
        serialized_dag: SerializedDagModel,
        uuid_mapping: dict[str, dict],
    ) -> None:
        """
        Create DeadlineAlert records in the database and appends them to serialized_dag.

        :param serialized_dag: The SerializedDagModel instance (not yet flushed)
        :param uuid_mapping: Mapping of UUID strings to deadline alert data dicts
        """
        if not uuid_mapping:
            return

        for uuid_str, deadline_data in uuid_mapping.items():
            alert = DeadlineAlertModel(
                id=UUID(uuid_str),
                name=deadline_data.get(DeadlineAlertFields.NAME),
                reference=deadline_data[DeadlineAlertFields.REFERENCE],
                interval=deadline_data[DeadlineAlertFields.INTERVAL],
                callback_def=deadline_data[DeadlineAlertFields.CALLBACK],
            )
            serialized_dag.deadline_alerts.append(alert)

    @classmethod
    def _prefetch_dag_write_metadata(
        cls, dag_ids: Iterable[str], *, session: Session
    ) -> dict[str, DagWriteMetadata]:
        """
        Bulk-fetch metadata needed by write_dag for multiple DAGs in two queries.

        Instead of running 3 SELECTs per DAG in write_dag (update interval check,
        hash comparison, version fetch), this fetches all needed data upfront.

        :param dag_ids: DAG IDs to prefetch metadata for
        :param session: ORM Session
        :returns: dict mapping dag_id to DagWriteMetadata
        """
        dag_id_list = list(set(dag_ids))
        if not dag_id_list:
            return {}

        # Fetch the serialized_dag (last_updated, dag_hash) of the latest DagVersion per dag_id,
        # ordering by version_number so it stays consistent with the DagVersion picked by dv_subq.
        sd_subq = (
            select(
                cls.dag_id.label("dag_id"),
                cls.last_updated.label("last_updated"),
                cls.dag_hash.label("dag_hash"),
                func.row_number()
                .over(partition_by=cls.dag_id, order_by=DagVersion.version_number.desc())
                .label("rn"),
            )
            .join(DagVersion, cls.dag_version_id == DagVersion.id)
            .where(cls.dag_id.in_(dag_id_list))
            .subquery()
        )
        sd_rows = session.execute(
            select(sd_subq.c.dag_id, sd_subq.c.last_updated, sd_subq.c.dag_hash).where(sd_subq.c.rn == 1)
        ).all()
        sd_by_dag_id: dict[str, tuple[datetime, str]] = {
            row.dag_id: (row.last_updated, row.dag_hash) for row in sd_rows
        }

        # Fetch latest DagVersion per dag_id, ordering by version_number to match write_dag.
        dv_subq = (
            select(
                DagVersion.id.label("id"),
                DagVersion.dag_id.label("dag_id"),
                func.row_number()
                .over(partition_by=DagVersion.dag_id, order_by=DagVersion.version_number.desc())
                .label("rn"),
            )
            .where(DagVersion.dag_id.in_(dag_id_list))
            .subquery()
        )
        dag_versions = session.scalars(
            select(DagVersion).join(dv_subq, DagVersion.id == dv_subq.c.id).where(dv_subq.c.rn == 1)
        ).all()
        dv_by_dag_id: dict[str, DagVersion] = {dv.dag_id: dv for dv in dag_versions}

        return {
            dag_id: DagWriteMetadata(
                last_updated=sd_by_dag_id[dag_id][0] if dag_id in sd_by_dag_id else None,
                dag_hash=sd_by_dag_id[dag_id][1] if dag_id in sd_by_dag_id else None,
                dag_version=dv_by_dag_id.get(dag_id),
            )
            for dag_id in dag_id_list
        }

    @classmethod
    def _sync_asset_deadlines(cls, *, dag, serialized_dag, session) -> None:
        from airflow.models.asset import AssetModel
        from airflow.models.deadline import Deadline
        from airflow.serialization.decoders import decode_asset_like, decode_timetable
        from airflow.serialization.definitions.assets import SerializedAsset, SerializedAssetBase
        from airflow.serialization.encoders import encode_asset_deadline

        dag_dict = dag.data.get("dag", {})
        entries: list[tuple[SerializedAsset | None, Any, bool]] = []
        for t in dag_dict.get("tasks", []):
            tv = t.get(Encoding.VAR, t)
            if tv.get("_is_mapped"):
                tv = tv["partial_kwargs"]
            for ro in tv.get("outlets", []) or []:
                do = decode_asset_like(ro)
                if isinstance(do, SerializedAsset) and do.deadline is not None:
                    entries.append((do, do.deadline, True))

        rt = dag_dict.get("timetable")
        if rt:
            tt = decode_timetable(rt)
            ac = getattr(tt, "asset_condition", None)
            rd = getattr(tt, "run_deadline", None)
            if rd is not None:
                entries.append((None, rd, False))
            stack = [ac] if ac is not None else []
            while stack:
                cur = stack.pop()
                if isinstance(cur, SerializedAsset):
                    if cur.deadline is not None:
                        entries.append((cur, cur.deadline, False))
                elif isinstance(cur, SerializedAssetBase):
                    for _, item in cur.iter_assets():
                        stack.append(item)

        session.flush()

        def _alert_key(
            asset_id: int | None,
            cron: str | None,
            interval: Any,
            callback_def: Any,
            on_resolve_callback_def: Any,
        ) -> tuple[Any, ...]:
            return (
                asset_id,
                cron,
                json.dumps(interval, sort_keys=True, default=str),
                json.dumps(callback_def, sort_keys=True, default=str),
                json.dumps(on_resolve_callback_def, sort_keys=True, default=str),
            )

        desired: dict[tuple[Any, ...], tuple[int | None, bool, dict[str, Any]]] = {}
        aids: set[int] = set()
        has_run_deadline = False
        for a_obj, dl_def, is_prod in entries:
            asset_id: int | None = None
            if a_obj is not None:
                am = session.scalar(
                    select(AssetModel).where(AssetModel.name == a_obj.name, AssetModel.uri == a_obj.uri)
                )
                if am is None:
                    continue
                asset_id = am.id
                aids.add(am.id)
            else:
                has_run_deadline = True

            enc = encode_asset_deadline(dl_def)
            key = _alert_key(asset_id, enc["cron"], enc["interval"], enc["callback"], enc.get("on_resolve"))
            if key in desired:
                prev_aid, prev_prod, prev_enc = desired[key]
                if not prev_enc.get("name") and enc.get("name"):
                    prev_enc = enc
                desired[key] = (prev_aid, prev_prod or is_prod, prev_enc)
            else:
                desired[key] = (asset_id, is_prod, enc)

        dag_sdag_ids = select(cls.id).where(cls.dag_id == dag.dag_id)
        existing_alerts = [
            alert
            for alert in session.scalars(
                select(DeadlineAlertModel).where(DeadlineAlertModel.serialized_dag_id.in_(dag_sdag_ids))
            ).all()
            if alert.is_asset_or_run_alert
        ]

        stale_alerts: list[DeadlineAlertModel] = []
        current_matched: dict[tuple[Any, ...], DeadlineAlertModel] = {}
        prior_version_alerts_by_key: dict[tuple[Any, ...], list[DeadlineAlertModel]] = {}

        for alert in existing_alerts:
            key = _alert_key(
                alert.asset_id,
                alert.cron,
                alert.interval,
                alert.callback_def,
                alert.on_resolve_callback_def,
            )
            if key not in desired:
                stale_alerts.append(alert)
            elif alert.serialized_dag_id == serialized_dag.id:
                current_matched[key] = alert
            else:
                prior_version_alerts_by_key.setdefault(key, []).append(alert)

        stale_alert_ids = [a.id for a in stale_alerts]
        if stale_alert_ids:
            # Delete unmissed pending deadlines before modifying/deleting alerts so ON DELETE SET NULL
            # cannot orphan them first.
            session.execute(
                delete(Deadline).where(
                    Deadline.deadline_alert_id.in_(stale_alert_ids),
                    ~Deadline.missed,
                )
            )

        reassigned_alert_ids: set[Any] = set()
        created_by_target: dict[tuple[int | None, bool], list[DeadlineAlertModel]] = {}
        for key, (asset_id, is_prod, enc) in desired.items():
            matched = current_matched.get(key)
            if matched is not None:
                if matched.is_producer != is_prod:
                    matched.is_producer = is_prod
                if matched.name != enc.get("name"):
                    matched.name = enc.get("name")
                if matched.is_retired:
                    matched.is_retired = False
                continue

            new_alert = DeadlineAlertModel(
                serialized_dag_id=serialized_dag.id,
                asset_id=asset_id,
                is_producer=is_prod,
                name=enc.get("name"),
                reference=enc.get("reference"),
                cron=enc["cron"],
                interval=enc["interval"],
                callback_def=enc["callback"],
                on_resolve_callback_def=enc.get("on_resolve"),
            )
            session.add(new_alert)
            created_by_target.setdefault((asset_id, is_prod), []).append(new_alert)
            if key in prior_version_alerts_by_key:
                # An interval is measured from the alert's creation until the first event, so a new
                # Dag version must not restart it. A retired alert is a rule that was removed.
                if active_since := [
                    a.created_at for a in prior_version_alerts_by_key[key] if not a.is_retired
                ]:
                    new_alert.created_at = min(active_since)
                session.flush()
                prior_ids = [a.id for a in prior_version_alerts_by_key[key]]
                session.execute(
                    update(Deadline)
                    .where(
                        Deadline.deadline_alert_id.in_(prior_ids),
                        (~Deadline.missed) | (Deadline.missed & Deadline.resolved_at.is_(None)),
                    )
                    .values(deadline_alert_id=new_alert.id)
                )
                reassigned_alert_ids.add(new_alert.id)

        if stale_alerts:
            session.flush()
            referenced_stale_ids = set(
                session.scalars(
                    select(Deadline.deadline_alert_id)
                    .where(Deadline.deadline_alert_id.in_(stale_alert_ids))
                    .distinct()
                ).all()
            )
            unresolved_stale_ids = set(
                session.scalars(
                    select(Deadline.deadline_alert_id)
                    .where(
                        Deadline.deadline_alert_id.in_(stale_alert_ids),
                        Deadline.missed.is_(True),
                        Deadline.resolved_at.is_(None),
                    )
                    .distinct()
                ).all()
            )
            for alert in stale_alerts:
                if alert.id not in referenced_stale_ids:
                    session.delete(alert)
                    continue

                replacements = created_by_target.get((alert.asset_id, alert.is_producer))
                if alert.id in unresolved_stale_ids and replacements:
                    target_id = replacements[0].id
                    session.execute(
                        update(Deadline)
                        .where(
                            Deadline.deadline_alert_id == alert.id,
                            Deadline.missed.is_(True),
                            Deadline.resolved_at.is_(None),
                        )
                        .values(deadline_alert_id=target_id)
                    )
                    reassigned_alert_ids.add(target_id)
                    session.flush()
                    still_referenced = (
                        session.scalar(
                            select(Deadline.id).where(Deadline.deadline_alert_id == alert.id).limit(1)
                        )
                        is not None
                    )
                    if still_referenced:
                        alert.is_retired = True
                    else:
                        session.delete(alert)
                else:
                    # Keep the retired alert row alive so late and resolved deadlines retain
                    # Dag/alert attribution (and unresolved late deadlines keep on_resolve behavior).
                    alert.is_retired = True

        if reassigned_alert_ids:
            for obj in list(session.identity_map.values()):
                if isinstance(obj, Deadline) and obj.deadline_alert_id in reassigned_alert_ids:
                    session.expire(obj, ["deadline_alert"])

        session.flush()
        session.expire(serialized_dag, ["deadline_alerts"])
        for aid in aids:
            Deadline.schedule_asset_deadlines(session=session, asset_id=aid)
        if has_run_deadline:
            Deadline.schedule_asset_deadlines(session=session, dag_id=dag.dag_id)

    @classmethod
    @provide_session
    def write_dag(
        cls,
        dag: LazyDeserializedDAG,
        bundle_name: str,
        bundle_version: str | None = None,
        version_data: dict | None = None,
        min_update_interval: int | None = None,
        *,
        dag_source_code: DagSourceCode | None = None,
        session: Session = NEW_SESSION,
        _prefetched: DagWriteMetadata | None = None,
    ) -> bool:
        """
        Serialize a DAG and writes it into database.

        If the record already exists, it checks if the Serialized DAG changed or not. If it is
        changed, it updates the record, ignores otherwise.

        :param dag: a DAG to be written into database
        :param bundle_name: bundle name of the DAG
        :param bundle_version: bundle version of the DAG
        :param version_data: optional structured data associated with this version
        :param min_update_interval: minimum interval in seconds between updates within the same bundle version
        :param dag_source_code: Source code read by the Dag importer; read from ``fileloc`` when not given
        :param session: ORM Session
        :param _prefetched: Pre-fetched metadata to skip per-DAG queries; used by bulk callers

        :returns: Boolean indicating if the DAG was written to the DB
        """
        if _prefetched is None:
            _prefetched = cls._prefetch_dag_write_metadata([dag.dag_id], session=session).get(
                dag.dag_id, DagWriteMetadata(last_updated=None, dag_hash=None, dag_version=None)
            )

        # Never throttle a new bundle version: DagModel and DagCode already point at it.
        if (
            min_update_interval is not None
            and _prefetched.last_updated is not None
            and (timezone.utcnow() - timedelta(seconds=min_update_interval)) < _prefetched.last_updated
            and _prefetched.dag_version is not None
            and _prefetched.dag_version.bundle_version == bundle_version
        ):
            return False

        log.debug("Checking if DAG (%s) changed", dag.dag_id)
        serialized_dag_hash = _prefetched.dag_hash
        dag_version = _prefetched.dag_version

        deadline_rows_updated = False
        reused_deadline_data: dict[str, dict] | None = None
        if dag.data.get("dag", {}).get("deadline"):
            # The deadline handling below rewrites data["dag"]["deadline"] from a list of
            # encoded dicts into a list of UUID references. Work on a copy so we never mutate
            # the caller's LazyDeserializedDAG in place.

            dag = dag.model_copy(update={"data": copy.deepcopy(dag.data)})
            # Try to reuse existing deadline UUIDs if the deadline definitions haven't changed.
            # This preserves the hash and avoids unnecessary SerializedDagModel recreations.
            if any(isinstance(deadline, str) for deadline in dag.data["dag"]["deadline"]):
                dag.data["dag"]["deadline"] = cls._resolve_deadline_references(
                    dag.data["dag"]["deadline"], dag.dag_id, session
                )
            existing_serialized_dag = session.scalar(
                select(cls).where(cls.dag_id == dag.dag_id).order_by(cls.created_at.desc()).limit(1)
            )

            if (
                existing_serialized_dag
                and existing_serialized_dag.data
                and (existing_deadline_uuids := existing_serialized_dag.data.get("dag", {}).get("deadline"))
            ):
                reuse_result = cls._try_reuse_deadline_uuids(
                    existing_deadline_uuids,
                    dag.data["dag"]["deadline"],
                    session,
                )

                if reuse_result is not None:
                    deadline_uuid_mapping, row_updates = reuse_result
                    # All deadlines matched — reuse the UUIDs to preserve hash.
                    # Only issue UPDATE statements for rows whose columns actually changed to
                    # avoid unnecessary writes and to make the return value accurate.
                    for uuid_str, values in row_updates.items():
                        session.execute(
                            update(DeadlineAlertModel)
                            .where(DeadlineAlertModel.id == UUID(uuid_str))
                            .values(**values)
                        )
                    deadline_rows_updated = bool(row_updates)
                    dag.data["dag"]["deadline"] = existing_deadline_uuids
                    reused_deadline_data = deadline_uuid_mapping
                    deadline_uuid_mapping = {}
                else:
                    # At least one deadline has changed, generate new UUIDs and update the hash.
                    deadline_uuid_mapping = cls._generate_deadline_uuids(dag.data)
            else:
                # First time seeing this Dag with deadlines, generate new UUIDs and update the hash.
                deadline_uuid_mapping = cls._generate_deadline_uuids(dag.data)
        else:
            deadline_uuid_mapping = {}

        new_dag_hash = cls.hash(dag.data)

        if serialized_dag_hash == new_dag_hash and dag_version and dag_version.bundle_name == bundle_name:
            # Reuse the structural version with the latest bundle metadata. Existing runs
            # keep their execution bundle pinned separately in DagRun.bundle_version.
            bundle_metadata_changed = (
                dag_version.bundle_version != bundle_version or dag_version.version_data != version_data
            )
            if bundle_metadata_changed:
                dag_version.bundle_version = bundle_version
                dag_version.version_data = version_data
                session.merge(dag_version)
                DagCode.update_source_code(
                    dag_id=dag.dag_id,
                    fileloc=dag.fileloc,
                    dag_source_code=dag_source_code,
                    session=session,
                )
            if deadline_rows_updated or bundle_metadata_changed:
                # A write occurred — a deadline alert row update and/or a bundle
                # metadata refresh — so report True so callers know the DB changed.
                return True
            log.debug("Serialized DAG (%s) is unchanged. Skipping writing to DB", dag.dag_id)
            return False

        has_task_instances: bool = False
        if dag_version:
            has_task_instances = bool(
                session.scalar(
                    select(
                        exists().where(
                            # Using dag_id filter to speed up query via the composite index.
                            TaskInstance.dag_id == dag.dag_id,
                            TaskInstance.dag_version_id == dag_version.id,
                        )
                    )
                )
            )

        if dag_version and not has_task_instances:
            # This is for dynamic DAGs that the hashes changes often. We should update
            # the serialized dag, the dag_version and the dag_code instead of a new version
            # if the dag_version is not associated with any task instances
            new_serialized_dag = cls(dag, _dag_hash=new_dag_hash)

            # Use direct UPDATE to avoid loading the full serialized DAG
            result = session.execute(
                update(cls)
                .where(cls.dag_version_id == dag_version.id)
                .values(
                    {
                        cls._data: new_serialized_dag._data,
                        cls._data_compressed: new_serialized_dag._data_compressed,
                        cls.dag_hash: new_serialized_dag.dag_hash,
                    }
                )
            )

            if getattr(result, "rowcount", 0) == 0:
                # No rows updated - serialized DAG doesn't exist
                return False

            updated_serialized_dag = session.scalar(select(cls).where(cls.dag_version_id == dag_version.id))
            if updated_serialized_dag:
                if deadline_uuid_mapping or not dag.data.get("dag", {}).get("deadline"):
                    session.expire(updated_serialized_dag, ["deadline_alerts"])
                    for alert in list(updated_serialized_dag.deadline_alerts):
                        if not alert.is_asset_or_run_alert:
                            updated_serialized_dag.deadline_alerts.remove(alert)
                if deadline_uuid_mapping:
                    cls._create_deadline_alert_records(updated_serialized_dag, deadline_uuid_mapping)
                cls._sync_asset_deadlines(dag=dag, serialized_dag=updated_serialized_dag, session=session)

            # The dag_version and dag_code may not have changed, still we should
            # do the below actions:
            # Update the latest dag version
            dag_version.bundle_name = bundle_name
            dag_version.bundle_version = bundle_version
            dag_version.version_data = version_data
            session.merge(dag_version)
            # Update the latest DagCode
            DagCode.update_source_code(
                dag_id=dag.dag_id,
                fileloc=dag.fileloc,
                dag_source_code=dag_source_code,
                session=session,
            )
            stats.incr(
                "dag.serialization.version_updated",
                tags={"dag_id": dag.dag_id, "bundle_name": bundle_name},
            )
            return True

        dagv = DagVersion.write_dag(
            dag_id=dag.dag_id,
            bundle_name=bundle_name,
            bundle_version=bundle_version,
            version_data=version_data,
            session=session,
        )
        log.debug("Writing Serialized DAG: %s to the DB", dag.dag_id)

        if reused_deadline_data:
            deadline_uuid_mapping = {str(uuid6.uuid7()): data for data in reused_deadline_data.values()}
            dag.data["dag"]["deadline"] = list(deadline_uuid_mapping.keys())
            # The data just changed, so the hash computed above no longer describes it.
            new_dag_hash = cls.hash(dag.data)

        new_serialized_dag = cls(dag, _dag_hash=new_dag_hash)
        new_serialized_dag.dag_version = dagv
        session.add(new_serialized_dag)

        cls._create_deadline_alert_records(new_serialized_dag, deadline_uuid_mapping)
        cls._sync_asset_deadlines(dag=dag, serialized_dag=new_serialized_dag, session=session)
        log.debug("DAG: %s written to the DB", dag.dag_id)
        DagCode.write_code(dagv, dag.fileloc, dag_source_code=dag_source_code, session=session)
        stats.incr(
            "dag.serialization.version_created",
            tags={"dag_id": dag.dag_id, "bundle_name": bundle_name},
        )
        return True

    @classmethod
    def latest_item_select_object(cls, dag_id):
        from airflow.settings import engine

        # Order by the version's version_number (monotonic, unique per dag_id), not created_at,
        # so the latest serialized DAG is picked deterministically even when two versions share a
        # created_at timestamp.
        if engine.dialect.name == "mysql":
            # Prevent "Out of sort memory" caused by large values in cls.data column for MySQL.
            # Details in https://github.com/apache/airflow/pull/55589
            latest_item_id = (
                select(cls.id)
                .join(DagVersion, cls.dag_version_id == DagVersion.id)
                .where(cls.dag_id == dag_id)
                .order_by(DagVersion.version_number.desc())
                .limit(1)
            )
            return select(cls).where(cls.id == latest_item_id.scalar_subquery())
        return (
            select(cls)
            .join(DagVersion, cls.dag_version_id == DagVersion.id)
            .where(cls.dag_id == dag_id)
            .order_by(DagVersion.version_number.desc())
            .limit(1)
        )

    @classmethod
    def _latest_by_version_select(cls, dag_ids: list[str] | None = None) -> Select:
        """
        Select the serialized DAG with the highest ``version_number`` per dag_id.

        Ordering by ``version_number`` (monotonic and unique per dag_id) is deterministic and,
        unlike ``max(created_at)``, never returns two rows for a dag_id when versions share a
        ``created_at`` timestamp.

        :param dag_ids: If given, restrict to these dag_ids; otherwise cover all dags.
        """
        max_version_query = select(
            DagVersion.dag_id, func.max(DagVersion.version_number).label("max_version")
        ).join(cls, cls.dag_version_id == DagVersion.id)
        if dag_ids is not None:
            max_version_query = max_version_query.where(DagVersion.dag_id.in_(dag_ids))
        max_version_subquery = max_version_query.group_by(DagVersion.dag_id).subquery()

        return (
            select(cls)
            .join(DagVersion, cls.dag_version_id == DagVersion.id)
            .join(
                max_version_subquery,
                (DagVersion.dag_id == max_version_subquery.c.dag_id)
                & (DagVersion.version_number == max_version_subquery.c.max_version),
            )
        )

    @classmethod
    @provide_session
    def get_latest_serialized_dags(
        cls, *, dag_ids: list[str], session: Session = NEW_SESSION
    ) -> Sequence[SerializedDagModel]:
        """
        Get the latest serialized dags of given DAGs.

        :param dag_ids: The list of DAG IDs.
        :param session: The database session.
        :return: The latest serialized dag of the DAGs.
        """
        latest_serdags = session.scalars(cls._latest_by_version_select(dag_ids)).all()
        return latest_serdags or []

    @classmethod
    @provide_session
    def read_all_dags(cls, *, session: Session = NEW_SESSION) -> dict[str, SerializedDAG]:
        """
        Read all DAGs in serialized_dag table.

        :param session: ORM Session
        :returns: a dict of DAGs read from database
        """
        serialized_dags = session.scalars(cls._latest_by_version_select())

        dags = {}
        for row in serialized_dags:
            log.debug("Deserializing DAG: %s", row.dag_id)
            dag = row.dag

            # Coherence check
            if dag.dag_id == row.dag_id:
                dags[row.dag_id] = dag
            else:
                log.warning(
                    "dag_id Mismatch in DB: Row with dag_id '%s' has Serialised DAG with '%s' dag_id",
                    row.dag_id,
                    dag.dag_id,
                )
        return dags

    @property
    def data(self) -> dict | None:
        # use __data_cache to avoid decompress and loads
        if not hasattr(self, "_SerializedDagModel__data_cache") or self.__data_cache is None:
            if self._data_compressed:
                self.__data_cache = json.loads(zlib.decompress(self._data_compressed))
            else:
                self.__data_cache = self._data

        return self.__data_cache

    @property
    def dag(self) -> SerializedDAG:
        """The DAG deserialized from the ``data`` column."""
        DagSerialization._load_operator_extra_links = self.load_op_links
        if isinstance(self.data, dict):
            data = self.data
        elif isinstance(self.data, str):
            data = json.loads(self.data)
        else:
            raise ValueError("invalid or missing serialized DAG data")
        dag = DagSerialization.from_dict(data)
        dag.dag_version_id = self.dag_version_id
        return dag

    @classmethod
    @provide_session
    def has_dag(cls, dag_id: str, *, session: Session = NEW_SESSION) -> bool:
        """
        Check a DAG exist in serialized_dag table.

        :param dag_id: the DAG to check
        :param session: ORM Session
        """
        return session.scalar(select(literal(True)).where(cls.dag_id == dag_id).limit(1)) is not None

    @classmethod
    @provide_session
    def get_dag(cls, dag_id: str, *, session: Session = NEW_SESSION) -> SerializedDAG | None:
        row = cls.get(dag_id, session=session)
        if row:
            return row.dag
        return None

    @classmethod
    @provide_session
    def get(cls, dag_id: str, *, session: Session = NEW_SESSION) -> SerializedDagModel | None:
        """
        Get the SerializedDAG for the given dag ID.

        :param dag_id: the DAG to fetch
        :param session: ORM Session
        """
        return session.scalar(cls.latest_item_select_object(dag_id))

    @classmethod
    @provide_session
    def get_dag_dependencies(cls, *, session: Session = NEW_SESSION) -> dict[str, list[DagDependency]]:
        """
        Get the dependencies between DAGs.

        :param session: ORM Session
        """
        load_json: Callable
        data_col_to_select: ColumnElement[Any] | InstrumentedAttribute[bytes | None]
        if _COMPRESS_SERIALIZED_DAGS is False:
            dialect = get_dialect_name(session)
            if dialect in ["sqlite", "mysql"]:
                data_col_to_select = func.json_extract(cls._data, "$.dag.dag_dependencies")

                def load_json(deps_data):
                    return json.loads(deps_data) if deps_data else []
            elif dialect == "postgresql":
                # Use #> operator which works for both JSON and JSONB types
                # Returns the JSON sub-object at the specified path
                data_col_to_select = cls._data.op("#>")(
                    literal(["dag", "dag_dependencies"], type_=ARRAY(String))
                )
                load_json = lambda x: x
            else:
                data_col_to_select = func.json_extract_path(cls._data, "dag", "dag_dependencies")
                load_json = lambda x: x
        else:
            data_col_to_select = cls._data_compressed

            def load_json(deps_data):
                return json.loads(zlib.decompress(deps_data))["dag"]["dag_dependencies"] if deps_data else []

        latest_sdag_subquery = (
            select(cls.dag_id, func.max(cls.created_at).label("max_created")).group_by(cls.dag_id).subquery()
        )
        query = session.execute(
            select(cls.dag_id, data_col_to_select)
            .join(
                latest_sdag_subquery,
                (cls.dag_id == latest_sdag_subquery.c.dag_id)
                & (cls.created_at == latest_sdag_subquery.c.max_created),
            )
            .join(cls.dag_model)
            .where(~DagModel.is_stale)
        )
        dag_depdendencies = [(str(dag_id), load_json(deps_data)) for dag_id, deps_data in query]
        resolver = _DagDependenciesResolver(dag_id_dependencies=dag_depdendencies, session=session)
        dag_depdendencies_by_dag = resolver.resolve()
        return dag_depdendencies_by_dag
