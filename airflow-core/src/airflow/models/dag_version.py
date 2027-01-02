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
import logging
import zlib
from datetime import datetime
from typing import TYPE_CHECKING, Any, Literal, get_args
from uuid import UUID

import sqlalchemy as sa
import uuid6
from sqlalchemy import ForeignKey, Integer, UniqueConstraint, select
from sqlalchemy.orm import Mapped, joinedload, mapped_column, relationship

from airflow._shared.timezones import timezone
from airflow.dag_processing.bundles.manager import DagBundlesManager
from airflow.exceptions import AirflowConfigException, DagVersionNotFound
from airflow.models.base import Base, StringID
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import UtcDateTime, with_row_locks

if TYPE_CHECKING:
    from sqlalchemy.orm import Session
    from sqlalchemy.sql import Select

    from airflow.models.dag import DagModel
    from airflow.models.dagrun import DagRun
    from airflow.models.serialized_dag import SerializedDagModel
    from airflow.models.taskinstance import TaskInstance


log = logging.getLogger(__name__)

ValuesStatus = Literal["available", "unavailable"]
_VALID_VALUES_STATUSES = get_args(ValuesStatus)
# version_number is a 32-bit column, and an out-of-range bind parameter makes drivers raise.
_MAX_VERSION_NUMBER = 2**31 - 1


class DagVersion(Base):
    """Model to track the versions of DAGs in the database."""

    __tablename__ = "dag_version"
    id: Mapped[UUID] = mapped_column(sa.Uuid(), primary_key=True, default=uuid6.uuid7)
    version_number: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    dag_id: Mapped[str] = mapped_column(
        StringID(), ForeignKey("dag.dag_id", ondelete="CASCADE"), nullable=False
    )
    dag_model = relationship("DagModel", back_populates="dag_versions")
    bundle_name: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    bundle_version: Mapped[str | None] = mapped_column(StringID(), nullable=True)
    version_data: Mapped[dict | None] = mapped_column(sa.JSON(), nullable=True)
    bundle = relationship(
        "DagBundleModel",
        primaryjoin="foreign(DagVersion.bundle_name) == DagBundleModel.name",
        uselist=False,
        viewonly=True,
    )
    dag_code = relationship(
        "DagCode",
        back_populates="dag_version",
        uselist=False,
        cascade="all, delete, delete-orphan",
        cascade_backrefs=False,
    )
    serialized_dag = relationship(
        "SerializedDagModel",
        back_populates="dag_version",
        uselist=False,
        cascade="all, delete, delete-orphan",
        cascade_backrefs=False,
    )
    task_instances = relationship("TaskInstance", back_populates="dag_version")
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, nullable=False, default=timezone.utcnow)
    last_updated: Mapped[datetime] = mapped_column(
        UtcDateTime, nullable=False, default=timezone.utcnow, onupdate=timezone.utcnow
    )

    __table_args__ = (
        UniqueConstraint("dag_id", "version_number", name="dag_id_v_name_v_number_unique_constraint"),
    )

    def __repr__(self):
        """Represent the object as a string."""
        return f"<DagVersion {self.dag_id} {self.version}>"

    @property
    def bundle_url(self) -> str | None:
        """Render the bundle URL from the bundle metadata row, when there is one."""
        # When a bundle row exists, use it (render_url returns None if it has no URL template).
        # Only when there is no bundle row do we fall back to the deprecated manager lookup -- doing
        # so for an empty template would hit the deprecated path (and its warning) on every call.
        bundle = getattr(self, "bundle", None)
        if bundle is not None:
            return bundle.render_url(self.bundle_version)

        if self.bundle_name is None:
            return None
        try:
            return DagBundlesManager().view_url(self.bundle_name, self.bundle_version)
        except ValueError:
            return None

    @classmethod
    @provide_session
    def write_dag(
        cls,
        *,
        dag_id: str,
        bundle_name: str,
        bundle_version: str | None = None,
        version_data: dict | None = None,
        version_number: int = 1,
        session: Session = NEW_SESSION,
    ) -> DagVersion:
        """
        Write a new DagVersion into database.

        Checks if a version of the DAG exists and increments the version number if it does.

        :param dag_id: The DAG ID.
        :param bundle_name: The bundle name.
        :param bundle_version: The bundle version string.
        :param version_data: Optional structured data associated with this version (e.g., S3 manifest).
        :param version_number: The version number.
        :param session: The database session.
        :return: The DagVersion object.
        """
        existing_dag_version = session.scalar(
            with_row_locks(cls._latest_version_select(dag_id), of=DagVersion, session=session, nowait=True)
        )
        if existing_dag_version:
            version_number = existing_dag_version.version_number + 1

        dag_version = DagVersion(
            dag_id=dag_id,
            version_number=version_number,
            bundle_name=bundle_name,
            bundle_version=bundle_version,
            version_data=version_data,
        )
        log.debug("Writing DagVersion %s to the DB", dag_version)
        session.add(dag_version)
        log.debug("DagVersion %s written to the DB", dag_version)
        return dag_version

    @classmethod
    def _latest_version_select(
        cls,
        dag_id: str,
        bundle_version: str | None = None,
        load_dag_model: bool = False,
        load_bundle_model: bool = False,
        load_serialized_dag: bool = False,
    ) -> Select:
        """
        Get the select object to get the latest version of the DAG.

        :param dag_id: The DAG ID.
        :return: The select object.
        """
        query = select(cls).where(cls.dag_id == dag_id)
        if bundle_version is not None:
            query = query.where(cls.bundle_version == bundle_version)

        if load_dag_model:
            query = query.options(joinedload(cls.dag_model))

        if load_bundle_model:
            query = query.options(joinedload(cls.bundle))

        if load_serialized_dag:
            query = query.options(joinedload(cls.serialized_dag))

        # Order by version_number, not created_at: version_number is monotonic and unique per
        # dag_id, so it is deterministic even when two versions share a created_at timestamp.
        # write_dag relies on this select to compute the next version_number; ordering by
        # created_at could pick a non-max row under a tie and collide with the
        # (dag_id, version_number) unique constraint.
        query = query.order_by(cls.version_number.desc()).limit(1)
        return query

    @classmethod
    @provide_session
    def get_latest_version(
        cls,
        dag_id: str,
        *,
        bundle_version: str | None = None,
        load_dag_model: bool = False,
        load_bundle_model: bool = False,
        load_serialized_dag: bool = False,
        session: Session = NEW_SESSION,
    ) -> DagVersion | None:
        """
        Get the latest version of the DAG.

        :param dag_id: The DAG ID.
        :param session: The database session.
        :param load_dag_model: Whether to load the DAG model.
        :param load_bundle_model: Whether to load the DagBundle model.
        :param load_serialized_dag: Whether to eagerly load the serialized DAG.
        :return: The latest version of the DAG or None if not found.
        """
        return session.scalar(
            cls._latest_version_select(
                dag_id,
                bundle_version=bundle_version,
                load_dag_model=load_dag_model,
                load_bundle_model=load_bundle_model,
                load_serialized_dag=load_serialized_dag,
            )
        )

    @classmethod
    @provide_session
    def get_version(
        cls,
        dag_id: str,
        version_number: int | None = None,
        *,
        load_dag_code: bool = False,
        session: Session = NEW_SESSION,
    ) -> DagVersion | None:
        """
        Get the version of the DAG.

        :param dag_id: The DAG ID.
        :param version_number: The version number to look up. When ``None``, the latest
            version is returned; any other value -- ``0`` included -- is used as a filter.
        :param load_dag_code: Whether to eagerly load the associated DagCode in the same query.
        :param session: The database session.
        :return: The version of the DAG or None if not found.
        """
        version_select_obj = select(cls).where(cls.dag_id == dag_id)
        if version_number is not None:
            version_select_obj = version_select_obj.where(cls.version_number == version_number)

        if load_dag_code:
            version_select_obj = version_select_obj.options(joinedload(cls.dag_code))

        return session.scalar(version_select_obj.order_by(cls.version_number.desc()).limit(1))

    @property
    def version(self) -> str:
        """A human-friendly representation of the version."""
        return f"{self.dag_id}-{self.version_number}"

    @classmethod
    @provide_session
    def get_diff(
        cls,
        dag_id: str,
        base_version_number: int,
        target_version_number: int,
        *,
        values_status: ValuesStatus = "unavailable",
        max_changes: int | None = None,
        session: Session = NEW_SESSION,
    ) -> dict[str, Any]:
        """
        Compare the stored state and provenance of two versions of a Dag.

        ``values_status`` carries the caller's authorization decision. See
        :func:`~airflow.serialization.dag_version_diff.build_serialized_dag_diff`
        for disclosure and truncation rules.

        :param dag_id: The Dag ID.
        :param base_version_number: The version number to compare from.
        :param target_version_number: The version number to compare to.
        :param values_status: Whether the caller has authorized disclosing values and digests.
        :param max_changes: Upper bound on output records; repeated redacted changes share a record.
            Defaults to ``DEFAULT_MAX_CHANGES``.
        :param session: The database session.
        :return: The diff result, in the shape named by its ``diff_schema_version``.
        :raises ValueError: If ``values_status``, ``max_changes``, or either version number is invalid.
        :raises DagVersionNotFound: If either version number has no row for ``dag_id``.
        """
        # Keep this local to avoid the dag_version -> dag_version_diff -> serialized_objects cycle.
        from airflow.models.serialized_dag import SerializedDagModel
        from airflow.serialization.dag_version_diff import (
            DEFAULT_MAX_CHANGES,
            build_serialized_dag_diff,
            build_unavailable_dag_diff,
            validate_max_changes,
        )

        if values_status not in _VALID_VALUES_STATUSES:
            raise ValueError(f"values_status must be one of {_VALID_VALUES_STATUSES}, not {values_status!r}")

        if max_changes is None:
            max_changes = DEFAULT_MAX_CHANGES
        # Reject a bad bound before it costs the version lookup and both payload loads.
        validate_max_changes(max_changes)
        for version_number in (base_version_number, target_version_number):
            if not isinstance(version_number, int) or isinstance(version_number, bool):
                raise ValueError("Dag version numbers must be integers")
            if not 1 <= version_number <= _MAX_VERSION_NUMBER:
                raise ValueError(
                    f"Dag version numbers must be positive integers not exceeding {_MAX_VERSION_NUMBER}"
                )

        query = (
            select(cls)
            .where(
                cls.dag_id == dag_id,
                cls.version_number.in_((base_version_number, target_version_number)),
            )
            .options(joinedload(cls.serialized_dag).selectinload(SerializedDagModel.deadline_alerts))
        )
        versions = {version.version_number: version for version in session.scalars(query).all()}
        missing_version = next(
            (
                version_number
                for version_number in (base_version_number, target_version_number)
                if version_number not in versions
            ),
            None,
        )
        if missing_version is not None:
            raise DagVersionNotFound(
                f"The DagVersion with dag_id: `{dag_id}` and version_number: `{missing_version}` was not found"
            )

        base_version = versions[base_version_number]
        target_version = versions[target_version_number]
        base_data, base_unavailable_reason = _get_serialized_diff_data(base_version.serialized_dag)
        target_data, target_unavailable_reason = _get_serialized_diff_data(target_version.serialized_dag)
        if unavailable_reason := base_unavailable_reason or target_unavailable_reason:
            return build_unavailable_dag_diff(
                base_data=base_data, target_data=target_data, reason=unavailable_reason
            )
        return build_serialized_dag_diff(
            base_data=base_data,
            target_data=target_data,
            base_provenance=_get_provenance(base_version),
            target_provenance=_get_provenance(target_version),
            include_values=values_status == "available",
            max_changes=max_changes,
        )


def _get_serialized_diff_data(
    serialized_dag: SerializedDagModel | None,
) -> tuple[dict[str, Any] | None, str | None]:
    if serialized_dag is None:
        return None, None
    try:
        # Reading the property decodes the compressed column, so it decodes here too.
        data = serialized_dag.data
        if isinstance(data, str):
            data = json.loads(data)
    except (ValueError, zlib.error, RecursionError):
        return None, "serialized_dag_decode_failed"
    if not isinstance(data, dict) or not isinstance(dag_data := data.get("dag"), dict):
        return data, None
    deadlines = dag_data.get("deadline")
    if not isinstance(deadlines, list) or not any(isinstance(deadline, str) for deadline in deadlines):
        return data, None

    alerts = {alert.id: alert for alert in serialized_dag.deadline_alerts}
    definitions = []
    for deadline in deadlines:
        if not isinstance(deadline, str):
            definitions.append(deadline)
            continue
        alert_id = _parse_alert_id(deadline)
        if alert_id is None or (alert := alerts.get(alert_id)) is None:
            return data, "deadline_alert_missing"
        definitions.append(
            # description is left out because no writer populates it, so it is always null.
            {
                "name": alert.name,
                "reference": alert.reference,
                "interval": alert.interval,
                "callback": alert.callback_def,
            }
        )
    # Stored UUIDs differ between versions even when the alert definitions are identical.
    return {**data, "dag": {**dag_data, "deadline": definitions}}, None


def _parse_alert_id(deadline: str) -> UUID | None:
    """Read a stored deadline reference as a UUID, ignoring how the writer spelled it."""
    try:
        return UUID(deadline)
    except ValueError:
        return None


def _get_provenance(version: DagVersion) -> dict[str, Any]:
    return {
        "bundle_name": version.bundle_name,
        "bundle_version": version.bundle_version,
        "version_data": version.version_data,
    }


def _resolve_version_data(
    dag_version: DagVersion | None, bundle_version: str | None
) -> dict[str, Any] | None:
    """Return a bundle version's ``version_data`` manifest, but only for pinned runs."""
    # Expose version_data only when the run is pinned (bundle_version set) and a DagVersion is
    # present, so the bundle initializes against the exact version the run used. Unpinned runs
    # follow the latest bundle state, and legacy rows have no DagVersion. A code-only update
    # overwrites a reused DagVersion's bundle metadata in place, so its manifest describes the
    # pinned bundle only while the two bundle versions still match.
    if (
        dag_version is not None
        and bundle_version is not None
        and dag_version.bundle_version == bundle_version
    ):
        return dag_version.version_data
    return None


def _is_bundle_removed_from_config(bundle_name: str) -> bool:
    try:
        return not DagBundlesManager.is_bundle_configured(bundle_name)
    except AirflowConfigException:
        # Executors build workloads to adopt running tasks, where an error would stop the scheduler.
        log.exception("Could not read the configured Dag bundles; assuming %r is one of them", bundle_name)
        return False


def get_run_file_location(dag_run: DagRun, dag_model: DagModel) -> tuple[str, str | None]:
    """
    Return the bundle a Dag run executes from, and the path of the Dag's file in that bundle.

    A run pinned to a bundle version executes from the bundle of the version it was created from, so
    a Dag that moved to another bundle keeps such runs on the bundle that has that version. An unpinned
    run follows the latest bundle state, which is in the Dag's current bundle. So does a pinned run whose
    bundle left the config: if that bundle was only renamed, the current one has the version too.
    """
    dag_version = dag_run.created_dag_version
    if (
        dag_run.bundle_version is None
        or dag_version is None
        or dag_version.bundle_name is None
        or dag_version.bundle_name == dag_model.bundle_name
        or _is_bundle_removed_from_config(dag_version.bundle_name)
    ):
        return dag_model.bundle_name, dag_model.relative_fileloc
    # The Dag row holds the path in the new bundle, and only the version's serialized Dag has the old one.
    relative_fileloc = dag_model.relative_fileloc
    serialized_dag = dag_version.serialized_dag
    if serialized_dag is not None and serialized_dag.data:
        relative_fileloc = serialized_dag.data["dag"].get("relative_fileloc", relative_fileloc)
    return dag_version.bundle_name, relative_fileloc


def _resolve_ti_callback_bundle_info(
    ti: TaskInstance,
) -> tuple[str, str | None, dict[str, Any] | None, str | None]:
    """Resolve bundle metadata and file path for task callbacks and emails using the run's execution bundle."""
    # The task instance's own DagVersion can name another bundle than the one its task ran from: a
    # move leaves an unpinned run's task instances on the old bundle's version until the scheduler
    # next moves them to the latest.
    bundle_name, relative_fileloc = get_run_file_location(ti.dag_run, ti.dag_model)
    # A code-only update can advance the DagVersion's bundle while the run stays pinned.
    bundle_version = ti.dag_run.bundle_version
    version_data = _resolve_version_data(ti.dag_run.created_dag_version, ti.dag_run.bundle_version)
    return bundle_name, bundle_version, version_data, relative_fileloc
