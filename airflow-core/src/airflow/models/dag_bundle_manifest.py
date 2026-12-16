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

from datetime import datetime
from typing import TYPE_CHECKING, Any, cast

import sqlalchemy as sa
from sqlalchemy import ForeignKeyConstraint, Integer, select, tuple_, update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Mapped, mapped_column

from airflow._shared.timezones import timezone
from airflow.models.base import Base, StringID
from airflow.utils.sqlalchemy import UtcDateTime, with_row_locks

if TYPE_CHECKING:
    from collections.abc import Iterable

    from sqlalchemy.engine import CursorResult, Row
    from sqlalchemy.orm import Session


class DagBundleManifest(Base):
    """
    Manifest of one published version of a manifest-backed Dag bundle.

    Rows are immutable. Workers and the Dag processor reach them through the Execution API.
    """

    __tablename__ = "dag_bundle_manifest"

    bundle_name: Mapped[str] = mapped_column(StringID(length=250), primary_key=True)
    bundle_version: Mapped[str] = mapped_column(StringID(length=250), primary_key=True)
    manifest: Mapped[dict[str, Any]] = mapped_column(sa.JSON(), nullable=False)
    created_at: Mapped[datetime] = mapped_column(UtcDateTime, default=timezone.utcnow, nullable=False)


class DagBundleManifestRef(Base):
    """
    Release reference of a manifest-backed Dag bundle, which names its current version.

    ``revision`` makes replacing the payload a compare-and-swap. ``bundle_version`` repeats the payload's
    version so cleanup can match it without reading JSON, and the foreign key keeps the manifest it names
    from being deleted.
    """

    __tablename__ = "dag_bundle_manifest_ref"
    __table_args__ = (
        ForeignKeyConstraint(
            ["bundle_name", "bundle_version"],
            ["dag_bundle_manifest.bundle_name", "dag_bundle_manifest.bundle_version"],
            name="dag_bundle_manifest_ref_bundle_manifest_fkey",
        ),
    )

    bundle_name: Mapped[str] = mapped_column(StringID(length=250), primary_key=True)
    bundle_version: Mapped[str | None] = mapped_column(StringID(length=250), nullable=True)
    payload: Mapped[dict[str, Any]] = mapped_column(sa.JSON(), nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        UtcDateTime, default=timezone.utcnow, onupdate=timezone.utcnow, nullable=False
    )


class BundleManifestNotPublishedError(Exception):
    """A release reference names a manifest that is not stored, for example because ``db clean`` removed it."""


def get_bundle_manifests(keys: Iterable[tuple[str, str]], *, session: Session) -> dict[tuple[str, str], dict]:
    """Return the stored manifest for each ``(bundle_name, bundle_version)`` that has one."""
    unique_keys = set(keys)
    if not unique_keys:
        return {}
    rows = session.execute(
        select(
            DagBundleManifest.bundle_name, DagBundleManifest.bundle_version, DagBundleManifest.manifest
        ).where(tuple_(DagBundleManifest.bundle_name, DagBundleManifest.bundle_version).in_(unique_keys))
    )
    return {(bundle_name, bundle_version): manifest for bundle_name, bundle_version, manifest in rows}


def get_bundle_ref_version(payload: dict[str, Any]) -> str | None:
    """Return the version a release reference payload names, if it names one."""
    version = payload.get("version")
    return version if isinstance(version, str) else None


def insert_bundle_manifest(
    bundle_name: str, manifest: dict[str, Any], *, session: Session
) -> tuple[dict[str, Any], bool]:
    """
    Store ``manifest`` under its version unless that version is already stored.

    Return the stored manifest and whether this call created it.
    """
    version = manifest["version"]
    key = (bundle_name, version)
    if (existing := get_bundle_manifests([key], session=session).get(key)) is not None:
        return existing, False
    try:
        with session.begin_nested():
            session.add(DagBundleManifest(bundle_name=bundle_name, bundle_version=version, manifest=manifest))
    except IntegrityError:
        if (existing := get_bundle_manifests([key], session=session).get(key)) is None:
            raise
        return existing, False
    return manifest, True


def get_bundle_manifest_ref(bundle_name: str, *, session: Session) -> Row[tuple[dict[str, Any], int]] | None:
    """Return the ``(payload, revision)`` of a bundle's release reference, or ``None`` if it has none."""
    return session.execute(
        select(DagBundleManifestRef.payload, DagBundleManifestRef.revision).where(
            DagBundleManifestRef.bundle_name == bundle_name
        )
    ).one_or_none()


def replace_bundle_manifest_ref(
    bundle_name: str, payload: dict[str, Any], *, expected_revision: int | None, session: Session
) -> int | None:
    """
    Replace the reference if still at ``expected_revision``; return the new revision, else ``None``.

    Raise ``BundleManifestNotPublishedError`` if the manifest the payload names is not stored, as when
    a ``db clean`` deleted it first. The row is locked until the caller commits, and the foreign key of
    the reference table makes a ``db clean`` that runs meanwhile fail instead of deleting it.
    """
    new_revision = 1 if expected_revision is None else expected_revision + 1
    version = get_bundle_ref_version(payload)
    if version is not None and (
        session.scalar(
            with_row_locks(
                select(DagBundleManifest.bundle_version).where(
                    DagBundleManifest.bundle_name == bundle_name,
                    DagBundleManifest.bundle_version == version,
                ),
                session=session,
                key_share=False,
            )
        )
        is None
    ):
        raise BundleManifestNotPublishedError(
            f"Bundle {bundle_name!r} has no published version {version!r} for its release reference to name"
        )
    if expected_revision is None:
        try:
            with session.begin_nested():
                session.add(
                    DagBundleManifestRef(
                        bundle_name=bundle_name,
                        bundle_version=version,
                        payload=payload,
                        revision=new_revision,
                    )
                )
        except IntegrityError:
            return None
        return new_revision
    result = session.execute(
        update(DagBundleManifestRef)
        .where(
            DagBundleManifestRef.bundle_name == bundle_name,
            DagBundleManifestRef.revision == expected_revision,
        )
        .values(bundle_version=version, payload=payload, revision=new_revision)
        .execution_options(synchronize_session=False)
    )
    return new_revision if cast("CursorResult", result).rowcount == 1 else None
