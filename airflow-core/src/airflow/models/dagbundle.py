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
from string import Formatter
from typing import TYPE_CHECKING
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy import Boolean, String, Text, select
from sqlalchemy.orm import Mapped, mapped_column, relationship

from airflow.models.base import Base, StringID
from airflow.models.team import Team, dag_bundle_team_association_table
from airflow.utils.log.logging_mixin import LoggingMixin
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.sqlalchemy import UtcDateTime, get_dialect_name

if TYPE_CHECKING:
    from collections.abc import Collection

    from sqlalchemy.orm import Session


def _template_field_names(url_template: str) -> set[str]:
    """
    Return the names a ``str.format`` call would substitute into ``url_template``.

    ``{version.foo}`` and ``{version[0]}`` both resolve to the ``version`` argument, so the
    attribute and index parts are stripped. Positional fields (``{}``, ``{0}``) are ignored.
    Raises ``ValueError`` on a malformed template, which ``render_url`` handles alongside the
    other ways a deployment-supplied template can be wrong.
    """
    return {name.split(".")[0].split("[")[0] for _, name, _, _ in Formatter().parse(url_template) if name}


class DagBundleModel(Base, LoggingMixin):
    """
    A table for storing DAG bundle metadata.

    We track the following information about each bundle, as it can be useful for
    informational purposes and for debugging:

    - active: Is the bundle currently found in configuration?
    - version: The latest version Airflow has seen for the bundle.
    - last_refreshed: When the bundle was last refreshed.
    - signed_url_template: Signed URL template for viewing the bundle
    - template_params: JSON object containing template parameters for constructing view url (e.g., {"subdir": "dags"})

    """

    __tablename__ = "dag_bundle"
    name: Mapped[str] = mapped_column(StringID(length=250), primary_key=True, nullable=False)
    active: Mapped[bool | None] = mapped_column(Boolean, default=True, nullable=True)
    version: Mapped[str | None] = mapped_column(String(200), nullable=True)
    last_refreshed: Mapped[datetime | None] = mapped_column(UtcDateTime, nullable=True)
    parse_revision: Mapped[UUID | None] = mapped_column(sa.Uuid(), nullable=True)
    inventory_hash: Mapped[str | None] = mapped_column(String(64), nullable=True)
    signed_url_template: Mapped[str | None] = mapped_column(Text, nullable=True)
    template_params: Mapped[dict | None] = mapped_column(sa.JSON(), nullable=True)
    teams = relationship("Team", secondary=dag_bundle_team_association_table, back_populates="dag_bundles")

    @property
    def team_name(self) -> str | None:
        """Name of the team owning this bundle, if any."""
        # unique index on dag_bundle_team.dag_bundle_name -> at most one team
        return self.teams[0].name if self.teams else None

    def __init__(self, *, name: str, version: str | None = None):
        super().__init__()
        self.name = name
        self.version = version

    @classmethod
    def lock_for_import_error_update(cls, names: Collection[str], *, session: Session) -> set[str]:
        """Lock bundle activity until the error write commits and return the inactive names."""
        if get_dialect_name(session) == "sqlite":
            # SQLite ignores FOR SHARE. Start a write transaction before checking activity,
            # without changing any rows or requiring BEGIN IMMEDIATE inside an existing transaction.
            session.execute(sa.update(cls).where(sa.false()).values(active=cls.active))
        rows = session.execute(
            select(cls.name, cls.active)
            .where(cls.name.in_(names))
            .order_by(cls.name)
            .with_for_update(read=True)
        )
        return {name for name, active in rows if active is False}

    def _unsign_url(self) -> str | None:
        """
        Unsign a URL token to get the original URL template.

        :param signed_url: The signed URL token
        :return: The original URL template or None if unsigning fails
        """
        try:
            from itsdangerous import BadSignature, URLSafeSerializer

            from airflow.configuration import conf

            if not self.signed_url_template:
                return None

            serializer = URLSafeSerializer(conf.get_mandatory_value("core", "fernet_key"))
            payload = serializer.loads(self.signed_url_template)
            if isinstance(payload, dict) and "url" in payload and "bundle_name" in payload:
                if payload["bundle_name"] == self.name:
                    return payload["url"]

            return None
        except (BadSignature, Exception):
            return None

    def render_url(self, version: str | None = None) -> str | None:
        """
        Render the URL template with the given version and stored template parameters.

        First unsigns the URL to get the original template, then formats it with
        the provided version and any additional parameters.

        :param version: The version to substitute in the template
        :return: The rendered URL or None if no template is available
        """
        if not self.signed_url_template:
            return None

        url_template = self._unsign_url()

        if url_template is None:
            return None

        try:
            # Nothing to interpolate before the first successful refresh, and formatting anyway
            # would put the literal string "None" in the url. Parse out the field names rather
            # than testing for a "{version" substring, which also matches an escaped
            # "{{version}}" and an unrelated param such as "{version_label}" -- both render fine
            # without a version, so suppressing them would drop a working link.
            if version is None and "version" in _template_field_names(url_template):
                return None

            params = dict(self.template_params or {})
            params["version"] = version
            return url_template.format(**params)
        except Exception as e:
            # Broad on purpose: the template is deployment-supplied and its placeholders are never
            # validated, so besides ``KeyError``/``ValueError`` a template like ``{0}`` or
            # ``{version.foo}`` raises ``IndexError``/``AttributeError``. Callers render this into a
            # response field, so a malformed template degrades to "no link" instead of erroring.
            self.log.warning("Failed to render URL template for bundle %s: %s", self.name, e)
            return None

    @staticmethod
    @provide_session
    def get_team_name(bundle_name: str, *, session: Session = NEW_SESSION) -> str | None:
        """Return the team name for a bundle, or None if not mapped to a team."""
        return session.scalar(
            select(Team.name).join(DagBundleModel.teams).where(DagBundleModel.name == bundle_name)
        )

    @staticmethod
    @provide_session
    def get_team_names(
        bundle_names: Collection[str], *, session: Session = NEW_SESSION
    ) -> dict[str, str | None]:
        """Return a mapping of bundle name to team name (None for bundles not mapped to a team)."""
        if not bundle_names:
            return {}
        rows = session.execute(
            select(DagBundleModel.name, Team.name)
            .join(DagBundleModel.teams)
            .where(DagBundleModel.name.in_(bundle_names))
        ).all()
        return {name: team_name for name, team_name in rows}
