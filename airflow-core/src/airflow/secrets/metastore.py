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
"""Objects relating to sourcing connections from metastore database."""

from __future__ import annotations

import datetime
import logging
from typing import TYPE_CHECKING

from sqlalchemy import or_, select, update
from sqlalchemy.exc import SQLAlchemyError

from airflow._shared.timezones import timezone
from airflow.secrets import BaseSecretsBackend
from airflow.utils.session import create_session

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.models import Connection, Variable

log = logging.getLogger(__name__)

# ``used_at`` is only refreshed when older than this, so a hot Connection or Variable costs one write a day.
USED_AT_REFRESH_INTERVAL = datetime.timedelta(days=1)


def _touch_used_at(
    session: Session, model: type[Connection] | type[Variable], row: Connection | Variable
) -> None:
    """Stamp ``used_at`` on a Connection or Variable row that was just read; never fails the read."""
    now = timezone.utcnow()
    threshold = now - USED_AT_REFRESH_INTERVAL
    if row.used_at is not None and row.used_at >= threshold:
        return
    table = model.__table__
    try:
        # A Core savepoint: Session.begin_nested() would flush the caller's pending objects.
        connection = session.connection()
        with connection.begin_nested():
            connection.execute(
                update(table)
                .where(table.c.id == row.id, or_(table.c.used_at.is_(None), table.c.used_at < threshold))
                # Naming updated_at keeps its ``onupdate`` from firing: a read is not a modification.
                .values(used_at=now, updated_at=table.c.updated_at)
            )
    except SQLAlchemyError:
        # A MySQL deadlock rolls back the caller's whole transaction; hiding that would break its next statement.
        if not session.is_active:
            raise
        log.warning("Could not record used_at for %s id=%s", model.__name__, row.id, exc_info=True)


class MetastoreBackend(BaseSecretsBackend):
    """Retrieves Connection object and Variable from airflow metastore database."""

    def get_connection(
        self, conn_id: str, team_name: str | None = None, *, session: Session | None = None
    ) -> Connection | None:
        """
        Get Airflow Connection from Metadata DB.

        :param conn_id: Connection ID
        :param team_name: Team name associated to the task trying to access the connection (if any)
        :param session: SQLAlchemy Session
        :return: Connection Object
        """
        if session is None:
            with create_session(scoped=False) as session:
                return self.get_connection(conn_id, team_name, session=session)

        from airflow.models import Connection

        conn = session.scalar(
            select(Connection)
            .where(
                Connection.conn_id == conn_id,
                or_(Connection.team_name == team_name, Connection.team_name.is_(None)),
            )
            .limit(1)
        )
        if conn:
            _touch_used_at(session, Connection, conn)
            session.expunge(conn)
        return conn

    def get_variable(
        self, key: str, team_name: str | None = None, *, session: Session | None = None
    ) -> str | None:
        """
        Get Airflow Variable from Metadata DB.

        :param key: Variable Key
        :param team_name: Team name associated to the task trying to access the variable (if any)
        :param session: SQLAlchemy Session
        :return: Variable Value
        """
        if session is None:
            with create_session(scoped=False) as session:
                return self.get_variable(key, team_name, session=session)

        from airflow.models import Variable

        var_value = session.scalar(
            select(Variable)
            .where(Variable.key == key, or_(Variable.team_name == team_name, Variable.team_name.is_(None)))
            .limit(1)
        )
        if var_value:
            _touch_used_at(session, Variable, var_value)
            session.expunge(var_value)
            return var_value.val
        return None
