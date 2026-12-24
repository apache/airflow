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

from typing import TYPE_CHECKING

from sqlalchemy import or_, select
from starlette.concurrency import run_in_threadpool

from airflow._shared.secrets_masker import mask_secret
from airflow.crypto import get_fernet
from airflow.secrets import BaseSecretsBackend
from airflow.utils.session import create_session, create_session_async

if TYPE_CHECKING:
    from sqlalchemy.engine import RowMapping
    from sqlalchemy.ext.asyncio import AsyncSession
    from sqlalchemy.orm import Session

    from airflow.models import Connection


# ORM reconstructors decrypt during async query materialization. Read columns so uncached key loads
# (including failed retries) can run in a worker without moving the request's session across threads.
def _build_connection(values: RowMapping) -> Connection:
    from airflow.models import Connection

    connection = Connection()
    for attribute in Connection.__mapper__.column_attrs:
        setattr(connection, attribute.key, values[attribute.columns[0].key])
    connection.on_db_load()
    return connection


def _get_variable_value(key: str, value: str, is_encrypted: bool) -> str | None:
    from airflow.models import Variable

    variable = Variable(key=key)
    variable._val = value
    variable.is_encrypted = is_encrypted
    result = variable.val
    if value:
        mask_secret(result, key)
    return result


class MetastoreBackend(BaseSecretsBackend):
    """Retrieves Connection object and Variable from airflow metastore database."""

    def get_connection(
        self, conn_id: str, team_name: str | None = None, *, session: Session | None = None
    ) -> Connection | None:
        """
        Get Airflow Connection from Metadata DB.

        :param conn_id: Connection ID
        :param team_name: Team name associated to the task trying to access the connection (if any)
        :param session: SQLAlchemy Session. When provided, the returned connection stays attached
            to it, so changes made to it are saved on commit.
        :return: Connection Object
        """
        from airflow.models import Connection

        stmt = (
            select(Connection)
            .where(
                Connection.conn_id == conn_id,
                or_(Connection.team_name == team_name, Connection.team_name.is_(None)),
            )
            .limit(1)
        )
        if session is None:
            with create_session(scoped=False) as own_session:
                conn = own_session.scalar(stmt)
                if conn:
                    own_session.expunge(conn)
                return conn

        conn = session.scalar(stmt.execution_options(populate_existing=True))
        if conn:
            conn.on_db_load()
        return conn

    async def aget_connection(
        self, conn_id: str, team_name: str | None = None, *, session: AsyncSession | None = None
    ) -> Connection | None:
        """Get an Airflow Connection from the metadata DB using native async I/O."""
        if session is None:
            async with create_session_async() as owned_session:
                return await self.aget_connection(conn_id, team_name=team_name, session=owned_session)

        from airflow.models import Connection

        row = (
            (
                await session.execute(
                    select(Connection.__table__)
                    .where(
                        Connection.conn_id == conn_id,
                        or_(Connection.team_name == team_name, Connection.team_name.is_(None)),
                    )
                    .limit(1)
                )
            )
            .mappings()
            .first()
        )
        if row is None:
            return None
        if row["password"] and row["is_encrypted"] and not get_fernet.cache_info().currsize:
            return await run_in_threadpool(_build_connection, row)
        return _build_connection(row)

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
            session.expunge(var_value)
            return var_value.val
        return None

    async def aget_variable(
        self, key: str, team_name: str | None = None, *, session: AsyncSession | None = None
    ) -> str | None:
        """Get an Airflow Variable from the metadata DB using native async I/O."""
        if session is None:
            async with create_session_async() as owned_session:
                return await self.aget_variable(key, team_name=team_name, session=owned_session)

        from airflow.models import Variable

        row = (
            await session.execute(
                select(Variable.key, Variable._val.label("val"), Variable.is_encrypted)
                .where(
                    Variable.key == key, or_(Variable.team_name == team_name, Variable.team_name.is_(None))
                )
                .limit(1)
            )
        ).first()
        if row is None:
            return None
        if row.is_encrypted and not get_fernet.cache_info().currsize:
            return await run_in_threadpool(_get_variable_value, row.key, row.val, row.is_encrypted)
        return _get_variable_value(row.key, row.val, row.is_encrypted)
