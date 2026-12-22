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

from typing import TYPE_CHECKING

from sqlalchemy import select

from airflow import settings
from airflow.callbacks.base_callback_sink import BaseCallbackSink
from airflow.configuration import conf
from airflow.models.callback import ExecutorCallback
from airflow.models.dagrun import DagRun
from airflow.models.db_callback_request import DbCallbackRequest

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

    from airflow.callbacks.callback_requests import CallbackRequest


class DatabaseCallbackSink(BaseCallbackSink):
    """Sends callbacks to database."""

    def send(self, callback: CallbackRequest, *, session: Session | None = None) -> None:
        """
        Send callback for execution.

        The request is added to ``session``, or to the thread's scoped session when none is given,
        without committing: the caller commits it with the rest of its transaction.
        """
        if session is None:
            session = settings.get_session()()
        db_callback = DbCallbackRequest(callback=callback, priority_weight=1)
        session.add(db_callback)


class ExecutorCallbackSink(BaseCallbackSink):
    """Store requests for the scheduler to route to executors."""

    def send(self, callback: CallbackRequest, *, session: Session | None = None) -> None:
        if not callback.needs_execution:
            return
        if session is None:
            session = settings.get_session()()
        row = ExecutorCallback.from_dag_processor_request(callback)
        dag_id, run_id, _ = callback.get_routing_info()
        # Capture the original run in the INSERT, even if this callback waits before being routed.
        row.dag_run_id = (
            select(DagRun.id).where(DagRun.dag_id == dag_id, DagRun.run_id == run_id).scalar_subquery()
        )
        row.has_dag_run_reference = True
        session.add(row)


def get_callback_sink() -> DatabaseCallbackSink | ExecutorCallbackSink:
    if conf.getboolean("callbacks", "route_dag_processor_callbacks"):
        return ExecutorCallbackSink()
    return DatabaseCallbackSink()
