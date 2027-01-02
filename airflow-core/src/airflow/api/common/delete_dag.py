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
"""Delete Dags APIs."""

from __future__ import annotations

import logging
from functools import partial
from typing import TYPE_CHECKING, cast

from sqlalchemy import Table, delete, or_, select

from airflow import models
from airflow.exceptions import AirflowException, DagNotFound
from airflow.listeners.listener import get_listener_manager
from airflow.models import DagModel, DagRun
from airflow.models.errors import ParseImportError
from airflow.models.taskinstance import TaskInstance
from airflow.utils.db import get_sqla_model_classes
from airflow.utils.session import NEW_SESSION, provide_session
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlalchemy.engine import CursorResult, Result
    from sqlalchemy.orm import Session

log = logging.getLogger(__name__)


def _notify_dag_deleted(dag_id: str, bundle_name: str) -> None:
    try:
        get_listener_manager().hook.on_dag_deleted(dag_id=dag_id, bundle_name=bundle_name)
    except Exception:
        log.exception("error calling listener for deleted Dag %s in bundle %s", dag_id, bundle_name)


@provide_session
def delete_dag(
    dag_id: str,
    keep_records_in_log: bool = True,
    *,
    callback_sink: list[Callable[[], None]] | None = None,
    session: Session = NEW_SESSION,
) -> int:
    """
    Delete a Dag by a dag_id.

    :param dag_id: the dag_id of the Dag to delete
    :param keep_records_in_log: whether keep records of the given dag_id
        in the Log table in the backend database (for reasons like auditing).
        The default value is True.
    :param callback_sink: list that receives the listener callbacks, which the caller must run after
        committing. Listeners are not notified if this is omitted.
    :param session: session used
    :return count of deleted dags
    """
    log.info("Deleting Dag: %s", dag_id)
    running_tis = session.scalar(
        select(models.TaskInstance.state)
        .where(models.TaskInstance.dag_id == dag_id)
        .where(models.TaskInstance.state == TaskInstanceState.RUNNING)
        .limit(1)
    )
    if running_tis:
        raise AirflowException("TaskInstances still running")
    dag = session.scalar(select(DagModel).where(DagModel.dag_id == dag_id).limit(1))
    if dag is None:
        raise DagNotFound(f"Dag id {dag_id} not found")

    # To ensure the TaskInstance and DagRun model is deleted before
    # each of the model DagVersion and BackFill respectively.
    models_for_deletion = [TaskInstance, DagRun] + [
        model
        for model in get_sqla_model_classes()
        if model.__name__ not in ["TaskInstance", "DagRun"] and isinstance(model.__table__, Table)
    ]

    count: int = 0
    dag_deleted = False
    for model in models_for_deletion:
        if hasattr(model, "dag_id") and (not keep_records_in_log or model.__name__ != "Log"):
            result: Result = session.execute(delete(model).where(model.dag_id == dag_id))
            cursor_result = cast("CursorResult", result)
            count += cursor_result.rowcount
            if model is DagModel:
                dag_deleted = cursor_result.rowcount > 0

    # Delete entries in Import Errors table for a deleted Dag
    # This handles the case when the dag_id is changed in the file
    session.execute(
        delete(ParseImportError).where(
            or_(
                ParseImportError.source_reference == dag.relative_fileloc,
                ParseImportError.filename == dag.relative_fileloc,
            ),
            ParseImportError.bundle_name == dag.bundle_name,
        )
    )

    # An overlapping delete may have removed the Dag after the lookup above, and it notifies instead.
    if dag_deleted and callback_sink is not None:
        callback_sink.append(partial(_notify_dag_deleted, dag_id=dag_id, bundle_name=dag.bundle_name))

    return count
