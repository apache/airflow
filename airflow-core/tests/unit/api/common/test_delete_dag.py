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
from unittest import mock

import pytest
from sqlalchemy import event, func, select

from airflow.api.client.local_client import Client
from airflow.api.common.delete_dag import delete_dag
from airflow.exceptions import AirflowException
from airflow.listeners import hookimpl
from airflow.models import DagModel
from airflow.models.errors import ParseImportError
from airflow.models.taskinstance import TaskInstance
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.utils.db import get_sqla_model_classes
from airflow.utils.session import create_session
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.db import clear_db_import_errors

if TYPE_CHECKING:
    from airflow.serialization.definitions.dag import SerializedDAG

    from tests_common.pytest_plugin import DagMaker

pytestmark = [pytest.mark.db_test, pytest.mark.need_serialized_dag]

DAG_ID = "dag_to_delete"


@pytest.fixture
def clean_import_errors():
    clear_db_import_errors()
    yield
    clear_db_import_errors()


def test_delete_dag_does_not_read_back_deleted_row_keys(dag_maker: DagMaker[SerializedDAG], session):
    """
    delete_dag must not ask the database for the keys of the rows it deletes.

    Forcing SQLAlchemy's "fetch" synchronization strategy reads every deleted primary key
    back, which costs memory proportional to the Dag's history. Backends with RETURNING
    stream those keys back on the DELETE itself, and those without it (MySQL) run a
    second full SELECT beforehand, so both shapes are asserted against here.
    """
    from sqlalchemy import event

    import airflow.settings

    with dag_maker(DAG_ID, session=session):
        EmptyOperator(task_id="task")
    dag_maker.create_dagrun()
    session.commit()

    executed_statements: list[str] = []

    def capture(_conn, _cursor, statement, _parameters, _context, _executemany):
        executed_statements.append(" ".join(statement.split()).upper())

    event.listen(airflow.settings.engine, "before_cursor_execute", capture)
    try:
        delete_dag(DAG_ID, keep_records_in_log=False, session=session)
        session.commit()
    finally:
        event.remove(airflow.settings.engine, "before_cursor_execute", capture)

    deletes = [s for s in executed_statements if s.startswith("DELETE")]
    assert deletes, "Expected delete_dag to issue DELETE statements"
    assert [s for s in deletes if "RETURNING" in s] == [], "DELETEs must not read back deleted keys"

    after_first_delete = executed_statements[executed_statements.index(deletes[0]) :]
    assert [s for s in after_first_delete if s.startswith("SELECT")] == [], (
        "No SELECT may precede a DELETE to collect the keys it is about to remove"
    )

    assert session.scalar(select(func.count()).select_from(DagModel).where(DagModel.dag_id == DAG_ID)) == 0


def test_delete_dag_running_check_selects_current_attempts(dag_maker: DagMaker[SerializedDAG], session):
    import airflow.settings

    with dag_maker(DAG_ID, session=session):
        EmptyOperator(task_id="task")
    dag_run = dag_maker.create_dagrun()
    attempt = dag_run.get_task_instance("task", session=session)
    assert attempt is not None
    attempt.state = TaskInstanceState.RUNNING
    successor = attempt.prepare_db_for_next_try(session)
    successor.state = TaskInstanceState.RUNNING
    session.commit()

    statements = []

    def capture(_conn, _cursor, statement, _parameters, _context, _executemany):
        statements.append(" ".join(statement.split()).upper())

    event.listen(airflow.settings.engine, "before_cursor_execute", capture)
    try:
        with pytest.raises(AirflowException, match="TaskInstances still running"):
            delete_dag(DAG_ID, session=session)
    finally:
        event.remove(airflow.settings.engine, "before_cursor_execute", capture)

    running_checks = [
        statement
        for statement in statements
        if "FROM TASK_INSTANCE" in statement and "RUNNING" not in statement
    ]
    assert running_checks
    assert all("WORKING_SET" in statement for statement in running_checks)
    successor.state = TaskInstanceState.SUCCESS
    session.commit()
    delete_dag(DAG_ID, session=session)
    session.commit()
    assert (
        session.scalar(select(func.count()).select_from(TaskInstance).where(TaskInstance.dag_id == DAG_ID))
        == 0
    )


@pytest.mark.parametrize(
    "matching_column",
    [
        pytest.param("source_reference", id="by-source-reference"),
        pytest.param("filename", id="by-relative-filename"),
    ],
)
@pytest.mark.usefixtures("clean_import_errors")
def test_delete_dag_removes_import_errors_for_its_file(
    dag_maker: DagMaker[SerializedDAG], session, matching_column
):
    with dag_maker(DAG_ID, session=session):
        EmptyOperator(task_id="task")
    session.commit()
    dag_model = session.scalar(select(DagModel).where(DagModel.dag_id == DAG_ID))

    session.add_all(
        [
            ParseImportError(
                bundle_name=dag_model.bundle_name,
                stacktrace="matching",
                **{matching_column: dag_model.relative_fileloc},
            ),
            ParseImportError(
                bundle_name=dag_model.bundle_name,
                filename="unrelated.py",
                source_reference="unrelated.py",
                stacktrace="unrelated",
            ),
        ]
    )
    session.commit()

    delete_dag(DAG_ID, session=session)
    session.commit()

    assert session.scalars(select(ParseImportError.stacktrace)).all() == ["unrelated"]


def test_local_client_delete_dag_notifies_listener_after_commit(
    dag_maker: DagMaker[SerializedDAG], session, listener_manager
):
    calls = []

    class Listener:
        @hookimpl
        def on_dag_deleted(self, dag_id, bundle_name):
            with create_session(scoped=False) as listener_session:
                calls.append((dag_id, bundle_name, listener_session.get(DagModel, dag_id)))
            raise RuntimeError("listener failed")

    with dag_maker(DAG_ID, session=session):
        EmptyOperator(task_id="task")
    session.commit()
    bundle_name = session.scalar(select(DagModel.bundle_name).where(DagModel.dag_id == DAG_ID))
    session.commit()
    listener_manager(Listener())

    assert Client().delete_dag(DAG_ID).startswith("Removed")

    assert calls == [(DAG_ID, bundle_name, None)]


@mock.patch("airflow.api.common.delete_dag.get_sqla_model_classes", autospec=True)
def test_overlapping_deletes_queue_one_listener_callback(
    mock_get_classes, dag_maker: DagMaker[SerializedDAG], session
):
    with dag_maker(DAG_ID, session=session):
        EmptyOperator(task_id="task")
    session.commit()

    model_classes = get_sqla_model_classes()
    winner_callbacks: list = []
    loser_callbacks: list = []

    def finish_other_delete_first():
        mock_get_classes.side_effect = None
        mock_get_classes.return_value = model_classes
        with create_session(scoped=False) as other_session:
            delete_dag(DAG_ID, callback_sink=winner_callbacks, session=other_session)
        return model_classes

    # delete_dag gets the model classes after it has looked up the Dag.
    mock_get_classes.side_effect = finish_other_delete_first

    with create_session(scoped=False) as loser_session:
        delete_dag(DAG_ID, callback_sink=loser_callbacks, session=loser_session)

    assert len(winner_callbacks) == 1
    assert loser_callbacks == []
