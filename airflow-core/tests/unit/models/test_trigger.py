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

import datetime
import json
import time
from collections.abc import AsyncIterator
from concurrent.futures import ThreadPoolExecutor
from queue import Queue
from threading import Barrier
from typing import TYPE_CHECKING, Any
from unittest.mock import patch

import pendulum
import pytest
import pytz
import sqlalchemy as sa
import time_machine
from cryptography.fernet import Fernet
from sqlalchemy import delete, event, func, insert, select, text, update
from sqlalchemy.dialects import mysql, postgresql
from sqlalchemy.exc import OperationalError

from airflow._shared.timezones import timezone
from airflow.api.common.mark_tasks import set_state
from airflow.jobs.job import Job
from airflow.jobs.triggerer_job_runner import TriggererJobRunner
from airflow.models import TaskInstance, Trigger
from airflow.models.asset import AssetEvent, AssetModel, AssetWatcherModel
from airflow.models.callback import Callback, TriggererCallback
from airflow.models.dag_version import DagVersion
from airflow.models.dagrun import DagRun, lock_dag_runs
from airflow.models.db_callback_request import DbCallbackRequest
from airflow.models.taskinstance import clear_task_instances
from airflow.models.trigger import RecordedFailure, TriggerStatus, handle_event_submit
from airflow.models.xcom import XComModel, XComModelV2
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.definitions.callback import AsyncCallback
from airflow.serialization.encoders import encode_trigger
from airflow.serialization.serialized_objects import BaseSerialization
from airflow.triggers.base import (
    AssetTriggerEvent,
    BaseEventTrigger,
    BaseTrigger,
    TaskFailedEvent,
    TaskSkippedEvent,
    TaskSuccessEvent,
    TriggerEvent,
)
from airflow.triggers.callback import PAYLOAD_BODY_KEY, PAYLOAD_STATUS_KEY
from airflow.utils.session import create_session
from airflow.utils.sqlalchemy import get_dialect_name, with_row_locks
from airflow.utils.state import CallbackState, State, TaskInstanceState

from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects
from tests_common.test_utils.config import conf_vars
from unit.listeners import asset_listener

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

pytestmark = pytest.mark.db_test


@pytest.fixture
def session():
    """Fixture that provides a SQLAlchemy session"""
    with create_session() as session:
        yield session


@pytest.fixture(autouse=True)
def clear_db(session):
    session.execute(delete(TaskInstance))
    session.execute(delete(AssetWatcherModel))
    session.execute(delete(Callback))
    session.execute(delete(Trigger))
    session.execute(delete(AssetModel))
    session.execute(delete(AssetEvent))
    session.execute(delete(Job))
    yield session
    session.execute(delete(TaskInstance))
    session.execute(delete(AssetWatcherModel))
    session.execute(delete(Callback))
    session.execute(delete(Trigger))
    session.execute(delete(AssetModel))
    session.execute(delete(AssetEvent))
    session.execute(delete(Job))
    session.commit()


def test_trigger_team_name_stored(session, testing_team):
    trigger = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, team_name=testing_team.name
    )
    session.add(trigger)
    session.flush()

    loaded = session.get(Trigger, trigger.id)
    assert loaded.team_name == "testing"


def test_fetch_trigger_ids_with_non_task_associations(session):
    # Create triggers
    asset_trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger1", kwargs={})
    callback_trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger2", kwargs={})
    other_trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger3", kwargs={})
    session.add_all([asset_trigger, callback_trigger, other_trigger])
    session.commit()

    # Create callback association
    callback = TriggererCallback(callback_def=AsyncCallback("classpath.log.error"))
    callback.trigger = callback_trigger
    session.add(callback)

    # Create asset association
    asset = AssetModel("test")
    asset.add_trigger(asset_trigger, "test_asset_watcher")
    session.add(asset)

    session.commit()
    results = Trigger.fetch_trigger_ids_with_non_task_associations()
    assert results == {asset_trigger.id, callback_trigger.id}


@pytest.mark.backend("sqlite")
def test_clean_unused_callback_lookup_uses_callback_trigger_index(session):
    with capture_orm_selects("trigger") as statements:
        Trigger._delete_unused_batch(500, session=session)
    plan = [
        row[-1]
        for statement in statements
        for row in session.execute(text(f"EXPLAIN QUERY PLAN {statement.removesuffix(' FOR UPDATE')}")).all()
    ]

    assert statements
    assert any("callback" in row and "idx_callback_trigger_id" in row for row in plan), plan


def test_fetch_assignments_maps_surviving_rows_to_their_triggerer(session):
    owned = Trigger(classpath="airflow.triggers.testing.SuccessTrigger1", kwargs={})
    owned.triggerer_id = 42
    unassigned = Trigger(classpath="airflow.triggers.testing.SuccessTrigger2", kwargs={})
    deleted = Trigger(classpath="airflow.triggers.testing.SuccessTrigger3", kwargs={})
    finished = Trigger(classpath="airflow.triggers.testing.SuccessTrigger4", kwargs={})
    finished.triggerer_id = 42
    finished.finished_at = timezone.utcnow()
    session.add_all([owned, unassigned, deleted, finished])
    session.commit()
    deleted_id = deleted.id
    session.delete(deleted)
    session.commit()

    assignments = Trigger.fetch_assignments(
        {owned.id, unassigned.id, finished.id, deleted_id, deleted_id + 1000}
    )

    assert assignments == {owned.id: 42, unassigned.id: None}
    assert Trigger.fetch_assignments(set()) == {}


def test_clean_unused(session, dag_maker):
    """
    Tests that unused triggers (those with no task instances referencing them)
    are cleaned out automatically.
    """
    # Create triggers
    trigger1 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger1", kwargs={})
    trigger2 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger2", kwargs={})
    trigger3 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger3", kwargs={})
    trigger4 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger4", kwargs={})
    trigger5 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger5", kwargs={})
    trigger6 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger6", kwargs={})
    session.add(trigger1)
    session.add(trigger2)
    session.add(trigger3)
    session.add(trigger4)
    session.add(trigger5)
    session.add(trigger6)
    session.flush()
    assert session.scalar(select(func.count()).select_from(Trigger)) == 6

    # Tie one to a fake TaskInstance that is not deferred, and one to one that is
    with dag_maker(session=session):
        EmptyOperator(task_id="fake0")
        EmptyOperator(task_id="fake1")
        EmptyOperator(task_id="fake2")

    dr = dag_maker.create_dagrun(logical_date=timezone.utcnow())
    tis = {ti.task_id: ti for ti in dr.task_instances}
    tis["fake0"].state = State.DEFERRED
    tis["fake0"].trigger_id = trigger1.id
    tis["fake1"].state = State.SUCCESS
    tis["fake1"].trigger_id = trigger2.id
    tis["fake2"].state = State.SUCCESS
    tis["fake2"].trigger_id = trigger4.id
    session.flush()

    # Create assets
    asset = AssetModel("test")
    asset.add_trigger(trigger4, "test_asset_watcher1")
    asset.add_trigger(trigger5, "test_asset_watcher2")
    session.add(asset)
    session.flush()
    assert session.scalar(select(func.count()).select_from(AssetModel)) == 1

    # Create callback with trigger
    callback = TriggererCallback(callback_def=AsyncCallback("classpath.callback"))
    callback.trigger = trigger6
    session.add(callback)
    expected_trigger_ids = {trigger1.id, trigger4.id, trigger5.id, trigger6.id}
    session.commit()

    # Run clear operation
    Trigger.clean_unused()
    session.expire_all()
    results = session.scalars(select(Trigger)).all()
    assert len(results) == 4
    assert {result.id for result in results} == expected_trigger_ids


def test_clean_unused_releases_trigger_held_by_task_instance_without_state(session, dag_maker):
    """A task instance with a NULL state is not waiting on its trigger, so the trigger must be cleaned."""
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()

    with dag_maker(session=session):
        EmptyOperator(task_id="cleared")

    dr = dag_maker.create_dagrun(logical_date=timezone.utcnow())
    (ti,) = dr.task_instances
    ti.state = None
    ti.trigger_id = trigger.id
    session.commit()

    Trigger.clean_unused()
    session.expire_all()

    assert session.scalar(select(func.count()).select_from(Trigger)) == 0
    assert session.get(TaskInstance, ti.id).trigger_id is None


@pytest.mark.parametrize("reference_type", ["task-instance", "asset-watcher", "callback"])
def test_delete_unused_batch_rechecks_new_references(session, create_task_instance, reference_type):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.commit()
    trigger_id = trigger.id

    if reference_type == "task-instance":
        task_instance = create_task_instance(
            session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
        )
        session.commit()
        add_reference = (
            update(TaskInstance).where(TaskInstance.id == task_instance.id).values(trigger_id=trigger_id)
        )
        reference_count = (
            select(func.count()).select_from(TaskInstance).where(TaskInstance.id == task_instance.id)
        )
    elif reference_type == "asset-watcher":
        asset = AssetModel("race-test")
        session.add(asset)
        session.commit()
        add_reference = insert(AssetWatcherModel).values(
            name="race-test-watcher", asset_id=asset.id, trigger_id=trigger_id
        )
        reference_count = (
            select(func.count())
            .select_from(AssetWatcherModel)
            .where(AssetWatcherModel.asset_id == asset.id, AssetWatcherModel.trigger_id == trigger_id)
        )
    else:
        callback = TriggererCallback(callback_def=AsyncCallback("classpath.callback"))
        session.add(callback)
        session.commit()
        add_reference = update(Callback).where(Callback.id == callback.id).values(trigger_id=trigger_id)
        reference_count = select(func.count()).select_from(Callback).where(Callback.id == callback.id)

    reference_added = False

    def add_reference_before_delete(connection, cursor, statement, parameters, context, executemany):
        nonlocal reference_added
        normalized_statement = " ".join(statement.lower().replace('"', "").replace("`", "").split())
        if not reference_added and "delete from trigger" in normalized_statement:
            reference_added = True
            connection.execute(add_reference)

    event.listen(session.bind, "before_cursor_execute", add_reference_before_delete)
    try:
        Trigger._delete_unused_batch(1, session=session)
        session.commit()
    finally:
        event.remove(session.bind, "before_cursor_execute", add_reference_before_delete)

    assert reference_added
    assert session.scalar(select(func.count()).select_from(Trigger).where(Trigger.id == trigger_id)) == 1
    assert session.scalar(reference_count) == 1


@conf_vars({("triggerer", "unreferenced_triggers_cleanup_batch_size"): "2"})
def test_clean_unused_deletes_one_batch_per_call(session):
    session.add_all(
        [
            Trigger(classpath=f"airflow.triggers.testing.SuccessTrigger{index}", kwargs={})
            for index in range(5)
        ]
    )
    session.commit()

    for expected_remaining in [3, 1, 0]:
        Trigger.clean_unused()
        session.expire_all()
        assert session.scalar(select(func.count()).select_from(Trigger)) == expected_remaining


@conf_vars({("triggerer", "unreferenced_triggers_cleanup_batch_size"): "2"})
@pytest.mark.parametrize(
    ("trigger_count", "expected_delete_rowcounts", "expected_remaining"),
    [
        pytest.param(0, [], 0, id="empty"),
        pytest.param(1, [1], 0, id="below-batch-size"),
        pytest.param(2, [2], 0, id="exactly-batch-size"),
        pytest.param(3, [2], 1, id="above-batch-size"),
        pytest.param(5, [2], 3, id="backlog-larger-than-batch"),
    ],
)
def test_clean_unused_deletes_at_most_one_batch(
    session, trigger_count, expected_delete_rowcounts, expected_remaining
):
    session.add_all(
        [
            Trigger(classpath=f"airflow.triggers.testing.SuccessTrigger{index}", kwargs={})
            for index in range(trigger_count)
        ]
    )
    session.commit()

    deleted_rows_per_statement = []
    commit_count = 0

    def capture_delete_rowcount(connection, cursor, statement, parameters, context, executemany):
        normalized_statement = " ".join(statement.lower().replace('"', "").replace("`", "").split())
        if "delete from trigger" in normalized_statement:
            deleted_rows_per_statement.append(cursor.rowcount)

    def count_commit(committed_session):
        nonlocal commit_count
        commit_count += 1

    event.listen(session.bind, "after_cursor_execute", capture_delete_rowcount)
    event.listen(session.__class__, "after_commit", count_commit)
    try:
        Trigger.clean_unused()
    finally:
        event.remove(session.bind, "after_cursor_execute", capture_delete_rowcount)
        event.remove(session.__class__, "after_commit", count_commit)

    assert (deleted_rows_per_statement, commit_count) == (expected_delete_rowcounts, 1)
    session.expire_all()
    assert session.scalar(select(func.count()).select_from(Trigger)) == expected_remaining


@pytest.mark.parametrize("batch_size", [0, -1])
def test_clean_unused_rejects_non_positive_batch_size_before_transaction(session, batch_size):
    commit_count = 0

    def count_commit(committed_session):
        nonlocal commit_count
        commit_count += 1

    event.listen(session.__class__, "after_commit", count_commit)
    try:
        with conf_vars({("triggerer", "unreferenced_triggers_cleanup_batch_size"): str(batch_size)}):
            with pytest.raises(
                ValueError,
                match=r"\[triggerer\] unreferenced_triggers_cleanup_batch_size must be at least 1",
            ):
                Trigger.clean_unused()
    finally:
        event.remove(session.__class__, "after_commit", count_commit)

    assert commit_count == 0


def test_clean_unused_runs_in_the_caller_transaction(session):
    session.add(Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}))
    session.commit()

    Trigger.clean_unused(session=session)
    assert session.scalar(select(func.count()).select_from(Trigger)) == 0
    session.rollback()

    assert session.scalar(select(func.count()).select_from(Trigger)) == 1


def test_clean_unused_raises_database_errors_to_the_caller_without_retrying(session):
    session.add(Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}))
    session.commit()
    # The caller's own pending write must survive the cleanup failing.
    job = Job()
    session.add(job)
    session.flush()

    delete_attempt_count = 0

    def fail_delete(connection, cursor, statement, parameters, context, executemany):
        nonlocal delete_attempt_count
        normalized_statement = " ".join(statement.lower().replace('"', "").replace("`", "").split())
        if "delete from trigger" in normalized_statement:
            delete_attempt_count += 1
            raise OperationalError(statement, parameters, RuntimeError("injected cleanup failure"))

    event.listen(session.bind, "before_cursor_execute", fail_delete)
    try:
        with pytest.raises(OperationalError, match="injected cleanup failure"):
            Trigger.clean_unused(session=session)
    finally:
        event.remove(session.bind, "before_cursor_execute", fail_delete)

    assert delete_attempt_count == 1
    assert job in session


@patch.object(TriggererCallback, "handle_event")
def test_submit_event(mock_callback_handle_event, session, create_task_instance):
    """
    Tests that events submitted to a trigger re-wake their dependent
    task instances and notify associated assets and callbacks.
    """
    # Make a trigger
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    # Make a TaskInstance that's deferred and waiting on it
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.trigger_id = trigger.id
    task_instance.next_kwargs = {"cheesecake": True}
    # Create assets
    asset = AssetModel("test")
    asset.add_trigger(trigger, "test_asset_watcher")
    session.add(asset)

    # Create a callback with the same trigger
    callback = TriggererCallback(
        callback_def=AsyncCallback("classpath.callback"),
    )
    callback.trigger = trigger
    session.add(callback)
    session.commit()

    # Check that the asset has 0 event prior to sending an event to the trigger
    assert (
        session.scalar(select(func.count()).select_from(AssetEvent).where(AssetEvent.asset_id == asset.id))
        == 0
    )

    # Create event
    payload = "payload"
    event = TriggerEvent(payload)
    # Call submit_event
    Trigger.submit_event(trigger.id, event, session=session)
    # commit changes made by submit event and expire all cache to read from db.
    session.flush()
    # Check that the task instance is now scheduled
    session.refresh(task_instance)
    assert task_instance.state == State.SCHEDULED
    assert task_instance.next_kwargs == {"event": payload, "cheesecake": True}
    # Check that the asset has received an event
    assert (
        session.scalar(select(func.count()).select_from(AssetEvent).where(AssetEvent.asset_id == asset.id))
        == 1
    )
    asset_event = session.scalar(select(AssetEvent).where(AssetEvent.asset_id == asset.id))
    assert asset_event.extra == {"from_trigger": True, "payload": payload}

    # Check that the callback's handle_event was called
    mock_callback_handle_event.assert_called_once_with(event, session)


def test_submit_event_terminal_callback_event_detaches_trigger(session):
    """A terminal callback event detaches the trigger when the callback is loaded on its own."""
    callback = TriggererCallback(AsyncCallback("classpath.callback"))
    callback.queue(session=session)
    session.add(callback)
    session.commit()
    trigger_id = callback.trigger.id
    callback_id = callback.id
    session.expunge_all()

    Trigger.submit_event(
        trigger_id,
        TriggerEvent({PAYLOAD_STATUS_KEY: CallbackState.SUCCESS, PAYLOAD_BODY_KEY: "done"}),
        session=session,
    )
    session.commit()

    callback = session.get(Callback, callback_id)
    assert callback.state == CallbackState.SUCCESS
    assert callback.trigger_id is None
    assert callback.output == "done"


def test_submit_asset_event_to_shared_task_and_asset_watcher(session, create_task_instance):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    task_instance = create_task_instance(
        session=session, logical_date=timezone.datetime(2026, 10, 16), state=State.DEFERRED
    )
    task_instance.trigger_id = trigger.id
    task_instance.next_kwargs = {"resume_arg": "kept"}
    asset = AssetModel("shared-trigger-asset")
    asset.add_trigger(trigger, "shared-trigger-watcher")
    session.add(asset)
    session.commit()
    payload = {"partition_key": "payload-only", "changed": True}

    Trigger.submit_event(trigger.id, AssetTriggerEvent(payload, partition_key="2026-10-16"), session=session)
    session.flush()
    session.refresh(task_instance)

    assert task_instance.state == State.SCHEDULED
    assert task_instance.next_kwargs == {"event": payload, "resume_arg": "kept"}
    asset_event = session.scalar(select(AssetEvent).where(AssetEvent.asset_id == asset.id))
    assert asset_event.partition_key == "2026-10-16"
    assert asset_event.extra == {"from_trigger": True, "payload": payload}


@pytest.mark.parametrize("change", ["mark_success", "reassign", "archive", "update_kwargs"])
def test_submit_event_rechecks_mapped_attempts(session, dag_maker, change):
    trigger = Trigger(classpath="test.original", kwargs={})
    replacement = Trigger(classpath="test.replacement", kwargs={})
    session.add_all([trigger, replacement])
    session.flush()
    with dag_maker(session=session):
        EmptyOperator.partial(task_id="wait").expand_kwargs([{}, {}])
    run = dag_maker.create_dagrun()
    target, sibling = sorted(run.task_instances, key=lambda ti: ti.map_index)
    for ti in (target, sibling):
        ti.state = State.DEFERRED
        ti.trigger_id = trigger.id
        ti.next_method = "execute_complete"
    session.commit()

    # The submitting session still holds both original attempts in its identity map.
    with create_session(scoped=False) as other:
        if change == "mark_success":
            task = dag_maker.serialized_dag.get_task("wait")
            marked = set_state(
                tasks=[(task, target.map_index)], run_id=run.run_id, commit=True, session=other
            )
            assert [ti.id for ti in marked] == [target.id]
        else:
            current = other.get(TaskInstance, target.id)
            if change == "reassign":
                current.trigger_id = replacement.id
            elif change == "archive":
                current.working_set = None
            else:
                current.next_kwargs = {"new": True}

    Trigger.submit_event(trigger.id, TriggerEvent("payload"), session=session)
    session.commit()
    with create_session(scoped=False) as reader:
        resumed = reader.get(TaskInstance, sibling.id)
        assert resumed.state == State.SCHEDULED
        assert resumed.trigger_id is None
        assert resumed.next_kwargs == {"event": "payload"}
        result = reader.get(TaskInstance, target.id)
        if change == "update_kwargs":
            assert result.state == State.SCHEDULED
            assert result.next_kwargs == {"new": True, "event": "payload"}
        else:
            assert result.state == (State.SUCCESS if change == "mark_success" else State.DEFERRED)
            assert result.trigger_id == (replacement.id if change == "reassign" else trigger.id)
            assert result.next_kwargs is None


@pytest.mark.backend("postgres")
def test_submit_event_locks_task_without_relocking_run(session, create_task_instance):
    trigger = Trigger(classpath="test.trigger", kwargs={})
    session.add(trigger)
    ti = create_task_instance(session=session, state=State.DEFERRED)
    ti.trigger_id = trigger.id
    session.commit()

    with create_session(scoped=False) as api, create_session(scoped=False) as writer:
        api.execute(text("SET LOCAL lock_timeout = '2s'"))
        writer.execute(text("SET LOCAL lock_timeout = '2s'"))

        @event.listens_for(writer, "before_flush", once=True)
        def mark_while_resuming(*args):
            # The PATCH endpoint locks the run first. Probe its second lock without
            # blocking this thread, keeping the run locked across the triggerer flush.
            lock_dag_runs(api, [(ti.dag_id, ti.run_id)])
            with pytest.raises(OperationalError) as error, api.begin_nested():
                api.execute(
                    select(TaskInstance.id).where(TaskInstance.id == ti.id).with_for_update(nowait=True)
                )
            assert error.value.orig.diag.sqlstate == "55P03"

        Trigger.submit_event(trigger.id, TriggerEvent("payload"), session=writer)
        writer.flush()
        assert writer.get(TaskInstance, ti.id).state == State.SCHEDULED


@pytest.mark.backend("postgres")
@pytest.mark.parametrize("change", ["mark_success", "clear", "rollback"])
def test_failed_event_waits_for_run_before_locking_attempt(session, create_task_instance, dag_maker, change):
    trigger = Trigger(classpath="test.trigger", kwargs={})
    session.add(trigger)
    ti = create_task_instance(session=session, state=State.DEFERRED, default_args={"retries": 1})
    ti.try_number = ti.max_tries = 1
    ti.trigger_id = trigger.id
    trigger_id = trigger.id
    session.commit()
    task = dag_maker.serialized_dag.get_task(ti.task_id)
    worker_pid = Queue()

    def deliver():
        with create_session(scoped=False) as writer:
            writer.execute(text("SET LOCAL lock_timeout = '15s'"))
            worker_pid.put(writer.scalar(text("SELECT pg_backend_pid()")))
            Trigger.submit_event(trigger_id, TaskFailedEvent(), session=writer)

    with ThreadPoolExecutor(max_workers=1) as pool:
        with create_session(scoped=False) as api:
            api.execute(text("SET LOCAL lock_timeout = '15s'"))
            lock_dag_runs(api, [(ti.dag_id, ti.run_id)])
            delivery = pool.submit(deliver)
            pid = worker_pid.get(timeout=10)
            # Start the API's task update only once the triggerer is waiting for
            # this transaction. Taking the task first would deadlock on retry insert.
            deadline = time.monotonic() + 10
            while not api.scalar(text("SELECT pg_backend_pid() = ANY(pg_blocking_pids(:pid))"), {"pid": pid}):
                if delivery.done():
                    delivery.result()
                    pytest.fail("Failure event did not wait for the locked Dag run")
                assert time.monotonic() < deadline
            if change == "clear":
                clear_task_instances([api.get(TaskInstance, ti.id)], session=api)
            else:
                set_state(tasks=[task], run_id=ti.run_id, commit=True, session=api)
                if change == "rollback":
                    api.rollback()
        delivery.result(timeout=15)

    current = session.scalars(select(TaskInstance).execution_options(populate_existing=True)).one()
    if change == "mark_success":
        assert current.id == ti.id
        assert current.state == State.SUCCESS
    elif change == "clear":
        assert current.state is None
    else:
        assert current.id != ti.id
        assert current.state == State.UP_FOR_RETRY


@pytest.mark.backend("postgres", "mysql")
def test_failed_event_rechecks_tasks_only_in_locked_runs(session, dag_maker):
    trigger = Trigger(classpath="test.trigger", kwargs={})
    other = Trigger(classpath="test.other", kwargs={})
    session.add_all([trigger, other])
    session.flush()
    with dag_maker(session=session):
        EmptyOperator.partial(task_id="wait", retries=1).expand_kwargs([{}, {}])

    attempts = []
    for day in (2, 1, 3):
        run = dag_maker.create_dagrun(run_id=f"test-{day}", logical_date=timezone.datetime(2026, 1, day))
        for ti in run.task_instances:
            ti.state = State.DEFERRED
            ti.try_number = ti.max_tries = 1
            ti.trigger_id = other.id if day == 3 else trigger.id
            attempts.append(ti)
    session.commit()
    reassigned, *eligible, late, unrelated = attempts

    with create_session(scoped=False) as writer:

        @event.listens_for(writer, "do_orm_execute", once=True)
        def change_after_discovery(state):
            runs = state.invoke_statement().freeze()
            with create_session(scoped=False) as concurrent:
                # Probe the same composite key as the API. Another failure can share the lock,
                # and a writer in an unrelated run is free.
                run = select(DagRun.id).where(DagRun.dag_id == reassigned.dag_id)
                concurrent.execute(
                    run.where(DagRun.run_id == reassigned.run_id).with_for_update(
                        read=True, key_share=True, nowait=True
                    )
                ).one()
                concurrent.execute(run.where(DagRun.run_id == late.run_id).with_for_update(nowait=True)).one()
                for ti, new_trigger in ((reassigned, other), (late, trigger)):
                    current = concurrent.get(
                        TaskInstance, ti.id, with_for_update={"of": TaskInstance, "nowait": True}
                    )
                    current.trigger_id = new_trigger.id
            return runs()

        with assert_queries_count(34, session=writer):
            Trigger.submit_event(trigger.id, TaskFailedEvent(), session=writer)

    session.expire_all()
    assert reassigned.state == late.state == unrelated.state == State.DEFERRED
    assert reassigned.trigger_id == other.id
    assert late.trigger_id == trigger.id
    assert all(ti.archived_reason == "retry" for ti in eligible)
    retries = session.scalars(select(TaskInstance).where(TaskInstance.state == State.UP_FOR_RETRY)).all()
    assert {(ti.run_id, ti.map_index) for ti in retries} == {(ti.run_id, ti.map_index) for ti in eligible}


def test_submit_event_concurrent_task_end(session, create_task_instance):
    trigger = Trigger(classpath="test.trigger", kwargs={})
    session.add(trigger)
    ti = create_task_instance(session=session, state=State.DEFERRED, on_success_callback=_noop_callback)
    ti.trigger_id = trigger.id
    ti_id, trigger_id = ti.id, trigger.id
    count_callbacks = select(func.count()).select_from(DbCallbackRequest)
    before = session.scalar(count_callbacks)
    session.commit()
    barrier = Barrier(2, timeout=30)

    def deliver(value):
        with create_session(scoped=False) as writer:

            @event.listens_for(writer, "do_orm_execute", once=True)
            def start_together(state):
                barrier.wait()

            Trigger.submit_event(trigger_id, TaskSuccessEvent(xcoms={value: value}), session=writer)

    with ThreadPoolExecutor(max_workers=2) as pool:
        list(pool.map(deliver, ["a", "b"]))

    session.refresh(ti)
    assert ti.state == State.SUCCESS
    assert session.scalar(count_callbacks) == before + 1
    values = session.scalars(select(XComModelV2.value).where(XComModelV2.task_instance_id == ti_id)).all()
    assert values in (["a"], ["b"])


@pytest.mark.parametrize("used_by", ["task", "asset_watcher", "callback", "none"])
def test_submit_event_records_the_event_time_for_every_kind(session, create_task_instance, used_by):
    t0 = timezone.datetime(2026, 10, 21, 12, 0, 0)
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    if used_by == "task":
        task_instance = create_task_instance(session=session, logical_date=t0, state=State.DEFERRED)
        task_instance.trigger_id = trigger.id
    elif used_by == "asset_watcher":
        asset = AssetModel("event_time")
        asset.add_trigger(trigger, "w")
        session.add(asset)
    elif used_by == "callback":
        callback = TriggererCallback(callback_def=AsyncCallback("classpath.callback"))
        callback.trigger = trigger
        session.add(callback)
    session.commit()

    with time_machine.travel(t0, tick=False), patch.object(TriggererCallback, "handle_event"):
        Trigger.submit_event(trigger.id, TriggerEvent("payload"), session=session)
    session.commit()

    session.expire_all()
    assert session.get(Trigger, trigger.id).last_event_at == t0


@pytest.mark.parametrize("refresh_trigger", [False, True], ids=["newly-inserted", "loaded-from-db"])
def test_submit_event_updates_the_event_time_of_a_loaded_trigger(session, refresh_trigger):
    t0 = timezone.datetime(2026, 10, 21, 12, 0, 0)
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.commit()
    if refresh_trigger:
        session.refresh(trigger)
    assert trigger.last_event_at is None

    with time_machine.travel(t0, tick=False):
        Trigger.submit_event(trigger.id, TriggerEvent("payload"), session=session)

    assert trigger.last_event_at == t0


@pytest.mark.parametrize("partition_key", [None, "2026-10-16", " region-west ", "x" * 250])
def test_submit_event_preserves_native_asset_partition(session, partition_key):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    assets = [AssetModel("partitioned-first"), AssetModel("partitioned-second")]
    for asset in assets:
        asset.add_trigger(trigger, f"partition_watcher_{asset.name}")
    session.add_all(assets)
    session.flush()
    payload = {"partition_key": "payload-only", "changed": True}

    Trigger.submit_event(trigger.id, AssetTriggerEvent(payload, partition_key=partition_key), session=session)
    session.flush()
    session.expire_all()

    asset_events = session.scalars(
        select(AssetEvent).where(AssetEvent.asset_id.in_([a.id for a in assets]))
    ).all()
    assert len(asset_events) == 2
    assert {event.asset_id for event in asset_events} == {asset.id for asset in assets}
    for asset_event in asset_events:
        assert asset_event.partition_key == partition_key
        assert asset_event.extra == {"from_trigger": True, "payload": payload}


def test_submit_event_passes_watcher_info_to_asset_listener(session, listener_manager):
    listener_manager(asset_listener)
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    other_trigger = Trigger(classpath="airflow.triggers.testing.FailureTrigger", kwargs={})
    session.add_all([trigger, other_trigger])
    session.flush()
    first, second = AssetModel("watched-first"), AssetModel("watched-second")
    first.add_trigger(trigger, "first_watcher")
    first.add_trigger(other_trigger, "unrelated_watcher")
    second.add_trigger(trigger, "second_watcher")
    session.add_all([first, second])
    session.flush()
    trigger_id = trigger.id
    session.expire_all()

    try:
        # The watcher's trigger is resolved from the session, not looked up again per asset.
        with capture_orm_selects("trigger") as trigger_selects:
            Trigger.submit_event(trigger_id, TriggerEvent("payload"), session=session)
    finally:
        emitted = list(asset_listener.emitted)
        asset_listener.clear()

    assert sorted((e.asset.name, e.source_watcher_name) for e in emitted) == [
        ("watched-first", "first_watcher"),
        ("watched-second", "second_watcher"),
    ]
    assert len(trigger_selects) == 1
    for asset_event in emitted:
        assert asset_event.source_trigger_classpath == "airflow.triggers.testing.SuccessTrigger"


@patch("airflow.models.trigger.asset_manager", autospec=True)
def test_submit_event_notifies_the_configured_asset_manager(mock_asset_manager, session):
    """A deployment's own ``[core] asset_manager_class`` must see trigger-produced events."""
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    asset = AssetModel("configured-manager-asset")
    asset.add_trigger(trigger, "configured_manager_watcher")
    session.add(asset)
    session.flush()
    trigger_id = trigger.id

    # ``asset_manager`` is the singleton ``resolve_asset_manager()`` builds from that config,
    # so patching it stands in for a deployment that configured a manager of its own.
    Trigger.submit_event(trigger_id, TriggerEvent("payload"), session=session)

    mock_asset_manager.register_asset_change.assert_called_once()
    _, kwargs = mock_asset_manager.register_asset_change.call_args
    assert kwargs["extra"] == {"from_trigger": True, "payload": "payload"}
    assert kwargs["source_asset_watcher"].name == "configured_manager_watcher"


@pytest.mark.parametrize(("asset_count", "expected_query_count"), [(1, 4), (5, 4)])
@patch("airflow.models.trigger.asset_manager.register_asset_change")
def test_submit_event_no_n_plus_one_for_assets(
    register_asset_change, session, asset_count, expected_query_count
):
    """Ensure asset notifications do not trigger per-asset lazy-load queries."""

    def read_source_watcher(*, source_asset_watcher, **kwargs):
        # What the real method reads for asset listeners.
        return source_asset_watcher.name, source_asset_watcher.trigger.classpath

    register_asset_change.side_effect = read_source_watcher
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    trigger_id = trigger.id

    for i in range(asset_count):
        asset = AssetModel(name=f"asset_{asset_count}_{i}")
        asset.add_trigger(trigger, f"watcher_{i}")
        session.add(asset)

    session.commit()
    # The triggerer submits events in a new session, with no Trigger loaded yet.
    session.expunge_all()

    # SQLite also reserves the writer once per event, regardless of asset count.
    if get_dialect_name(session) == "sqlite":
        expected_query_count += 1

    # Count at the engine, and flush inside the block: the watchers query loads the Trigger, so its
    # last_event_at UPDATE is flushed later rather than executed by submit_event itself.
    with assert_queries_count(expected_query_count):
        Trigger.submit_event(trigger_id, TriggerEvent("payload"), session=session)
        session.flush()
    assert register_asset_change.call_count == asset_count


def test_submit_event_query_budget_for_deferred_task(session, create_task_instance):
    """
    The common case - a trigger resuming a deferred task, with no assets and no callback - must
    stay at 5 statements: the deferred-TI select, its flushed UPDATE, one probe each for asset
    watchers and callback, and the trigger's ``last_event_at`` UPDATE.
    """
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.trigger_id = trigger.id
    session.commit()
    trigger_id = trigger.id
    session.expire_all()

    # SQLite also reserves the writer before the deferred-TI select.
    expected_query_count = 6 if get_dialect_name(session) == "sqlite" else 5
    with assert_queries_count(expected_query_count):
        Trigger.submit_event(trigger_id, TriggerEvent("payload"), session=session)

    session.refresh(task_instance)
    assert task_instance.state == State.SCHEDULED


def test_submit_event_trigger_already_deleted(session):
    """An event for a trigger row that is already gone must be dropped without an error."""
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    asset = AssetModel("test_submit_event_trigger_already_deleted")
    asset.add_trigger(trigger, "test_asset_watcher")
    session.add(asset)
    session.commit()
    trigger_id = trigger.id

    # Bulk delete so the database's ON DELETE CASCADE, not the ORM, removes the asset_watcher rows.
    session.execute(
        delete(Trigger).where(Trigger.id == trigger_id).execution_options(synchronize_session=False)
    )
    session.commit()
    session.expunge_all()

    Trigger.submit_event(trigger_id, TriggerEvent("payload"), session=session)

    assert session.scalar(select(func.count()).select_from(AssetEvent)) == 0


@pytest.mark.parametrize(
    "stored_next_kwargs",
    [
        # Decoding blows up: serde rejects the class name, and the BaseSerialization fallback then
        # trips over the missing legacy keys.
        pytest.param(
            {"__classname__": "not.allowed.Thing", "__version__": 1, "__data__": {}},
            id="undecodable",
        ),
        # Decodes cleanly, but not into a dict: legacy encoding of a bare datetime.
        pytest.param({"__type": "datetime", "__var": 1735689600.0}, id="not-a-dict"),
    ],
)
def test_handle_event_submit_fails_task_with_unusable_next_kwargs(
    session, create_task_instance, stored_next_kwargs
):
    """
    Tests that stored kwargs which cannot be turned into a dict fail the task instance instead of
    raising out of ``handle_event_submit``. Its callers walk every waiting task instance in one
    pass, so one unusable payload must not abort them.
    """
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.next_method = "execute_complete"
    task_instance.next_kwargs = stored_next_kwargs
    session.flush()

    handle_event_submit(TriggerEvent("payload"), task_instance=task_instance, session=session)

    session.refresh(task_instance)
    assert task_instance.state == State.SCHEDULED
    assert task_instance.next_method == "__fail__"
    assert task_instance.trigger_id is None
    assert "event" not in task_instance.next_kwargs
    assert "stored next_kwargs could not be decoded" in task_instance.next_kwargs["error"]
    # The traceback reaches the task log only through next_kwargs, and the runtime joins the list.
    assert isinstance(task_instance.next_kwargs["traceback"], list)


def test_handle_event_submit_keeps_stored_values_encoded(session, create_task_instance, monkeypatch):
    """
    Stored values are carried over as encoded, never reconstructed: only the worker resuming the
    task needs them as objects, so submitting the event must not run their constructors.
    """
    from airflow.sdk import Asset
    from airflow.sdk.serde import serialize

    stored = {"asset": serialize(Asset("resume-data")), "count": 1}

    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.next_method = "execute_complete"
    task_instance.next_kwargs = stored
    session.flush()

    constructed = []
    original_init = Asset.__init__

    def spy(self, *args, **kwargs):
        constructed.append(True)
        original_init(self, *args, **kwargs)

    monkeypatch.setattr(Asset, "__init__", spy)

    handle_event_submit(TriggerEvent("payload"), task_instance=task_instance, session=session)

    assert constructed == []
    session.refresh(task_instance)
    assert task_instance.state == State.SCHEDULED
    assert task_instance.next_method == "execute_complete"
    assert task_instance.next_kwargs == {**stored, "event": "payload"}


def test_handle_event_submit_keeps_legacy_encoding(session, create_task_instance):
    """Rows still in the legacy ``{"__type": "dict", "__var": ...}`` form get the event in that form."""
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.next_method = "execute_complete"
    task_instance.next_kwargs = BaseSerialization.serialize({"count": 1})
    session.flush()

    handle_event_submit(TriggerEvent("payload"), task_instance=task_instance, session=session)

    session.refresh(task_instance)
    assert task_instance.state == State.SCHEDULED
    assert task_instance.next_kwargs == BaseSerialization.serialize({"count": 1, "event": "payload"})


def test_handle_event_submit_fails_task_when_legacy_event_payload_cannot_be_serialized(
    session, create_task_instance
):
    """Legacy-form rows must not resume with an unsupported payload cast to its ``str()``."""
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.next_method = "execute_complete"
    task_instance.next_kwargs = BaseSerialization.serialize({"count": 1})
    session.flush()

    handle_event_submit(TriggerEvent({"data": b"abc"}), task_instance=task_instance, session=session)

    session.refresh(task_instance)
    assert task_instance.state == State.SCHEDULED
    assert task_instance.next_method == "__fail__"
    assert "event payload could not be serialized" in task_instance.next_kwargs["error"]


def test_handle_event_submit_fails_task_when_the_event_payload_cannot_be_serialized(
    session, create_task_instance
):
    """A payload serde cannot encode is reported as such, not as unreadable stored kwargs.

    Blaming the stored kwargs would point the Dag author at database state that was never the
    problem.
    """
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.next_method = "execute_complete"
    task_instance.next_kwargs = {}
    session.flush()

    # serde refuses any dict carrying its reserved keys, at any depth.
    handle_event_submit(
        TriggerEvent({"__classname__": "anything"}), task_instance=task_instance, session=session
    )

    session.refresh(task_instance)
    assert task_instance.state == State.SCHEDULED
    assert task_instance.next_method == "__fail__"
    assert "event payload could not be serialized" in task_instance.next_kwargs["error"]


@pytest.mark.parametrize(
    ("caller_triggerer_id", "expected_state", "expected_next_method"),
    [
        pytest.param(None, State.SCHEDULED, "__fail__", id="unguarded"),
        pytest.param(1, State.SCHEDULED, "__fail__", id="owning-triggerer"),
        pytest.param(2, State.DEFERRED, None, id="previous-owner"),
    ],
)
def test_submit_failure(
    session, create_task_instance, caller_triggerer_id, expected_state, expected_next_method
):
    """
    Tests that failures submitted to a trigger fail their dependent
    task instances if not using a TaskEndEvent, unless the caller no longer owns the trigger.
    """
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    trigger.triggerer_id = 1
    session.add(trigger)
    task_instance = create_task_instance(task_id="fake", logical_date=timezone.utcnow(), state=State.DEFERRED)
    task_instance.trigger_id = trigger.id
    session.commit()

    Trigger.submit_failure(trigger.id, triggerer_id=caller_triggerer_id, session=session)

    updated_task_instance = session.scalar(select(TaskInstance))
    assert updated_task_instance.state == expected_state
    assert updated_task_instance.next_method == expected_next_method


def _watcher_trigger(session, triggerer_id=1, **columns):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    trigger.triggerer_id = triggerer_id
    for name, value in columns.items():
        setattr(trigger, name, value)
    session.add(trigger)
    session.flush()
    asset = AssetModel("watched")
    asset.add_trigger(trigger, "watcher")
    session.add(asset)
    session.commit()
    return trigger


def _failure_state(session, trigger_id):
    session.expire_all()
    trigger = session.get(Trigger, trigger_id)
    return (
        trigger.consecutive_failures,
        trigger.first_failed_at,
        trigger.last_failed_at,
        trigger.last_error,
    )


@pytest.mark.parametrize(
    ("caller_triggerer_id", "recorded"),
    [
        pytest.param(None, True, id="unguarded"),
        pytest.param(1, True, id="owning-triggerer"),
        pytest.param(2, False, id="previous-owner"),
    ],
)
def test_submit_failure_records_the_failure_on_the_row(session, caller_triggerer_id, recorded):
    t0 = timezone.datetime(2026, 10, 21, 12, 0, 0)
    trigger = _watcher_trigger(session)

    with time_machine.travel(t0, tick=False):
        Trigger.submit_failure(
            trigger.id,
            triggerer_id=caller_triggerer_id,
            failure=RecordedFailure(1, "ConnectionError: expired"),
            session=session,
        )
    with time_machine.travel(t0 + datetime.timedelta(seconds=6), tick=False):
        Trigger.submit_failure(
            trigger.id,
            triggerer_id=caller_triggerer_id,
            failure=RecordedFailure(2, "ConnectionError: still"),
            session=session,
        )
    session.commit()

    expected = (
        2,
        t0,  # the start of the streak is kept
        t0 + datetime.timedelta(seconds=6),
        "ConnectionError: still",
    )
    assert _failure_state(session, trigger.id) == (expected if recorded else (None,) * 4)


def test_a_trigger_without_a_used_by_ref_stores_sql_null(session):
    # An asset watcher's trigger: it is used by the asset_watcher rows, and rows the migration did not fill
    # in are NULL too.
    session.add(Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}))
    session.commit()

    assert session.scalar(select(func.count()).select_from(Trigger).where(Trigger.used_by_ref.is_(None))) == 1


def test_submit_failure_starts_a_new_streak_at_the_first_failure(session):
    t0 = timezone.datetime(2026, 10, 21, 12, 0, 0)
    trigger = _watcher_trigger(session, first_failed_at=t0)

    with time_machine.travel(t0 + datetime.timedelta(hours=1), tick=False):
        Trigger.submit_failure(trigger.id, failure=RecordedFailure(1, "E: x"), session=session)
    session.commit()

    assert _failure_state(session, trigger.id)[1] == t0 + datetime.timedelta(hours=1)


@pytest.mark.parametrize(
    ("caller_triggerer_id", "cleared"),
    [pytest.param(1, True, id="owning-triggerer"), pytest.param(2, False, id="previous-owner")],
)
def test_clear_recorded_failures_keeps_the_last_error(session, caller_triggerer_id, cleared):
    t0 = timezone.datetime(2026, 10, 21, 12, 0, 0)
    failing = {
        "consecutive_failures": 3,
        "first_failed_at": t0,
        "last_failed_at": t0,
        "last_error": "E: x",
    }
    trigger = _watcher_trigger(session, **failing)

    Trigger.clear_recorded_failures({trigger.id}, triggerer_id=caller_triggerer_id, session=session)
    session.commit()

    assert _failure_state(session, trigger.id) == (
        (None, None, t0, "E: x") if cleared else (3, t0, t0, "E: x")
    )


@pytest.mark.parametrize(
    ("event_cls", "expected"),
    [
        (TaskSuccessEvent, "success"),
        (TaskFailedEvent, "failed"),
        (TaskSkippedEvent, "skipped"),
    ],
)
@patch("airflow._shared.timezones.timezone.utcnow")
def test_submit_event_task_end(mock_utcnow, session, create_task_instance, event_cls, expected):
    """
    Tests that events inheriting BaseTaskEndEvent *don't* re-wake their dependent
    but mark them in the appropriate terminal state and send xcom
    """
    now = pendulum.now("UTC")
    mock_utcnow.return_value = now

    # Make a trigger
    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    # Make a TaskInstance that's deferred and waiting on it. A deferred task has
    # already started running, so it has a start_date; set one so duration can be
    # computed. Unlike set_state, handle_failure (used by the FAILED path) does not
    # synthesize a missing start_date, matching the scheduler executor-event path.
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.trigger_id = trigger.id
    task_instance.start_date = now.subtract(seconds=10)
    session.commit()

    def get_xcoms(ti):
        return session.scalars(
            XComModel.get_many(dag_ids=[ti.dag_id], task_ids=[ti.task_id], run_id=ti.run_id)
        ).all()

    # now for the real test
    # first check initial state
    ti: TaskInstance = session.scalar(select(TaskInstance))
    assert ti.state == "deferred"
    assert get_xcoms(ti) == []

    session.flush()
    # now, for each type, submit event
    # verify that (1) task ends in right state and (2) xcom is pushed
    Trigger.submit_event(
        trigger.id,
        event_cls(xcoms={"return_value": "xcomret", "a": "b", "c": {"d": [1, 2]}}),
        session=session,
    )
    # commit changes made by submit event and expire all cache to read from db.
    session.flush()
    # Check that the task instance is now correct
    ti = session.scalar(select(TaskInstance))
    assert ti.state == expected
    assert ti.next_kwargs is None
    assert ti.end_date == now
    assert ti.duration is not None
    actual_xcoms = {x.key: x.value for x in get_xcoms(ti)}
    assert actual_xcoms == {"return_value": "xcomret", "a": "b", "c": {"d": [1, 2]}}


def _noop_callback(context):
    pass


@pytest.mark.parametrize(
    ("on_success_callback", "expect_request"),
    [(None, False), (_noop_callback, True)],
    ids=["no-success-callback", "with-success-callback"],
)
@patch("airflow.callbacks.database_callback_sink.DatabaseCallbackSink.send")
def test_submit_event_task_end_success_sends_callback_request_only_for_a_success_callback(
    mock_send, session, create_task_instance, on_success_callback, expect_request
):
    """Every callback request makes the Dag processor parse the whole Dag file, so a task with no
    success callback must not cost one."""
    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session,
        logical_date=timezone.utcnow(),
        state=State.DEFERRED,
        on_success_callback=on_success_callback,
    )
    task_instance.trigger_id = trigger.id
    session.commit()

    Trigger.submit_event(trigger.id, TaskSuccessEvent(), session=session)
    session.flush()

    assert session.scalar(select(TaskInstance)).state == TaskInstanceState.SUCCESS
    assert mock_send.called is expect_request


@patch("airflow.callbacks.database_callback_sink.DatabaseCallbackSink.send")
def test_submit_event_task_end_success_loads_the_dag_once_per_event(mock_send, session, dag_maker):
    """A trigger that ends several tasks of one Dag deserializes that Dag once, not once per task."""
    from airflow.models.dagbag import DBDagBag

    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    with dag_maker(session=session):
        EmptyOperator(task_id="first")
        EmptyOperator(task_id="second")
    dr = dag_maker.create_dagrun(logical_date=timezone.utcnow())
    for task_instance in dr.task_instances:
        task_instance.state = State.DEFERRED
        task_instance.trigger_id = trigger.id
    session.commit()

    with patch.object(DBDagBag, "_read_dag", autospec=True, side_effect=DBDagBag._read_dag) as mock_read_dag:
        Trigger.submit_event(trigger.id, TaskSuccessEvent(), session=session)
    session.flush()

    assert {ti.state for ti in session.scalars(select(TaskInstance))} == {TaskInstanceState.SUCCESS}
    assert mock_read_dag.call_count == 1
    mock_send.assert_not_called()


@patch("airflow.models.dagbag.DBDagBag.get_dag_for_run", side_effect=RuntimeError("boom"))
@patch("airflow.callbacks.database_callback_sink.DatabaseCallbackSink.send")
def test_submit_event_task_end_success_sends_callback_request_when_task_cannot_be_loaded(
    mock_send, _mock_get_dag, session, create_task_instance
):
    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session, logical_date=timezone.utcnow(), state=State.DEFERRED
    )
    task_instance.trigger_id = trigger.id
    session.commit()

    Trigger.submit_event(trigger.id, TaskSuccessEvent(), session=session)
    session.flush()

    mock_send.assert_called_once()


def test_submit_event_task_end_pushes_xcoms_in_the_caller_transaction(session, create_task_instance):
    """The caller can roll back task completion, its callback request, and its XComs together."""
    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session,
        logical_date=timezone.utcnow(),
        state=State.DEFERRED,
        on_success_callback=_noop_callback,
    )
    task_instance.trigger_id = trigger.id
    session.commit()
    ti_id = task_instance.id
    count_callback_requests = select(func.count()).select_from(DbCallbackRequest)
    callback_requests_before = session.scalar(count_callback_requests)
    xcom_ids = select(XComModelV2.id).where(XComModelV2.task_instance_id == ti_id)

    commit_count = 0

    def count_commit(committed_session):
        nonlocal commit_count
        commit_count += 1

    event.listen(session.__class__, "after_commit", count_commit)
    try:
        Trigger.submit_event(
            trigger.id, TaskSuccessEvent(xcoms={"return_value": "x", "other": "y"}), session=session
        )
    finally:
        event.remove(session.__class__, "after_commit", count_commit)
    # Written in the open transaction, so the rollback below has something to undo.
    assert session.scalar(count_callback_requests) == callback_requests_before + 1
    assert len(session.scalars(xcom_ids).all()) == 2
    session.rollback()

    assert commit_count == 0
    assert session.scalar(select(TaskInstance.state).where(TaskInstance.id == ti_id)) == State.DEFERRED
    assert session.scalars(xcom_ids).all() == []
    assert session.scalar(count_callback_requests) == callback_requests_before

    Trigger.submit_event(
        trigger.id, TaskSuccessEvent(xcoms={"return_value": "x", "other": "y"}), session=session
    )
    session.commit()
    assert session.scalar(count_callback_requests) == callback_requests_before + 1
    assert len(session.scalars(xcom_ids).all()) == 2


@patch("airflow.callbacks.database_callback_sink.DatabaseCallbackSink.send")
def test_submit_event_task_end_callback_includes_version_data(mock_send, session, create_task_instance):
    """A finished deferred task's callback carries version_data for a pinned run."""
    version_data = {"schema_version": 1, "files": {"dags/my_dag.py": "ver123"}}

    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session,
        logical_date=timezone.utcnow(),
        state=State.DEFERRED,
        on_success_callback=_noop_callback,
    )
    task_instance.trigger_id = trigger.id
    # Pin the run and attach a manifest to the TI's dag_version.
    task_instance.dag_run.bundle_version = "some_hash"
    task_instance.dag_version.bundle_version = "some_hash"
    task_instance.dag_version.version_data = version_data
    session.commit()

    Trigger.submit_event(trigger.id, TaskSuccessEvent(), session=session)
    session.flush()

    mock_send.assert_called_once()
    request = mock_send.call_args.kwargs["callback"]
    assert request.bundle_version == "some_hash"
    assert request.version_data == version_data


@patch("airflow.callbacks.database_callback_sink.DatabaseCallbackSink.send")
def test_submit_event_task_end_callback_uses_run_bundle_after_code_only_update(
    mock_send, session, create_task_instance
):
    """A code-only update advances the reused Dag version's bundle while the run stays pinned."""
    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session,
        logical_date=timezone.utcnow(),
        state=State.DEFERRED,
        on_success_callback=_noop_callback,
    )
    task_instance.trigger_id = trigger.id
    task_instance.dag_run.bundle_version = "v1-sha"
    task_instance.dag_version.bundle_version = "v2-sha"
    session.commit()

    Trigger.submit_event(trigger.id, TaskSuccessEvent(), session=session)
    session.flush()

    mock_send.assert_called_once()
    assert mock_send.call_args.kwargs["callback"].bundle_version == "v1-sha"


@patch("airflow.callbacks.database_callback_sink.DatabaseCallbackSink.send")
def test_submit_event_task_end_callback_uses_run_manifest_when_ti_on_newer_version(
    mock_send, session, create_task_instance
):
    """The callback ships the run's pinned bundle and manifest after the TI moved to a newer Dag version."""
    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session,
        logical_date=timezone.utcnow(),
        state=State.DEFERRED,
        on_success_callback=_noop_callback,
    )
    task_instance.trigger_id = trigger.id
    run_manifest = {"files": {"dags/my_dag.py": "v1-object-id"}}
    run_dag_version = task_instance.dag_run.created_dag_version
    run_dag_version.bundle_version = "v1-sha"
    run_dag_version.version_data = run_manifest
    newer_dag_version = DagVersion(
        dag_id=task_instance.dag_id,
        version_number=run_dag_version.version_number + 1,
        bundle_name=run_dag_version.bundle_name,
        bundle_version="v2-sha",
        version_data={"files": {"dags/my_dag.py": "v2-object-id"}},
    )
    session.add(newer_dag_version)
    session.flush()
    task_instance.dag_run.bundle_version = "v1-sha"
    task_instance.dag_version_id = newer_dag_version.id
    session.commit()

    Trigger.submit_event(trigger.id, TaskSuccessEvent(), session=session)
    session.flush()

    mock_send.assert_called_once()
    request = mock_send.call_args.kwargs["callback"]
    assert request.bundle_version == "v1-sha"
    assert request.version_data == run_manifest


@pytest.mark.parametrize(
    ("retries", "expected_state", "expected_callback_type", "expect_history_row"),
    [
        (1, TaskInstanceState.UP_FOR_RETRY, TaskInstanceState.UP_FOR_RETRY, True),
        (0, TaskInstanceState.FAILED, TaskInstanceState.FAILED, False),
    ],
)
@patch("airflow.callbacks.database_callback_sink.DatabaseCallbackSink.send")
def test_submit_event_task_end_failed_respects_retries(
    mock_send,
    session,
    create_task_instance,
    retries,
    expected_state,
    expected_callback_type,
    expect_history_row,
):
    """A trigger-emitted TaskFailedEvent should respect retry-eligibility: a deferred task with
    retries remaining goes UP_FOR_RETRY (on_retry_callback), not straight to FAILED.

    On the retry path, the finished try must also be archived to task_instance_history so
    prior-try log lookups keep working after the trigger ends the deferred try.
    """
    trigger = Trigger(classpath="does.not.matter", kwargs={})
    session.add(trigger)
    task_instance = create_task_instance(
        session=session,
        logical_date=timezone.utcnow(),
        state=State.DEFERRED,
        default_args={"retries": retries},
    )
    task_instance.trigger_id = trigger.id
    task_instance.try_number = 1
    task_instance.max_tries = retries
    old_ti_id = task_instance.id
    session.commit()

    Trigger.submit_event(trigger.id, TaskFailedEvent(), session=session)
    session.flush()

    ti = session.scalar(select(TaskInstance))
    assert ti.state == expected_state

    mock_send.assert_called_once()
    request = mock_send.call_args.kwargs["callback"]
    assert request.task_callback_type == expected_callback_type

    assert ti.next_method is None
    assert ti.next_kwargs is None

    tih = session.scalars(
        select(TaskInstance)
        .where(TaskInstance.working_set.is_(None))
        .where(
            TaskInstance.dag_id == ti.dag_id,
            TaskInstance.task_id == ti.task_id,
            TaskInstance.run_id == ti.run_id,
        )
        .execution_options(include_all_attempts=True)
    ).all()
    if expect_history_row:
        assert len(tih) == 1
        assert ti.id != old_ti_id
        assert tih[0].id == old_ti_id
        assert tih[0].try_number == 1
        assert tih[0].end_date is not None
        assert ti.try_number == 2
        assert ti.end_date is None
    else:
        assert tih == []
        assert ti.end_date is not None
        assert ti.id == old_ti_id
        assert ti.try_number == 1


@pytest.fixture
def create_triggerer():
    """Fixture factory which creates individual test Triggerer instances."""

    def _create_triggerer(
        session: Session,
        state: State,
        queues: set[str] | None = None,
        end_date: datetime.datetime | None = None,
        latest_heartbeat: datetime.datetime | None = None,
    ) -> Job:
        test_triggerer = Job(heartrate=10, state=state, latest_heartbeat=latest_heartbeat)
        TriggererJobRunner(test_triggerer, queues=queues)
        if end_date:
            test_triggerer.end_date = end_date
        session.add(test_triggerer)
        return test_triggerer

    return _create_triggerer


@pytest.fixture
def create_trigger(create_task_instance):
    """Fixture factory which creates individual test trigger instances."""

    def _create_test_trigger(
        session: Session,
        name: str,
        logical_date: datetime.datetime,
        triggerer_id: int | None = None,
        queue: str | None = None,
    ) -> Trigger:
        trig = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, queue=queue)
        trig.triggerer_id = triggerer_id
        session.add(trig)
        ti = create_task_instance(task_id=f"ti_{name}", logical_date=logical_date, run_id=f"{name}_run_id")
        ti.trigger_id = trig.id
        session.add(ti)
        return trig

    return _create_test_trigger


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("use_queues", [False, True])
def test_assign_unassigned(session, create_triggerer, create_trigger, use_queues: bool):
    """Tests that unassigned triggers of all appropriate states are assigned."""
    time_now = timezone.utcnow()
    queue = "custom_q_name" if use_queues else None
    queues = {queue} if isinstance(queue, str) else None
    with conf_vars({("triggerer", "queues_enabled"): str(use_queues)}):
        finished_triggerer = create_triggerer(
            session, State.SUCCESS, end_date=time_now - datetime.timedelta(hours=1), queues=queues
        )
        assert not finished_triggerer.is_alive()
        healthy_triggerer = create_triggerer(session, State.RUNNING, latest_heartbeat=time_now, queues=queues)
        assert healthy_triggerer.is_alive()
        new_triggerer = create_triggerer(session, State.RUNNING, latest_heartbeat=time_now, queues=queues)
        assert new_triggerer.is_alive()
        # This triggerer's last heartbeat is older than the check threshold, expect
        # its triggers to be taken by other healthy triggerers below
        unhealthy_triggerer = create_triggerer(
            session, State.RUNNING, latest_heartbeat=time_now - datetime.timedelta(seconds=100), queues=queues
        )
        # Triggerer is not healthy, its last heartbeat was too long ago
        assert not unhealthy_triggerer.is_alive()
        session.commit()

        trigger_on_healthy_triggerer = create_trigger(
            session=session,
            name="trigger_on_healthy_triggerer",
            logical_date=time_now,
            triggerer_id=healthy_triggerer.id,
            queue=queue,
        )

        trigger_on_unhealthy_triggerer = create_trigger(
            session=session,
            name="trigger_on_unhealthy_triggerer",
            logical_date=time_now + datetime.timedelta(hours=1),
            triggerer_id=unhealthy_triggerer.id,
            queue=queue,
        )

        trigger_on_killed_triggerer = create_trigger(
            session=session,
            name="trigger_on_killed_triggerer",
            logical_date=time_now + datetime.timedelta(hours=2),
            triggerer_id=finished_triggerer.id,
            queue=queue,
        )

        trigger_unassigned_to_triggerer = create_trigger(
            session=session,
            name="trigger_unassigned_to_triggerer",
            logical_date=time_now + datetime.timedelta(hours=3),
            triggerer_id=None,
            queue=queue,
        )

        trigger_explicit_bad_queue_unassigned_to_triggerer = create_trigger(
            session=session,
            name="trigger_explicit_bad_queue_unassigned_to_triggerer_bad_q_name",
            logical_date=time_now + datetime.timedelta(hours=4),
            triggerer_id=None,
            queue="bad_q_name",
        )

        assert trigger_unassigned_to_triggerer.triggerer_id is None
        assert trigger_explicit_bad_queue_unassigned_to_triggerer.triggerer_id is None
        session.commit()
        assert session.scalar(select(func.count()).select_from(Trigger)) == 5
        Trigger.assign_unassigned(new_triggerer.id, capacity=100, health_check_threshold=30, queues=queues)
        session.expire_all()
        # Check that trigger on killed triggerer and unassigned trigger are assigned to new triggerer
        assert (
            session.scalar(select(Trigger).where(Trigger.id == trigger_on_killed_triggerer.id)).triggerer_id
            == new_triggerer.id
        )
        assert (
            session.scalar(
                select(Trigger).where(Trigger.id == trigger_unassigned_to_triggerer.id)
            ).triggerer_id
            == new_triggerer.id
        )
        # Check that unassigned trigger with a queue value which has no consuming triggerers remains unassigned
        assert (
            session.scalar(
                select(Trigger).where(Trigger.id == trigger_explicit_bad_queue_unassigned_to_triggerer.id)
            ).triggerer_id
            is None
        )
        # Check that trigger on healthy triggerer still assigned to existing triggerer
        assert (
            session.scalar(select(Trigger).where(Trigger.id == trigger_on_healthy_triggerer.id)).triggerer_id
            == healthy_triggerer.id
        )
        # Check that trigger on unhealthy triggerer is assigned to new triggerer
        assert (
            session.scalar(
                select(Trigger).where(Trigger.id == trigger_on_unhealthy_triggerer.id)
            ).triggerer_id
            == new_triggerer.id
        )


@pytest.mark.parametrize("queue", [None, "callbacks"])
def test_assign_unassigned_callbacks_preserves_healthy_owners(session, create_triggerer, time_machine, queue):
    now = timezone.datetime(2026, 1, 1)
    time_machine.move_to(now, tick=False)
    queues = {queue} if queue else None
    healthy_owner = create_triggerer(session, State.RUNNING, latest_heartbeat=now)
    claiming_triggerer = create_triggerer(session, State.RUNNING, latest_heartbeat=now)
    stale_owner = create_triggerer(
        session, State.RUNNING, latest_heartbeat=now - datetime.timedelta(seconds=31)
    )
    finished_owner = create_triggerer(session, State.SUCCESS, latest_heartbeat=now, end_date=now)
    session.flush()

    expected_owners = {}
    for owner, priority in (
        (healthy_owner, 10),
        (claiming_triggerer, 10),
        (stale_owner, 1),
        (finished_owner, 1),
        (None, 1),
    ):
        callback = TriggererCallback(
            callback_def=AsyncCallback("asyncio.sleep", kwargs={"delay": 60}, queue=queue),
            priority_weight=priority,
        )
        callback.queue(session=session)
        callback.trigger.triggerer_id = owner.id if owner else None
        session.add(callback)
        session.flush()
        expected_owners[callback.trigger.id] = (
            healthy_owner.id if owner is healthy_owner else claiming_triggerer.id
        )
    session.commit()

    for triggerer in (claiming_triggerer, healthy_owner):
        Trigger.assign_unassigned(
            triggerer.id,
            capacity=4,
            health_check_threshold=30,
            queues=queues,
        )
        session.expire_all()
        assert dict(session.execute(select(Trigger.id, Trigger.triggerer_id)).all()) == expected_owners


@pytest.mark.need_serialized_dag
@conf_vars({("triggerer", "queues_enabled"): "True"})
def test_assign_unassigned_with_qeueus(session, create_triggerer, create_trigger) -> None:
    """Ensures trigger assignment is handled properly when the `triggerer.queues_enabled` option is set to `True`."""
    time_now = timezone.utcnow()
    single_q = "custom_q_name"
    team1_q = "team1"
    team2_q = "team2"
    # Queue name which no triggerers are set to consume from
    bad_q_name = "bad_q"
    triggerers_and_qs: list[tuple[Job, set[str] | None]] = []
    one_q_triggerer = create_triggerer(session, State.RUNNING, latest_heartbeat=time_now, queues={single_q})
    triggerers_and_qs.append((one_q_triggerer, {single_q}))
    assert one_q_triggerer.is_alive()
    multi_q_triggerer = create_triggerer(
        session, State.RUNNING, latest_heartbeat=time_now, queues={team1_q, team2_q}
    )
    triggerers_and_qs.append((multi_q_triggerer, {team1_q, team2_q}))
    assert multi_q_triggerer.is_alive()
    no_q_triggerer = create_triggerer(session, State.RUNNING, latest_heartbeat=time_now, queues=None)
    triggerers_and_qs.append((no_q_triggerer, None))
    assert no_q_triggerer.is_alive()
    session.commit()
    dates = [time_now + datetime.timedelta(hours=i) for i in range(5)]
    # This should only be assigned to one_q_triggerer.
    trigger_single_q = create_trigger(
        session=session, name="trigger_single_q", logical_date=dates[0], triggerer_id=None, queue=single_q
    )
    # This should only be assigned to multi_q_triggerer.
    trigger_team1_q = create_trigger(
        session=session, name="trigger_team1_q", logical_date=dates[1], triggerer_id=None, queue=team1_q
    )
    # This should only be assigned to multi_q_triggerer.
    trigger_team2_q = create_trigger(
        session=session, name="trigger_team2_q", logical_date=dates[2], triggerer_id=None, queue=team2_q
    )
    # This should only be assigned to the triggerer which is not consuming from any queues (e.g. no_q_triggerer).
    trigger_no_queue = create_trigger(
        session=session, name="trigger_no_queue", logical_date=dates[3], triggerer_id=None, queue=None
    )
    # This should never get assigned since no triggerers are consuming from this queue value.
    trigger_bad_q = create_trigger(
        session=session, name="trigger_bad_q", logical_date=dates[4], triggerer_id=None, queue=bad_q_name
    )

    for trig in [trigger_single_q, trigger_team1_q, trigger_team2_q, trigger_no_queue, trigger_bad_q]:
        assert trig.triggerer_id is None
    session.commit()
    assert session.scalar(select(func.count()).select_from(Trigger)) == 5
    # Call assign_unassigned against all triggerers
    for triggerer, triggerer_queues in triggerers_and_qs:
        Trigger.assign_unassigned(
            triggerer.id, capacity=100, health_check_threshold=30, queues=triggerer_queues
        )
    session.expire_all()
    # Ensure trigger_single_q (queue value: 'custom_q_name') is assigned to one_q_triggerer
    assert (
        session.scalar(select(Trigger).where(Trigger.id == trigger_single_q.id)).triggerer_id
        == one_q_triggerer.id
    ), f"Trigger with queue '{single_q}' was not assigned to triggerer consuming from that queue."
    # Ensure trigger_team1_q (queue value: 'team1') is assigned to multi_q_triggerer
    assert (
        session.scalar(select(Trigger).where(Trigger.id == trigger_team1_q.id)).triggerer_id
        == multi_q_triggerer.id
    ), f"Trigger with queue '{team1_q}' was not assigned to triggerer consuming from that queue."
    # Ensure trigger_team2_q (queue value: 'team2') is assigned to multi_q_triggerer
    assert (
        session.scalar(select(Trigger).where(Trigger.id == trigger_team2_q.id)).triggerer_id
        == multi_q_triggerer.id
    ), f"Trigger with queue '{team2_q}' was not assigned to triggerer consuming from that queue."
    # Ensure trigger_no_queue (queue value: `None`) is assigned to no_q_triggerer (queues: `None`)
    assert (
        session.scalar(select(Trigger).where(Trigger.id == trigger_no_queue.id)).triggerer_id
        == no_q_triggerer.id
    ), (
        "Trigger with no queue should only be assigned to triggerers with no `--queues` constraint, but was not."
    )
    # Check that unassigned trigger with a queue value which has no consuming triggerers remains unassigned
    assert session.scalar(select(Trigger).where(Trigger.id == trigger_bad_q.id)).triggerer_id is None, (
        f"Trigger with queue '{bad_q_name}' should not be assigned to any triggerers since no triggerers reference it."
    )


def test_queue_column_max_len_matches_ti_column_max_len() -> None:
    """Ensures that the `trigger.queue` column has the same max length as the `task_instance.queue` column."""
    expected_queue_col_max_length_from_ti = TaskInstance.queue.property.columns[0].type.length
    trigger_queue_col_max_length = Trigger.queue.property.columns[0].type.length
    assert trigger_queue_col_max_length == expected_queue_col_max_length_from_ti


@pytest.mark.need_serialized_dag
def test_get_sorted_triggers_ignores_archived_task_instance(session, create_task_instance):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()
    task_instance = create_task_instance(task_id="archived_trigger_owner")
    task_instance.trigger_id = trigger.id
    task_instance.prepare_db_for_next_try(session)
    session.commit()
    statements = []

    def capture_task_join(conn, cursor, statement, parameters, context, executemany):
        if "join task_instance" in statement.lower():
            statements.append(statement.lower())

    connection = session.connection()
    sa.event.listen(connection, "before_cursor_execute", capture_task_join)
    try:
        result = Trigger.get_sorted_triggers(
            capacity=10, alive_triggerer_ids=[], queues=None, session=session
        )
    finally:
        sa.event.remove(connection, "before_cursor_execute", capture_task_join)

    assert task_instance.trigger_id is None
    assert (trigger.id,) not in result
    assert statements
    assert all("working_set" in statement for statement in statements)


def _create_mysql8_dialect():
    # MySQLDialect.initialize() enables FOR UPDATE OF only after detecting MySQL 8 on connect; a
    # dialect that never connected silently drops the OF clause.
    dialect = mysql.dialect()
    dialect.server_version_info = (8, 0, 36)
    dialect.supports_for_update_of = True
    return dialect


@pytest.mark.parametrize(
    ("dialect", "lock_clause"),
    [
        pytest.param(postgresql.dialect(), "FOR NO KEY UPDATE OF trigger SKIP LOCKED", id="postgresql"),
        pytest.param(_create_mysql8_dialect(), "FOR UPDATE OF `trigger` SKIP LOCKED", id="mysql8"),
    ],
)
@patch("airflow.models.trigger.with_row_locks", autospec=True, side_effect=with_row_locks)
def test_get_sorted_triggers_locks_only_trigger_rows(mock_with_row_locks, session, dialect, lock_clause):
    """The claim queries join task_instance/callback but must lock only the trigger rows."""
    Trigger.get_sorted_triggers(capacity=10, alive_triggerer_ids=[], queues=None, session=session)

    assert mock_with_row_locks.call_count == 3
    compiled_queries = [
        str(with_row_locks(*lock_call.args, **lock_call.kwargs).compile(dialect=dialect))
        for lock_call in mock_with_row_locks.call_args_list
    ]

    assert any(" JOIN task_instance " in compiled for compiled in compiled_queries)
    assert any(" JOIN callback " in compiled for compiled in compiled_queries)
    for compiled in compiled_queries:
        assert compiled.rstrip().endswith(lock_clause)


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("use_queues", [False, True])
def test_get_sorted_triggers_same_priority_weight(session, create_task_instance, use_queues: bool):
    """
    Tests that triggers are sorted by the creation_date if they have the same priority.
    """
    old_logical_date = datetime.datetime(
        2023, 5, 9, 12, 16, 14, 474415, tzinfo=pytz.timezone("Africa/Abidjan")
    )
    # Whether or not trigger queues are used should have no impact on the matched trigger sort order.
    queue = "fake_trigger_q_name" if use_queues else None
    queues = {queue} if isinstance(queue, str) else None
    with conf_vars({("triggerer", "queues_enabled"): str(use_queues)}):
        trigger_old = Trigger(
            classpath="airflow.triggers.testing.SuccessTrigger",
            kwargs={},
            created_date=old_logical_date + datetime.timedelta(seconds=30),
            queue=queue,
        )
        session.add(trigger_old)
        TI_old = create_task_instance(task_id="old", logical_date=old_logical_date, run_id="old_run_id")
        TI_old.priority_weight = 1
        TI_old.trigger_id = trigger_old.id
        session.add(TI_old)

        new_logical_date = datetime.datetime(
            2023, 5, 9, 12, 17, 14, 474415, tzinfo=pytz.timezone("Africa/Abidjan")
        )
        trigger_new = Trigger(
            classpath="airflow.triggers.testing.SuccessTrigger",
            kwargs={},
            created_date=new_logical_date + datetime.timedelta(seconds=30),
            queue=queue,
        )
        session.add(trigger_new)
        TI_new = create_task_instance(
            task_id="new",
            logical_date=new_logical_date,
            run_id="new_run_id",
        )
        TI_new.priority_weight = 1
        TI_new.trigger_id = trigger_new.id
        session.add(TI_new)
        trigger_orphan = Trigger(
            classpath="airflow.triggers.testing.TriggerOrphan",
            kwargs={},
            created_date=new_logical_date,
            queue=queue,
        )
        session.add(trigger_orphan)
        trigger_asset = Trigger(
            classpath="airflow.triggers.testing.TriggerAsset",
            kwargs={},
            created_date=new_logical_date,
            queue=queue,
        )
        session.add(trigger_asset)
        trigger_callback = Trigger(
            classpath="airflow.triggers.testing.TriggerCallback",
            kwargs={},
            created_date=new_logical_date,
            queue=queue,
        )
        session.add(trigger_callback)
        session.commit()
        assert session.scalar(select(func.count()).select_from(Trigger)) == 5
        # Create assets
        asset = AssetModel("test")
        asset.add_trigger(trigger_asset, "test_asset_watcher")
        session.add(asset)
        # Create callback with trigger
        callback = TriggererCallback(callback_def=AsyncCallback("classpath.callback"))
        callback.trigger = trigger_callback
        session.add(callback)
        session.commit()

        trigger_ids_query = Trigger.get_sorted_triggers(
            capacity=100, alive_triggerer_ids=[], queues=queues, session=session
        )

        # Callback triggers should be first, followed by task triggers, then asset triggers
        assert trigger_ids_query == [
            (trigger_callback.id,),
            (trigger_old.id,),
            (trigger_new.id,),
            (trigger_asset.id,),
        ]


@pytest.mark.need_serialized_dag
@pytest.mark.parametrize("use_queues", [False, True])
def test_get_sorted_triggers_different_priority_weights(session, create_task_instance, use_queues: bool):
    """
    Tests that triggers are sorted by the priority_weight.
    """
    # Whether or not trigger queues are used should have no impact on the matched trigger sort order.
    queue = "fake_trigger_q_name" if use_queues else None
    queues = {queue} if isinstance(queue, str) else None
    with conf_vars({("triggerer", "queues_enabled"): str(use_queues)}):
        callback_triggers = [
            Trigger(classpath="airflow.triggers.testing.CallbackTrigger", kwargs={}),
            Trigger(classpath="airflow.triggers.testing.CallbackTrigger", kwargs={}),
            Trigger(classpath="airflow.triggers.testing.CallbackTrigger", kwargs={}),
        ]
        session.add_all(callback_triggers)
        session.flush()

        callbacks = [
            TriggererCallback(callback_def=AsyncCallback("classpath.low"), priority_weight=1),
            TriggererCallback(callback_def=AsyncCallback("classpath.mid"), priority_weight=5),
            TriggererCallback(callback_def=AsyncCallback("classpath.high"), priority_weight=10),
        ]
        for callback, trigger in zip(callbacks, callback_triggers):
            callback.trigger = trigger
        session.add_all(callbacks)

        old_logical_date = datetime.datetime(
            2023, 5, 9, 12, 16, 14, 474415, tzinfo=pytz.timezone("Africa/Abidjan")
        )
        trigger_old = Trigger(
            classpath="airflow.triggers.testing.SuccessTrigger",
            kwargs={},
            created_date=old_logical_date + datetime.timedelta(seconds=30),
            queue=queue,
        )
        session.add(trigger_old)
        TI_old = create_task_instance(
            task_id="old",
            logical_date=old_logical_date,
            run_id="old_run_id",
        )
        TI_old.priority_weight = 1
        TI_old.trigger_id = trigger_old.id
        session.add(TI_old)

        new_logical_date = datetime.datetime(
            2023, 5, 9, 12, 17, 14, 474415, tzinfo=pytz.timezone("Africa/Abidjan")
        )
        trigger_new = Trigger(
            classpath="airflow.triggers.testing.SuccessTrigger",
            kwargs={},
            created_date=new_logical_date + datetime.timedelta(seconds=30),
            queue=queue,
        )
        session.add(trigger_new)
        TI_new = create_task_instance(
            task_id="new",
            logical_date=new_logical_date,
            run_id="new_run_id",
        )
        TI_new.priority_weight = 2
        TI_new.trigger_id = trigger_new.id
        session.add(TI_new)

        session.commit()
        assert session.scalar(select(func.count()).select_from(Trigger)) == 5

        trigger_ids_query = Trigger.get_sorted_triggers(
            capacity=100, queues=queues, alive_triggerer_ids=[], session=session
        )

        if use_queues:
            assert trigger_ids_query == [(trigger_new.id,), (trigger_old.id,)]
            trigger_ids_query_no_queue = Trigger.get_sorted_triggers(
                capacity=100, queues=None, alive_triggerer_ids=[], session=session
            )
            # Callback triggers should not have a queue assignment
            assert trigger_ids_query_no_queue == [
                (callback_triggers[2].id,),
                (callback_triggers[1].id,),
                (callback_triggers[0].id,),
            ]
        else:
            assert trigger_ids_query == [
                (callback_triggers[2].id,),
                (callback_triggers[1].id,),
                (callback_triggers[0].id,),
                (trigger_new.id,),
                (trigger_old.id,),
            ]


@pytest.mark.need_serialized_dag
def test_get_sorted_triggers_dont_starve_for_ha(session, create_task_instance):
    """
    Tests that get_sorted_triggers respects max_trigger_to_select_per_loop to prevent
    starvation in HA setups. When capacity is large, it should limit triggers per loop
    to avoid one triggerer picking up too many triggers.
    """
    # Whether or not trigger queues are used should not fundamentally change trigger capacity logic.
    # Create 20 callback triggers with different priorities
    callback_triggers = []
    for i in range(20):
        trigger = Trigger(classpath="airflow.triggers.testing.CallbackTrigger", kwargs={})
        session.add(trigger)
        session.flush()
        callback = TriggererCallback(
            callback_def=AsyncCallback(f"classpath.callback_{i}"), priority_weight=20 - i
        )
        callback.trigger = trigger
        session.add(callback)
        callback_triggers.append(trigger)

    # Create 20 task instance triggers with different priorities
    task_triggers = []
    for i in range(20):
        logical_date = datetime.datetime(2023, 5, 9, 12, i, 0, tzinfo=pytz.timezone("UTC"))
        trigger = Trigger(
            classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, created_date=logical_date
        )
        session.add(trigger)
        session.flush()
        ti = create_task_instance(
            task_id=f"task_{i}",
            logical_date=logical_date,
            run_id=f"run_{i}",
        )
        ti.priority_weight = 20 - i
        ti.trigger_id = trigger.id
        session.add(ti)
        task_triggers.append(trigger)

    # Create 20 asset triggers
    asset_triggers = []
    for i in range(20):
        logical_date = datetime.datetime(2023, 5, 9, 13, i, 0, tzinfo=pytz.timezone("UTC"))
        trigger = Trigger(
            classpath="airflow.triggers.testing.AssetTrigger", kwargs={}, created_date=logical_date
        )
        session.add(trigger)
        session.flush()
        asset = AssetModel(f"test_asset_{i}")
        asset.add_trigger(trigger, f"test_asset_watcher_{i}")
        session.add(asset)
        asset_triggers.append(trigger)

    session.commit()
    assert session.scalar(select(func.count()).select_from(Trigger)) == 60

    # Mock max_trigger_to_select_per_loop to 5 for testing
    with patch.object(Trigger, "max_trigger_to_select_per_loop", 5):
        # Test with large capacity (100) - should respect max_trigger_to_select_per_loop (5)
        # and return only 5 triggers from each category (callback, task, asset)
        trigger_ids_query = Trigger.get_sorted_triggers(
            capacity=100, alive_triggerer_ids=[], session=session, queues=None
        )

        # Should get 5 callbacks (max_trigger_to_select_per_loop), then 5 tasks, then 5 assets
        # Total: 15 triggers instead of all 60
        assert len(trigger_ids_query) == 15

        # First 5 should be callback triggers (highest priority first)
        callback_ids = [t.id for t in callback_triggers[:5]]
        assert [row[0] for row in trigger_ids_query[:5]] == callback_ids

        # Next 5 should be task triggers (highest priority first)
        task_ids = [t.id for t in task_triggers[:5]]
        assert [row[0] for row in trigger_ids_query[5:10]] == task_ids

        # Last 5 should be asset triggers (earliest created_date first)
        asset_ids = [t.id for t in asset_triggers[:5]]
        assert [row[0] for row in trigger_ids_query[10:15]] == asset_ids

        # Test with capacity smaller than max_trigger_to_select_per_loop
        # Should respect capacity instead
        trigger_ids_query = Trigger.get_sorted_triggers(
            capacity=3, alive_triggerer_ids=[], session=session, queues=None
        )

        # Should get only 3 callback triggers (capacity limit)
        assert len(trigger_ids_query) == 3
        assert [row[0] for row in trigger_ids_query] == callback_ids[:3]


@pytest.mark.need_serialized_dag
@conf_vars({("triggerer", "queues_enabled"): "True"})
def test_get_sorted_triggers_dont_starve_for_ha_with_queues(session, create_task_instance):
    """
    Tests that get_sorted_triggers respects max_trigger_to_select_per_loop when trigger queue assignment
    is enabled. When capacity is large, it should limit triggers per loop to avoid one triggerer picking
    up too many triggers.
    """
    # Whether or not trigger queues are used should not fundamentally change trigger capacity logic.

    # Create 20 task instance triggers with different priorities
    task_triggers = []
    queue = "fake_q"
    for i in range(20):
        logical_date = datetime.datetime(2023, 5, 9, 12, i, 0, tzinfo=pytz.timezone("UTC"))
        trigger = Trigger(
            classpath="airflow.triggers.testing.SuccessTrigger",
            kwargs={},
            created_date=logical_date,
            queue=queue,
        )
        session.add(trigger)
        session.flush()
        ti = create_task_instance(task_id=f"task_{i}", logical_date=logical_date, run_id=f"run_{i}")
        ti.priority_weight = 20 - i
        ti.trigger_id = trigger.id
        session.add(ti)
        task_triggers.append(trigger)

    session.commit()
    assert session.scalar(select(func.count()).select_from(Trigger)) == 20

    # Mock max_trigger_to_select_per_loop to 5 for testing
    with patch.object(Trigger, "max_trigger_to_select_per_loop", 5):
        # Test with large capacity (100) - should respect max_trigger_to_select_per_loop (5)
        # and return only 5 task triggers
        trigger_ids_query = Trigger.get_sorted_triggers(
            capacity=100, alive_triggerer_ids=[], session=session, queues={queue}
        )

        # Should get 5 task triggers out of a total of 20
        assert len(trigger_ids_query) == 5

        # 5 task triggers should be the highest priority ones
        task_ids = [t.id for t in task_triggers[:5]]
        assert [row[0] for row in trigger_ids_query[:5]] == task_ids

        # Test with capacity smaller than max_trigger_to_select_per_loop
        # Should respect capacity instead
        trigger_ids_query = Trigger.get_sorted_triggers(
            capacity=3, alive_triggerer_ids=[], session=session, queues={queue}
        )

        # Should get only 3 task triggers (capacity limit)
        assert len(trigger_ids_query) == 3
        assert [row[0] for row in trigger_ids_query] == task_ids[:3]


class SensitiveKwargsTrigger(BaseTrigger):
    """
    A trigger that has sensitive kwargs.
    """

    def __init__(self, param1: str, param2: str):
        super().__init__()
        self.param1 = param1
        self.param2 = param2

    def serialize(self) -> tuple[str, dict[str, Any]]:
        return (
            "unit.models.test_trigger.SensitiveKwargsTrigger",
            {
                "param1": self.param1,
                "param2": self.param2,
            },
        )

    async def run(self) -> AsyncIterator[TriggerEvent]:
        yield TriggerEvent({})


@conf_vars({("core", "fernet_key"): Fernet.generate_key().decode()})
def test_serialize_sensitive_kwargs():
    """
    Tests that sensitive kwargs are encrypted.
    """
    trigger_instance = SensitiveKwargsTrigger(param1="value1", param2="value2")
    trigger_row: Trigger = Trigger.from_object(trigger_instance)

    assert trigger_row.kwargs["param1"] == "value1"
    assert trigger_row.kwargs["param2"] == "value2"
    assert isinstance(trigger_row.encrypted_kwargs, str)
    assert "value1" not in trigger_row.encrypted_kwargs
    assert "value2" not in trigger_row.encrypted_kwargs


def test_from_object_reads_queue_from_trigger():
    """A ``queue`` attribute on the trigger object is carried onto the persisted row."""
    trigger_instance = SensitiveKwargsTrigger(param1="value1", param2="value2")
    trigger_instance.queue = "custom-queue"

    trigger_row: Trigger = Trigger.from_object(trigger_instance)

    assert trigger_row.queue == "custom-queue"


def test_from_object_defaults_queue_to_none_when_not_set_on_trigger():
    trigger_instance = SensitiveKwargsTrigger(param1="value1", param2="value2")

    trigger_row: Trigger = Trigger.from_object(trigger_instance)

    assert trigger_row.queue is None


def test_kwargs_not_encrypted():
    """
    Tests that we don't decrypt kwargs if they aren't encrypted.
    We weren't able to encrypt the kwargs in all migration paths.
    """
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    # force the `encrypted_kwargs` to be unencrypted, like they would be after an offline upgrade
    trigger.encrypted_kwargs = json.dumps(
        BaseSerialization.serialize({"param1": "value1", "param2": "value2"})
    )

    assert trigger.kwargs["param1"] == "value1"
    assert trigger.kwargs["param2"] == "value2"


def test_decrypt_kwargs_roundtrips_datetime():
    """
    A datetime kwarg encoded via BaseSerialization (the asset-watcher path) must survive
    the encrypt/decrypt round-trip through serde without crashing, and the DAG-side and
    DB-side trigger hashes must match so the trigger is not needlessly recreated.

    Regression: serde lacked a legacy-compat mapping for the bare ``datetime`` timestamp,
    so ``_decrypt_kwargs`` raised and the asset-watcher trigger could not be read back.
    """
    classpath = "airflow.providers.standard.triggers.temporal.DateTimeTrigger"
    moment = datetime.datetime(2026, 1, 15, 12, 30, tzinfo=datetime.UTC)

    dag_kwargs = encode_trigger({"classpath": classpath, "kwargs": {"moment": moment}})["kwargs"]
    decrypted = Trigger._decrypt_kwargs(Trigger.encrypt_kwargs(dag_kwargs))

    assert decrypted["moment"].timestamp() == moment.timestamp()
    assert BaseEventTrigger.hash(classpath, dag_kwargs) == BaseEventTrigger.hash(classpath, decrypted)


def test_asset_trigger_unassigned_included(session):
    """Asset triggers with triggerer_id=None are returned."""
    asset = AssetModel("test_asset")
    trigger = Trigger(classpath="some.trigger", kwargs={})
    session.add(trigger)
    session.flush()  # ensure trigger.id is available
    asset.add_trigger(trigger, "test_watcher")
    session.add(asset)
    session.flush()

    alive_ids = [100, 200]
    result = Trigger.get_sorted_triggers(
        capacity=10,
        alive_triggerer_ids=alive_ids,
        queues=None,
        session=session,
    )
    ids = [row[0] for row in result]

    assert trigger.id in ids


def test_asset_trigger_dead_triggerer_included(session):
    """Asset triggers assigned to a dead triggerer are returned."""
    asset = AssetModel("test_asset")
    trigger = Trigger(classpath="some.trigger", kwargs={})
    trigger.triggerer_id = 999  # dead
    session.add(trigger)
    session.flush()
    asset.add_trigger(trigger, "test_watcher")
    session.add(asset)
    session.flush()

    alive_ids = [100, 200]
    result = Trigger.get_sorted_triggers(
        capacity=10,
        alive_triggerer_ids=alive_ids,
        queues=None,
        session=session,
    )
    ids = [row[0] for row in result]

    assert trigger.id in ids


def test_asset_trigger_alive_triggerer_excluded(session):
    """Asset triggers assigned to a living triggerer are not returned."""
    asset = AssetModel("test_asset")
    trigger = Trigger(classpath="some.trigger", kwargs={})
    trigger.triggerer_id = 100  # alive
    session.add(trigger)
    session.flush()
    asset.add_trigger(trigger, "test_watcher")
    session.add(asset)
    session.flush()

    alive_ids = [100, 200]
    result = Trigger.get_sorted_triggers(
        capacity=10,
        alive_triggerer_ids=alive_ids,
        queues=None,
        session=session,
    )
    ids = [row[0] for row in result]

    assert trigger.id not in ids


def test_asset_trigger_ordering_and_capacity(session):
    """Asset triggers are ordered by created_date (oldest first) and respect capacity."""
    now = datetime.datetime(2025, 1, 1, tzinfo=timezone.utc)
    asset = AssetModel("test_asset")
    triggers = []
    for i in range(5):
        trigger = Trigger(
            classpath="some.trigger",
            kwargs={},
            created_date=now + datetime.timedelta(hours=i),
        )
        trigger.triggerer_id = None  # all unassigned
        session.add(trigger)
        session.flush()
        asset.add_trigger(trigger, f"watcher_{i}")
        triggers.append(trigger)
    session.add(asset)
    session.flush()

    result = Trigger.get_sorted_triggers(
        capacity=3,
        alive_triggerer_ids=[],
        queues=None,
        session=session,
    )
    ids = [row[0] for row in result]

    # Only the three oldest should be returned, in order
    assert ids == [triggers[0].id, triggers[1].id, triggers[2].id]


@pytest.mark.need_serialized_dag
@conf_vars({("core", "multi_team"): "True"})
@pytest.mark.parametrize(
    ("team_name_filter", "expect_team", "expect_global"),
    [
        pytest.param("testing", True, False, id="team_scoped"),
        pytest.param(None, False, True, id="global_triggerer"),
    ],
)
def test_get_sorted_triggers_multi_team_enabled(
    session, create_task_instance, testing_team, team_name_filter, expect_team, expect_global
):
    """When multi_team=True, team_name filters to matching triggers only."""
    time_now = timezone.utcnow()
    trigger_team = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, team_name=testing_team.name
    )
    session.add(trigger_team)
    ti_team = create_task_instance(task_id="team_ti", logical_date=time_now, run_id="team_run")
    ti_team.trigger_id = trigger_team.id
    session.add(ti_team)

    trigger_global = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger_global)
    ti_global = create_task_instance(
        task_id="global_ti", logical_date=time_now + datetime.timedelta(hours=1), run_id="global_run"
    )
    ti_global.trigger_id = trigger_global.id
    session.add(ti_global)
    session.commit()

    result = Trigger.get_sorted_triggers(
        capacity=100, alive_triggerer_ids=[], queues=None, session=session, team_name=team_name_filter
    )
    ids = {row[0] for row in result}
    assert (trigger_team.id in ids) == expect_team
    assert (trigger_global.id in ids) == expect_global


@pytest.mark.need_serialized_dag
@conf_vars({("core", "multi_team"): "False"})
def test_get_sorted_triggers_multi_team_disabled(session, create_task_instance, testing_team):
    """When multi_team=False, all triggers are returned regardless of team_name."""
    time_now = timezone.utcnow()
    trigger_team = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, team_name=testing_team.name
    )
    session.add(trigger_team)
    ti_team = create_task_instance(task_id="team_ti", logical_date=time_now, run_id="team_run")
    ti_team.trigger_id = trigger_team.id
    session.add(ti_team)

    trigger_global = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger_global)
    ti_global = create_task_instance(
        task_id="global_ti", logical_date=time_now + datetime.timedelta(hours=1), run_id="global_run"
    )
    ti_global.trigger_id = trigger_global.id
    session.add(ti_global)
    session.commit()

    result = Trigger.get_sorted_triggers(capacity=100, alive_triggerer_ids=[], queues=None, session=session)
    ids = {row[0] for row in result}
    assert trigger_team.id in ids
    assert trigger_global.id in ids


@pytest.mark.need_serialized_dag
@conf_vars({("core", "multi_team"): "True"})
@pytest.mark.parametrize(
    ("team_name_filter", "expect_team", "expect_global"),
    [
        pytest.param("testing", True, False, id="team_scoped"),
        pytest.param(None, False, True, id="global_triggerer"),
    ],
)
def test_ids_for_triggerer_multi_team_enabled(
    session, create_task_instance, testing_team, team_name_filter, expect_team, expect_global
):
    """When multi_team=True, ids_for_triggerer filters by team_name."""
    time_now = timezone.utcnow()
    job = Job(heartrate=10, state=State.RUNNING, latest_heartbeat=time_now)
    session.add(job)
    session.flush()

    trigger_team = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, team_name=testing_team.name
    )
    trigger_team.triggerer_id = job.id
    session.add(trigger_team)
    ti_team = create_task_instance(task_id="team_ti", logical_date=time_now, run_id="team_run")
    ti_team.trigger_id = trigger_team.id
    session.add(ti_team)

    trigger_global = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    trigger_global.triggerer_id = job.id
    session.add(trigger_global)
    ti_global = create_task_instance(
        task_id="global_ti", logical_date=time_now + datetime.timedelta(hours=1), run_id="global_run"
    )
    ti_global.trigger_id = trigger_global.id
    session.add(ti_global)
    session.commit()

    ids = set(Trigger.ids_for_triggerer(job.id, team_name=team_name_filter))
    assert (trigger_team.id in ids) == expect_team
    assert (trigger_global.id in ids) == expect_global


@pytest.mark.need_serialized_dag
@conf_vars({("core", "multi_team"): "False"})
def test_ids_for_triggerer_multi_team_disabled(session, create_task_instance, testing_team):
    """When multi_team=False, ids_for_triggerer returns all triggers for the triggerer."""
    time_now = timezone.utcnow()
    job = Job(heartrate=10, state=State.RUNNING, latest_heartbeat=time_now)
    session.add(job)
    session.flush()

    trigger_team = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, team_name=testing_team.name
    )
    trigger_team.triggerer_id = job.id
    session.add(trigger_team)
    ti_team = create_task_instance(task_id="team_ti", logical_date=time_now, run_id="team_run")
    ti_team.trigger_id = trigger_team.id
    session.add(ti_team)

    trigger_global = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    trigger_global.triggerer_id = job.id
    session.add(trigger_global)
    ti_global = create_task_instance(
        task_id="global_ti", logical_date=time_now + datetime.timedelta(hours=1), run_id="global_run"
    )
    ti_global.trigger_id = trigger_global.id
    session.add(ti_global)
    session.commit()

    ids = Trigger.ids_for_triggerer(job.id)
    assert set(ids) == {trigger_team.id, trigger_global.id}


@pytest.mark.need_serialized_dag
@conf_vars({("core", "multi_team"): "True"})
@pytest.mark.parametrize(
    ("team_name_filter", "expect_team_assigned", "expect_global_assigned"),
    [
        pytest.param("testing", True, False, id="team_scoped"),
        pytest.param(None, False, True, id="global_triggerer"),
    ],
)
def test_assign_unassigned_multi_team(
    session,
    create_task_instance,
    testing_team,
    team_name_filter,
    expect_team_assigned,
    expect_global_assigned,
):
    """When multi_team=True, assign_unassigned only assigns triggers matching team_name."""
    time_now = timezone.utcnow()
    job = Job(heartrate=10, state=State.RUNNING, latest_heartbeat=time_now)
    session.add(job)
    session.flush()

    trigger_team = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, team_name=testing_team.name
    )
    session.add(trigger_team)
    ti_team = create_task_instance(task_id="team_ti", logical_date=time_now, run_id="team_run")
    ti_team.trigger_id = trigger_team.id
    session.add(ti_team)

    trigger_global = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger_global)
    ti_global = create_task_instance(
        task_id="global_ti", logical_date=time_now + datetime.timedelta(hours=1), run_id="global_run"
    )
    ti_global.trigger_id = trigger_global.id
    session.add(ti_global)
    session.commit()

    Trigger.assign_unassigned(job.id, capacity=100, health_check_threshold=30, team_name=team_name_filter)
    session.expire_all()

    assert (session.get(Trigger, trigger_team.id).triggerer_id == job.id) == expect_team_assigned
    assert (session.get(Trigger, trigger_global.id).triggerer_id == job.id) == expect_global_assigned


@pytest.mark.need_serialized_dag
@conf_vars({("core", "multi_team"): "True"})
def test_team_and_queue_combined(session, create_task_instance, testing_team):
    """Team and queue filters combine as AND conditions."""
    time_now = timezone.utcnow()

    trigger_team_q1 = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger",
        kwargs={},
        team_name=testing_team.name,
        queue="q1",
    )
    session.add(trigger_team_q1)
    ti1 = create_task_instance(task_id="ti1", logical_date=time_now, run_id="run1")
    ti1.trigger_id = trigger_team_q1.id
    session.add(ti1)

    trigger_team_q2 = Trigger(
        classpath="airflow.triggers.testing.SuccessTrigger",
        kwargs={},
        team_name=testing_team.name,
        queue="q2",
    )
    session.add(trigger_team_q2)
    ti2 = create_task_instance(
        task_id="ti2", logical_date=time_now + datetime.timedelta(hours=1), run_id="run2"
    )
    ti2.trigger_id = trigger_team_q2.id
    session.add(ti2)

    trigger_global_q1 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, queue="q1")
    session.add(trigger_global_q1)
    ti3 = create_task_instance(
        task_id="ti3", logical_date=time_now + datetime.timedelta(hours=2), run_id="run3"
    )
    ti3.trigger_id = trigger_global_q1.id
    session.add(ti3)
    session.commit()

    result = Trigger.get_sorted_triggers(
        capacity=100,
        alive_triggerer_ids=[],
        queues={"q1"},
        session=session,
        team_name=testing_team.name,
    )
    ids = [row[0] for row in result]
    assert ids == [trigger_team_q1.id]


@pytest.mark.parametrize(
    ("owner", "consecutive_failures", "expected"),
    [
        pytest.param(None, None, "pending", id="unassigned"),
        pytest.param(None, 3, "pending", id="unassigned-after-failures"),
        pytest.param("alive", None, "running", id="running"),
        pytest.param("alive", 0, "running", id="running-zero"),
        pytest.param("alive", 1, "failing", id="failing"),
        pytest.param("alive", 5, "failing", id="failing-again"),
        pytest.param("stale", None, "orphaned", id="stale-heartbeat"),
        pytest.param("stale", 2, "orphaned", id="stale-heartbeat-failing"),
        pytest.param("ended", None, "orphaned", id="ended"),
        pytest.param("gone", None, "orphaned", id="job-row-gone"),
        pytest.param("no-heartbeat", None, "orphaned", id="never-heartbeated"),
    ],
)
def test_status_is_the_same_in_sql_and_python(session, owner, consecutive_failures, expected):
    now = timezone.utcnow()
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    trigger.consecutive_failures = consecutive_failures
    if owner is not None:
        job = Job(job_type="TriggererJob")
        job.latest_heartbeat = (
            None
            if owner == "no-heartbeat"
            else now - datetime.timedelta(seconds=600 if owner == "stale" else 1)
        )
        if owner == "ended":
            job.end_date = now
        session.add(job)
        session.flush()
        trigger.triggerer_id = job.id + 1000 if owner == "gone" else job.id
    session.add(trigger)
    session.commit()

    sql_status = session.scalar(
        select(Trigger.status_expression())
        .select_from(Trigger)
        .outerjoin(Trigger.triggerer_job)
        .where(Trigger.id == trigger.id)
    )
    session.expire_all()

    assert sql_status == expected
    assert session.get(Trigger, trigger.id).status().value == expected


@pytest.mark.parametrize(
    ("used_by_ref", "watched", "expected"),
    [
        pytest.param({"ti_id": "0199f3a8-0000-7000-8000-000000000001"}, False, "task", id="task"),
        pytest.param(
            {"callback_id": "0199f3a8-0000-7000-8000-000000000002"}, False, "callback", id="callback"
        ),
        pytest.param(None, True, "asset_watcher", id="asset-watcher"),
        pytest.param(None, False, None, id="not-used"),
    ],
)
def test_kind_is_the_same_in_sql_and_python(session, used_by_ref, watched, expected):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={}, used_by_ref=used_by_ref)
    session.add(trigger)
    session.flush()
    if watched:
        asset = AssetModel("watched")
        asset.add_trigger(trigger, "watcher")
        session.add(asset)
    session.commit()

    sql_kind = session.scalar(select(Trigger.kind_expression()).where(Trigger.id == trigger.id))
    session.expire_all()

    assert sql_kind == expected
    kind = session.get(Trigger, trigger.id).kind
    assert (kind.value if kind else None) == expected


def _failed_watcher_trigger(session, asset_name="watched", **columns):
    trigger = _watcher_trigger(session, triggerer_id=1, **columns)
    Trigger.submit_failure(
        trigger.id,
        failure=RecordedFailure(3, "ConnectionError: expired"),
        session=session,
    )
    session.commit()
    return trigger


def test_failed_unreferenced_trigger_is_marked_finished_not_deleted(session):
    trigger = _failed_watcher_trigger(session)
    session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
    session.commit()

    Trigger.clean_unused()

    finished = session.get(Trigger, trigger.id)
    assert finished.finished_at is not None
    assert finished.triggerer_id is None
    assert finished.kind is not None
    assert finished.kind.value == "asset_watcher"
    assert finished.status().value == "finished"
    from airflow.jobs.job import Job  # noqa: F401

    sql_status = session.scalar(
        select(Trigger.status_expression()).outerjoin(Trigger.triggerer_job).where(Trigger.id == trigger.id)
    )
    assert sql_status == "finished"


def test_never_failed_trigger_is_deleted_right_away(session):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.commit()

    Trigger.clean_unused()

    assert session.get(Trigger, trigger.id) is None


def test_trigger_that_recovered_before_being_released_is_deleted_right_away(session):
    trigger = _failed_watcher_trigger(session)
    Trigger.clear_recorded_failures([trigger.id], session=session)
    session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
    session.commit()

    Trigger.clean_unused()

    assert session.get(Trigger, trigger.id) is None


def test_failed_trigger_is_deleted_after_retention(session):
    past = timezone.utcnow() - datetime.timedelta(days=30)
    trigger = _failed_watcher_trigger(session, finished_at=past)
    session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
    session.commit()

    Trigger.clean_unused()

    assert session.get(Trigger, trigger.id) is None


@pytest.mark.parametrize("retention", ["0"])
def test_failed_trigger_retention_zero_deletes_failed_trigger(session, retention):
    trigger = _failed_watcher_trigger(session)
    session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
    session.commit()

    with conf_vars({("triggerer", "failed_trigger_retention"): retention}):
        Trigger.clean_unused()
        Trigger.clean_unused()

    assert session.get(Trigger, trigger.id) is None


def test_get_triggers_lists_finished_trigger_with_finished_status(session):
    trigger = _failed_watcher_trigger(session)
    session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
    session.commit()

    Trigger.clean_unused()

    from airflow.api_fastapi.core_api.routes.public.triggers import _build_triggers_select

    rows = session.scalars(_build_triggers_select()).unique().all()
    assert [row.id for row in rows] == [trigger.id]


def test_remove_unreferenced_triggers_marks_failed_trigger_finished(session):
    from airflow.jobs.job import Job
    from airflow.jobs.scheduler_job_runner import SchedulerJobRunner

    trigger = _failed_watcher_trigger(session)
    session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
    session.commit()

    SchedulerJobRunner(job=Job())._remove_unreferenced_triggers(session=session)
    session.expire_all()
    finished = session.get(Trigger, trigger.id)
    assert finished.finished_at is not None
    assert finished.status().value == "finished"


def test_finished_trigger_is_not_assigned(session, create_task_instance):
    trigger = _failed_watcher_trigger(session, finished_at=timezone.utcnow())
    session.execute(delete(AssetWatcherModel).where(AssetWatcherModel.trigger_id == trigger.id))
    session.commit()

    ids = Trigger.get_sorted_triggers(
        capacity=1,
        alive_triggerer_ids=[],
        queues=None,
        session=session,
    )
    assert trigger.id not in {row[0] for row in ids}


def test_trigger_paused_status_in_sql_and_python(session):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()

    asset1 = AssetModel("watched_paused_1")
    asset1.add_trigger(trigger, "w1")
    session.add(asset1)
    session.flush()

    # Mark watcher as paused
    watcher1 = asset1.watchers[0]
    watcher1.is_paused = True
    session.commit()

    sql_status = session.scalar(
        select(Trigger.status_expression())
        .select_from(Trigger)
        .outerjoin(Trigger.triggerer_job)
        .where(Trigger.id == trigger.id)
    )
    session.expire_all()
    loaded_trigger = session.get(Trigger, trigger.id)
    assert sql_status == "paused"
    assert loaded_trigger.status() == TriggerStatus.PAUSED

    # Add second unpaused watcher to the same trigger
    asset2 = AssetModel("watched_paused_2")
    asset2.add_trigger(trigger, "w2")
    session.add(asset2)
    session.commit()

    sql_status = session.scalar(
        select(Trigger.status_expression())
        .select_from(Trigger)
        .outerjoin(Trigger.triggerer_job)
        .where(Trigger.id == trigger.id)
    )
    session.expire_all()
    loaded_trigger = session.get(Trigger, trigger.id)
    assert sql_status == "pending"
    assert loaded_trigger.status() == TriggerStatus.PENDING


def test_get_sorted_triggers_skips_fully_paused_asset_triggers(session):
    # Trigger 1: fully paused
    t1 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(t1)
    session.flush()
    a1 = AssetModel("test_gst_paused_a1")
    a1.add_trigger(t1, "w1")
    session.add(a1)
    session.flush()
    a1.watchers[0].is_paused = True

    # Trigger 2: unpaused
    t2 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(t2)
    session.flush()
    a2 = AssetModel("test_gst_paused_a2")
    a2.add_trigger(t2, "w2")
    session.add(a2)
    session.flush()

    # Trigger 3: partially paused (one paused, one unpaused)
    t3 = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(t3)
    session.flush()
    a3_1 = AssetModel("test_gst_paused_a3_1")
    a3_1.add_trigger(t3, "w3_1")
    session.add(a3_1)
    session.flush()
    a3_1.watchers[0].is_paused = True
    a3_2 = AssetModel("test_gst_paused_a3_2")
    a3_2.add_trigger(t3, "w3_2")
    session.add(a3_2)
    session.flush()

    session.commit()

    result = Trigger.get_sorted_triggers(capacity=100, alive_triggerer_ids=[], queues=None, session=session)
    selected_ids = {row[0] for row in result}

    assert t1.id not in selected_ids
    assert t2.id in selected_ids
    assert t3.id in selected_ids


def test_submit_event_skips_paused_asset_watcher(session):
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    session.add(trigger)
    session.flush()

    asset1 = AssetModel("submit_event_paused_asset1")
    asset1.add_trigger(trigger, "w1")
    session.add(asset1)
    session.flush()
    asset1.watchers[0].is_paused = True

    asset2 = AssetModel("submit_event_active_asset2")
    asset2.add_trigger(trigger, "w2")
    session.add(asset2)
    session.flush()

    session.commit()

    Trigger.submit_event(trigger_id=trigger.id, event=AssetTriggerEvent(payload={"k": "v"}), session=session)
    session.commit()

    # Check AssetEvent rows
    events_asset1 = session.scalars(select(AssetEvent).where(AssetEvent.asset_id == asset1.id)).all()
    events_asset2 = session.scalars(select(AssetEvent).where(AssetEvent.asset_id == asset2.id)).all()

    assert len(events_asset1) == 0
    assert len(events_asset2) == 1
    assert events_asset2[0].extra == {"from_trigger": True, "payload": {"k": "v"}}


def _create_watched_trigger(session, *asset_names: str, triggerer_id: int | None = None) -> Trigger:
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    trigger.triggerer_id = triggerer_id
    session.add(trigger)
    session.flush()
    for name in asset_names:
        asset = AssetModel(name)
        asset.add_trigger(trigger, f"{name}_watcher")
        session.add(asset)
    session.flush()
    return trigger


def _get_sql_status(session, trigger_id: int) -> str:
    return session.scalar(
        select(Trigger.status_expression())
        .select_from(Trigger)
        .outerjoin(Trigger.triggerer_job)
        .where(Trigger.id == trigger_id)
    )


def test_release_paused_after_overlapping_watcher_pauses(session):
    """Pauses committed by overlapping sessions write only watcher rows; the owner still releases the trigger."""
    job = Job(job_type="TriggererJob")
    session.add(job)
    session.flush()
    trigger = _create_watched_trigger(session, "overlap_a", "overlap_b", triggerer_id=job.id)
    session.commit()

    with create_session(scoped=False) as first, create_session(scoped=False) as second:
        for other_session, name in ((first, "overlap_a_watcher"), (second, "overlap_b_watcher")):
            watcher = other_session.scalar(select(AssetWatcherModel).where(AssetWatcherModel.name == name))
            watcher.is_paused = True
        # Neither session has committed, so each still sees the other watcher unpaused.
        assert (
            first.scalar(
                select(AssetWatcherModel.is_paused).where(AssetWatcherModel.name == "overlap_b_watcher")
            )
            is False
        )

    assert session.scalar(select(Trigger.triggerer_id).where(Trigger.id == trigger.id)) == job.id
    assert Trigger.ids_for_triggerer(job.id, session=session) == [trigger.id]

    Trigger.release_paused(job.id, session=session)
    session.commit()

    assert session.scalar(select(Trigger.triggerer_id).where(Trigger.id == trigger.id)) is None
    assert Trigger.ids_for_triggerer(job.id, session=session) == []
    assert _get_sql_status(session, trigger.id) == TriggerStatus.PAUSED.value


def test_assign_unassigned_releases_paused_triggers_before_counting_capacity(session):
    job = Job(job_type="TriggererJob", state=State.RUNNING)
    job.latest_heartbeat = timezone.utcnow()
    session.add(job)
    session.flush()
    paused = _create_watched_trigger(session, "capacity_paused", triggerer_id=job.id)
    paused.asset_watchers[0].is_paused = True
    waiting = _create_watched_trigger(session, "capacity_waiting")
    session.commit()

    Trigger.assign_unassigned(job.id, capacity=1, health_check_threshold=30, session=session)

    assert session.scalar(select(Trigger.triggerer_id).where(Trigger.id == paused.id)) is None
    assert session.scalar(select(Trigger.triggerer_id).where(Trigger.id == waiting.id)) == job.id


@pytest.mark.parametrize("used_by", ["task", "callback"])
def test_watcher_pause_is_scoped_to_watcher_when_trigger_serves_a_task_or_callback(
    session, create_task_instance, used_by
):
    job = Job(job_type="TriggererJob")
    session.add(job)
    session.flush()
    trigger = _create_watched_trigger(session, f"shared_with_{used_by}", triggerer_id=job.id)
    trigger.asset_watchers[0].is_paused = True
    if used_by == "task":
        task_instance = create_task_instance(session=session, state=State.DEFERRED)
        task_instance.trigger_id = trigger.id
    else:
        callback = TriggererCallback(callback_def=AsyncCallback("classpath.callback"))
        callback.trigger = trigger
        session.add(callback)
    session.commit()

    Trigger.release_paused(job.id, session=session)
    session.commit()
    session.expire_all()

    loaded = session.get(Trigger, trigger.id)
    assert loaded.triggerer_id == job.id
    assert not loaded.is_paused()
    assert loaded.status() != TriggerStatus.PAUSED
    assert _get_sql_status(session, trigger.id) != TriggerStatus.PAUSED.value


@pytest.mark.parametrize(
    ("used_by", "expected"),
    [
        pytest.param(None, False, id="discarded"),
        pytest.param("task", True, id="task-took-it"),
        pytest.param("callback", True, id="callback-took-it"),
    ],
)
def test_submit_event_reports_an_event_discarded_by_paused_watchers(
    session, create_task_instance, caplog, used_by, expected
):
    trigger = _create_watched_trigger(session, f"discard_{used_by}")
    trigger.asset_watchers[0].is_paused = True
    if used_by == "task":
        task_instance = create_task_instance(session=session, state=State.DEFERRED)
        task_instance.trigger_id = trigger.id
    elif used_by == "callback":
        callback = TriggererCallback(callback_def=AsyncCallback("classpath.callback"))
        callback.trigger = trigger
        session.add(callback)
    session.commit()

    # A terminal status detaches the callback from the trigger while it handles the event.
    event = TriggerEvent({PAYLOAD_STATUS_KEY: CallbackState.SUCCESS})
    assert Trigger.submit_event(trigger_id=trigger.id, event=event, session=session) is expected
    dropped = {
        "event": f"Dropped an event of trigger {trigger.id}: its asset watchers "
        f"{[trigger.asset_watchers[0].name]} are paused",
        "log_level": "warning",
    }
    assert (dropped in caplog) is not expected
