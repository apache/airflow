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

import re
from dataclasses import dataclass
from datetime import datetime, timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING
from unittest import mock

import pytest
import time_machine
from sqlalchemy import select

from airflow._shared.observability.metrics import stats
from airflow.exceptions import DeserializationError
from airflow.executors.workloads.callback import DEADLINE_CONTEXT_KEY
from airflow.models import DagRun
from airflow.models.dagbag import DBDagBag
from airflow.models.deadline import Deadline, ReferenceModels
from airflow.models.serialized_dag import SerializedDagModel
from airflow.models.variable import Variable
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk import task, task_group, timezone
from airflow.sdk.definitions.callback import AsyncCallback, SyncCallback
from airflow.sdk.definitions.deadline import (
    DAGRUN_CREATED_TIMING,
    DAGRUN_EXECUTION_STARTED_TIMING,
    DAGRUN_QUEUED_TIMING,
    AverageRuntimeDeadline,
    BaseDeadlineReference,
    DagRunExecutionStartedDeadline,
    DagRunLogicalDateDeadline,
    DagRunQueuedAtDeadline,
    DeadlineAlert,
    DeadlineReference,
    FixedDatetimeDeadline,
    VariableInterval,
    deadline_reference,
)
from airflow.sdk.exceptions import RemovedInAirflow4Warning
from airflow.serialization.definitions.deadline import SerializedReferenceModels
from airflow.task.trigger_rule import TriggerRule
from airflow.utils.state import DagRunState, TaskInstanceState

from tests_common.test_utils import db
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.dag import sync_dag_to_db
from unit.models import DEFAULT_DATE

if TYPE_CHECKING:
    from sqlalchemy.orm import Session

DAG_ID = "dag_id_1"
INVALID_DAG_ID = "invalid_dag_id"
INVALID_RUN_ID = -1


async def callback_for_deadline():
    """Used in a number of tests to confirm that Deadlines and DeadlineAlerts function correctly."""
    pass


TEST_CALLBACK_PATH = f"{__name__}.{callback_for_deadline.__name__}"

TEST_CALLBACK_KWARGS = {"arg1": "value1"}
TEST_ASYNC_CALLBACK = AsyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS)
TEST_SYNC_CALLBACK = SyncCallback(TEST_CALLBACK_PATH, kwargs=TEST_CALLBACK_KWARGS)

ORIGINAL_DAGRUN_QUEUED = frozenset(DeadlineReference.TYPES.DAGRUN_QUEUED)
ORIGINAL_DAGRUN_CREATED = frozenset(DeadlineReference.TYPES.DAGRUN_CREATED)


def _clean_db():
    db.clear_db_dags()
    db.clear_db_runs()
    db.clear_db_deadline()
    db.clear_db_dag_bundles()
    db.clear_db_teams()


def _sync_to_db(dag_maker, session):
    """Store the Dag as the Dag processor does, and create its runs from the stored Dag."""
    sync_dag_to_db(dag_maker.dag, bundle_name="dag_maker", session=session)
    # Load the stored Dag afresh; dag_maker's copy still has the alert definitions.
    session.expunge(SerializedDagModel.get(dag_maker.dag.dag_id, session=session))
    dag_maker.serialized_model = SerializedDagModel.get(dag_maker.dag.dag_id, session=session)


def assert_correct_timing(reference, expected_timing):
    assert reference in DeadlineReference.TYPES.DAGRUN
    if expected_timing == DeadlineReference.TYPES.DAGRUN_CREATED:
        assert reference in DeadlineReference.TYPES.DAGRUN_CREATED
        assert reference not in DeadlineReference.TYPES.DAGRUN_QUEUED
    elif expected_timing == DeadlineReference.TYPES.DAGRUN_QUEUED:
        assert reference in DeadlineReference.TYPES.DAGRUN_QUEUED
        assert reference not in DeadlineReference.TYPES.DAGRUN_CREATED


def assert_builtin_types_unchanged(current_queued, current_created):
    for builtin_type in ORIGINAL_DAGRUN_CREATED:
        assert builtin_type in current_created
    for builtin_type in ORIGINAL_DAGRUN_QUEUED:
        assert builtin_type in current_queued


@pytest.fixture
def dagrun(session, dag_maker):
    with dag_maker(DAG_ID):
        EmptyOperator(task_id="TASK_ID")
    with time_machine.travel(DEFAULT_DATE):
        dag_maker.create_dagrun(state=DagRunState.QUEUED, logical_date=DEFAULT_DATE)

        session.commit()
        dag_runs = session.scalars(select(DagRun)).all()
        assert len(dag_runs) == 1
        return dag_runs[0]


@pytest.fixture
def deadline_orm(dagrun, session):
    with time_machine.travel(DEFAULT_DATE, tick=False):
        deadline = Deadline(
            deadline_time=DEFAULT_DATE,
            callback=AsyncCallback(TEST_CALLBACK_PATH, TEST_CALLBACK_KWARGS),
            dagrun_id=dagrun.id,
            deadline_alert_id=None,
        )
        session.add(deadline)
        session.flush()
        return deadline


@pytest.mark.db_test
class TestDeadline:
    @staticmethod
    def teardown_method():
        _clean_db()

    @pytest.mark.parametrize(
        "conditions",
        [
            pytest.param({}, id="empty_conditions"),
            pytest.param({Deadline.dagrun_id: -1}, id="no_matches"),
            pytest.param({Deadline.dagrun_id: "valid_placeholder"}, id="single_condition"),
            pytest.param(
                {
                    Deadline.dagrun_id: "valid_placeholder",
                    Deadline.deadline_time: datetime.now() + timedelta(days=365),
                },
                id="multiple_conditions",
            ),
            pytest.param(
                {Deadline.dagrun_id: "valid_placeholder", Deadline.callback: None},
                id="mixed_conditions",
            ),
        ],
    )
    @mock.patch("sqlalchemy.orm.Session")
    def test_prune_deadlines(self, mock_session, conditions, dagrun):
        """Test deadline resolution with various conditions."""
        if Deadline.dagrun_id in conditions:
            if conditions[Deadline.dagrun_id] == "valid_placeholder":
                conditions[Deadline.dagrun_id] = dagrun.id

        expected_result = 1 if conditions else 0
        # Set up the query chain to return a list of (Deadline, DagRun) pairs
        mock_dagrun = mock.Mock(spec=DagRun, end_date=datetime.now())
        mock_deadline = mock.Mock(spec=Deadline, deadline_time=mock_dagrun.end_date + timedelta(days=365))
        mock_query = mock_session.execute.return_value
        mock_query.all.return_value = [(mock_deadline, mock_dagrun)] if conditions else []

        result = Deadline.prune_deadlines(conditions=conditions, session=mock_session)
        assert result == expected_result
        if conditions:
            mock_session.execute.return_value.all.assert_called_once()
            mock_session.delete.assert_called_once_with(mock_deadline)
        else:
            mock_session.execute.assert_not_called()

    def test_repr_with_callback_kwargs(self, deadline_orm, dagrun):
        repr_str = repr(deadline_orm)
        assert "[DagRun Deadline]" in repr_str
        assert f"created at {DEFAULT_DATE}" in repr_str
        assert f"Dag: {DAG_ID}" in repr_str
        assert f"Run: {dagrun.id}" in repr_str
        assert f"needed by {DEFAULT_DATE}" in repr_str
        assert TEST_CALLBACK_PATH in repr_str
        assert str(TEST_CALLBACK_KWARGS) in repr_str

    def test_repr_without_callback_kwargs(self, dagrun, session):
        with time_machine.travel(DEFAULT_DATE, tick=False):
            # Create a new Deadline without callback kwargs.
            deadline = Deadline(
                deadline_time=DEFAULT_DATE,
                callback=AsyncCallback(TEST_CALLBACK_PATH),
                dagrun_id=dagrun.id,
                deadline_alert_id=None,
            )
            session.add(deadline)
            session.flush()

            assert not deadline.callback.data.get("kwargs")
            repr_str = repr(deadline)
            assert "[DagRun Deadline]" in repr_str
            assert f"created at {DEFAULT_DATE}" in repr_str
            assert f"Dag: {DAG_ID}" in repr_str
            assert f"Run: {dagrun.id}" in repr_str
            assert f"needed by {DEFAULT_DATE}" in repr_str
            assert TEST_CALLBACK_PATH in repr_str

    def test_repr_with_dagrun_id_but_no_dagrun_relationship(self, deadline_orm):
        """__repr__ must NOT raise when dagrun_id is set but the dagrun relationship is None.

        The FK (dagrun_id) can be set while the relationship resolves to None — e.g. the DagRun
        was deleted (ondelete=CASCADE) and this is a stale/expired in-memory Deadline. A __repr__
        that raised AttributeError here would break log lines, tracebacks, and debugger displays
        exactly when something is already going wrong. The repr falls back to an id-only form.
        """
        # Sever the relationship while keeping the FK id (simulates deleted/detached DagRun).
        deadline_orm.dagrun = None
        assert deadline_orm.dagrun_id is not None

        repr_str = repr(deadline_orm)  # must not raise
        assert "[DagRun Deadline]" in repr_str
        assert f"Run: {deadline_orm.dagrun_id}" in repr_str
        assert "Dag: <unknown>" in repr_str

    @pytest.mark.db_test
    def test_bundle_name_propagated_to_callback(self, dagrun, session):
        """The bundle name is forwarded to the callback so the triggerer can resolve its team."""
        deadline = Deadline(
            deadline_time=DEFAULT_DATE,
            callback=AsyncCallback(TEST_CALLBACK_PATH, TEST_CALLBACK_KWARGS),
            dagrun_id=dagrun.id,
            dag_id=dagrun.dag_id,
            deadline_alert_id=None,
            bundle_name="my_bundle",
        )
        session.add(deadline)
        session.flush()

        assert deadline.callback.bundle_name == "my_bundle"

    @pytest.mark.db_test
    def test_handle_miss(self, dagrun, session):
        deadline_orm = Deadline(
            deadline_time=DEFAULT_DATE,
            callback=AsyncCallback(TEST_CALLBACK_PATH, TEST_CALLBACK_KWARGS),
            dagrun_id=dagrun.id,
            dag_id=dagrun.dag_id,
            deadline_alert_id=None,
        )
        session.add(deadline_orm)
        session.flush()
        assert not deadline_orm.missed

        with mock.patch.object(deadline_orm.callback, "queue") as mock_queue:
            deadline_orm.handle_miss(session)
            session.flush()
            mock_queue.assert_called_once()

        assert deadline_orm.missed

        data = deadline_orm.callback.data
        assert data["kwargs"] == TEST_CALLBACK_KWARGS
        assert data["dag_id"] == dagrun.dag_id
        assert data[DEADLINE_CONTEXT_KEY]["run_id"] == dagrun.run_id
        assert data[DEADLINE_CONTEXT_KEY]["deadline_id"] == str(deadline_orm.id)
        assert data[DEADLINE_CONTEXT_KEY]["deadline_time"] == deadline_orm.deadline_time.isoformat()

    @pytest.mark.db_test
    def test_handle_miss_persists_triggerer_callback_routing_data(self, dagrun, session):
        deadline_orm = Deadline(
            deadline_time=DEFAULT_DATE,
            callback=AsyncCallback(TEST_CALLBACK_PATH, TEST_CALLBACK_KWARGS),
            dagrun_id=dagrun.id,
            dag_id=dagrun.dag_id,
            deadline_alert_id=None,
        )
        session.add(deadline_orm)
        session.flush()

        callback_id = deadline_orm.callback.id
        deadline_id = deadline_orm.id
        deadline_time = deadline_orm.deadline_time

        deadline_orm.handle_miss(session)
        session.commit()
        session.expunge_all()

        callback = session.scalar(select(Deadline).where(Deadline.id == deadline_id)).callback
        assert callback.id == callback_id

        assert callback.data["kwargs"] == TEST_CALLBACK_KWARGS
        assert callback.data["dag_id"] == dagrun.dag_id
        assert callback.data[DEADLINE_CONTEXT_KEY]["run_id"] == dagrun.run_id
        assert callback.data[DEADLINE_CONTEXT_KEY]["deadline_id"] == str(deadline_id)
        assert callback.data[DEADLINE_CONTEXT_KEY]["deadline_time"] == deadline_time.isoformat()

        callback.trigger = None
        session.commit()

    @pytest.mark.db_test
    @pytest.mark.parametrize("multi_team", [True, False])
    def test_handle_miss_persists_executor_callback_routing_data(self, dagrun, session, multi_team):
        deadline_orm = Deadline(
            deadline_time=DEFAULT_DATE,
            callback=SyncCallback(TEST_CALLBACK_PATH, TEST_CALLBACK_KWARGS),
            dagrun_id=dagrun.id,
            dag_id=dagrun.dag_id,
            deadline_alert_id=None,
        )
        session.add(deadline_orm)
        session.flush()

        callback_id = deadline_orm.callback.id
        deadline_id = deadline_orm.id
        dagrun_id = dagrun.id
        dag_id = dagrun.dag_id
        run_id = dagrun.run_id

        with conf_vars({("core", "multi_team"): str(multi_team)}):
            deadline_orm.handle_miss(session)
        session.commit()
        session.expunge_all()

        callback = session.scalar(select(Deadline).where(Deadline.id == deadline_id)).callback
        assert callback.id == callback_id
        assert callback.data["kwargs"] == TEST_CALLBACK_KWARGS
        assert callback.data["dag_run_id"] == str(dagrun_id)
        assert callback.data[DEADLINE_CONTEXT_KEY]["multi_team"] is multi_team
        assert callback.data["dag_id"] == dag_id
        assert callback.data[DEADLINE_CONTEXT_KEY]["run_id"] == run_id
        assert callback.data[DEADLINE_CONTEXT_KEY]["deadline_id"] == str(deadline_id)


@pytest.mark.db_test
class TestCalculatedDeadlineReferences:
    @staticmethod
    def teardown_method():
        _clean_db()

    @pytest.mark.parametrize(
        ("reference", "attribute"),
        [
            pytest.param(
                SerializedReferenceModels.DagRunLogicalDateDeadline(), "logical_date", id="logical_date"
            ),
            pytest.param(SerializedReferenceModels.DagRunQueuedAtDeadline(), "queued_at", id="queued_at"),
            pytest.param(
                SerializedReferenceModels.DagRunExecutionStartedDeadline(),
                "start_date",
                id="start_date",
            ),
            pytest.param(
                ReferenceModels.DagRunLogicalDateDeadline(), "logical_date", id="legacy_logical_date"
            ),
            pytest.param(ReferenceModels.DagRunQueuedAtDeadline(), "queued_at", id="legacy_queued_at"),
            pytest.param(
                ReferenceModels.DagRunExecutionStartedDeadline(),
                "start_date",
                id="legacy_start_date",
            ),
        ],
    )
    def test_dagrun_references_use_supplied_dagrun(self, reference, attribute, session):
        """DagRun references use the in-memory DagRun instead of querying it again."""
        dagrun = SimpleNamespace(
            dag_id=DAG_ID,
            logical_date=DEFAULT_DATE,
            queued_at=DEFAULT_DATE,
            start_date=DEFAULT_DATE,
        )
        interval = timedelta(hours=1)

        assert getattr(dagrun, attribute) == DEFAULT_DATE
        assert (
            reference.evaluate_with(
                session=session,
                interval=interval,
                dagrun=dagrun,
                dag_id=DAG_ID,
                run_id="dagrun_1",
                unexpected="ignored",
            )
            == DEFAULT_DATE + interval
        )

    def test_average_runtime_with_sufficient_history(self, session, dag_maker):
        """Test AverageRuntimeDeadline when enough historical data exists."""
        with dag_maker(DAG_ID):
            EmptyOperator(task_id="test_task")

        # Create 10 completed DAG runs with known durations
        base_time = DEFAULT_DATE
        durations = [3600, 7200, 1800, 5400, 2700, 4500, 3300, 6000, 2400, 4200]

        for i, duration in enumerate(durations):
            logical_date = base_time + timedelta(days=i)
            start_time = logical_date + timedelta(minutes=5)
            end_time = start_time + timedelta(seconds=duration)

            dagrun = dag_maker.create_dagrun(
                logical_date=logical_date, run_id=f"test_run_{i}", state=DagRunState.SUCCESS
            )
            # Manually set start and end times
            dagrun.start_date = start_time
            dagrun.end_date = end_time

        session.commit()

        # Test with default max_runs (10)
        reference = SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=10)
        interval = timedelta(hours=1)

        with mock.patch("airflow._shared.timezones.timezone.utcnow") as mock_utcnow:
            mock_utcnow.return_value = DEFAULT_DATE
            result = reference.evaluate_with(
                session=session, interval=interval, dagrun=SimpleNamespace(dag_id=DAG_ID)
            )

            # Calculate expected average: sum(durations) / len(durations)
            expected_avg_seconds = sum(durations) / len(durations)
            expected = DEFAULT_DATE + timedelta(seconds=expected_avg_seconds) + interval

            # Compare only up to minutes to avoid sub-second timing issues in CI
            assert result.replace(second=0, microsecond=0) == expected.replace(second=0, microsecond=0)

    def test_average_runtime_with_insufficient_history(self, session, dag_maker):
        """Test AverageRuntimeDeadline when insufficient historical data exists."""
        with dag_maker(DAG_ID):
            EmptyOperator(task_id="test_task")

        # Create only 5 completed DAG runs (less than default max_runs of 10)
        base_time = DEFAULT_DATE
        durations = [3600, 7200, 1800, 5400, 2700]

        for i, duration in enumerate(durations):
            logical_date = base_time + timedelta(days=i)
            start_time = logical_date + timedelta(minutes=5)
            end_time = start_time + timedelta(seconds=duration)

            dagrun = dag_maker.create_dagrun(
                logical_date=logical_date, run_id=f"insufficient_run_{i}", state=DagRunState.SUCCESS
            )
            # Manually set start and end times
            dagrun.start_date = start_time
            dagrun.end_date = end_time

        session.commit()

        reference = SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=10)
        interval = timedelta(hours=1)

        with mock.patch("airflow._shared.timezones.timezone.utcnow") as mock_utcnow:
            mock_utcnow.return_value = DEFAULT_DATE
            result = reference.evaluate_with(
                session=session, interval=interval, dagrun=SimpleNamespace(dag_id=DAG_ID)
            )

            # Should return None since insufficient runs
            assert result is None

    def test_average_runtime_with_min_runs(self, session, dag_maker):
        """Test AverageRuntimeDeadline with min_runs parameter allowing calculation with fewer runs."""
        with dag_maker(DAG_ID):
            EmptyOperator(task_id="test_task")

        # Create only 3 completed DAG runs
        base_time = DEFAULT_DATE
        durations = [3600, 7200, 1800]  # 1h, 2h, 30min

        for i, duration in enumerate(durations):
            logical_date = base_time + timedelta(days=i)
            start_time = logical_date + timedelta(minutes=5)
            end_time = start_time + timedelta(seconds=duration)

            dagrun = dag_maker.create_dagrun(
                logical_date=logical_date, run_id=f"min_runs_test_{i}", state=DagRunState.SUCCESS
            )
            # Manually set start and end times
            dagrun.start_date = start_time
            dagrun.end_date = end_time

        session.commit()

        # Test with min_runs=2, should work with 3 runs
        reference = SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=2)
        interval = timedelta(hours=1)

        with mock.patch("airflow._shared.timezones.timezone.utcnow") as mock_utcnow:
            mock_utcnow.return_value = DEFAULT_DATE
            result = reference.evaluate_with(
                session=session, interval=interval, dagrun=SimpleNamespace(dag_id=DAG_ID)
            )

            # Should calculate average from 3 runs
            expected_avg_seconds = sum(durations) / len(durations)  # 4200 seconds
            expected = DEFAULT_DATE + timedelta(seconds=expected_avg_seconds) + interval
            # Compare only up to minutes to avoid sub-second timing issues in CI
            assert result.replace(second=0, microsecond=0) == expected.replace(second=0, microsecond=0)

        # Test with min_runs=5, should return None with only 3 runs
        reference = SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=5)

        with mock.patch("airflow._shared.timezones.timezone.utcnow") as mock_utcnow:
            mock_utcnow.return_value = DEFAULT_DATE
            result = reference.evaluate_with(
                session=session, interval=interval, dagrun=SimpleNamespace(dag_id=DAG_ID)
            )
            assert result is None

    def test_average_runtime_min_runs_validation(self):
        """Test that min_runs must be at least 1."""
        with pytest.raises(ValueError, match="min_runs must be at least 1"):
            DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=0)

        with pytest.raises(ValueError, match="min_runs must be at least 1"):
            DeadlineReference.AVERAGE_RUNTIME(max_runs=10, min_runs=-1)

    def test_average_runtime_excludes_non_successful_runs(self, session, dag_maker):
        """Only SUCCESSFUL runs contribute to the average; FAILED runs must be ignored.

        A failed run's duration is not representative of a normal runtime, so including it
        would skew the computed deadline. Seed an equal mix of fast-successful and
        slow-failed runs and assert the average reflects only the successful ones.
        """
        with dag_maker(DAG_ID):
            EmptyOperator(task_id="test_task")

        base_time = DEFAULT_DATE
        success_duration = 60  # the only durations that should count
        failed_duration = 36000  # 10h — would massively skew the average if (wrongly) counted

        # Interleave 3 successful (60s) and 3 failed (36000s) runs.
        specs = [
            (DagRunState.SUCCESS, success_duration),
            (DagRunState.FAILED, failed_duration),
            (DagRunState.SUCCESS, success_duration),
            (DagRunState.FAILED, failed_duration),
            (DagRunState.SUCCESS, success_duration),
            (DagRunState.FAILED, failed_duration),
        ]
        for i, (state, duration) in enumerate(specs):
            logical_date = base_time + timedelta(days=i)
            start_time = logical_date + timedelta(minutes=5)
            dagrun = dag_maker.create_dagrun(logical_date=logical_date, run_id=f"mix_run_{i}", state=state)
            dagrun.start_date = start_time
            dagrun.end_date = start_time + timedelta(seconds=duration)

        session.commit()

        # min_runs=3 so the 3 successful runs alone satisfy the minimum.
        reference = SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=3)
        interval = timedelta(hours=1)

        with mock.patch("airflow._shared.timezones.timezone.utcnow") as mock_utcnow:
            mock_utcnow.return_value = DEFAULT_DATE
            result = reference.evaluate_with(
                session=session, interval=interval, dagrun=SimpleNamespace(dag_id=DAG_ID)
            )

        # Average must be over the 3 successful 60s runs only (not the 36000s failures).
        expected = DEFAULT_DATE + timedelta(seconds=success_duration) + interval
        assert result.replace(second=0, microsecond=0) == expected.replace(second=0, microsecond=0)

    def test_average_runtime_skips_when_too_few_successful_runs(self, session, dag_maker):
        """If only FAILED runs exist (fewer than min_runs successful), no deadline is created."""
        with dag_maker(DAG_ID):
            EmptyOperator(task_id="test_task")

        base_time = DEFAULT_DATE
        for i in range(5):
            logical_date = base_time + timedelta(days=i)
            start_time = logical_date + timedelta(minutes=5)
            dagrun = dag_maker.create_dagrun(
                logical_date=logical_date, run_id=f"failed_run_{i}", state=DagRunState.FAILED
            )
            dagrun.start_date = start_time
            dagrun.end_date = start_time + timedelta(seconds=3600)

        session.commit()

        reference = SerializedReferenceModels.AverageRuntimeDeadline(max_runs=10, min_runs=3)
        result = reference.evaluate_with(
            session=session, interval=timedelta(hours=1), dagrun=SimpleNamespace(dag_id=DAG_ID)
        )
        assert result is None

    @pytest.mark.parametrize(
        "reference",
        [
            pytest.param(
                SerializedReferenceModels.DagRunExecutionStartedDeadline(),
                id="serialized",
            ),
            pytest.param(
                ReferenceModels.DagRunExecutionStartedDeadline(),
                id="legacy",
            ),
        ],
    )
    def test_start_date_reference_without_execution_started(self, reference, session):
        dagrun = SimpleNamespace(dag_id=DAG_ID, start_date=None)

        assert (
            reference.evaluate_with(
                session=session,
                interval=timedelta(minutes=30),
                dagrun=dagrun,
            )
            is None
        )


class TestDeadlineReference:
    """DeadlineReference lives in definitions/deadlines.py but properly testing them requires DB access."""

    def test_deadline_reference_creation(self):
        """Test that DeadlineReference provides consistent interface and types."""
        fixed_reference = DeadlineReference.FIXED_DATETIME(DEFAULT_DATE)
        assert isinstance(fixed_reference, FixedDatetimeDeadline)
        assert fixed_reference._datetime == DEFAULT_DATE

        logical_date_reference = DeadlineReference.DAGRUN_LOGICAL_DATE
        assert isinstance(logical_date_reference, DagRunLogicalDateDeadline)

        queued_reference = DeadlineReference.DAGRUN_QUEUED_AT
        assert isinstance(queued_reference, DagRunQueuedAtDeadline)

        start_date_reference = DeadlineReference.DAGRUN_EXECUTION_STARTED
        assert isinstance(start_date_reference, DagRunExecutionStartedDeadline)

        average_runtime_reference = DeadlineReference.AVERAGE_RUNTIME()
        assert isinstance(average_runtime_reference, AverageRuntimeDeadline)
        assert average_runtime_reference.max_runs == 10
        assert average_runtime_reference.min_runs == 10

        # Test with custom parameters
        custom_reference = DeadlineReference.AVERAGE_RUNTIME(max_runs=5, min_runs=3)
        assert custom_reference.max_runs == 5
        assert custom_reference.min_runs == 3


class TestCustomDeadlineReference:
    @staticmethod
    def create_custom_ref_named(name, module):
        """Build a valid reference class with a chosen ``__name__`` and module path."""
        reference = type(
            name,
            (BaseDeadlineReference,),
            {
                "_evaluate_with": lambda self, **kwargs: None,
                "serialize_reference": lambda self: {},
            },
        )
        reference.__module__ = module
        return reference

    class MyCustomRef(BaseDeadlineReference):
        def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
            return timezone.datetime(DEFAULT_DATE)

    class MyInvalidCustomRef:
        pass

    class MyCustomRefWithKwargs(BaseDeadlineReference):
        required_kwargs = {"custom_id"}

        def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
            return timezone.datetime(DEFAULT_DATE)

    def setup_method(self):
        self.original_dagrun_created = DeadlineReference.TYPES.DAGRUN_CREATED
        self.original_dagrun_queued = DeadlineReference.TYPES.DAGRUN_QUEUED
        self.original_execution_started = DeadlineReference.TYPES.DAGRUN_EXECUTION_STARTED
        self.original_dagrun = DeadlineReference.TYPES.DAGRUN
        self.original_deadline_attrs = set(dir(DeadlineReference))

    def teardown_method(self):
        DeadlineReference.TYPES.DAGRUN_CREATED = self.original_dagrun_created
        DeadlineReference.TYPES.DAGRUN_QUEUED = self.original_dagrun_queued
        DeadlineReference.TYPES.DAGRUN_EXECUTION_STARTED = self.original_execution_started
        DeadlineReference.TYPES.DAGRUN = self.original_dagrun

        DeadlineReference._custom_reference_name_map.clear()
        DeadlineReference._contested_reference_names.clear()

        for attr in set(dir(DeadlineReference)):
            if attr not in self.original_deadline_attrs:
                delattr(DeadlineReference, attr)

    @pytest.mark.parametrize(
        "reference",
        [
            pytest.param(MyCustomRef, id="basic_custom_reference"),
            pytest.param(MyCustomRefWithKwargs, id="custom_reference_with_kwargs"),
        ],
    )
    @pytest.mark.parametrize(
        ("timing", "expected_evaluation_timing"),
        [
            pytest.param(None, DAGRUN_CREATED_TIMING, id="default_timing"),
            pytest.param(DeadlineReference.TYPES.DAGRUN_CREATED, DAGRUN_CREATED_TIMING, id="dagrun_created"),
            pytest.param(DeadlineReference.TYPES.DAGRUN_QUEUED, DAGRUN_QUEUED_TIMING, id="dagrun_queued"),
            pytest.param(
                DeadlineReference.TYPES.DAGRUN_EXECUTION_STARTED,
                DAGRUN_EXECUTION_STARTED_TIMING,
                id="dagrun_execution_started",
            ),
        ],
    )
    def test_add_custom_reference_to_namespace(self, timing, expected_evaluation_timing, reference):
        if timing is None:
            result = DeadlineReference._add_custom_reference_to_namespace(reference)
            expected_timing = DeadlineReference.TYPES.DAGRUN_CREATED
        else:
            result = DeadlineReference._add_custom_reference_to_namespace(reference, timing)
            expected_timing = timing

        assert result is reference
        assert hasattr(DeadlineReference, reference.__name__)
        assert getattr(DeadlineReference, reference.__name__).__class__ is reference
        assert reference.evaluation_timing == expected_evaluation_timing

        assert_correct_timing(reference, expected_timing)
        assert_builtin_types_unchanged(
            DeadlineReference.TYPES.DAGRUN_QUEUED, DeadlineReference.TYPES.DAGRUN_CREATED
        )

    def test_add_custom_reference_invalid_inheritance(self):
        with pytest.raises(ValueError, match="must inherit from BaseDeadlineReference"):
            DeadlineReference._add_custom_reference_to_namespace(self.MyInvalidCustomRef)

    def test_add_custom_reference_invalid_timing(self):
        invalid_timing = ("not", "a", "valid", "timing")

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"Invalid deadline reference type {invalid_timing}; "
                f"must be a valid DeadlineReference.TYPES option."
            ),
        ):
            DeadlineReference._add_custom_reference_to_namespace(self.MyCustomRef, invalid_timing)

    def test_custom_reference_discoverable_on_deadline_reference(self):
        # Custom references are only registered on DeadlineReference, not on ReferenceModels.
        # During deserialization, custom refs are discovered via __class_path in the
        # serialized data (using import_string), not through ReferenceModels lookup.
        DeadlineReference._add_custom_reference_to_namespace(self.MyCustomRef)

        assert hasattr(DeadlineReference, self.MyCustomRef.__name__)
        found_instance = getattr(DeadlineReference, self.MyCustomRef.__name__)
        assert isinstance(found_instance, self.MyCustomRef)

    def test_reparsing_the_same_reference_rebinds_the_shorthand(self):
        """
        A Dag re-parse builds a new class object for the same reference.

        The shorthand must point at the new class's instance, not keep the one belonging to the class
        object the re-parse replaced.
        """
        first = self.create_custom_ref_named("Reparsed", "team_a.refs")
        DeadlineReference._add_custom_reference_to_namespace(first)
        assert DeadlineReference.Reparsed.__class__ is first

        second = self.create_custom_ref_named("Reparsed", "team_a.refs")
        assert second is not first
        DeadlineReference._add_custom_reference_to_namespace(second)

        assert DeadlineReference.Reparsed.__class__ is second

    def test_reparsing_the_same_reference_replaces_its_types_entry(self):
        """A re-parse must replace the reference's classification entry rather than append beside it."""
        first = self.create_custom_ref_named("Reparsed", "team_a.refs")
        DeadlineReference._add_custom_reference_to_namespace(first)
        after_first = DeadlineReference.TYPES.DAGRUN_CREATED

        second = self.create_custom_ref_named("Reparsed", "team_a.refs")
        DeadlineReference._add_custom_reference_to_namespace(second)

        assert len(DeadlineReference.TYPES.DAGRUN_CREATED) == len(after_first)
        assert second in DeadlineReference.TYPES.DAGRUN_CREATED
        assert first not in DeadlineReference.TYPES.DAGRUN_CREATED

    def test_reclassifying_a_reference_moves_it_between_types(self):
        """Re-registering under a different classification must not leave it in the one it left."""
        first = self.create_custom_ref_named("Reclassified", "team_a.refs")
        DeadlineReference._add_custom_reference_to_namespace(first)
        assert first in DeadlineReference.TYPES.DAGRUN_CREATED

        second = self.create_custom_ref_named("Reclassified", "team_a.refs")
        DeadlineReference._add_custom_reference_to_namespace(second, DeadlineReference.TYPES.DAGRUN_QUEUED)

        assert second in DeadlineReference.TYPES.DAGRUN_QUEUED
        assert second not in DeadlineReference.TYPES.DAGRUN_CREATED
        assert first not in DeadlineReference.TYPES.DAGRUN_CREATED

    def test_a_saved_types_value_survives_a_registration_under_the_other_type(self):
        """Registering under one classification must not invalidate a saved copy of the other."""
        queued = DeadlineReference.TYPES.DAGRUN_QUEUED
        DeadlineReference._add_custom_reference_to_namespace(
            self.create_custom_ref_named("Created", "team_a.refs")
        )

        later = self.create_custom_ref_named("Queued", "team_a.refs")
        DeadlineReference._add_custom_reference_to_namespace(later, queued)

        assert later in DeadlineReference.TYPES.DAGRUN_QUEUED

    def test_a_saved_types_value_can_be_reused(self):
        """A saved TYPES value must stay valid after a registration under that same classification."""
        queued = DeadlineReference.TYPES.DAGRUN_QUEUED
        first = self.create_custom_ref_named("First", "team_a.refs")
        second = self.create_custom_ref_named("Second", "team_a.refs")

        DeadlineReference._add_custom_reference_to_namespace(first, queued)
        DeadlineReference._add_custom_reference_to_namespace(second, queued)

        assert {first, second} <= set(DeadlineReference.TYPES.DAGRUN_QUEUED)

    def test_two_modules_claiming_one_name_leaves_it_bound_to_neither(self, cap_structlog):
        """
        The shorthand is withheld from both rather than awarded by import order.

        A Dag file is written against the short name, so letting the last import win means the same
        Dag silently evaluates a different class after a restart.
        """
        first = self.create_custom_ref_named("Contested", "team_a.refs")
        second = self.create_custom_ref_named("Contested", "team_b.reports")

        # Queued rather than the default, so the timing check below cannot pass on the class default.
        DeadlineReference._add_custom_reference_to_namespace(first, DeadlineReference.TYPES.DAGRUN_QUEUED)
        assert DeadlineReference.Contested.__class__ is first

        DeadlineReference._add_custom_reference_to_namespace(second, DeadlineReference.TYPES.DAGRUN_QUEUED)

        assert not hasattr(DeadlineReference, "Contested")
        with pytest.raises(AttributeError, match=r"\(team_a\.refs\.Contested, team_b\.reports\.Contested\)"):
            DeadlineReference.Contested
        assert {
            "event": re.compile(r".*team_a\.refs\.Contested.*team_b\.reports\.Contested"),
            "level": "warning",
        } in cap_structlog

        # Both remain valid references; only the shorthand is gone.
        assert first in DeadlineReference.TYPES.DAGRUN_QUEUED
        assert second in DeadlineReference.TYPES.DAGRUN_QUEUED
        assert first.evaluation_timing == second.evaluation_timing == DAGRUN_QUEUED_TIMING

    def test_a_contested_name_is_not_rebound_by_a_later_claimant(self):
        """A third claim is recorded alongside the others, and still does not get the shorthand."""
        for module in ("team_a.refs", "team_b.reports", "team_c.other"):
            DeadlineReference._add_custom_reference_to_namespace(
                self.create_custom_ref_named("Contested", module)
            )

        assert not hasattr(DeadlineReference, "Contested")
        with pytest.raises(AttributeError, match=r"team_c\.other\.Contested"):
            DeadlineReference.Contested
        assert DeadlineReference._contested_reference_names["Contested"] == [
            "team_a.refs.Contested",
            "team_b.reports.Contested",
            "team_c.other.Contested",
        ]

    def test_an_invalid_claim_does_not_unbind_the_existing_one(self):
        """A claim that fails validation must leave the namespace as it found it."""
        first = self.create_custom_ref_named("Contested", "team_a.refs")
        DeadlineReference._add_custom_reference_to_namespace(first)

        with pytest.raises(ValueError, match="Invalid deadline reference type"):
            DeadlineReference._add_custom_reference_to_namespace(
                self.create_custom_ref_named("Contested", "team_b.reports"), ("not", "a", "valid", "timing")
            )

        assert DeadlineReference.Contested.__class__ is first
        assert "Contested" not in DeadlineReference._contested_reference_names

    def test_shadowing_a_builtin_reference_raises(self):
        """A builtin must never be unbound, so this is an error rather than a contested name."""
        with pytest.raises(ValueError, match="DeadlineReference.DAGRUN_QUEUED_AT already exists"):
            DeadlineReference._add_custom_reference_to_namespace(
                self.create_custom_ref_named("DAGRUN_QUEUED_AT", "team_a.refs")
            )

        assert DeadlineReference.DAGRUN_QUEUED_AT is not None

    def test_register_custom_reference_is_a_deprecated_shim(self):
        reference = self.create_custom_ref_named("ViaShim", "team_a.refs")

        with pytest.warns(RemovedInAirflow4Warning, match="register_custom_reference is deprecated"):
            result = DeadlineReference.register_custom_reference(reference)

        assert result is reference
        assert DeadlineReference.ViaShim.__class__ is reference


class TestDeadlineReferenceDecorator:
    def setup_method(self):
        self.original_dagrun_created = DeadlineReference.TYPES.DAGRUN_CREATED
        self.original_dagrun_queued = DeadlineReference.TYPES.DAGRUN_QUEUED
        self.original_dagrun = DeadlineReference.TYPES.DAGRUN
        self.original_deadline_attrs = set(dir(DeadlineReference))

    def teardown_method(self):
        DeadlineReference.TYPES.DAGRUN_CREATED = self.original_dagrun_created
        DeadlineReference.TYPES.DAGRUN_QUEUED = self.original_dagrun_queued
        DeadlineReference.TYPES.DAGRUN = self.original_dagrun

        DeadlineReference._custom_reference_name_map.clear()
        DeadlineReference._contested_reference_names.clear()

        for attr in set(dir(DeadlineReference)):
            if attr not in self.original_deadline_attrs:
                delattr(DeadlineReference, attr)

    @staticmethod
    def create_decorated_custom_ref():
        @deadline_reference()
        class DecoratedCustomRef(BaseDeadlineReference):
            def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                return timezone.datetime(DEFAULT_DATE)

        return DecoratedCustomRef

    @staticmethod
    def create_decorated_custom_ref_with_kwargs():
        @deadline_reference()
        class DecoratedCustomRefWithKwargs(BaseDeadlineReference):
            required_kwargs = {"custom_id"}

            def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                return timezone.datetime(DEFAULT_DATE)

        return DecoratedCustomRefWithKwargs

    @staticmethod
    def create_decorated_custom_ref_queued():
        @deadline_reference(DeadlineReference.TYPES.DAGRUN_QUEUED)
        class DecoratedCustomRefQueued(BaseDeadlineReference):
            def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                return timezone.datetime(DEFAULT_DATE)

        return DecoratedCustomRefQueued

    @staticmethod
    def create_decorated_custom_ref_execution_started():
        @deadline_reference(DeadlineReference.TYPES.DAGRUN_EXECUTION_STARTED)
        class DecoratedCustomRefExecutionStarted(BaseDeadlineReference):
            def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                return timezone.datetime(DEFAULT_DATE)

        return DecoratedCustomRefExecutionStarted

    @pytest.mark.parametrize(
        ("reference_factory", "expected_timing"),
        [
            pytest.param(
                create_decorated_custom_ref,
                DeadlineReference.TYPES.DAGRUN_CREATED,
                id="basic_decorated_custom_ref",
            ),
            pytest.param(
                create_decorated_custom_ref_with_kwargs,
                DeadlineReference.TYPES.DAGRUN_CREATED,
                id="decorated_ref_with_kwargs",
            ),
            pytest.param(
                create_decorated_custom_ref_queued,
                DeadlineReference.TYPES.DAGRUN_QUEUED,
                id="decorated_ref_queued",
            ),
            pytest.param(
                create_decorated_custom_ref_execution_started,
                DeadlineReference.TYPES.DAGRUN_EXECUTION_STARTED,
                id="decorated_ref_execution_started",
            ),
        ],
    )
    def test_deadline_reference_decorator(self, reference_factory, expected_timing):
        reference = reference_factory()

        assert hasattr(DeadlineReference, reference.__name__)
        assert getattr(DeadlineReference, reference.__name__).__class__ is reference

        assert_correct_timing(reference, expected_timing)
        assert_builtin_types_unchanged(
            DeadlineReference.TYPES.DAGRUN_QUEUED, DeadlineReference.TYPES.DAGRUN_CREATED
        )

    def test_deadline_reference_decorator_with_invalid_class(self):
        """Test that the decorator raises error for invalid classes."""
        with pytest.raises(ValueError, match="InvalidDecoratedRef must inherit from BaseDeadlineReference"):

            @deadline_reference()
            class InvalidDecoratedRef:
                pass

    def test_deadline_reference_decorator_with_invalid_timing(self):
        invalid_timing = ("not", "a", "valid", "timing")

        with pytest.raises(
            ValueError,
            match=re.escape(
                f"Invalid deadline reference type {invalid_timing}; "
                f"must be a valid DeadlineReference.TYPES option."
            ),
        ):

            @deadline_reference(invalid_timing)
            class DecoratedCustomRef(BaseDeadlineReference):
                def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                    return timezone.datetime(DEFAULT_DATE)

    @mock.patch.object(DeadlineReference, "_add_custom_reference_to_namespace")
    def test_deadline_reference_decorator_calls_the_namespace_method(self, mock_add):
        timing = DeadlineReference.TYPES.DAGRUN_QUEUED

        @deadline_reference(timing)
        class DecoratedCustomRef(BaseDeadlineReference):
            def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                return timezone.datetime(DEFAULT_DATE)

        mock_add.assert_called_once_with(DecoratedCustomRef, timing)

    def test_deadline_reference_decorator_without_parentheses(self):
        @deadline_reference
        class BareDecoratedRef(BaseDeadlineReference):
            def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                return timezone.datetime(DEFAULT_DATE)

        # The decorated name must still be the class, not the inner decorator function.
        assert isinstance(BareDecoratedRef, type)
        assert issubclass(BareDecoratedRef, BaseDeadlineReference)

        assert hasattr(DeadlineReference, BareDecoratedRef.__name__)
        assert getattr(DeadlineReference, BareDecoratedRef.__name__).__class__ is BareDecoratedRef

        assert_correct_timing(BareDecoratedRef, DeadlineReference.TYPES.DAGRUN_CREATED)
        assert_builtin_types_unchanged(
            DeadlineReference.TYPES.DAGRUN_QUEUED, DeadlineReference.TYPES.DAGRUN_CREATED
        )

    def test_deadline_reference_decorator_without_parentheses_invalid_class(self):
        """Test that the bare form must inherit the base class."""
        with pytest.raises(ValueError, match="InvalidBareRef must inherit from BaseDeadlineReference"):

            @deadline_reference
            class InvalidBareRef:
                pass

    def test_deadline_reference_requiring_arguments_raises_helpful_error(self):
        """Test that a reference which cannot be instantiated with no arguments explains itself."""
        with pytest.raises(TypeError, match="must be constructible with no arguments"):

            @deadline_reference()
            @dataclass
            class RefWithRequiredField(BaseDeadlineReference):
                required_field: str

                def _evaluate_with(self, *, session: Session, **kwargs) -> datetime:
                    return timezone.datetime(DEFAULT_DATE)


@pytest.mark.db_test
class TestDeadlineMetricsTeamName:
    """Verify team_name tag is included/excluded on deadline metrics based on multi_team config."""

    @staticmethod
    def setup_method():
        _clean_db()

    @staticmethod
    def teardown_method():
        _clean_db()

    @pytest.mark.parametrize(
        ("multi_team", "expected_tags"),
        [
            pytest.param(
                "true", {"dag_id": "dl_dag", "dagrun_id": mock.ANY, "team_name": "dl_team"}, id="with_team"
            ),
            pytest.param("false", {"dag_id": "dl_dag", "dagrun_id": mock.ANY}, id="without_team"),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_deadline_not_missed_respects_team_name(
        self, mock_get_backend, multi_team, expected_tags, session, dag_maker
    ):
        from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
        from airflow.models.dagbundle import DagBundleModel
        from airflow.models.team import Team

        from tests_common.test_utils.config import conf_vars

        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        team = Team(name="dl_team")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="dl_bundle")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(dag_id="dl_dag", bundle_name="dl_bundle", session=session):
            EmptyOperator(task_id="task1")

        dr = dag_maker.create_dagrun(state=DagRunState.SUCCESS, logical_date=DEFAULT_DATE)
        dr.end_date = DEFAULT_DATE
        session.flush()

        deadline = Deadline(
            deadline_time=DEFAULT_DATE + timedelta(hours=1),
            callback=AsyncCallback(TEST_CALLBACK_PATH),
            dagrun_id=dr.id,
            dag_id=dr.dag_id,
            deadline_alert_id=None,
        )
        session.add(deadline)
        session.flush()

        with conf_vars({("core", "multi_team"): multi_team}):
            Deadline.prune_deadlines(conditions={Deadline.dagrun_id: dr.id}, session=session)

        mock_stats.incr.assert_any_call("deadline_alerts.deadline_not_missed", tags=expected_tags)

    @pytest.mark.parametrize(
        ("multi_team", "expected_tags"),
        [
            pytest.param(
                "true", {"dag_id": "dl_dag", "dagrun_id": mock.ANY, "team_name": "dl_team"}, id="with_team"
            ),
            pytest.param("false", {"dag_id": "dl_dag", "dagrun_id": mock.ANY}, id="without_team"),
        ],
    )
    @mock.patch("airflow._shared.observability.metrics.stats._get_backend")
    def test_deadline_missed_respects_team_name(
        self, mock_get_backend, multi_team, expected_tags, session, dag_maker
    ):
        from airflow._shared.observability.metrics.base_stats_logger import StatsLogger
        from airflow.models.dagbundle import DagBundleModel
        from airflow.models.team import Team

        from tests_common.test_utils.config import conf_vars

        mock_stats = mock.MagicMock(spec=StatsLogger)
        mock_get_backend.return_value = mock_stats

        team = Team(name="dl_team")
        session.add(team)
        session.flush()

        bundle = DagBundleModel(name="dl_bundle")
        bundle.teams.append(team)
        session.add(bundle)
        session.flush()

        with dag_maker(dag_id="dl_dag", bundle_name="dl_bundle", session=session):
            EmptyOperator(task_id="task1")

        dr = dag_maker.create_dagrun(state=DagRunState.RUNNING, logical_date=DEFAULT_DATE)

        deadline = Deadline(
            deadline_time=DEFAULT_DATE,
            callback=AsyncCallback(TEST_CALLBACK_PATH),
            dagrun_id=dr.id,
            dag_id=dr.dag_id,
            deadline_alert_id=None,
        )
        session.add(deadline)
        session.flush()

        with conf_vars({("core", "multi_team"): multi_team}):
            with mock.patch.object(deadline.callback, "queue"):
                deadline.handle_miss(session)

        mock_stats.incr.assert_any_call("deadline_alerts.deadline_missed", tags=expected_tags)


TASK_DEADLINE_INTERVAL = timedelta(hours=1)
TASK_DEADLINE_TIME = DEFAULT_DATE + TASK_DEADLINE_INTERVAL
TASK_DEADLINE_ALERT = DeadlineAlert(
    reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
    interval=TASK_DEADLINE_INTERVAL,
    callback=TEST_ASYNC_CALLBACK,
)


@pytest.mark.db_test
class TestTaskDeadline:
    @staticmethod
    def setup_method():
        _clean_db()

    @staticmethod
    def teardown_method():
        _clean_db()

    @staticmethod
    def _task_deadlines(session):
        return session.scalars(select(Deadline).where(Deadline.task_id.is_not(None))).all()

    @staticmethod
    def _create_dagrun(dag_maker, session, **dag_kwargs):
        with dag_maker("task_deadline_dag", schedule=None, session=session, **dag_kwargs):
            EmptyOperator(task_id="watched", deadline=TASK_DEADLINE_ALERT)
            EmptyOperator(task_id="unwatched")
            BashOperator.partial(
                task_id="mapped",
                deadline=[
                    TASK_DEADLINE_ALERT,
                    DeadlineAlert(
                        reference=DeadlineReference.DAGRUN_LOGICAL_DATE,
                        interval=2 * TASK_DEADLINE_INTERVAL,
                        callback=TEST_SYNC_CALLBACK,
                    ),
                ],
            ).expand(bash_command=["echo 1", "echo 2"])
        _sync_to_db(dag_maker, session)
        return dag_maker.create_dagrun(logical_date=DEFAULT_DATE)

    @staticmethod
    def _set_state(dagrun, session, task_id, state, end_date=None, map_index=-1):
        ti = dagrun.get_task_instance(task_id, map_index=map_index, session=session)
        ti.state = state
        ti.end_date = end_date
        session.merge(ti)
        session.flush()

    def test_dagrun_creation_creates_task_deadlines(self, dag_maker, session):
        dagrun = self._create_dagrun(dag_maker, session)

        deadlines = session.scalars(select(Deadline)).all()
        assert sorted((d.task_id, d.map_index, d.deadline_time) for d in deadlines) == [
            ("mapped", None, TASK_DEADLINE_TIME),
            ("mapped", None, DEFAULT_DATE + 2 * TASK_DEADLINE_INTERVAL),
            ("watched", None, TASK_DEADLINE_TIME),
        ]
        assert all(d.dagrun_id == dagrun.id and not d.missed for d in deadlines)
        # Each task deadline comes from its task's stored alert, which tasks with the same alert share.
        assert all(d.deadline_alert.is_task_alert for d in deadlines)
        alert_ids = {(d.task_id, d.deadline_time): d.deadline_alert_id for d in deadlines}
        assert alert_ids[("watched", TASK_DEADLINE_TIME)] == alert_ids[("mapped", TASK_DEADLINE_TIME)]
        assert len(set(alert_ids.values())) == 2

    def test_dag_and_task_alerts_each_create_their_own_deadline(self, dag_maker, session):
        with dag_maker(
            "dag_and_task_deadline_dag", schedule=None, session=session, deadline=TASK_DEADLINE_ALERT
        ):
            EmptyOperator(task_id="watched", deadline=TASK_DEADLINE_ALERT)
        _sync_to_db(dag_maker, session)
        dag_maker.create_dagrun(logical_date=DEFAULT_DATE)

        deadlines = session.scalars(select(Deadline)).all()
        assert sorted((str(d.task_id), d.deadline_alert.is_task_alert) for d in deadlines) == [
            ("None", False),
            ("watched", True),
        ]

    def test_removing_execution_started_deadlines_keeps_task_deadlines(self, dag_maker, session):
        alert = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_EXECUTION_STARTED,
            interval=TASK_DEADLINE_INTERVAL,
            callback=TEST_ASYNC_CALLBACK,
        )
        with dag_maker("requeued_task_deadline_dag", schedule=None, session=session, deadline=alert):
            EmptyOperator(task_id="watched", deadline=alert)
        _sync_to_db(dag_maker, session)
        dagrun = dag_maker.create_dagrun(logical_date=DEFAULT_DATE, state=DagRunState.RUNNING)
        assert sorted(str(d.task_id) for d in session.scalars(select(Deadline))) == ["None", "watched"]

        Deadline.remove_pending_execution_started_deadlines(dagrun.id, session=session)
        session.flush()

        # Task deadlines are set once per run, so a requeued run keeps them.
        assert [d.task_id for d in session.scalars(select(Deadline))] == ["watched"]

    def test_dagrun_creation_evaluates_a_shared_reference_once(self, dag_maker, session):
        alert = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=TASK_DEADLINE_INTERVAL,
            callback=TEST_ASYNC_CALLBACK,
        )
        with dag_maker(
            "shared_reference_dag", schedule=None, session=session, default_args={"deadline": alert}
        ):
            for i in range(3):
                EmptyOperator(task_id=f"t{i}")
        _sync_to_db(dag_maker, session)
        reference = SerializedReferenceModels.DagRunQueuedAtDeadline
        with mock.patch.object(
            reference, "_evaluate_with", autospec=True, return_value=DEFAULT_DATE
        ) as evaluate:
            dag_maker.create_dagrun(logical_date=DEFAULT_DATE, state=DagRunState.QUEUED)

        evaluate.assert_called_once()
        assert sorted((d.task_id, d.deadline_time) for d in self._task_deadlines(session)) == [
            (f"t{i}", TASK_DEADLINE_TIME) for i in range(3)
        ]

    def test_execution_started_task_deadline_is_created_when_the_run_starts(self, dag_maker, session):
        alert = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_EXECUTION_STARTED,
            interval=TASK_DEADLINE_INTERVAL,
            callback=TEST_ASYNC_CALLBACK,
        )
        with dag_maker("started_task_deadline_dag", schedule=None, session=session):
            EmptyOperator(task_id="watched", deadline=alert)
        _sync_to_db(dag_maker, session)
        dagrun = dag_maker.create_dagrun(logical_date=DEFAULT_DATE, state=DagRunState.QUEUED)
        assert self._task_deadlines(session) == []

        started_at = DEFAULT_DATE + timedelta(minutes=5)
        dagrun.state = DagRunState.RUNNING
        dagrun.start_date = started_at
        dag_maker.serialized_dag._process_task_deadline_alerts(
            dagrun, session, evaluation_timings=(DAGRUN_EXECUTION_STARTED_TIMING,)
        )
        session.flush()

        assert [(d.task_id, d.deadline_time) for d in self._task_deadlines(session)] == [
            ("watched", started_at + TASK_DEADLINE_INTERVAL)
        ]

    def test_execution_started_task_deadline_is_created_with_a_running_run(self, dag_maker, session):
        alert = DeadlineAlert(
            reference=DeadlineReference.DAGRUN_EXECUTION_STARTED,
            interval=TASK_DEADLINE_INTERVAL,
            callback=TEST_ASYNC_CALLBACK,
        )
        with dag_maker("running_task_deadline_dag", schedule=None, session=session):
            EmptyOperator(task_id="watched", deadline=alert)
        _sync_to_db(dag_maker, session)
        dagrun = dag_maker.create_dagrun(logical_date=DEFAULT_DATE, state=DagRunState.RUNNING)

        assert [(d.task_id, d.deadline_time) for d in self._task_deadlines(session)] == [
            ("watched", dagrun.start_date + TASK_DEADLINE_INTERVAL)
        ]

    @mock.patch.object(stats, "incr", autospec=True)
    @mock.patch.object(Variable, "get", autospec=True)
    def test_task_deadline_failure_that_detaches_the_run_still_creates_the_others(
        self, mock_variable_get, mock_stats_incr, dag_maker, session
    ):
        def alert(interval):
            return DeadlineAlert(
                reference=DeadlineReference.DAGRUN_EXECUTION_STARTED,
                interval=interval,
                callback=TEST_ASYNC_CALLBACK,
            )

        with dag_maker("detaching_task_deadline_dag", schedule=None, session=session):
            EmptyOperator(task_id="a_fails", deadline=alert(VariableInterval("missing_key")))
            EmptyOperator(task_id="b_created", deadline=alert(TASK_DEADLINE_INTERVAL))
        _sync_to_db(dag_maker, session)
        dagrun = dag_maker.create_dagrun(logical_date=DEFAULT_DATE, state=DagRunState.QUEUED)
        dagrun.start_date = DEFAULT_DATE
        # Committed, so the close below detaches the run instead of discarding it.
        session.commit()

        def teardown_session_and_raise(*args, **kwargs):
            session.rollback()
            session.close()
            raise KeyError("missing_key")

        mock_variable_get.side_effect = teardown_session_and_raise

        dag_maker.serialized_dag._process_task_deadline_alerts(
            dagrun, session, evaluation_timings=(DAGRUN_EXECUTION_STARTED_TIMING,)
        )

        mock_stats_incr.assert_any_call(
            "deadline_alerts.deadline_creation_failed",
            tags={"dag_id": "detaching_task_deadline_dag", "task_id": "a_fails"},
        )
        mock_stats_incr.assert_any_call(
            "deadline_alerts.deadline_created",
            tags={"dag_id": "detaching_task_deadline_dag", "task_id": "b_created"},
        )

    def test_dagrun_creation_without_task_deadlines_skips_them(self, dag_maker, session):
        with dag_maker("no_task_deadline_dag", schedule=None, session=session):
            EmptyOperator(task_id="unwatched")
        with mock.patch(
            "airflow.serialization.definitions.dag.SerializedDAG._process_task_deadline_alerts",
            autospec=True,
        ) as process:
            dag_maker.create_dagrun(logical_date=DEFAULT_DATE)
        process.assert_not_called()
        assert self._task_deadlines(session) == []

    @pytest.mark.parametrize(
        ("state", "end_date", "missed"),
        [
            pytest.param(
                TaskInstanceState.SUCCESS,
                TASK_DEADLINE_TIME - timedelta(minutes=1),
                False,
                id="success_in_time",
            ),
            pytest.param(TaskInstanceState.SKIPPED, TASK_DEADLINE_TIME, False, id="skipped_in_time"),
            pytest.param(TaskInstanceState.REMOVED, None, False, id="removed"),
            pytest.param(
                TaskInstanceState.SUCCESS, TASK_DEADLINE_TIME + timedelta(minutes=1), True, id="success_late"
            ),
            pytest.param(TaskInstanceState.RUNNING, None, True, id="running"),
            pytest.param(TaskInstanceState.DEFERRED, None, True, id="deferred"),
            pytest.param(TaskInstanceState.UP_FOR_RETRY, None, True, id="up_for_retry"),
            pytest.param(TaskInstanceState.UP_FOR_RESCHEDULE, None, True, id="up_for_reschedule"),
            pytest.param(TaskInstanceState.QUEUED, None, True, id="queued"),
            pytest.param(None, None, True, id="not_started"),
            pytest.param(
                TaskInstanceState.FAILED, TASK_DEADLINE_TIME - timedelta(minutes=1), True, id="failed"
            ),
        ],
    )
    def test_prune_finished_task_deadlines(self, dag_maker, session, state, end_date, missed):
        dagrun = self._create_dagrun(dag_maker, session)
        self._set_state(dagrun, session, "watched", state, end_date)
        deadline = session.scalar(select(Deadline).where(Deadline.task_id == "watched"))

        result = Deadline.prune_finished_task_deadlines([deadline], dag_bag=DBDagBag(), session=session)
        session.flush()

        assert result == ([deadline] if missed else [])
        assert (session.get(Deadline, deadline.id) is not None) is missed

    @pytest.mark.parametrize(
        ("second_state", "missed"),
        [
            pytest.param(TaskInstanceState.SUCCESS, False, id="all_done"),
            pytest.param(TaskInstanceState.RUNNING, True, id="one_running"),
        ],
    )
    def test_prune_finished_task_deadlines_covers_every_mapped_instance(
        self, dag_maker, session, second_state, missed
    ):
        dagrun = self._create_dagrun(dag_maker, session)
        dagrun.task_instance_scheduling_decisions(session=session)  # expands the mapped task
        early = TASK_DEADLINE_TIME - timedelta(minutes=1)
        self._set_state(dagrun, session, "mapped", TaskInstanceState.SUCCESS, early, map_index=0)
        self._set_state(dagrun, session, "mapped", second_state, early, map_index=1)
        deadlines = session.scalars(select(Deadline).where(Deadline.task_id == "mapped")).all()
        assert len(deadlines) == 2

        result = Deadline.prune_finished_task_deadlines(deadlines, dag_bag=DBDagBag(), session=session)

        assert len(result) == (2 if missed else 0)

    @pytest.mark.parametrize(
        ("gate_state", "gate_end_date", "missed"),
        [
            pytest.param(
                TaskInstanceState.SUCCESS,
                TASK_DEADLINE_TIME - timedelta(minutes=1),
                False,
                id="loop_stopped_in_time",
            ),
            pytest.param(TaskInstanceState.RUNNING, None, True, id="loop_deciding"),
            pytest.param(
                TaskInstanceState.SUCCESS,
                TASK_DEADLINE_TIME + timedelta(minutes=1),
                True,
                id="loop_stopped_late",
            ),
        ],
    )
    def test_prune_finished_task_deadlines_waits_for_the_loop_to_stop(
        self, dag_maker, session, gate_state, gate_end_date, missed
    ):
        @task(deadline=TASK_DEADLINE_ALERT)
        def step():
            pass

        @task_group
        def looped():
            step()

        with dag_maker("task_deadline_loop_dag", schedule=None, session=session):
            loop = looped.loop(max_iterations=1)
        _sync_to_db(dag_maker, session)
        dagrun = dag_maker.create_dagrun(logical_date=DEFAULT_DATE)
        states = {
            "looped.step": (TaskInstanceState.SUCCESS, TASK_DEADLINE_TIME - timedelta(minutes=1)),
            loop.gate_task_id: (gate_state, gate_end_date),
        }
        for ti in dagrun.get_task_instances(session=session):
            ti.state, ti.end_date = states[ti.task_id]
        session.flush()
        deadline = session.scalar(select(Deadline).where(Deadline.task_id == "looped.step"))

        result = Deadline.prune_finished_task_deadlines([deadline], dag_bag=DBDagBag(), session=session)

        assert result == ([deadline] if missed else [])

    def test_prune_finished_task_deadlines_loads_the_dag_once_per_run(self, dag_maker, session):
        self._create_dagrun(dag_maker, session)
        deadlines = self._task_deadlines(session)
        assert len(deadlines) == 3
        dag_bag = mock.create_autospec(DBDagBag, instance=True)
        dag_bag.get_dag_for_run.return_value = None

        Deadline.prune_finished_task_deadlines(deadlines, dag_bag=dag_bag, session=session)

        dag_bag.get_dag_for_run.assert_called_once()

    def test_prune_finished_task_deadlines_survives_a_dag_that_fails_to_load(
        self, dag_maker, session, caplog
    ):
        dagrun = self._create_dagrun(dag_maker, session)
        self._set_state(dagrun, session, "watched", TaskInstanceState.SUCCESS, TASK_DEADLINE_TIME)
        watched = session.scalar(select(Deadline).where(Deadline.task_id == "watched"))
        running = session.scalars(select(Deadline).where(Deadline.task_id == "mapped")).all()
        dag_bag = mock.create_autospec(DBDagBag, instance=True)
        dag_bag.get_dag_for_run.side_effect = DeserializationError("task_deadline_dag")

        with caplog.at_level("ERROR", logger="airflow.models.deadline"):
            result = Deadline.prune_finished_task_deadlines(
                [watched, *running], dag_bag=dag_bag, session=session
            )
        session.flush()

        assert sorted(result, key=id) == sorted(running, key=id)
        assert session.get(Deadline, watched.id) is None
        assert "Failed to load Dag task_deadline_dag" in caplog.text
        dag_bag.get_dag_for_run.assert_called_once()

    def test_prune_finished_task_deadlines_keeps_dagrun_deadlines(self, dagrun, deadline_orm, session):
        dag_bag = mock.create_autospec(DBDagBag, instance=True)
        with mock.patch.object(session, "execute", autospec=True) as execute:
            assert Deadline.prune_finished_task_deadlines(
                [deadline_orm], dag_bag=dag_bag, session=session
            ) == [deadline_orm]
        execute.assert_not_called()
        dag_bag.get_dag_for_run.assert_not_called()

    def test_handle_miss_stores_task_ids(self, dag_maker, session):
        dagrun = self._create_dagrun(dag_maker, session)
        self._set_state(dagrun, session, "watched", TaskInstanceState.RUNNING)
        deadline = session.scalar(select(Deadline).where(Deadline.task_id == "watched"))

        with mock.patch.object(deadline.callback, "queue", autospec=True):
            deadline.handle_miss(session)

        stored = deadline.callback.data[DEADLINE_CONTEXT_KEY]
        assert stored["task_id"] == "watched"
        assert stored["map_index"] is None
        assert "[Task Deadline]" in repr(deadline)
        assert "Task: watched" in repr(deadline)

    def test_handle_miss_stores_map_index_of_a_mapped_instance(self, dag_maker, session):
        dagrun = self._create_dagrun(dag_maker, session)
        dagrun.task_instance_scheduling_decisions(session=session)
        deadline = session.scalars(select(Deadline).where(Deadline.task_id == "mapped")).first()
        deadline.map_index = 1

        with mock.patch.object(deadline.callback, "queue", autospec=True):
            deadline.handle_miss(session)

        stored = deadline.callback.data[DEADLINE_CONTEXT_KEY]
        assert (stored["task_id"], stored["map_index"]) == ("mapped", 1)

    def test_dag_deadline_stores_no_task_ids(self, deadline_orm, session):
        with mock.patch.object(deadline_orm.callback, "queue", autospec=True):
            deadline_orm.handle_miss(session)

        assert set(deadline_orm.callback.data[DEADLINE_CONTEXT_KEY]) == {
            "run_id",
            "deadline_id",
            "deadline_time",
        }

    def test_dagrun_success_keeps_the_deadline_of_a_failed_task(self, dag_maker, session):
        alert = DeadlineAlert(
            reference=DeadlineReference.FIXED_DATETIME(timezone.utcnow() + timedelta(days=1)),
            interval=timedelta(0),
            callback=TEST_ASYNC_CALLBACK,
        )
        # The Dag has its own deadline too, so the run's success prunes deadlines.
        with dag_maker("task_deadline_success", schedule=None, session=session, deadline=alert):
            EmptyOperator(task_id="watched", deadline=alert) >> EmptyOperator(
                task_id="leaf", trigger_rule=TriggerRule.ALL_DONE
            )
        _sync_to_db(dag_maker, session)
        dagrun = dag_maker.create_dagrun(logical_date=DEFAULT_DATE)
        self._set_state(dagrun, session, "watched", TaskInstanceState.FAILED, timezone.utcnow())
        self._set_state(dagrun, session, "leaf", TaskInstanceState.SUCCESS, timezone.utcnow())
        deadlines = session.scalars(select(Deadline).where(Deadline.dagrun_id == dagrun.id)).all()
        assert sorted(str(deadline.task_id) for deadline in deadlines) == ["None", "watched"]

        dagrun.update_state(session=session)

        assert dagrun.state == DagRunState.SUCCESS
        remaining = session.scalars(select(Deadline).where(Deadline.dagrun_id == dagrun.id)).all()
        assert [deadline.task_id for deadline in remaining] == ["watched"]
