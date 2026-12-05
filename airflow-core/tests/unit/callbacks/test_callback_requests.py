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

import uuid

import pytest
from pydantic import TypeAdapter
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import sessionmaker

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
    DagRun as DRDataModel,
    TaskInstance as TIDataModel,
    TIRunContext,
    task_instance_to_runtime,
)
from airflow.callbacks.callback_requests import (
    CallbackRequest,
    DagCallbackRequest,
    DagRunContext,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.models import DagRun
from airflow.models.taskinstance import TaskInstance
from airflow.serialization.definitions.baseoperator import SerializedBaseOperator
from airflow.utils.state import State, TaskInstanceState

pytestmark = pytest.mark.db_test


class TestCallbackRequest:
    @pytest.mark.parametrize(
        ("input", "request_class"),
        [
            (
                None,  # to be generated when test is run
                TaskCallbackRequest,
            ),
            (
                DagCallbackRequest(
                    filepath="filepath",
                    dag_id="fake_dag",
                    run_id="fake_run",
                    is_failure_callback=False,
                    bundle_name="testing",
                    bundle_version=None,
                ),
                DagCallbackRequest,
            ),
        ],
    )
    def test_from_json(self, input, request_class):
        if input is None:
            ti = TaskInstance(
                task=SerializedBaseOperator(task_id="test"),
                run_id="fake_run",
                state=State.RUNNING,
                dag_version_id=uuid.uuid4(),
            )
            ti.start_date = timezone.utcnow()

            input = TaskCallbackRequest(
                filepath="filepath",
                ti=task_instance_to_runtime(ti, model=TIDataModel, map_index=-1),
                bundle_name="testing",
                bundle_version=None,
            )
        json_str = input.to_json()
        result = request_class.from_json(json_str)
        assert result == input

    def test_taskcallback_to_json_with_start_date_and_end_date(self, session, create_task_instance):
        ti = create_task_instance()
        ti.start_date = timezone.utcnow()
        ti.end_date = timezone.utcnow()
        session.merge(ti)
        session.flush()
        input = TaskCallbackRequest(
            filepath="filepath",
            ti=task_instance_to_runtime(ti, model=TIDataModel, map_index=-1),
            bundle_name="testing",
            bundle_version=None,
        )
        json_str = input.to_json()
        result = TaskCallbackRequest.from_json(json_str)
        assert input == result

    @pytest.mark.parametrize(
        ("task_callback_type", "expected_is_failure"),
        [
            (None, True),
            (TaskInstanceState.FAILED, True),
            (TaskInstanceState.UP_FOR_RETRY, True),
            (TaskInstanceState.UPSTREAM_FAILED, True),
            (TaskInstanceState.SUCCESS, False),
            (TaskInstanceState.RUNNING, False),
        ],
    )
    def test_is_failure_callback_property(
        self, task_callback_type, expected_is_failure, create_task_instance
    ):
        """Test is_failure_callback property with different task callback types"""
        ti = create_task_instance()

        request = TaskCallbackRequest(
            filepath="filepath",
            ti=ti,
            bundle_name="testing",
            bundle_version=None,
            task_callback_type=task_callback_type,
        )

        assert request.is_failure_callback == expected_is_failure

    def test_version_data_round_trips_and_defaults_none(self):
        """version_data survives JSON serialization and defaults to None when omitted."""
        version_data = {"schema_version": 1, "files": {"dags/my_dag.py": "ver123"}}
        request = DagCallbackRequest(
            filepath="filepath",
            dag_id="fake_dag",
            run_id="fake_run",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version="abc123",
            version_data=version_data,
        )
        result = DagCallbackRequest.from_json(request.to_json())
        assert result.version_data == version_data

        # Omitted -> defaults to None and round-trips as None.
        unpinned = DagCallbackRequest(
            filepath="filepath",
            dag_id="fake_dag",
            run_id="fake_run",
            is_failure_callback=False,
            bundle_name="testing",
            bundle_version=None,
        )
        assert unpinned.version_data is None
        assert DagCallbackRequest.from_json(unpinned.to_json()).version_data is None


class TestDagRunContext:
    def test_dagrun_context_creation(self):
        """Test DagRunContext can be created with dag_run and first_ti"""
        current_time = timezone.utcnow()
        dag_run_data = DRDataModel(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=current_time,
            data_interval_start=current_time,
            data_interval_end=current_time,
            run_after=current_time,
            start_date=current_time,
            end_date=None,
            run_type="manual",
            state="running",
            consumed_asset_events=[],
            partition_key=None,
        )

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        context = DagRunContext(dag_run=dag_run_data, last_ti=ti_data)

        assert context.dag_run == dag_run_data
        assert context.last_ti == ti_data

    def test_dagrun_context_none_values(self):
        """Test DagRunContext can be created with None values"""
        context = DagRunContext()
        assert context.dag_run is None
        assert context.last_ti is None

    def test_dagrun_context_serialization(self):
        """Test DagRunContext can be serialized and deserialized"""
        current_time = timezone.utcnow()
        dag_run_data = DRDataModel(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=current_time,
            data_interval_start=current_time,
            data_interval_end=current_time,
            run_after=current_time,
            start_date=current_time,
            end_date=None,
            run_type="manual",
            state="running",
            consumed_asset_events=[],
            partition_key=None,
        )

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        context = DagRunContext(dag_run=dag_run_data, last_ti=ti_data)

        # Test serialization
        serialized = context.model_dump_json()

        # Test deserialization
        deserialized = DagRunContext.model_validate_json(serialized)

        assert deserialized.dag_run.dag_id == context.dag_run.dag_id
        assert deserialized.last_ti.task_id == context.last_ti.task_id

    def test_dagrun_context_detached_consumed_asset_events(self, session):
        """
        DagRunContext should not fail if a detached DagRun raises
        DetachedInstanceError when accessing consumed_asset_events.
        """
        # Create a real ORM DagRun.
        current_time = timezone.utcnow()
        dag_run = DagRun(
            dag_id="test_dag",
            run_id="test_run_detached",
            logical_date=current_time,
            state="running",
            run_type="manual",
        )

        # Forcefully detached it to replicate failure mode.
        session.add(dag_run)
        session.commit()
        session.expunge(dag_run)

        # Validation for consumed_asset_events occurs on creation of DagRunContext.
        context = DagRunContext(dag_run=dag_run, last_ti=None)

        # Access should be safe and not raise DetachedInstanceError.
        events = context.dag_run.consumed_asset_events

        # Relationship should be normalized to a safe iterable.
        assert events is not None
        assert isinstance(events, list)

    def test_dagrun_context_attached_consumed_asset_events(self, session):
        """
        DagRunContext should safely normalize consumed_asset_events
        when the DagRun is attached to a session.
        """
        current_time = timezone.utcnow()
        dag_run = DagRun(
            dag_id="test_dag",
            run_id="test_run_attached",
            logical_date=current_time,
            state="running",
            run_type="manual",
        )

        # Do not detach
        session.add(dag_run)
        session.flush()

        # Construct context while DagRun is still attached.
        context = DagRunContext(
            dag_run=dag_run,
            last_ti=None,
        )

        # Access should be safe and not raise DetachedInstanceError.
        events = context.dag_run.consumed_asset_events

        # Relationship should be normalized to a safe iterable.
        assert events is not None
        assert isinstance(events, list)

    def test_dagrun_context_consumed_asset_events_with_invalidated_transaction(self, session):
        """
        DagRunContext should recover when the DagRun is attached to a session whose
        transaction was invalidated by a prior database error (#63374).

        Lazy-loading a relationship on such a session raises PendingRollbackError,
        which is a SQLAlchemyError but not a DetachedInstanceError. Letting it escape
        from the validator would abort DagRun.update_state() -> produce_dag_callback()
        and the scheduler would silently drop the Dag-level on_failure_callback.
        The recovery reloads the DagRun on a fresh session and the context is still
        built.
        """
        independent_session = sessionmaker(bind=session.get_bind(), expire_on_commit=False)()
        current_time = timezone.utcnow()
        dag_run = DagRun(
            dag_id="test_dag",
            run_id="test_run_invalidated_transaction",
            logical_date=current_time,
            state="running",
            run_type="manual",
        )
        independent_session.add(dag_run)
        independent_session.commit()

        try:
            # A failed flush (duplicate primary key) poisons the session: every further
            # statement raises PendingRollbackError until it is rolled back.
            independent_session.add(
                DagRun(
                    dag_id="test_dag",
                    run_id="test_run_invalidated_transaction",
                    logical_date=current_time,
                    state="running",
                    run_type="manual",
                )
            )
            with pytest.raises(IntegrityError):
                independent_session.flush()

            # DagRunContext construction must not raise and must keep the run's data.
            context = DagRunContext(dag_run=dag_run, last_ti=None)

            assert context.dag_run is not None
            assert context.dag_run.run_id == "test_run_invalidated_transaction"
            assert context.dag_run.consumed_asset_events == []
        finally:
            independent_session.rollback()
            independent_session.close()

    def test_dagrun_context_reload_with_deleted_dagrun(self, session):
        """
        DagRunContext should degrade gracefully when the DagRun row is deleted while the
        callback request is being produced: the reload finds no row and the context is
        still built with empty consumed_asset_events instead of raising.
        """
        independent_session = sessionmaker(bind=session.get_bind(), expire_on_commit=False)()
        current_time = timezone.utcnow()
        dag_run = DagRun(
            dag_id="test_dag",
            run_id="test_run_deleted_reload",
            logical_date=current_time,
            state="running",
            run_type="manual",
        )
        independent_session.add(dag_run)
        independent_session.commit()
        independent_session.expunge(dag_run)

        # Delete the row behind the detached instance's back.
        with sessionmaker(bind=session.get_bind(), expire_on_commit=False)() as other_session:
            other_session.delete(other_session.get(DagRun, dag_run.id))
            other_session.commit()

        context = DagRunContext(dag_run=dag_run, last_ti=None)

        assert context.dag_run is not None
        assert context.dag_run.consumed_asset_events == []
        independent_session.close()


class TestDagCallbackRequestWithContext:
    def test_dag_callback_request_with_context_from_server(self):
        """Test DagCallbackRequest with context_from_server field"""
        current_time = timezone.utcnow()
        dag_run_data = DRDataModel(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=current_time,
            data_interval_start=current_time,
            data_interval_end=current_time,
            run_after=current_time,
            start_date=current_time,
            end_date=None,
            run_type="manual",
            state="running",
            consumed_asset_events=[],
            partition_key=None,
        )

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        context_from_server = DagRunContext(dag_run=dag_run_data, last_ti=ti_data)

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=context_from_server,
            is_failure_callback=True,
            msg="test_failure",
        )

        assert request.context_from_server is not None
        assert request.context_from_server.dag_run.dag_id == "test_dag"
        assert request.context_from_server.last_ti.task_id == "test_task"

    def test_dag_callback_request_without_context_from_server(self):
        """Test DagCallbackRequest without context_from_server field"""
        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            is_failure_callback=True,
            msg="test_failure",
        )

        assert request.context_from_server is None

    def test_dag_callback_request_serialization_with_context(self):
        """Test DagCallbackRequest can be serialized and deserialized with context_from_server"""
        current_time = timezone.utcnow()
        dag_run_data = DRDataModel(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=current_time,
            data_interval_start=current_time,
            data_interval_end=current_time,
            run_after=current_time,
            start_date=current_time,
            end_date=None,
            run_type="manual",
            state="running",
            consumed_asset_events=[],
            partition_key=None,
        )

        ti_data = TIDataModel(
            id=uuid.uuid4(),
            dag_id="test_dag",
            task_id="test_task",
            run_id="test_run",
            map_index=-1,
            try_number=1,
            dag_version_id=uuid.uuid4(),
        )

        context_from_server = DagRunContext(dag_run=dag_run_data, last_ti=ti_data)

        request = DagCallbackRequest(
            filepath="test.py",
            dag_id="test_dag",
            run_id="test_run",
            bundle_name="testing",
            bundle_version=None,
            context_from_server=context_from_server,
            is_failure_callback=True,
            msg="test_failure",
        )

        # Test serialization
        json_str = request.to_json()

        # Test deserialization
        result = DagCallbackRequest.from_json(json_str)

        assert result == request
        assert result.context_from_server is not None
        assert result.context_from_server.dag_run.dag_id == "test_dag"
        assert result.context_from_server.last_ti.task_id == "test_task"


class TestEmailRequest:
    def test_email_notification_request_serialization(self):
        """Test EmailRequest can be serialized and used in CallbackRequest union."""
        ti_data = TIDataModel(
            id=str(uuid.uuid4()),
            task_id="test_task",
            dag_id="test_dag",
            run_id="test_run",
            logical_date="2023-01-01T00:00:00Z",
            try_number=1,
            attempt_number=1,
            state="failed",
            dag_version_id=str(uuid.uuid4()),
        )

        current_time = timezone.utcnow()

        # Create EmailRequest
        email_request = EmailRequest(
            filepath="/path/to/dag.py",
            bundle_name="test_bundle",
            bundle_version="1.0.0",
            ti=ti_data,
            context_from_server=TIRunContext(
                dag_run=DRDataModel(
                    dag_id="test_dag",
                    run_id="test_run",
                    logical_date="2023-01-01T00:00:00Z",
                    data_interval_start=current_time,
                    data_interval_end=current_time,
                    run_after=current_time,
                    start_date=current_time,
                    end_date=None,
                    run_type="manual",
                    state="running",
                    consumed_asset_events=[],
                    partition_key=None,
                ),
                max_tries=2,
            ),
            email_type="failure",
            msg="Task failed",
        )

        # Test serialization
        json_str = email_request.to_json()
        assert "EmailRequest" in json_str
        assert "failure" in json_str

        # Test deserialization
        result = EmailRequest.from_json(json_str)
        assert result == email_request
        assert result.email_type == "failure"
        assert result.ti.task_id == "test_task"

    def test_callback_request_union_with_email_notification(self):
        """Test EmailRequest works in CallbackRequest union type."""
        ti_data = TIDataModel(
            id=str(uuid.uuid4()),
            task_id="test_task",
            dag_id="test_dag",
            run_id="test_run",
            logical_date="2023-01-01T00:00:00Z",
            try_number=1,
            attempt_number=1,
            state="failed",
            dag_version_id=str(uuid.uuid4()),
        )

        current_time = timezone.utcnow()

        context_from_server = TIRunContext(
            dag_run=DRDataModel(
                dag_id="test_dag",
                run_id="test_run",
                logical_date="2023-01-01T00:00:00Z",
                data_interval_start=current_time,
                data_interval_end=current_time,
                run_after=current_time,
                start_date=current_time,
                end_date=None,
                run_type="manual",
                state="running",
                consumed_asset_events=[],
                partition_key=None,
            ),
            max_tries=2,
        )

        email_data = {
            "type": "EmailRequest",
            "filepath": "/path/to/dag.py",
            "bundle_name": "test_bundle",
            "bundle_version": "1.0.0",
            "ti": ti_data.model_dump(),
            "context_from_server": context_from_server.model_dump(),
            "email_type": "retry",
            "msg": "Task retry",
        }

        # Validate as CallbackRequest union
        adapter = TypeAdapter(CallbackRequest)
        callback_request = adapter.validate_python(email_data)

        # Verify it's correctly identified as EmailRequest
        assert isinstance(callback_request, EmailRequest)
        assert callback_request.email_type == "retry"
        assert callback_request.ti.task_id == "test_task"
