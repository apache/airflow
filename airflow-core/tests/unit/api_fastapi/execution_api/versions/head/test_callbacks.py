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
from contextlib import contextmanager
from datetime import timedelta
from typing import Any
from unittest import mock

import jwt
import pytest
import time_machine
from pydantic import BaseModel
from sqlalchemy import event, update

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.tokens import JWTValidator
from airflow.api_fastapi.execution_api.app import lifespan
from airflow.api_fastapi.execution_api.datamodels.taskinstance import (
    DagRun as DRDataModel,
    TaskInstance as TIDataModel,
    TIRunContext,
)
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.callbacks.callback_requests import (
    DagCallbackRequest,
    DagRunContext,
    EmailRequest,
    TaskCallbackRequest,
)
from airflow.executors.workloads.callback import EXECUTION_TIMEOUT_KEY
from airflow.models.callback import (
    Callback,
    CallbackFetchMethod,
    CallbackState,
    DagAttributeExecutorCallback,
    ExecutorCallback,
)
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.definitions.callback import SyncCallback
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_callbacks, clear_db_runs

pytestmark = pytest.mark.db_test


def sync_callback():
    """Empty (sync) callable used for unit tests"""
    pass


NOW = timezone.datetime(2026, 10, 22, 12, 0, 0)
WORKER = {"hostname": "worker-1", "pid": 4242, "attempt_id": "01890a5d-ac70-7a5b-b7d5-0dd5b1c7be49"}


@contextmanager
def _interleave_before_callback_update(session, action):
    """Run ``action`` in another session just before the first UPDATE of the callback table."""
    interleaved = False

    def run_before_update(conn, cursor, statement, parameters, context, executemany):
        nonlocal interleaved
        if not interleaved and context.isupdate and context.compiled.statement.table.name == "callback":
            interleaved = True
            with create_session(scoped=False) as scheduler_session:
                action(scheduler_session)

    bind = session.get_bind()
    event.listen(bind, "before_cursor_execute", run_before_update)
    try:
        yield
    finally:
        event.remove(bind, "before_cursor_execute", run_before_update)
    assert interleaved


@pytest.fixture(autouse=True)
def clean_callbacks():
    clear_db_callbacks()
    yield
    clear_db_callbacks()


@pytest.fixture
def queued_callback(session):
    callback = ExecutorCallback(
        callback_def=SyncCallback(sync_callback, kwargs={}),
        fetch_method=CallbackFetchMethod.IMPORT_PATH,
    )
    callback.data |= {"dag_id": "test_dag"}
    callback.heartbeat_supported = True
    callback.state = CallbackState.QUEUED
    session.add(callback)
    session.commit()
    return callback


class TestRunCallback:
    def test_run_is_single_use(self, client, session, queued_callback):
        """First call moves QUEUED -> RUNNING and swaps the token; a replay is rejected with 409."""
        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")

        assert response.status_code == 204
        payload = jwt.decode(response.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert payload["scope"] == "execution"
        assert payload["sub"] == str(queued_callback.id)

        session.expire_all()
        session.refresh(queued_callback)
        assert queued_callback.state == CallbackState.RUNNING

        second = client.patch(f"/execution/callbacks/{queued_callback.id}/run")
        assert second.status_code == 409
        detail = second.json()["detail"]
        assert detail["reason"] == "invalid_state"
        assert detail["previous_state"] == CallbackState.RUNNING

    @pytest.mark.parametrize("heartbeat", [False, True])
    def test_a_second_delivery_learns_whether_the_started_worker_is_monitored(
        self, client, session, queued_callback, heartbeat
    ):
        """A monitored worker lets a duplicate delivery stand down; the scheduler settles a lost one."""
        first = client.patch(
            f"/execution/callbacks/{queued_callback.id}/run",
            json=WORKER,
            headers={"Prefer": "callback-heartbeat"} if heartbeat else {},
        )
        assert first.status_code == 204

        second = client.patch(
            f"/execution/callbacks/{queued_callback.id}/run",
            json={**WORKER, "attempt_id": str(uuid.uuid4())},
        )

        assert second.status_code == 409
        detail = second.json()["detail"]
        assert detail["previous_state"] == CallbackState.RUNNING
        assert detail["worker_is_monitored"] is heartbeat

    @pytest.mark.parametrize("state", [CallbackState.SUCCESS, CallbackState.FAILED, CallbackState.PENDING])
    def test_run_rejects_non_queued_state(self, client, session, queued_callback, state):
        """The token can only be exchanged while the callback is QUEUED."""
        queued_callback.state = state
        session.commit()

        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")
        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "invalid_state"

    def test_run_returns_404_for_nonexistent(self, client):
        """Exchanging a token for an unknown callback returns 404."""
        response = client.patch("/execution/callbacks/00000000-0000-0000-0000-000000000000/run")
        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"

    @time_machine.travel(NOW, tick=False)
    def test_run_records_the_start(self, client, session, queued_callback):
        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")

        assert response.status_code == 204
        session.expire_all()
        assert session.get_one(Callback, queued_callback.id).started_at == NOW

    @pytest.mark.backend("sqlite")
    def test_stuck_in_queued_failure_between_read_and_claim_wins(self, client, session, queued_callback):
        """The scheduler failing a callback stuck in queued leaves the worker nothing to start."""
        callback_id = queued_callback.id

        def fail_stuck_in_queued(scheduler_session):
            # The conditional update SchedulerJobRunner._handle_callbacks_stuck_in_queued issues.
            scheduler_session.execute(
                update(Callback)
                .where(Callback.id == callback_id, Callback.state == CallbackState.QUEUED)
                .values(state=CallbackState.FAILED, output="Callback was in queued state for too long")
            )

        with _interleave_before_callback_update(session, fail_stuck_in_queued):
            response = client.patch(
                f"/execution/callbacks/{callback_id}/run",
                json=WORKER,
                headers={"Prefer": "callback-heartbeat"},
            )

        assert response.status_code == 409
        assert response.json()["detail"]["previous_state"] == CallbackState.FAILED
        assert "Refreshed-API-Token" not in response.headers
        session.refresh(queued_callback)
        assert queued_callback.state == CallbackState.FAILED
        assert queued_callback.started_at is None
        assert queued_callback.state_deadline is None


class TestRunCallbackHeartbeat:
    @time_machine.travel(NOW, tick=False)
    @conf_vars({("scheduler", "task_instance_heartbeat_timeout"): "120"})
    def test_identified_worker_that_asks_gets_a_heartbeat_lease(self, client, session, queued_callback):
        response = client.patch(
            f"/execution/callbacks/{queued_callback.id}/run",
            json=WORKER,
            headers={"Prefer": "callback-heartbeat"},
        )

        assert response.status_code == 204
        assert response.headers["Airflow-Callback-Heartbeat-Timeout"] == "120"
        session.expire_all()
        callback = session.get_one(Callback, queued_callback.id)
        assert callback.state_deadline == NOW + timedelta(seconds=120)
        assert callback.started_by == WORKER

    @pytest.mark.parametrize(
        ("body", "headers"),
        [
            pytest.param(WORKER, {}, id="not-asked"),
            pytest.param(None, {"Prefer": "callback-heartbeat"}, id="unidentified"),
        ],
    )
    def test_no_lease_without_an_identified_worker_that_asks(
        self, client, session, queued_callback, body, headers
    ):
        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run", json=body, headers=headers)

        assert response.status_code == 204
        assert "Airflow-Callback-Heartbeat-Timeout" not in response.headers
        session.expire_all()
        assert session.get_one(Callback, queued_callback.id).state_deadline is None

    @pytest.mark.parametrize(
        "supported", [True, False, None], ids=["supported", "unsupported", "queued-before-the-column"]
    )
    def test_heartbeat_uses_the_recorded_scheduler_capability(
        self, client, session, queued_callback, supported
    ):
        queued_callback.heartbeat_supported = supported
        # The capability lived in ``data`` before the column; it must no longer grant a lease.
        queued_callback.data = {**queued_callback.data, "heartbeat_supported": True}
        session.commit()

        response = client.patch(
            f"/execution/callbacks/{queued_callback.id}/run",
            json=WORKER,
            headers={"Prefer": "callback-heartbeat"},
        )

        assert response.status_code == 204
        assert ("Airflow-Callback-Heartbeat-Timeout" in response.headers) is (supported is True)

    def test_the_same_worker_can_repeat_its_exchange(self, client, session, queued_callback):
        """A worker can retry a lost exchange response without moving the callback's original start."""
        url = f"/execution/callbacks/{queued_callback.id}/run"

        with time_machine.travel(NOW, tick=False) as clock:
            first = client.patch(url, json=WORKER, headers={"Prefer": "callback-heartbeat"})
            clock.shift(timedelta(seconds=30))
            retried = client.patch(url, json=WORKER)

        assert first.status_code == retried.status_code == 204
        assert (
            first.headers["Airflow-Callback-Heartbeat-Timeout"]
            == retried.headers["Airflow-Callback-Heartbeat-Timeout"]
        )
        payload = jwt.decode(retried.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert payload["sub"] == str(queued_callback.id)
        assert payload["scope"] == "execution"
        session.expire_all()
        callback = session.get_one(Callback, queued_callback.id)
        assert callback.state == CallbackState.RUNNING
        assert callback.started_by == WORKER
        assert callback.started_at == NOW
        # The retry renews the lease from its own time.
        assert callback.state_deadline == NOW + timedelta(seconds=30) + timedelta(
            seconds=int(first.headers["Airflow-Callback-Heartbeat-Timeout"])
        )

    def test_repeated_exchange_without_a_lease_gets_none(self, client, session, queued_callback):
        url = f"/execution/callbacks/{queued_callback.id}/run"
        client.patch(url, json=WORKER)

        retried = client.patch(url, json=WORKER, headers={"Prefer": "callback-heartbeat"})

        assert retried.status_code == 204
        assert "Airflow-Callback-Heartbeat-Timeout" not in retried.headers
        session.expire_all()
        assert session.get_one(Callback, queued_callback.id).state_deadline is None

    @pytest.mark.parametrize(
        "retry_body",
        [
            pytest.param(None, id="unidentified"),
            pytest.param({**WORKER, "hostname": "worker-2"}, id="other-host"),
            pytest.param(
                {**WORKER, "attempt_id": "01890a5d-ac70-7a5b-b7d5-0dd5b1c7be50"},
                id="redelivered-to-the-same-process",
            ),
        ],
    )
    def test_any_other_exchange_of_a_started_callback_is_refused(self, client, queued_callback, retry_body):
        """A second delivery of the workload must not run the callback again."""
        url = f"/execution/callbacks/{queued_callback.id}/run"
        client.patch(url, json=WORKER)

        response = client.patch(url, json=retry_body) if retry_body else client.patch(url)

        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "invalid_state"


class TestHeartbeatCallback:
    @time_machine.travel(NOW, tick=False)
    @conf_vars({("scheduler", "task_instance_heartbeat_timeout"): "120"})
    def test_heartbeat_renews_the_lease(self, client, session, queued_callback):
        queued_callback.state = CallbackState.RUNNING
        queued_callback.state_deadline = NOW + timedelta(seconds=5)
        session.commit()

        response = client.put(f"/execution/callbacks/{queued_callback.id}/heartbeat")

        assert response.status_code == 204
        session.refresh(queued_callback)
        assert queued_callback.state_deadline == NOW + timedelta(seconds=120)

    @pytest.mark.parametrize(
        ("state", "lease"),
        [
            pytest.param(CallbackState.RUNNING, None, id="unmonitored"),
            pytest.param(CallbackState.SUCCESS, NOW, id="terminal"),
            pytest.param(CallbackState.QUEUED, NOW, id="not-started"),
        ],
    )
    def test_heartbeat_cannot_extend_an_unmonitored_or_settled_callback(
        self, client, session, queued_callback, state, lease
    ):
        queued_callback.state = state
        queued_callback.state_deadline = lease
        session.commit()

        response = client.put(f"/execution/callbacks/{queued_callback.id}/heartbeat")

        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "invalid_state"
        session.refresh(queued_callback)
        assert queued_callback.state_deadline == lease

    def test_heartbeat_cannot_extend_a_dag_attribute_callbacks_report_window(self, client, session):
        callback = _add_dag_attribute_callback(
            session, DagCallbackRequest(**REQUEST_FIELDS, dag_id="test_dag", run_id="test_run")
        )
        callback.state_deadline = NOW
        session.commit()

        response = client.put(f"/execution/callbacks/{callback.id}/heartbeat")

        assert response.status_code == 409
        session.refresh(callback)
        assert callback.state_deadline == NOW

    def test_returns_404_for_nonexistent(self, client):
        response = client.put("/execution/callbacks/00000000-0000-0000-0000-000000000000/heartbeat")

        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"


@pytest.fixture
def make_running_callback(session):
    """Build a callback already in RUNNING, the only state the state endpoint accepts."""

    def _make():
        callback = ExecutorCallback(
            callback_def=SyncCallback(sync_callback, kwargs={}),
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
        )
        callback.data["dag_id"] = "test_dag"
        callback.state = CallbackState.RUNNING
        session.add(callback)
        session.commit()
        return callback

    return _make


@pytest.fixture
def running_callback(make_running_callback):
    return make_running_callback()


@pytest.fixture
def other_callback(make_running_callback):
    """A second, unrelated callback, so a token can name a real id that is not this one."""
    return make_running_callback()


class TestUpdateCallbackState:
    @pytest.mark.backend("sqlite")
    def test_late_success_keeps_the_schedulers_failure(self, client, session, running_callback):
        """A worker reporting after the scheduler failed its lapsed lease can't overwrite the failure."""
        callback_id = running_callback.id

        def fail_in_scheduler(scheduler_session):
            scheduler_session.execute(
                update(Callback)
                .where(Callback.id == callback_id, Callback.state == CallbackState.RUNNING)
                .values(state=CallbackState.FAILED, state_deadline=None, output="worker timed out")
            )

        with _interleave_before_callback_update(session, fail_in_scheduler):
            response = client.patch(
                f"/execution/callbacks/{callback_id}/state",
                json={"state": "success", "output": "late success"},
            )

        assert response.status_code == 409
        assert response.json()["detail"]["previous_state"] == CallbackState.FAILED
        session.refresh(running_callback)
        assert (running_callback.state, running_callback.output) == (CallbackState.FAILED, "worker timed out")

    @pytest.mark.parametrize(
        ("state", "output"),
        [
            pytest.param("success", None, id="success-without-output"),
            pytest.param("success", "all good", id="success-with-output"),
            pytest.param("failed", "exited with code 3", id="failed-with-output"),
        ],
    )
    def test_running_callback_reaches_its_terminal_state(
        self, client, session, running_callback, state, output
    ):
        running_callback.state_deadline = NOW + timedelta(minutes=1)
        session.commit()
        body = {"state": state}
        if output is not None:
            body["output"] = output

        response = client.patch(f"/execution/callbacks/{running_callback.id}/state", json=body)

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == state
        assert running_callback.state_deadline is None
        assert running_callback.output == output

    def test_output_is_left_alone_when_omitted(self, client, session, running_callback):
        running_callback.output = "captured earlier"
        session.commit()

        response = client.patch(f"/execution/callbacks/{running_callback.id}/state", json={"state": "failed"})

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.output == "captured earlier"

    @pytest.mark.parametrize(
        "state",
        [CallbackState.QUEUED, CallbackState.PENDING, CallbackState.FAILED],
    )
    def test_only_a_running_callback_can_be_reported(self, client, session, running_callback, state):
        """A row that is neither RUNNING nor already in the reported state is refused."""
        running_callback.state = state
        session.commit()

        response = client.patch(
            f"/execution/callbacks/{running_callback.id}/state", json={"state": "success"}
        )

        assert response.status_code == 409
        detail = response.json()["detail"]
        assert detail["reason"] == "invalid_state"
        assert detail["previous_state"] == state

        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == state

    @pytest.mark.parametrize("state", [CallbackState.SUCCESS, CallbackState.FAILED])
    def test_repeat_report_of_the_same_state_is_accepted(self, client, session, running_callback, state):
        """A retry after a lost response must not look like a failure to the supervisor."""
        running_callback.state = state
        running_callback.output = "reported on the first attempt"
        session.commit()

        response = client.patch(
            f"/execution/callbacks/{running_callback.id}/state",
            json={"state": str(state), "output": "reported on the first attempt"},
        )

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == state
        assert running_callback.output == "reported on the first attempt"

    def test_repeat_report_replaces_output_written_by_the_scheduler(self, client, session, running_callback):
        """The scheduler can reach FAILED first with a placeholder; the real output still wins."""
        running_callback.state = CallbackState.FAILED
        running_callback.output = "Execution failed"
        session.commit()

        response = client.patch(
            f"/execution/callbacks/{running_callback.id}/state",
            json={"state": "failed", "output": "exited with code 3"},
        )

        assert response.status_code == 204
        session.expire_all()
        session.refresh(running_callback)
        assert running_callback.state == CallbackState.FAILED
        assert running_callback.output == "exited with code 3"

    def test_returns_404_for_nonexistent(self, client):
        response = client.patch(
            "/execution/callbacks/00000000-0000-0000-0000-000000000000/state",
            json={"state": "success"},
        )
        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"

    @pytest.mark.parametrize(
        "body",
        [
            pytest.param({"state": "running"}, id="non-terminal-state"),
            pytest.param({"state": "success", "extra": "nope"}, id="unknown-field"),
            pytest.param({}, id="missing-state"),
        ],
    )
    def test_rejects_a_malformed_payload(self, client, running_callback, body):
        response = client.patch(f"/execution/callbacks/{running_callback.id}/state", json=body)
        assert response.status_code == 422


DAG_RUN = DRDataModel(
    dag_id="test_dag",
    run_id="test_run",
    logical_date=NOW,
    data_interval_start=NOW,
    data_interval_end=NOW,
    run_after=NOW,
    start_date=NOW,
    end_date=None,
    run_type=DagRunType.MANUAL,
    state=DagRunState.FAILED,
    consumed_asset_events=[],
    partition_key=None,
)
TI = TIDataModel(
    id=uuid.UUID("01890a5d-ac70-7a5b-b7d5-0dd5b1c7be47"),
    dag_id="test_dag",
    task_id="test_task",
    run_id="test_run",
    try_number=1,
    dag_version_id=uuid.UUID("01890a5d-ac70-7a5b-b7d5-0dd5b1c7be48"),
)
TI_CONTEXT = TIRunContext(dag_run=DAG_RUN, max_tries=2, variables=[], connections=[], xcom_keys_to_clear=[])
REQUEST_FIELDS: dict[str, Any] = {"filepath": "test_dag.py", "bundle_name": "testing", "bundle_version": None}


def _add_dag_attribute_callback(session, request, state=CallbackState.RUNNING, **data) -> Callback:
    """Store a Dag processor callback request to run on an executor."""
    callback = DagAttributeExecutorCallback(request)
    callback.data |= data
    callback.state = state
    session.add(callback)
    session.commit()
    return callback


class TestRunDagAttributeCallback:
    @time_machine.travel(NOW, tick=False)
    @conf_vars({("execution_api", "jwt_expiration_time"): "600"})
    @pytest.mark.parametrize(
        ("data", "expected_deadline", "expected_lifetime"),
        [
            pytest.param({EXECUTION_TIMEOUT_KEY: 3600}, NOW + timedelta(seconds=5400), 5400, id="timeout"),
            pytest.param({}, None, 600, id="no-timeout"),
        ],
    )
    def test_is_held_to_its_report_window_instead_of_a_heartbeat(
        self, client, session, data, expected_deadline, expected_lifetime
    ):
        """A Dag-attribute callback doesn't heartbeat, so its token lasts until it must report."""
        callback = _add_dag_attribute_callback(
            session,
            DagCallbackRequest(**REQUEST_FIELDS, dag_id="test_dag", run_id="test_run"),
            state=CallbackState.QUEUED,
            **data,
        )
        callback.heartbeat_supported = True
        session.commit()
        url = f"/execution/callbacks/{callback.id}/run"

        first = client.patch(url, json=WORKER, headers={"Prefer": "callback-heartbeat"})
        retried = client.patch(url, json=WORKER, headers={"Prefer": "callback-heartbeat"})

        assert first.status_code == retried.status_code == 204
        assert "Airflow-Callback-Heartbeat-Timeout" not in first.headers
        assert "Airflow-Callback-Heartbeat-Timeout" not in retried.headers
        payload = jwt.decode(first.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert payload["exp"] - payload["iat"] == expected_lifetime
        session.expire_all()
        assert session.get_one(Callback, callback.id).state_deadline == expected_deadline

    @conf_vars({("execution_api", "jwt_expiration_time"): "600"})
    def test_import_path_callback_ignores_an_execution_timeout(self, client, session, queued_callback):
        queued_callback.data = {**queued_callback.data, EXECUTION_TIMEOUT_KEY: 3600}
        session.commit()

        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")

        assert response.status_code == 204
        payload = jwt.decode(response.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert payload["exp"] - payload["iat"] == 600
        session.expire_all()
        assert session.get_one(Callback, queued_callback.id).state_deadline is None


class TestRunCallbackIdentityClaims:
    @pytest.fixture(autouse=True)
    def _clean_runs(self):
        clear_db_runs()
        yield
        clear_db_runs()

    @pytest.mark.parametrize("kind", ["deadline", "dag-attribute"])
    def test_run_signs_the_dag_run_and_bundle_of_the_callback(self, client, session, dag_maker, kind):
        with dag_maker("test_dag", session=session):
            EmptyOperator(task_id="test_task")
        dag_run = dag_maker.create_dagrun(run_id="test_run")
        if kind == "deadline":
            callback = ExecutorCallback(SyncCallback(sync_callback), CallbackFetchMethod.IMPORT_PATH)
            callback.data["dag_id"] = "test_dag"
            callback.bundle_name = "testing"
        else:
            callback = DagAttributeExecutorCallback(
                DagCallbackRequest(**REQUEST_FIELDS, dag_id="test_dag", run_id="test_run")
            )
        callback.set_dag_run(dag_run)
        callback.state = CallbackState.QUEUED
        session.add(callback)
        session.commit()

        response = client.patch(f"/execution/callbacks/{callback.id}/run")

        assert response.status_code == 204
        claims = jwt.decode(response.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert claims["typ"] == "callback"
        assert claims["dag_id"] == "test_dag"
        assert claims["run_id"] == "test_run"
        assert claims["bundle_name"] == "testing"

    def test_run_omits_identity_the_callback_does_not_have(self, client, queued_callback):
        response = client.patch(f"/execution/callbacks/{queued_callback.id}/run")

        assert response.status_code == 204
        claims = jwt.decode(response.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert claims["typ"] == "callback"
        assert claims["dag_id"] == "test_dag"
        assert "run_id" not in claims
        assert "bundle_name" not in claims

    @pytest.mark.parametrize(
        "request_",
        [
            pytest.param(
                DagCallbackRequest(**REQUEST_FIELDS, dag_id="test_dag", run_id="test_run"), id="dag"
            ),
            pytest.param(TaskCallbackRequest(**REQUEST_FIELDS, ti=TI), id="task"),
            pytest.param(EmailRequest(**REQUEST_FIELDS, ti=TI, context_from_server=TI_CONTEXT), id="email"),
            pytest.param(None, id="deadline"),
        ],
    )
    @pytest.mark.parametrize(
        ("replacement_dag_id", "replacement_run_id"),
        [
            pytest.param("other_dag", "test_run", id="another-dag"),
            pytest.param("test_dag", "another_run", id="another-run-of-the-same-dag"),
        ],
    )
    @time_machine.travel(NOW, tick=False)
    def test_reused_dag_run_primary_key_does_not_change_callback_identity_or_previous_run(
        self, client, session, request_, replacement_dag_id, replacement_run_id
    ):
        previous = DagRun(
            dag_id=replacement_dag_id,
            run_id="previous_run",
            logical_date=NOW - timedelta(days=1),
            start_date=NOW - timedelta(days=1),
            run_type=DagRunType.MANUAL,
            state=DagRunState.SUCCESS,
        )
        original = DagRun(
            dag_id="test_dag",
            run_id="test_run",
            logical_date=NOW,
            run_type=DagRunType.MANUAL,
            state=DagRunState.FAILED,
        )
        session.add_all([previous, original])
        session.flush()
        original_id = original.id
        if request_ is None:
            callback = ExecutorCallback(SyncCallback(sync_callback), CallbackFetchMethod.IMPORT_PATH)
            callback.state = CallbackState.QUEUED
            callback.data["kwargs"] = {
                "context": {"dag_run": {"dag_id": "test_dag", "dag_run_id": "test_run"}}
            }
            session.add(callback)
        else:
            callback = _add_dag_attribute_callback(session, request_, state=CallbackState.QUEUED)
        # Stored by a scheduler from before the Dag run link: only the run's primary key.
        callback.data = {**callback.data, "dag_id": "test_dag", "dag_run_id": original_id}
        session.delete(original)
        session.commit()

        replacement = DagRun(
            dag_id=replacement_dag_id,
            run_id=replacement_run_id,
            logical_date=NOW,
            run_type=DagRunType.MANUAL,
            state=DagRunState.FAILED,
        )
        # Explicit reuse exercises SQLite's allocation behavior on every supported test database.
        replacement.id = original_id
        session.add(replacement)
        session.commit()

        response = client.patch(f"/execution/callbacks/{callback.id}/run")

        assert response.status_code == 204
        claims = jwt.decode(response.headers["Refreshed-API-Token"], options={"verify_signature": False})
        assert claims["dag_id"] == "test_dag"
        assert "run_id" not in claims

        response = client.get(f"/execution/callbacks/{callback.id}/previous-successful-dagrun")

        assert response.status_code == 200
        assert response.json() == {
            "data_interval_start": None,
            "data_interval_end": None,
            "start_date": None,
            "end_date": None,
        }


class TestGetCallbackContext:
    @pytest.mark.parametrize("multi_team", [True, False])
    def test_task_context_includes_the_callback_team(self, client, session, multi_team):
        bundle = DagBundleModel(name=f"callback-context-bundle-{multi_team}")
        bundle.teams.append(Team(name=f"callback_context_{int(multi_team)}"))
        session.add(bundle)
        request = TaskCallbackRequest(
            **{**REQUEST_FIELDS, "bundle_name": bundle.name},
            ti=TI,
            task_callback_type=TaskInstanceState.FAILED,
        )
        callback = _add_dag_attribute_callback(session, request)
        try:
            with conf_vars({("core", "multi_team"): str(multi_team)}):
                response = client.get(f"/execution/callbacks/{callback.id}/context")
            assert response.status_code == 200
            assert response.json()["context"]["ti_context"] is None
            assert response.json()["team_name"] == (bundle.teams[0].name if multi_team else None)
        finally:
            team = bundle.teams[0]
            session.delete(bundle)
            session.delete(team)
            session.commit()

    @pytest.mark.parametrize(
        ("request_", "expected_context"),
        [
            pytest.param(
                DagCallbackRequest(
                    **REQUEST_FIELDS,
                    dag_id="test_dag",
                    run_id="test_run",
                    context_from_server=DagRunContext(dag_run=DAG_RUN, last_ti=TI),
                    msg="task_failure",
                ),
                {
                    "type": "DagCallback",
                    "dag_id": "test_dag",
                    "run_id": "test_run",
                    "is_failure_callback": True,
                    "msg": "task_failure",
                    "dag_run": DAG_RUN,
                    "last_ti": TI,
                },
                id="dag-failure",
            ),
            pytest.param(
                DagCallbackRequest(
                    **REQUEST_FIELDS, dag_id="test_dag", run_id="test_run", is_failure_callback=False
                ),
                {
                    "type": "DagCallback",
                    "dag_id": "test_dag",
                    "run_id": "test_run",
                    "is_failure_callback": False,
                    "msg": None,
                    "dag_run": None,
                    "last_ti": None,
                },
                id="dag-success-without-run-context",
            ),
            pytest.param(
                TaskCallbackRequest(
                    **REQUEST_FIELDS,
                    ti=TI,
                    task_callback_type=TaskInstanceState.UP_FOR_RETRY,
                    context_from_server=TI_CONTEXT,
                    msg="heartbeat timeout",
                ),
                {
                    "type": "TaskCallback",
                    "ti": TI,
                    "task_callback_type": "up_for_retry",
                    "msg": "heartbeat timeout",
                    "ti_context": TI_CONTEXT,
                },
                id="task-retry",
            ),
            pytest.param(
                EmailRequest(**REQUEST_FIELDS, ti=TI, email_type="retry", context_from_server=TI_CONTEXT),
                {
                    "type": "EmailCallback",
                    "ti": TI,
                    "email_type": "retry",
                    "msg": None,
                    "ti_context": TI_CONTEXT,
                },
                id="email-retry",
            ),
        ],
    )
    def test_returns_the_context_of_the_stored_request(self, client, session, request_, expected_context):
        callback = _add_dag_attribute_callback(session, request_)

        response = client.get(f"/execution/callbacks/{callback.id}/context")

        assert response.status_code == 200
        context = response.json()["context"]
        assert context.keys() == expected_context.keys()
        for key, expected in expected_context.items():
            if isinstance(expected, BaseModel):
                assert type(expected).model_validate(context[key]) == expected
            else:
                assert context[key] == expected

    @pytest.mark.parametrize(
        "state", [CallbackState.QUEUED, CallbackState.SUCCESS, CallbackState.FAILED, CallbackState.PENDING]
    )
    def test_only_a_running_callback_reads_its_context(self, client, session, state):
        callback = _add_dag_attribute_callback(
            session, DagCallbackRequest(**REQUEST_FIELDS, dag_id="test_dag", run_id="test_run"), state=state
        )

        response = client.get(f"/execution/callbacks/{callback.id}/context")

        assert response.status_code == 409
        assert response.json()["detail"]["reason"] == "invalid_state"

    def test_import_path_callback_has_no_context(self, client, session, queued_callback):
        queued_callback.state = CallbackState.RUNNING
        session.commit()

        response = client.get(f"/execution/callbacks/{queued_callback.id}/context")

        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "no_context"

    def test_returns_404_for_nonexistent(self, client):
        response = client.get("/execution/callbacks/00000000-0000-0000-0000-000000000000/context")

        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"


class TestGetPreviousSuccessfulDagRun:
    @pytest.fixture(autouse=True)
    def _clean_runs(self):
        clear_db_runs()
        yield
        clear_db_runs()

    def test_returns_the_last_successful_run_before_the_callbacks_own(self, client, session, dag_maker):
        with dag_maker("test_dag", session=session):
            EmptyOperator(task_id="test_task")
        for day, state in ((17, DagRunState.SUCCESS), (18, DagRunState.SUCCESS), (19, DagRunState.FAILED)):
            dag_run = dag_maker.create_dagrun(
                run_id=f"run_{day}",
                logical_date=timezone.datetime(2025, 1, day),
                run_type=DagRunType.SCHEDULED,
                state=state,
                start_date=timezone.datetime(2025, 1, day, 0, 30),
                session=session,
            )
            dag_run.end_date = timezone.datetime(2025, 1, day, 1)
        callback = DagAttributeExecutorCallback(
            DagCallbackRequest(**REQUEST_FIELDS, dag_id="test_dag", run_id="run_19")
        )
        callback.set_dag_run(dag_run)
        callback.state = CallbackState.RUNNING
        session.add(callback)
        session.commit()

        response = client.get(f"/execution/callbacks/{callback.id}/previous-successful-dagrun")

        assert response.status_code == 200
        assert response.json() == {
            "data_interval_start": "2025-01-18T00:00:00Z",
            "data_interval_end": "2025-01-19T00:00:00Z",
            "start_date": "2025-01-18T00:30:00Z",
            "end_date": "2025-01-18T01:00:00Z",
        }

    def test_a_callback_without_a_dag_run_has_no_previous_run(self, client, queued_callback):
        response = client.get(f"/execution/callbacks/{queued_callback.id}/previous-successful-dagrun")

        assert response.status_code == 200
        assert response.json() == {
            "data_interval_start": None,
            "data_interval_end": None,
            "start_date": None,
            "end_date": None,
        }

    def test_returns_404_for_nonexistent(self, client):
        response = client.get(
            "/execution/callbacks/00000000-0000-0000-0000-000000000000/previous-successful-dagrun"
        )

        assert response.status_code == 404
        assert response.json()["detail"]["reason"] == "not_found"


@pytest.fixture
def _use_real_jwt_bearer(exec_app):
    """Remove the mock require_auth override so the real JWT validation runs end-to-end."""
    exec_app.dependency_overrides.pop(require_auth, None)


@pytest.mark.usefixtures("_use_real_jwt_bearer")
@pytest.mark.parametrize(
    ("token_sub", "token_scope", "expected_status"),
    [
        pytest.param("self", "callback", 204, id="callback-token-matching-sub-accepted"),
        pytest.param(
            "11111111-1111-1111-1111-111111111111",
            "callback",
            403,
            id="callback-token-for-other-callback-rejected",
        ),
        pytest.param("self", "execution", 403, id="execution-scope-token-rejected"),
    ],
)
def test_run_validates_token_scope_and_sub(client, queued_callback, token_sub, token_scope, expected_status):
    """The exchange endpoint only accepts a callback-scope JWT whose sub is this callback's id."""
    sub = str(queued_callback.id) if token_sub == "self" else token_sub
    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": sub,
        "scope": token_scope,
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    resp = client.patch(f"/execution/callbacks/{queued_callback.id}/run")
    assert resp.status_code == expected_status, resp.json()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
@pytest.mark.parametrize(
    ("token_sub", "token_scope", "expected_status"),
    [
        pytest.param("self", "execution", 204, id="execution-token-matching-sub-accepted"),
        pytest.param("other", "execution", 403, id="execution-token-for-other-callback-rejected"),
        pytest.param(
            "00000000-0000-0000-0000-000000000000",
            "execution",
            404,
            id="execution-token-for-unknown-subject-rejected",
        ),
        pytest.param("self", "callback", 403, id="callback-scope-token-rejected"),
    ],
)
@pytest.mark.parametrize("path", ["state", "heartbeat"])
def test_worker_updates_validate_token_scope_and_sub(
    client, session, running_callback, other_callback, token_sub, token_scope, expected_status, path
):
    """
    Reporting state needs the execution token minted by /run, not the admission ticket.

    A callback-scope token is refused here, which is the point of the swap: the single-use
    ticket buys one transition into RUNNING and nothing else.

    The two rejected execution-token cases differ by design. A sub naming another *existing*
    callback clears the live-attempt admission check and is then refused 403 by ``cb:self``,
    while a sub naming nothing at all is refused 404 by the admission check itself, which runs
    first because the parent ``authenticated_router`` declares ``require_auth`` with no scopes
    and FastAPI resolves the outermost dependency before the ``cb:self`` one.
    """
    subs = {"self": str(running_callback.id), "other": str(other_callback.id)}
    sub = subs.get(token_sub, token_sub)
    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": sub,
        "scope": token_scope,
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    if path == "heartbeat":
        running_callback.state_deadline = timezone.utcnow() + timedelta(minutes=5)
        session.commit()
        resp = client.put(f"/execution/callbacks/{running_callback.id}/heartbeat")
    else:
        resp = client.patch(f"/execution/callbacks/{running_callback.id}/state", json={"state": "success"})
    assert resp.status_code == expected_status, resp.json()


@pytest.mark.usefixtures("_use_real_jwt_bearer")
@pytest.mark.parametrize(
    ("token_sub", "token_scope", "expected_status"),
    [
        pytest.param("self", "execution", 200, id="execution-token-matching-sub-accepted"),
        pytest.param("other", "execution", 403, id="execution-token-for-other-callback"),
        pytest.param("self", "callback", 403, id="unexchanged-callback-token-rejected"),
    ],
)
@pytest.mark.parametrize("path", ["context", "previous-successful-dagrun"])
def test_context_requires_the_exchanged_token(client, session, token_sub, token_scope, expected_status, path):
    """Only the execution token a callback exchanged for reads its context."""
    request = DagCallbackRequest(**REQUEST_FIELDS, dag_id="test_dag", run_id="test_run")
    callback = _add_dag_attribute_callback(session, request)
    other_callback = _add_dag_attribute_callback(session, request)
    validator = mock.AsyncMock(spec=JWTValidator)
    validator.avalidated_claims.return_value = {
        "sub": str(callback.id if token_sub == "self" else other_callback.id),
        "scope": token_scope,
        "exp": 9999999999,
        "iat": 1000000000,
        "nbf": 1000000000,
    }
    lifespan.registry.register_value(JWTValidator, validator)

    resp = client.get(f"/execution/callbacks/{callback.id}/{path}")
    assert resp.status_code == expected_status, resp.json()
