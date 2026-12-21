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

import json
import re
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from threading import Barrier, Event
from unittest import mock
from uuid import UUID, uuid4

import httpx2
import pytest
import time_machine
from fastapi import HTTPException, Request
from sqlalchemy import delete, event, func, select, update
from uuid6 import uuid7

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.models import DagModel
from airflow.models.asset import AssetActive, AssetEvent, AssetModel
from airflow.models.dag_run_operation import DagRunOperation, cleanup_expired_dag_run_operations
from airflow.models.dagbag import DBDagBag
from airflow.models.dagrun import DagRun
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.sdk.api.client import Client
from airflow.sdk.execution_time.comms import OKResponse
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.timetables.trigger import CronPartitionTimetable
from airflow.utils.state import DagRunState, State
from airflow.utils.types import DagRunType

from tests_common.test_utils.db import clear_db_assets, clear_db_runs

pytestmark = pytest.mark.db_test


def test_trigger_after_success_response_is_lost(client, session, dag_maker):
    dag_id = "test_lost_trigger_response"
    with dag_maker(dag_id=dag_id, session=session, serialized=True):
        EmptyOperator(task_id="test_task")
    session.commit()
    statuses = []

    def send_to_api(request: httpx2.Request) -> httpx2.Response:
        payload = json.loads(request.read())
        response = client.post(request.url.path, json=payload)
        statuses.append(response.status_code)
        if len(statuses) == 1:
            raise httpx2.ReadError("Response lost after server committed", request=request)
        return httpx2.Response(
            status_code=response.status_code, content=response.content, headers=response.headers
        )

    with Client(
        base_url="http://testserver/execution/", token="test", transport=httpx2.MockTransport(send_to_api)
    ) as sdk:
        result = sdk.dag_runs.trigger(dag_id=dag_id, run_id="run_1")

    assert statuses == [204, 204]
    assert result == OKResponse(ok=True)
    assert session.scalar(select(func.count()).select_from(DagRun).where(DagRun.dag_id == dag_id)) == 1


def test_reset_after_success_response_is_lost(client, session, dag_maker):
    dag_id = "test_lost_reset_response"
    with dag_maker(dag_id=dag_id, session=session, serialized=True):
        EmptyOperator(task_id="test_task")
    dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
    session.commit()
    statuses = []

    def send_to_api(request: httpx2.Request) -> httpx2.Response:
        response = client.request(
            request.method,
            request.url.path,
            content=request.read(),
            headers={"content-type": request.headers.get("content-type", "application/json")},
        )
        statuses.append(response.status_code)
        if len(statuses) == 1:
            raise httpx2.ReadError("Response lost after server committed", request=request)
        return httpx2.Response(
            status_code=response.status_code, content=response.content, headers=response.headers
        )

    original_clear = SerializedDAG.clear
    with (
        mock.patch.object(SerializedDAG, "clear", autospec=True, side_effect=original_clear) as clear,
        Client(
            base_url="http://testserver/execution/", token="test", transport=httpx2.MockTransport(send_to_api)
        ) as sdk,
    ):
        result = sdk.dag_runs.trigger(dag_id=dag_id, run_id="run_1", reset_dag_run=True)

    assert statuses == [204, 204]
    assert result == OKResponse(ok=True)
    clear.assert_called_once()


@time_machine.travel("2026-01-15T00:00:00Z", tick=False)
def test_cleanup_expired_dag_run_operations(session):
    old_id, current_id = uuid7(), uuid7()
    now = timezone.utcnow()
    session.add_all(
        [
            DagRunOperation(
                id=old_id, request_hash="a" * 64, status_code=204, created_at=now - timedelta(days=8)
            ),
            DagRunOperation(id=current_id, request_hash="b" * 64, status_code=204, created_at=now),
        ]
    )
    session.commit()

    cleanup_expired_dag_run_operations()
    session.expire_all()

    assert session.get(DagRunOperation, old_id) is None
    assert session.get(DagRunOperation, current_id) is not None
    session.execute(delete(DagRunOperation).where(DagRunOperation.id == current_id))
    session.commit()


@time_machine.travel("2026-01-15T00:00:00Z", tick=False)
def test_cleanup_expired_dag_run_operations_is_batched(session):
    old = timezone.utcnow() - timedelta(days=8)
    records = [
        {"id": uuid7(), "request_hash": "a" * 64, "status_code": 204, "created_at": old} for _ in range(1001)
    ]
    session.execute(DagRunOperation.__table__.insert(), records)
    session.commit()

    cleanup_expired_dag_run_operations()

    assert (
        session.scalar(
            select(func.count()).select_from(DagRunOperation).where(DagRunOperation.created_at == old)
        )
        == 1
    )
    session.execute(delete(DagRunOperation).where(DagRunOperation.created_at == old))
    session.commit()


class TestDagRunTrigger:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize("reset", [False, True])
    @pytest.mark.parametrize("logical_date", [None, "2026-01-01T00:00:00Z"])
    def test_distinct_operations_race_to_create_same_run(
        self, client, session, dag_maker, reset, logical_date
    ):
        if session.get_bind().dialect.name == "sqlite":
            pytest.skip("SQLite serializes writes before the duplicate check")
        dag_id = f"test_distinct_operations_race_{reset}"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        session.commit()
        path = f"/execution/dag-runs/{dag_id}/run_1"
        payloads = [
            {"operation_id": str(uuid7()), "reset_dag_run": reset, "logical_date": logical_date}
            for _ in range(2)
        ]
        barrier = Barrier(2, timeout=20)
        find_duplicate = DagRun.find_duplicate
        original_clear = SerializedDAG.clear

        def synchronized_find(*args, **kwargs):
            result = find_duplicate(*args, **kwargs)
            barrier.wait()
            return result

        with (
            mock.patch.object(DagRun, "find_duplicate", autospec=True, side_effect=synchronized_find),
            mock.patch.object(SerializedDAG, "clear", autospec=True, side_effect=original_clear) as clear,
            ThreadPoolExecutor(max_workers=2) as pool,
        ):
            futures = [pool.submit(client.post, path, json=payload) for payload in payloads]
            responses = [future.result(timeout=40) for future in futures]
            if reset:
                assert [response.status_code for response in responses] == [204, 204]
                clear.assert_called_once()
            else:
                assert sorted(response.status_code for response in responses) == [204, 409]
                conflict = next(response for response in responses if response.status_code == 409)
                assert conflict.json()["detail"]["reason"] == "already_exists"
                clear.assert_not_called()

        for payload, response in zip(payloads, responses):
            replay = client.post(path, json=payload)
            assert replay.status_code == response.status_code
            assert replay.content == response.content
            assert session.get(DagRunOperation, UUID(payload["operation_id"])) is not None

    def test_distinct_run_with_duplicate_logical_date_is_not_reported_as_same_run(
        self, client, session, dag_maker
    ):
        dag_id = "test_distinct_run_duplicate_logical_date"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        session.commit()
        payload = {"operation_id": str(uuid7()), "logical_date": "2026-01-01T00:00:00Z"}
        assert client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload).status_code == 204
        payload["operation_id"] = str(uuid7())
        response = client.post(f"/execution/dag-runs/{dag_id}/run_2", json=payload)
        assert response.status_code == 409
        assert response.json()["detail"]["reason"] != "already_exists"

    @pytest.mark.parametrize("reset", [False, True])
    def test_duplicate_insert_after_stale_lookup(self, client, session, dag_maker, reset):
        dag_id = f"test_duplicate_insert_after_stale_lookup_{reset}"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        payload = {"operation_id": str(uuid7()), "reset_dag_run": reset}
        path = f"/execution/dag-runs/{dag_id}/run_1"
        original_clear = SerializedDAG.clear
        with (
            mock.patch.object(DagRun, "find_duplicate", autospec=True, return_value=None),
            mock.patch.object(SerializedDAG, "clear", autospec=True, side_effect=original_clear) as clear,
        ):
            response = client.post(path, json=payload)
            replay = client.post(path, json=payload)
        assert response.status_code == replay.status_code == (204 if reset else 409)
        assert response.content == replay.content
        if reset:
            clear.assert_called_once()
        else:
            assert response.json()["detail"]["reason"] == "already_exists"
            clear.assert_not_called()

    def test_trigger_operation_replays_success(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_replay"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        session.commit()
        payload = {"operation_id": str(uuid7())}

        first = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
        with mock.patch.object(SerializedDAG, "clear", autospec=True):
            reset = client.post(
                f"/execution/dag-runs/{dag_id}/run_1",
                json={"operation_id": str(uuid7()), "reset_dag_run": True},
            )
        second = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)

        assert reset.status_code == 204
        assert first.status_code == second.status_code == 204
        assert client.post(f"/execution/dag-runs/{dag_id}/run_2", json=payload).status_code == 409

    def test_trigger_operation_replays_conflict(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_conflict"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        payload = {"operation_id": str(uuid7())}

        first = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
        with mock.patch.object(SerializedDAG, "clear", autospec=True):
            reset = client.post(
                f"/execution/dag-runs/{dag_id}/run_1",
                json={"operation_id": str(uuid7()), "reset_dag_run": True},
            )
        second = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)

        assert reset.status_code == 204
        assert first.status_code == second.status_code == 409
        assert first.json() == second.json()

    def test_trigger_operation_replays_missing_dag(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_missing_dag"
        payload = {"operation_id": str(uuid7())}
        first = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        session.commit()

        second = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
        new_operation = client.post(
            f"/execution/dag-runs/{dag_id}/run_1", json={"operation_id": str(uuid7())}
        )
        assert first.status_code == second.status_code == 404
        assert first.json() == second.json()
        assert new_operation.status_code == 204

    def test_trigger_operation_resets_once(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_reset"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        payload = {"operation_id": str(uuid7()), "reset_dag_run": True}

        with mock.patch.object(SerializedDAG, "clear", autospec=True) as clear:
            first = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
            second = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)

        assert first.status_code == second.status_code == 204
        clear.assert_called_once()

    def test_concurrent_trigger_operation_resets_once(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_concurrent"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        payload = {"operation_id": str(uuid7()), "reset_dag_run": True}
        first_inserted = Event()
        second_insert_started = Event()
        release = Event()
        engine = session.get_bind()

        def before_insert(conn, cursor, statement, parameters, context, executemany):
            if (
                statement.lstrip().lower().startswith("insert into dag_run_operation")
                and first_inserted.is_set()
            ):
                second_insert_started.set()

        def after_insert(conn, cursor, statement, parameters, context, executemany):
            if (
                statement.lstrip().lower().startswith("insert into dag_run_operation")
                and not first_inserted.is_set()
            ):
                first_inserted.set()
                if not release.wait(timeout=10):
                    raise TimeoutError("Second request did not reach the operation insert")

        event.listen(engine, "before_cursor_execute", before_insert)
        event.listen(engine, "after_cursor_execute", after_insert)
        original_clear = SerializedDAG.clear
        try:
            with mock.patch.object(
                SerializedDAG, "clear", autospec=True, side_effect=original_clear
            ) as clear:
                with ThreadPoolExecutor(max_workers=2) as pool:
                    first = pool.submit(client.post, f"/execution/dag-runs/{dag_id}/run_1", json=payload)
                    try:
                        assert first_inserted.wait(timeout=10)
                        second = pool.submit(client.post, f"/execution/dag-runs/{dag_id}/run_1", json=payload)
                        assert second_insert_started.wait(timeout=10)
                    finally:
                        release.set()
                    assert first.result(timeout=20).status_code == 204
                    assert second.result(timeout=20).status_code == 204
            clear.assert_called_once()
        finally:
            release.set()
            event.remove(engine, "before_cursor_execute", before_insert)
            event.remove(engine, "after_cursor_execute", after_insert)

    def test_trigger_operation_expires_while_waiting_for_insert(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_expires_during_insert"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        session.commit()
        operation_id = uuid7()
        payload = {"operation_id": str(operation_id)}
        insert_started = Event()
        release = Event()
        engine = session.get_bind()

        def wait_before_insert(conn, cursor, statement, parameters, context, executemany):
            if statement.lstrip().lower().startswith("insert into dag_run_operation"):
                insert_started.set()
                if not release.wait(timeout=10):
                    raise TimeoutError("Operation insert was not released")

        event.listen(engine, "before_cursor_execute", wait_before_insert)
        try:
            deadline = datetime.fromtimestamp(operation_id.time / 1000, tz=UTC) + timedelta(days=7)
            with time_machine.travel(deadline - timedelta(seconds=1), tick=False) as clock:
                with ThreadPoolExecutor(max_workers=1) as pool:
                    response = pool.submit(client.post, f"/execution/dag-runs/{dag_id}/run_1", json=payload)
                    try:
                        assert insert_started.wait(timeout=10)
                        clock.shift(timedelta(seconds=2))
                    finally:
                        release.set()
                    assert response.result(timeout=20).status_code == 410
        finally:
            release.set()
            event.remove(engine, "before_cursor_execute", wait_before_insert)

        session.expire_all()
        assert session.get(DagRunOperation, operation_id) is None
        assert (
            session.scalar(select(DagRun.id).where(DagRun.dag_id == dag_id, DagRun.run_id == "run_1")) is None
        )

    def test_old_reset_replay_after_new_reset(self, client, session, dag_maker):
        dag_id = "test_old_reset_after_new_reset"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        first_payload = {"operation_id": str(uuid7()), "reset_dag_run": True}
        second_payload = {"operation_id": str(uuid7()), "reset_dag_run": True}

        with mock.patch.object(SerializedDAG, "clear", autospec=True) as clear:
            first = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=first_payload)
            second = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=second_payload)
            replay = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=first_payload)

        assert first.status_code == second.status_code == replay.status_code == 204
        assert clear.call_count == 2

    def test_trigger_operation_rolls_back_failed_reset(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_rollback"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        payload = {"operation_id": str(uuid7()), "reset_dag_run": True}
        calls = 0

        def clear_with_failure(*args, **kwargs):
            nonlocal calls
            calls += 1
            if calls == 1:
                kwargs["session"].execute(
                    update(DagRun)
                    .where(DagRun.dag_id == dag_id, DagRun.run_id == "run_1")
                    .values(state=DagRunState.RUNNING)
                )
                raise HTTPException(status_code=400)

        with mock.patch.object(
            SerializedDAG, "clear", autospec=True, side_effect=clear_with_failure
        ) as clear:
            first = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
            second = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
            third = client.post(
                f"/execution/dag-runs/{dag_id}/run_1",
                json={"operation_id": str(uuid7()), "reset_dag_run": True},
            )

        assert first.status_code == 400
        assert second.status_code == 400
        assert first.json() == {"detail": {"reason": "dag_run_clear_failed", "server_detail": "Bad Request"}}
        assert first.json() == second.json()
        assert third.status_code == 204
        assert clear.call_count == 2
        session.expire_all()
        assert session.scalar(select(DagRun.state).where(DagRun.dag_id == dag_id)) == DagRunState.SUCCESS

    def test_trigger_operation_retries_server_failure(self, client, session, dag_maker):
        dag_id = "test_trigger_operation_server_failure"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        payload = {"operation_id": str(uuid7()), "reset_dag_run": True}

        with mock.patch.object(
            SerializedDAG, "clear", autospec=True, side_effect=[HTTPException(status_code=503), None]
        ) as clear:
            first = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)
            second = client.post(f"/execution/dag-runs/{dag_id}/run_1", json=payload)

        assert first.status_code == 503
        assert second.status_code == 204
        assert clear.call_count == 2

    @pytest.mark.parametrize(
        ("offset", "invalid_version", "expected_status"),
        [(timedelta(days=8), False, 410), (timedelta(days=-1), False, 400), (timedelta(), True, 400)],
    )
    def test_trigger_operation_rejects_invalid_id(self, client, offset, invalid_version, expected_status):
        payload = {"operation_id": str(uuid4() if invalid_version else uuid7())}
        with time_machine.travel(timezone.utcnow() + offset):
            response = client.post("/execution/dag-runs/dag/run", json=payload)
        assert response.status_code == expected_status

    def test_old_client_keeps_reset_conflict(self, client, session, dag_maker):
        dag_id = "test_old_client_reset_conflict"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()
        response = client.post(
            f"/execution/dag-runs/{dag_id}/run_1",
            json={"reset_dag_run": True},
            headers={"Airflow-API-Version": "2026-10-30"},
        )
        assert response.status_code == 409

    def test_trigger_dag_run(self, client, session, dag_maker):
        dag_id = "test_trigger_dag_run"
        run_id = "test_run_id"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat(), "conf": {"key1": "value1"}},
        )

        assert response.status_code == 204

        dag_run = session.scalars(select(DagRun).where(DagRun.run_id == run_id)).one()
        assert dag_run.conf == {"key1": "value1"}
        assert dag_run.logical_date == logical_date
        assert dag_run.run_type == DagRunType.OPERATOR_TRIGGERED

    @pytest.mark.parametrize(
        ("key", "conf"),
        [
            ("__classname__", {"__classname__": "builtins.dict", "__version__": 0, "__data__": {}}),
            ("__type", {"nested": [{"__type": "datetime", "__var": 0.0}]}),
        ],
    )
    def test_trigger_dag_run_rejects_reserved_conf_keys(self, client, session, dag_maker, key, conf):
        dag_id = "test_trigger_dag_run_reserved_conf"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        session.commit()

        response = client.post(f"/execution/dag-runs/{dag_id}/test_run_id", json={"conf": conf})

        assert response.status_code == 422
        detail = str(response.json()["detail"])
        assert "reserved serialization keys" in detail
        assert key in detail
        assert session.scalars(select(DagRun).where(DagRun.dag_id == dag_id)).all() == []

    def test_trigger_dag_run_with_partition_key(self, client, session, dag_maker):
        """partition_key accepted when Dag uses a partitioned timetable (happy-path guard)."""
        dag_id = "test_trigger_dag_run_partition_key"
        run_id = "test_run_id"
        logical_date = timezone.datetime(2025, 2, 20)
        partition_key = "2025-02-20T00:00:00"

        with dag_maker(
            dag_id=dag_id,
            schedule=CronPartitionTimetable("0 * * * *", timezone="UTC"),
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="test_task")

        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={
                "logical_date": logical_date.isoformat(),
                "conf": {"key1": "value1"},
                "partition_key": partition_key,
            },
        )

        assert response.status_code == 204

        dag_run = session.scalars(select(DagRun).where(DagRun.run_id == run_id)).one()
        assert dag_run.conf == {"key1": "value1"}
        assert dag_run.logical_date == logical_date
        assert dag_run.partition_key == partition_key

    def test_trigger_dag_run_partition_key_for_non_partitioned_dag(self, client, session, dag_maker):
        """partition_key on a non-partitioned Dag via Execution API must return 400."""
        dag_id = "test_trigger_non_partitioned_partition_key"
        run_id = "test_run_id_np"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={
                "logical_date": logical_date.isoformat(),
                "partition_key": "2025-02-20",
            },
        )

        assert response.status_code == 400
        assert response.json() == {
            "detail": {
                "reason": "not_partitioned",
                "message": f"Dag '{dag_id}' is not a partitioned Dag and does not accept a partition_key.",
            }
        }

    def test_trigger_dag_run_invalid_partition_key(self, client, session, dag_maker):
        """partition_key that the timetable cannot decode must return 400."""
        dag_id = "test_trigger_dag_run_invalid_partition_key"
        run_id = "test_run_id_invalid_pk"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(
            dag_id=dag_id,
            schedule=CronPartitionTimetable("0 * * * *", timezone="UTC"),
            session=session,
            serialized=True,
        ):
            EmptyOperator(task_id="test_task")
        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat(), "partition_key": "not-a-date"},
        )

        assert response.status_code == 400
        detail = response.json()["detail"]
        assert detail["reason"] == "invalid_partition_key"
        assert "does not match the timetable's key_format" in detail["message"]

    def test_trigger_dag_run_dag_not_found(self, client):
        """Test that a DAG that does not exist cannot be triggered."""
        dag_id = "dag_not_found"
        logical_date = timezone.datetime(2025, 2, 20)

        response = client.post(
            f"/execution/dag-runs/{dag_id}/test_run_id", json={"logical_date": logical_date.isoformat()}
        )

        assert response.status_code == 404

    def test_trigger_dag_run_import_error(self, client, session, dag_maker):
        """Test that a DAG with import errors cannot be triggered."""

        dag_id = "test_trigger_dag_run_import_error"
        run_id = "test_run_id"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.execute(update(DagModel).where(DagModel.dag_id == dag_id).values(has_import_errors=True))

        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat()},
        )

        assert response.status_code == 400
        assert response.json() == {
            "detail": {
                "message": (
                    "Dag with dag_id 'test_trigger_dag_run_import_error' "
                    "has import errors and cannot be triggered"
                ),
                "reason": "import_errors",
            }
        }

    def test_trigger_dag_run_denied_run_type(self, client, session, dag_maker):
        """Test that a Dag with denied operator run type cannot be triggered."""
        dag_id = "test_trigger_dag_run_denied"
        run_id = "test_run_id"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.execute(
            update(DagModel).where(DagModel.dag_id == dag_id).values(allowed_run_types=["scheduled"])
        )
        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat()},
        )

        assert response.status_code == 400
        assert response.json() == {
            "detail": {
                "message": f"Dag with dag_id '{dag_id}' does not allow operator-triggered runs",
                "reason": "denied_run_type",
            }
        }

    def test_trigger_dag_run_manual_denied_for_operator(self, client, session, dag_maker):
        """Test that MANUAL-only allowed_run_types rejects operator-triggered runs."""
        dag_id = "test_trigger_dag_run_manual_allowed"
        run_id = "test_run_id"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.execute(
            update(DagModel).where(DagModel.dag_id == dag_id).values(allowed_run_types=["manual"])
        )
        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat()},
        )

        assert response.status_code == 400
        assert response.json() == {
            "detail": {
                "message": f"Dag with dag_id '{dag_id}' does not allow operator-triggered runs",
                "reason": "denied_run_type",
            }
        }

    def test_trigger_dag_run_already_exists(self, client, session, dag_maker):
        """Test that error is raised when a DAG Run already exists."""

        dag_id = "test_trigger_dag_run_already_exists"
        run_id = "test_run_id"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat()},
        )

        assert response.status_code == 204

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat()},
        )

        assert response.status_code == 409
        assert response.json() == {
            "detail": {
                "message": (
                    "A run already exists for Dag 'test_trigger_dag_run_already_exists' "
                    "with run_id 'test_run_id'"
                ),
                "reason": "already_exists",
            }
        }

    @pytest.mark.parametrize("parent_triggering_user_name", ["alice", None])
    def test_trigger_dag_run_inherits_triggering_user_name(
        self, client, exec_app, session, dag_maker, parent_triggering_user_name
    ):
        """Child DAG run inherits triggering_user_name from the calling task's parent run."""
        parent_dag_id = "parent_dag_inherits"
        parent_run_id = "parent_run"
        child_dag_id = "child_dag_inherits"
        child_run_id = "child_run"
        logical_date = timezone.datetime(2025, 2, 20)

        with dag_maker(dag_id=parent_dag_id, session=session, serialized=True):
            EmptyOperator(task_id="trigger_task")
        parent_run = dag_maker.create_dagrun(
            run_id=parent_run_id, triggering_user_name=parent_triggering_user_name
        )
        parent_ti = parent_run.task_instances[0]

        with dag_maker(dag_id=child_dag_id, session=session, serialized=True):
            EmptyOperator(task_id="child_task")
        session.commit()

        async def auth_as_parent_ti(request: Request) -> TIToken:
            return TIToken(id=parent_ti.id, claims=TIClaims(scope="execution"))

        exec_app.dependency_overrides[require_auth] = auth_as_parent_ti
        try:
            response = client.post(
                f"/execution/dag-runs/{child_dag_id}/{child_run_id}",
                json={"logical_date": logical_date.isoformat()},
            )
        finally:
            exec_app.dependency_overrides.pop(require_auth, None)

        assert response.status_code == 204
        child_run = session.scalars(select(DagRun).where(DagRun.run_id == child_run_id)).one()
        assert child_run.triggering_user_name == parent_triggering_user_name

    def test_trigger_dag_run_value_error(self, client, session, dag_maker):
        """Test that error is raised when a DAG Run has ValueError."""

        dag_id = "test_trigger_dag_run_value_error"
        run_id = "manual__{test_run_id}"
        logical_date = timezone.datetime(2026, 5, 22)

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.commit()

        response = client.post(
            f"/execution/dag-runs/{dag_id}/{run_id}",
            json={"logical_date": logical_date.isoformat()},
        )

        detail_message = response.json()["detail"]["message"]
        detail_reason = response.json()["detail"]["reason"]

        pattern = r"The run_id provided '.*' does not match regex pattern '.*' or '.*'"
        assert re.search(pattern, detail_message)
        assert detail_reason == "value_error"
        assert response.status_code == 400


class TestDagRunClear:
    @pytest.mark.parametrize("reset", [False, True], ids=["clear", "trigger-reset"])
    @mock.patch.object(DBDagBag, "get_dag_for_run", autospec=True, return_value=None)
    def test_missing_serialized_dag_error(self, mock_get_dag, client, session, dag_maker, reset):
        dag_id = "test_clear_missing_serialized_dag"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="run_1", state=DagRunState.SUCCESS)
        session.commit()

        path = f"/execution/dag-runs/{dag_id}/run_1"
        if reset:
            response = client.post(path, json={"operation_id": str(uuid7()), "reset_dag_run": True})
            expected = {
                "reason": "dag_run_clear_failed",
                "server_detail": f"The Dag with ID: `{dag_id}` was not found",
            }
        else:
            response = client.post(f"{path}/clear")
            expected = f"The Dag with ID: `{dag_id}` was not found"

        assert response.status_code == 404
        assert response.json() == {"detail": expected}
        mock_get_dag.assert_called_once()

    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_dag_run_clear(self, client, session, dag_maker):
        dag_id = "test_trigger_dag_run_clear"
        run_id = "test_run_id"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        dag_maker.create_dagrun(run_id=run_id, state=DagRunState.SUCCESS)

        session.commit()

        response = client.post(f"/execution/dag-runs/{dag_id}/{run_id}/clear")

        assert response.status_code == 204

        session.expire_all()
        dag_run = session.scalars(select(DagRun).where(DagRun.run_id == run_id)).one()
        assert dag_run.state == DagRunState.QUEUED

    def test_dag_run_import_error(self, client, session, dag_maker):
        """Test that a DAG with import errors cannot be cleared."""

        dag_id = "test_trigger_dag_run_import_error"
        run_id = "test_run_id"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        session.execute(update(DagModel).where(DagModel.dag_id == dag_id).values(has_import_errors=True))

        session.commit()

        response = client.post(f"/execution/dag-runs/{dag_id}/{run_id}/clear")

        assert response.status_code == 400
        assert response.json() == {
            "detail": {
                "message": (
                    "Dag with dag_id 'test_trigger_dag_run_import_error' "
                    "has import errors and cannot be triggered"
                ),
                "reason": "import_errors",
            }
        }

    def test_dag_run_not_found(self, client):
        """Test that a DAG that does not exist cannot be cleared."""
        dag_id = "dag_not_found"
        run_id = "test_run_id"

        response = client.post(f"/execution/dag-runs/{dag_id}/{run_id}/clear")

        assert response.status_code == 404

    def test_dag_run_clear_invokes_resolver(self, client, session, dag_maker):
        """Clearing resolves run_on_latest_version (no explicit override) and forwards it to dag.clear."""
        dag_id = "test_clear_invokes_resolver"
        run_id = "test_run_id"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id=run_id, state=DagRunState.SUCCESS)
        session.commit()

        with (
            mock.patch(
                "airflow.api_fastapi.execution_api.routes.dag_runs.resolve_run_on_latest_version",
                return_value=mock.sentinel.resolved,
            ) as mock_resolver,
            mock.patch.object(SerializedDAG, "clear", autospec=True) as mock_clear,
        ):
            response = client.post(f"/execution/dag-runs/{dag_id}/{run_id}/clear")

        assert response.status_code == 204
        mock_resolver.assert_called_once()
        # First positional arg is the explicit override; operator does not pass one.
        assert mock_resolver.call_args.args[0] is None
        # The resolved value must reach dag.clear, not be silently dropped.
        mock_clear.assert_called_once()
        assert mock_clear.call_args.kwargs["run_id"] == run_id
        assert mock_clear.call_args.kwargs["run_on_latest_version"] is mock.sentinel.resolved
        assert mock_clear.call_args.kwargs["session"] is mock_resolver.call_args.args[2]


class TestDagRunDetail:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_get_state(self, client, session, dag_maker):
        dag_id = "test_dag_id"
        # Named deliberately to check if this routes correctly.
        # See v2026_04_06.test_dag_runs::test_get_previous_dag_run_redirect
        run_id = "previous"

        with dag_maker(dag_id=dag_id, schedule=None, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        with time_machine.travel(timezone.datetime(2025, 12, 13), tick=False):
            dag_maker.create_dagrun(
                run_id=run_id,
                logical_date=None,
                run_type=DagRunType.MANUAL,
                start_date=timezone.datetime(2023, 1, 2),
                state=DagRunState.SUCCESS,
            )
        session.commit()

        response = client.get(f"/execution/dag-runs/{dag_id}/{run_id}")
        assert response.url == f"{client.base_url}/execution/dag-runs/test_dag_id/previous"
        assert response.status_code == 200
        assert response.json() == {
            "clear_number": 0,
            "conf": {},
            "consumed_asset_events": [],
            "dag_id": "test_dag_id",
            "data_interval_end": None,
            "data_interval_start": None,
            "end_date": "2025-12-13T00:00:00Z",
            "logical_date": None,
            "partition_key": None,
            "partition_date": None,
            "run_after": "2025-12-13T00:00:00Z",
            "run_id": "previous",
            "run_type": "manual",
            "start_date": "2023-01-02T00:00:00Z",
            "state": "success",
            "triggering_user_name": None,
            "note": None,
            "team_name": None,
        }

    def test_get_dag_run_has_the_note(self, client, session, dag_maker):
        with dag_maker(dag_id="note_dag", schedule=None, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dr = dag_maker.create_dagrun(run_id="note_run")
        dr.note = "Check the upstream feed"
        session.commit()

        response = client.get("/execution/dag-runs/note_dag/note_run")

        assert response.status_code == 200
        assert response.json()["note"] == "Check the upstream feed"

    def test_get_dag_run_has_the_consumed_asset_events(self, client, session, dag_maker):
        clear_db_assets()
        with dag_maker(dag_id="asset_dag", schedule=None, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dr = dag_maker.create_dagrun(run_id="asset_run")
        asset = AssetModel(name="upstream", uri="s3://bucket/upstream", group="asset", extra={})
        session.add_all([asset, AssetActive.for_asset(asset)])
        session.flush()
        dr.consumed_asset_events.append(
            AssetEvent(asset_id=asset.id, source_dag_id="src", source_run_id="r1", partition_key="p1")
        )
        session.commit()

        response = client.get("/execution/dag-runs/asset_dag/asset_run")
        clear_db_assets()

        assert response.status_code == 200
        [event] = response.json()["consumed_asset_events"]
        assert event["asset"] == {"name": "upstream", "uri": "s3://bucket/upstream", "extra": {}}
        assert (event["source_run_id"], event["partition_key"]) == ("r1", "p1")

    def test_dag_run_not_found(self, client):
        response = client.get("/execution/dag-runs/dag_not_found/test_run_id")
        assert response.status_code == 404


class TestDagRunState:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_get_state(self, client, session, dag_maker):
        dag_id = "test_get_state"
        run_id = "test_run_id"
        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id=run_id, state=DagRunState.SUCCESS)
        session.commit()

        response = client.get(f"/execution/dag-runs/{dag_id}/{run_id}/state")
        assert response.status_code == 200
        assert response.json() == {"state": "success"}

    def test_dag_run_not_found(self, client):
        response = client.get("/execution/dag-runs/dag_not_found/test_run_id/state")
        assert response.status_code == 404


class TestGetDagRunCount:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_get_count_basic(self, client, session, dag_maker):
        with dag_maker("test_dag"):
            pass
        dag_maker.create_dagrun()
        session.commit()

        response = client.get("/execution/dag-runs/count", params={"dag_id": "test_dag"})
        assert response.status_code == 200
        assert response.json() == 1

    def test_get_count_with_states(self, client, session, dag_maker):
        """Test counting DAG runs in specific states."""
        with dag_maker("test_get_count_with_states"):
            pass

        # Create DAG runs with different states
        dag_maker.create_dagrun(
            state=State.SUCCESS, logical_date=timezone.datetime(2025, 1, 1), run_id="test_run_id1"
        )
        dag_maker.create_dagrun(
            state=State.FAILED, logical_date=timezone.datetime(2025, 1, 2), run_id="test_run_id2"
        )
        dag_maker.create_dagrun(
            state=State.RUNNING, logical_date=timezone.datetime(2025, 1, 3), run_id="test_run_id3"
        )
        session.commit()

        response = client.get(
            "/execution/dag-runs/count",
            params={"dag_id": "test_get_count_with_states", "states": [State.SUCCESS, State.FAILED]},
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_logical_dates(self, client, session, dag_maker):
        with dag_maker("test_get_count_with_logical_dates"):
            pass

        date1 = timezone.datetime(2025, 1, 1)
        date2 = timezone.datetime(2025, 1, 2)

        dag_maker.create_dagrun(run_id="test_run_id1", logical_date=date1)
        dag_maker.create_dagrun(run_id="test_run_id2", logical_date=date2)
        session.commit()

        response = client.get(
            "/execution/dag-runs/count",
            params={
                "dag_id": "test_get_count_with_logical_dates",
                "logical_dates": [date1.isoformat(), date2.isoformat()],
            },
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_run_ids(self, client, session, dag_maker):
        with dag_maker("test_get_count_with_run_ids"):
            pass

        dag_maker.create_dagrun(run_id="run1", logical_date=timezone.datetime(2025, 1, 1))
        dag_maker.create_dagrun(run_id="run2", logical_date=timezone.datetime(2025, 1, 2))
        session.commit()

        response = client.get(
            "/execution/dag-runs/count",
            params={"dag_id": "test_get_count_with_run_ids", "run_ids": ["run1", "run2"]},
        )
        assert response.status_code == 200
        assert response.json() == 2

    def test_get_count_with_mixed_states(self, client, session, dag_maker):
        with dag_maker("test_get_count_with_mixed"):
            pass
        dag_maker.create_dagrun(
            state=State.SUCCESS, run_id="runid1", logical_date=timezone.datetime(2025, 1, 1)
        )
        dag_maker.create_dagrun(
            state=State.QUEUED, run_id="runid2", logical_date=timezone.datetime(2025, 1, 2)
        )
        session.commit()

        response = client.get(
            "/execution/dag-runs/count",
            params={"dag_id": "test_get_count_with_mixed", "states": [State.SUCCESS, State.QUEUED]},
        )
        assert response.status_code == 200
        assert response.json() == 2


class TestGetPreviousDagRun:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    def test_get_previous_dag_run_basic(self, client, session, dag_maker):
        """Test getting the previous DAG run without state filtering."""
        dag_id = "test_get_previous_basic"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        # Create multiple DAG runs
        dag_maker.create_dagrun(
            run_id="run1", logical_date=timezone.datetime(2025, 1, 1), state=DagRunState.SUCCESS
        )
        dag_maker.create_dagrun(
            run_id="run2", logical_date=timezone.datetime(2025, 1, 5), state=DagRunState.FAILED
        )
        dag_maker.create_dagrun(
            run_id="run3", logical_date=timezone.datetime(2025, 1, 10), state=DagRunState.SUCCESS
        )
        session.commit()

        # Query for previous DAG run before 2025-01-10
        response = client.get(
            "/execution/dag-runs/previous",
            params={"dag_id": dag_id, "logical_date": timezone.datetime(2025, 1, 10).isoformat()},
        )

        assert response.status_code == 200
        result = response.json()
        assert result["dag_id"] == dag_id
        assert result["run_id"] == "run2"  # Most recent before 2025-01-10
        assert result["state"] == "failed"

    def test_get_previous_dag_run_with_state_filter(self, client, session, dag_maker):
        """Test getting the previous DAG run with state filtering."""
        dag_id = "test_get_previous_with_state"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        # Create multiple DAG runs with different states
        dag_maker.create_dagrun(
            run_id="run1", logical_date=timezone.datetime(2025, 1, 1), state=DagRunState.SUCCESS
        )
        dag_maker.create_dagrun(
            run_id="run2", logical_date=timezone.datetime(2025, 1, 5), state=DagRunState.FAILED
        )
        dag_maker.create_dagrun(
            run_id="run3", logical_date=timezone.datetime(2025, 1, 8), state=DagRunState.SUCCESS
        )
        session.commit()

        # Query for previous successful DAG run before 2025-01-10
        response = client.get(
            "/execution/dag-runs/previous",
            params={
                "dag_id": dag_id,
                "logical_date": timezone.datetime(2025, 1, 10).isoformat(),
                "state": "success",
            },
        )

        assert response.status_code == 200
        result = response.json()
        assert result["dag_id"] == dag_id
        assert result["run_id"] == "run3"  # Most recent successful run before 2025-01-10
        assert result["state"] == "success"

    def test_get_previous_dag_run_no_previous_found(self, client, session, dag_maker):
        """Test getting previous DAG run when none exists returns null."""
        dag_id = "test_get_previous_none"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        # Create only one DAG run - no previous should exist
        dag_maker.create_dagrun(
            run_id="run1", logical_date=timezone.datetime(2025, 1, 1), state=DagRunState.SUCCESS
        )

        response = client.get(
            "/execution/dag-runs/previous?dag_id=test_get_previous_none&logical_date=2025-01-01T00:00:00Z"
        )

        assert response.status_code == 200
        assert response.json() is None  # Should return null

    def test_get_previous_dag_run_no_matching_state(self, client, session, dag_maker):
        """Test getting previous DAG run with state filter that matches nothing returns null."""
        dag_id = "test_get_previous_no_match"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        # Create DAG runs with different states
        dag_maker.create_dagrun(
            run_id="run1", logical_date=timezone.datetime(2025, 1, 1), state=DagRunState.FAILED
        )
        dag_maker.create_dagrun(
            run_id="run2", logical_date=timezone.datetime(2025, 1, 2), state=DagRunState.FAILED
        )

        # Look for previous success but only failed runs exist
        response = client.get(
            "/execution/dag-runs/previous?"
            "dag_id=test_get_previous_no_match&logical_date=2025-01-03T00:00:00Z&state=success"
        )

        assert response.status_code == 200
        assert response.json() is None

    def test_get_previous_dag_run_dag_not_found(self, client, session):
        """Test getting previous DAG run for non-existent DAG returns 404."""
        response = client.get(
            "/execution/dag-runs/previous?dag_id=nonexistent_dag&logical_date=2025-01-01T00:00:00Z"
        )

        assert response.status_code == 200
        assert response.json() is None

    def test_get_previous_dag_run_invalid_state_parameter(self, client, session, dag_maker):
        """Test that invalid state parameter returns 422 validation error."""
        dag_id = "test_get_previous_invalid_state"

        with dag_maker(dag_id=dag_id, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        dag_maker.create_dagrun(
            run_id="run1", logical_date=timezone.datetime(2025, 1, 1), state=DagRunState.SUCCESS
        )
        session.commit()

        response = client.get(
            "/execution/dag-runs/previous?"
            "dag_id=test_get_previous_invalid_state&logical_date=2025-01-02T00:00:00Z&state=invalid_state"
        )

        assert response.status_code == 422
