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
from unittest import mock

import pytest
import time_machine
from anyio.to_thread import run_sync
from fastapi import Request
from sqlalchemy import event, null, select, update

from airflow._shared.timezones import timezone
from airflow.api_fastapi.execution_api.datamodels.token import TIClaims, TIToken
from airflow.api_fastapi.execution_api.routes import dag_runs
from airflow.api_fastapi.execution_api.security import require_auth
from airflow.models import DagModel
from airflow.models.asset import AssetActive, AssetEvent, AssetModel
from airflow.models.dagbundle import DagBundleModel
from airflow.models.dagrun import DagRun
from airflow.models.team import Team
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.serialization.definitions.dag import SerializedDAG
from airflow.timetables.trigger import CronPartitionTimetable
from airflow.utils.state import DagRunState, State
from airflow.utils.types import DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_assets, clear_db_runs

pytestmark = pytest.mark.db_test


class TestDagRunTrigger:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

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


class TestDagRunDetail:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.mark.parametrize("multi_team", ["False", "True"])
    def test_get_state(self, client, session, dag_maker, multi_team):
        dag_id = "test_dag_id"
        # Named deliberately to check if this routes correctly.
        # See v2026_04_06.test_dag_runs::test_get_previous_dag_run_redirect
        run_id = "previous"

        with dag_maker(dag_id=dag_id, schedule=None, session=session, serialized=True):
            EmptyOperator(task_id="test_task")

        with time_machine.travel(timezone.datetime(2025, 12, 13), tick=False):
            dr = dag_maker.create_dagrun(
                run_id=run_id,
                logical_date=None,
                run_type=DagRunType.MANUAL,
                start_date=timezone.datetime(2023, 1, 2),
                state=DagRunState.SUCCESS,
            )
        dr.clear_number = 3
        dr.triggering_user_name = "test-user"
        dr.partition_key = "2025-12-12"
        dr.partition_date = timezone.datetime(2025, 12, 12)
        session.commit()

        with conf_vars({("core", "multi_team"): multi_team}):
            response = client.get(f"/execution/dag-runs/{dag_id}/{run_id}")
        assert response.url == f"{client.base_url}/execution/dag-runs/test_dag_id/previous"
        assert response.status_code == 200
        assert response.json() == {
            "clear_number": 3,
            "conf": {},
            "consumed_asset_events": [],
            "dag_id": "test_dag_id",
            "data_interval_end": None,
            "data_interval_start": None,
            "end_date": "2025-12-13T00:00:00Z",
            "logical_date": None,
            "partition_key": "2025-12-12",
            "partition_date": "2025-12-12T00:00:00Z",
            "run_after": "2025-12-13T00:00:00Z",
            "run_id": "previous",
            "run_type": "manual",
            "start_date": "2023-01-02T00:00:00Z",
            "state": "success",
            "triggering_user_name": "test-user",
            "note": None,
            "team_name": None,
        }

    @pytest.mark.asyncio
    async def test_get_dag_run_populates_all_response_fields(self, dag_maker, session):
        with dag_maker(dag_id="projection_dag", schedule=None, session=session):
            EmptyOperator(task_id="test_task")
        dag_maker.create_dagrun(run_id="projection_run")
        session.commit()

        with conf_vars({("core", "multi_team"): "True"}):
            result = await dag_runs.get_dag_run("projection_dag", "projection_run")

        assert result.model_fields_set == set(dag_runs.DagRun.model_fields)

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

    @conf_vars({("core", "multi_team"): "True"})
    @mock.patch.object(DagModel, "get_team_name", autospec=True)
    def test_get_team_owned_dag_run(self, mock_get_team_name, client, session, dag_maker, event_loop_queries):
        dag_id = "test_team_owned_dag_run"
        run_id = "test_run"
        bundle_name = "detail-test-bundle"
        with dag_maker(dag_id=dag_id, bundle_name=bundle_name, session=session):
            EmptyOperator(task_id="task")
        dag_maker.create_dagrun(run_id=run_id)

        team = Team(name="detail-test-team")
        bundle = session.get(DagBundleModel, bundle_name)
        bundle.teams.append(team)
        session.commit()

        try:
            event_loop_queries.clear()
            response = client.get(f"/execution/dag-runs/{dag_id}/{run_id}")

            assert response.status_code == 200
            assert response.json()["team_name"] == "detail-test-team"
            assert not event_loop_queries
            mock_get_team_name.assert_not_called()
        finally:
            session.delete(team)
            session.commit()

    @pytest.mark.parametrize(
        ("conf_value", "expected", "offload"),
        [
            pytest.param(null(), None, False, id="sql-null"),
            pytest.param(None, None, False, id="json-null"),
            pytest.param({}, {}, False, id="empty"),
            pytest.param(
                {"nested": ["Hello", {"emoji": "🚀"}]},
                {"nested": ["Hello", {"emoji": "🚀"}]},
                False,
                id="unicode",
            ),
            pytest.param({"v": "x" * 131072}, {"v": "x" * 131072}, True, id="large"),
        ],
    )
    @mock.patch.object(dag_runs, "run_sync", autospec=True)
    def test_get_dag_run_conf(
        self,
        mock_run_sync,
        client,
        session,
        dag_maker,
        async_db_engine,
        event_loop_queries,
        conf_value,
        expected,
        offload,
    ):
        with dag_maker(dag_id="test_conf", session=session):
            pass
        dr = dag_maker.create_dagrun(run_id="test_run")
        session.execute(update(DagRun).where(DagRun.id == dr.id).values(conf=conf_value))
        session.commit()

        pool = async_db_engine.sync_engine.pool
        checked_out = set()
        returned = []

        def checkout(dbapi_connection, connection_record, connection_proxy):
            checked_out.add(connection_record)

        def record_return(dbapi_connection, connection_record):
            checked_out.remove(connection_record)
            returned.append(connection_record)

        async def decode(func, text):
            assert returned
            assert not checked_out
            assert func is json.loads
            assert len(text) > 64 * 1024
            return await run_sync(func, text)

        mock_run_sync.side_effect = decode
        event.listen(pool, "checkout", checkout)
        event.listen(pool, "checkin", record_return)  # codespell:ignore checkin
        try:
            event_loop_queries.clear()
            response = client.get("/execution/dag-runs/test_conf/test_run")
        finally:
            event.remove(pool, "checkin", record_return)  # codespell:ignore checkin
            event.remove(pool, "checkout", checkout)

        assert response.status_code == 200
        assert response.json()["conf"] == expected
        assert not event_loop_queries
        assert mock_run_sync.await_count == int(offload)

    @pytest.mark.parametrize(("dag_id", "run_id"), [("missing", "test_run"), ("test_dag", "missing")])
    def test_dag_run_not_found(self, client, session, dag_maker, dag_id, run_id):
        with dag_maker(dag_id="test_dag", session=session):
            pass
        dag_maker.create_dagrun(run_id="test_run")
        session.commit()

        response = client.get(f"/execution/dag-runs/{dag_id}/{run_id}")
        assert response.status_code == 404
        assert response.json()["detail"] == {
            "reason": "not_found",
            "message": f"Dag run with dag_id '{dag_id}' and run_id '{run_id}' was not found",
        }


@pytest.mark.asyncio
@pytest.mark.parametrize(("length", "offload"), [(65536, False), (65537, True)])
@mock.patch.object(dag_runs, "run_sync", autospec=True, side_effect=run_sync)
async def test_decode_dag_run_conf_character_threshold(mock_run_sync, length, offload):
    conf_text = '{"v":"☃"}'.ljust(length)
    assert await dag_runs._decode_dag_run_conf(conf_text) == {"v": "☃"}
    if offload:
        mock_run_sync.assert_awaited_once_with(json.loads, conf_text)
    else:
        mock_run_sync.assert_not_called()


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
