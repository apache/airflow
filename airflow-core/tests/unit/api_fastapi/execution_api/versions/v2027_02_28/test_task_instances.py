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

from datetime import timedelta
from unittest import mock

import pytest
from sqlalchemy import select, update

from airflow.api_fastapi.execution_api.routes import task_instances as task_instances_route
from airflow.api_fastapi.execution_api.versions.v2027_02_28 import (
    get_mapped_task_need_newer_client_message,
    is_mapped_arg_binding,
)
from airflow.models import TaskInstance
from airflow.models.log import Log
from airflow.sdk import Asset, Param, result, task, task_group
from airflow.utils.state import State

from tests_common.test_utils.db import clear_db_runs

pytestmark = pytest.mark.db_test

RUN_PATCH_BODY = {
    "state": "running",
    "hostname": "h",
    "unixname": "u",
    "pid": 1,
    "start_date": "2024-09-30T12:00:00Z",
}


@pytest.fixture
def old_ver_client(client):
    """The Execution API version before 2027-02-28."""
    client.headers["Airflow-API-Version"] = "2026-10-30"
    return client


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_execution_timeout_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("execution_timeout" in context) == (version == "2027-02-28")


class TestExecutionTimeoutBackwardCompat:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture
    def stub_ti(self, dag_maker):
        with dag_maker("test_execution_timeout_compat_dag", serialized=True):

            @task.stub(execution_timeout=timedelta(seconds=90))
            def sleeper(): ...

            sleeper()

        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.flush()
        return ti

    def test_old_version_strips_execution_timeout(self, old_ver_client, stub_ti):
        response = old_ver_client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert "execution_timeout" not in response.json()

    def test_head_version_includes_execution_timeout(self, client, stub_ti):
        response = client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert response.json()["execution_timeout"] == 90.0


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_mapped_stub_arg_bindings_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    schemas = response.json()["components"]["schemas"]
    has_mapped = version == "2027-02-28"
    assert ("needs_mapped_length" in schemas["TIRunContext"]["properties"]) == has_mapped
    for kind in ("XComSequenceArgBinding", "ParamArgBinding", "KwargsArgBinding"):
        assert (kind in schemas) == has_mapped
    bindings = schemas["TaskArgBinding"]["discriminator"]["mapping"]
    assert set(bindings) == (
        {"xcom", "literal", "sequence", "param", "kwargs"} if has_mapped else {"xcom", "literal"}
    )


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_params_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("params" in context) == (version == "2027-02-28")


class TestParamsBackwardCompat:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture
    def stub_ti(self, dag_maker):
        with dag_maker("test_params_compat_dag", serialized=True, params={"region": Param("us")}):

            @task.stub
            def report(): ...

            report()

        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.flush()
        return ti

    def test_old_version_strips_params(self, old_ver_client, stub_ti):
        response = old_ver_client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert "params" not in response.json()

    def test_old_version_does_not_build_params(self, old_ver_client, stub_ti):
        """A stored param the API server cannot send does not fail a client that never reads it."""
        with mock.patch.object(
            task_instances_route, "get_params", autospec=True, side_effect=TypeError("not JSON")
        ) as get_params:
            response = old_ver_client.patch(
                f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY
            )
        assert response.status_code == 200
        get_params.assert_not_called()

    def test_head_version_includes_params(self, client, stub_ti):
        response = client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert response.json()["params"] == {
            "region": {
                "value": "us",
                "required": False,
                "description": None,
                "json_schema": {},
                "source": "dag",
            },
        }


def test_mapped_task_need_newer_client_message_names_the_version_of_the_change():
    assert get_mapped_task_need_newer_client_message() == (
        "The task's arguments need a client at Execution API version 2027-02-28 or later"
    )


@pytest.mark.parametrize(
    ("kind", "expected"),
    [
        ("xcom", False),
        ("literal", False),
        ("sequence", True),
        ("param", True),
        ("kwargs", True),
        ("later", True),
    ],
)
def test_is_mapped_arg_binding(kind, expected):
    assert is_mapped_arg_binding({"name": "row", "kind": kind}) is expected


class TestMappedStubArgBindingsBackwardCompat:
    OLD_VERSIONS = ["2026-10-30", "2026-12-01"]

    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @staticmethod
    def _queue(dag_maker, task_id, map_index=None, max_tries=0):
        tis = [
            ti
            for ti in dag_maker.create_dagrun().get_task_instances()
            if ti.task_id == task_id and (map_index is None or ti.map_index == map_index)
        ]
        (ti,) = tis
        ti.set_state(State.QUEUED)
        dag_maker.session.execute(
            update(TaskInstance).where(TaskInstance.id == ti.id).values(try_number=1, max_tries=max_tries)
        )
        dag_maker.session.commit()
        return ti

    @staticmethod
    def _make_mapped_stub(dag_maker):
        with dag_maker("test_mapped_stub_compat_dag", serialized=True):

            @task.stub
            def transform(country: str): ...

            transform.expand(country=["uk", "fr"])

    @staticmethod
    def _make_mapped_upstream_stub(dag_maker):
        with dag_maker("test_mapped_upstream_compat_dag", serialized=True):

            @task.stub
            def produce(n: int): ...

            @task.stub
            def consume(values: list): ...

            consume(produce.expand(n=[1, 2]))

    @staticmethod
    def _make_group_reduce_stub(dag_maker):
        with dag_maker("test_group_reduce_compat_dag", serialized=True):

            @task
            def produce(n):
                return n

            @task_group
            def group(n):
                return produce(n)

            @task.stub
            def consume(values: list[int]): ...

            consume(group.expand(n=[1, 2]))

    @pytest.mark.parametrize("version", OLD_VERSIONS)
    @pytest.mark.parametrize(
        ("max_tries", "expected_state", "expected_try_number"),
        [
            pytest.param(1, State.UP_FOR_RETRY, 2, id="retry"),
            pytest.param(0, State.FAILED, 1, id="no-retry"),
        ],
    )
    @pytest.mark.parametrize(
        ("make_dag", "task_id", "map_index"),
        [
            pytest.param(_make_mapped_stub, "transform", 0, id="mapped-stub"),
            pytest.param(_make_mapped_upstream_stub, "consume", None, id="reduce-over-a-mapped-upstream"),
            pytest.param(_make_group_reduce_stub, "consume", None, id="reduce-over-a-mapped-task-group"),
        ],
    )
    def test_old_version_fails_a_stub_that_needs_a_newer_client(
        self,
        client,
        dag_maker,
        session,
        version,
        max_tries,
        expected_state,
        expected_try_number,
        make_dag,
        task_id,
        map_index,
    ):
        make_dag(dag_maker)
        ti = self._queue(dag_maker, task_id, map_index, max_tries)
        run_id = ti.run_id
        client.headers["Airflow-API-Version"] = version

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 422
        assert response.json()["detail"]["reason"] == "arg_bindings_need_newer_client"
        session.expire_all()
        live = session.scalars(
            select(TaskInstance).where(TaskInstance.task_id == task_id, TaskInstance.run_id == run_id)
        ).all()
        (live,) = [row for row in live if map_index is None or row.map_index == map_index]
        assert live.state == expected_state
        assert live.try_number == expected_try_number
        assert live.hostname != RUN_PATCH_BODY["hostname"]
        assert "2027-02-28" in live.retry_reason
        events = session.scalars(select(Log.event).where(Log.task_instance_id == ti.id)).all()
        assert events == [expected_state.value]
        if expected_state == State.FAILED:
            assert live.id == ti.id
            assert live.end_date is not None
        else:
            archived = session.scalars(
                select(TaskInstance)
                .where(TaskInstance.id == ti.id)
                .execution_options(include_all_attempts=True)
            ).one()
            assert archived.working_set is None
            assert archived.try_number == 1

    @pytest.mark.parametrize("version", OLD_VERSIONS)
    def test_old_version_still_starts_a_stub_with_plain_bindings(self, client, dag_maker, version):
        with dag_maker("test_plain_stub_compat_dag", serialized=True):

            @task.stub
            def extract(): ...

            @task.stub
            def transform(country: str, extracted: dict): ...

            transform("uk", extract())

        ti = self._queue(dag_maker, "transform")
        client.headers["Airflow-API-Version"] = version

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        assert [binding["kind"] for binding in response.json()["arg_bindings"]] == ["literal", "xcom"]
        assert "needs_mapped_length" not in response.json()

    @pytest.mark.parametrize("version", OLD_VERSIONS)
    def test_old_version_still_starts_a_mapped_stub_without_a_spec(self, client, dag_maker, version):
        with dag_maker("test_mapped_stub_no_spec_compat_dag", serialized=True):

            @task.stub
            def transform(): ...

            transform.expand_kwargs([{}, {}])

        ti = self._queue(dag_maker, "transform", map_index=0)
        client.headers["Airflow-API-Version"] = version

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        assert "arg_bindings" not in response.json()

    def test_a_version_before_arg_bindings_is_not_affected(self, client, dag_maker, session):
        self._make_mapped_stub(dag_maker)
        ti = self._queue(dag_maker, "transform", map_index=0)
        client.headers["Airflow-API-Version"] = "2026-06-30"

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        assert "arg_bindings" not in response.json()
        session.expire_all()
        assert session.get(TaskInstance, ti.id).state == State.RUNNING

    def test_old_version_sends_no_bindings_on_a_duplicate_start(self, client, dag_maker, session):
        """A start that is already running is never failed, and still gets no binding it cannot read."""
        self._make_mapped_stub(dag_maker)
        ti = self._queue(dag_maker, "transform", map_index=0)
        session.execute(
            update(TaskInstance)
            .where(TaskInstance.id == ti.id)
            .values(
                state=State.RUNNING,
                hostname=RUN_PATCH_BODY["hostname"],
                unixname=RUN_PATCH_BODY["unixname"],
                pid=RUN_PATCH_BODY["pid"],
            )
        )
        session.commit()
        client.headers["Airflow-API-Version"] = "2026-12-01"

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        assert "arg_bindings" not in response.json()
        session.expire_all()
        assert session.get(TaskInstance, ti.id).state == State.RUNNING


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_returns_dag_result_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("returns_dag_result" in context) == (version == "2027-02-28")


class TestReturnsDagResultBackwardCompat:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @pytest.fixture
    def stub_ti(self, dag_maker):
        with dag_maker("test_returns_dag_result_compat_dag", serialized=True):

            @result
            @task.stub(queue="x")
            def total(): ...

            total()

        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.flush()
        return ti

    def test_old_version_strips_returns_dag_result(self, old_ver_client, stub_ti):
        response = old_ver_client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert "returns_dag_result" not in response.json()

    def test_head_version_includes_returns_dag_result(self, client, stub_ti):
        response = client.patch(f"/execution/task-instances/{stub_ti.id}/run", json=RUN_PATCH_BODY)
        assert response.status_code == 200
        assert response.json()["returns_dag_result"] is True


@pytest.mark.parametrize(
    ("version", "emitted"),
    [
        pytest.param("2026-12-01", False, id="older-client-emits-them-itself"),
        pytest.param("2027-02-28", True, id="server-emits-them"),
    ],
)
class TestTaskLifecycleMetricsByVersion:
    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @mock.patch.object(task_instances_route, "stats", autospec=True)
    def test_ti_run_start_counter(self, mock_stats, client, session, create_task_instance, version, emitted):
        ti = create_task_instance(task_id="test_ti_run_start_counter", state=State.QUEUED, session=session)
        session.commit()
        client.headers["Airflow-API-Version"] = version

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        assert mock_stats.incr.called is emitted

    @mock.patch.object(task_instances_route, "_emit_task_finish_metrics", autospec=True)
    def test_ti_update_state_finish_metrics(
        self, mock_emit, client, session, create_task_instance, version, emitted
    ):
        ti = create_task_instance(
            task_id="test_ti_update_state_finish_metrics", state=State.RUNNING, session=session
        )
        session.commit()
        client.headers["Airflow-API-Version"] = version

        response = client.patch(
            f"/execution/task-instances/{ti.id}/state",
            json={"state": "success", "end_date": "2024-09-30T12:05:00Z"},
        )

        assert response.status_code == 204
        assert mock_emit.called is emitted


@pytest.mark.parametrize("version", ["2026-10-30", "2027-02-28"])
def test_task_assets_schema_by_version(client, version):
    response = client.get(f"/execution/openapi.json?version={version}")
    assert response.status_code == 200
    context = response.json()["components"]["schemas"]["TIRunContext"]["properties"]
    assert ("task_assets" in context) == (version == "2027-02-28")


class TestTaskAssetsBackwardCompat:
    # 2026-06-30 is the version of an Airflow 3.3 worker, which is from before arg_bindings.
    OLD_VERSIONS = ["2026-06-30", "2026-10-30", "2026-12-01"]

    def setup_method(self):
        clear_db_runs()

    def teardown_method(self):
        clear_db_runs()

    @staticmethod
    def _queue(dag_maker, max_tries=0):
        (ti,) = dag_maker.create_dagrun().get_task_instances()
        ti.set_state(State.QUEUED)
        dag_maker.session.execute(
            update(TaskInstance).where(TaskInstance.id == ti.id).values(try_number=1, max_tries=max_tries)
        )
        dag_maker.session.commit()
        return ti

    @staticmethod
    def _make_stub(dag_maker, *, outlets=(), inlets=()):
        with dag_maker("test_task_assets_compat_dag", serialized=True):

            @task.stub(outlets=list(outlets), inlets=list(inlets))
            def report(): ...

            report()

    @pytest.mark.parametrize("version", OLD_VERSIONS)
    @pytest.mark.parametrize(
        ("max_tries", "expected_state", "expected_try_number"),
        [
            pytest.param(1, State.UP_FOR_RETRY, 2, id="retry"),
            pytest.param(0, State.FAILED, 1, id="no-retry"),
        ],
    )
    def test_old_version_fails_a_stub_with_outlets(
        self, client, dag_maker, session, version, max_tries, expected_state, expected_try_number
    ):
        self._make_stub(dag_maker, outlets=[Asset(name="orders", uri="s3://shop/orders")])
        ti = self._queue(dag_maker, max_tries)
        client.headers["Airflow-API-Version"] = version

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 422
        assert response.json()["detail"]["reason"] == "task_assets_need_newer_client"
        session.expire_all()
        (live,) = session.scalars(select(TaskInstance).where(TaskInstance.task_id == "report")).all()
        assert live.state == expected_state
        assert live.try_number == expected_try_number
        assert live.hostname != RUN_PATCH_BODY["hostname"]
        assert "outlets" in live.retry_reason
        assert "2027-02-28" in live.retry_reason
        events = session.scalars(select(Log.event).where(Log.task_instance_id == ti.id)).all()
        assert events == [expected_state.value]

    @pytest.mark.parametrize("version", OLD_VERSIONS)
    @pytest.mark.parametrize("assets", ["inlets", "none"])
    def test_old_version_still_starts_a_stub_without_outlets(self, client, dag_maker, version, assets):
        inlets = [Asset(name="orders", uri="s3://shop/orders")] if assets == "inlets" else []
        self._make_stub(dag_maker, inlets=inlets)
        ti = self._queue(dag_maker)
        client.headers["Airflow-API-Version"] = version

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        assert "task_assets" not in response.json()

    def test_a_python_task_with_outlets_is_not_affected(self, client, dag_maker):
        with dag_maker("test_task_assets_python_compat_dag", serialized=True):

            @task(outlets=[Asset(name="orders", uri="s3://shop/orders")])
            def report(): ...

            report()

        ti = self._queue(dag_maker)
        client.headers["Airflow-API-Version"] = "2026-12-01"

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200

    def test_old_version_does_not_read_the_assets(self, client, dag_maker):
        self._make_stub(dag_maker, inlets=[Asset(name="orders", uri="s3://shop/orders")])
        ti = self._queue(dag_maker)
        client.headers["Airflow-API-Version"] = "2026-12-01"

        with mock.patch.object(task_instances_route, "get_task_assets", autospec=True) as read:
            response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        read.assert_not_called()

    def test_head_version_includes_task_assets(self, client, dag_maker):
        self._make_stub(dag_maker, outlets=[Asset(name="orders", uri="s3://shop/orders")])
        ti = self._queue(dag_maker)

        response = client.patch(f"/execution/task-instances/{ti.id}/run", json=RUN_PATCH_BODY)

        assert response.status_code == 200
        assert response.json()["task_assets"]["outlets"] == [
            {"name": "orders", "uri": "s3://shop/orders", "type": "Asset"}
        ]
