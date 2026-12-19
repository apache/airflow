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
"""
Contract tests between the Task SDK client and this tree's Execution API.

Each test sends the client's real requests to the real routes in process and asserts on what
the client returns. They cover client methods that interpret a response beyond parsing it,
such as mapping a status code to an error. Behaviour against older servers still needs the
mocked tests in ``task-sdk/tests/task_sdk/api/test_client.py``.
"""

from __future__ import annotations

import ast
import json
from pathlib import Path
from uuid import uuid4

import pytest
from sqlalchemy import delete

import airflow.sdk.api.client as client_module
from airflow._shared.timezones import timezone
from airflow.models.asset import AssetActive, AssetModel
from airflow.models.asset_state_store import AssetStateStoreModel
from airflow.models.connection import Connection
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.variable import Variable
from airflow.models.xcom import XCOM_RETURN_KEY, XComModelV2
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk.api.client import ServerResponseError
from airflow.sdk.api.datamodels._generated import (
    AssetResponse,
    AssetStateStoreResponse,
    ConnectionResponse,
    TaskStateStoreResponse,
    VariableResponse,
    XComResponse,
    XComSequenceIndexResponse,
    XComSequenceSliceResponse,
)
from airflow.sdk.exceptions import ErrorType, TaskAlreadyRunningError
from airflow.sdk.execution_time.comms import ErrorResponse, OKResponse, XComCountResponse
from airflow.utils.session import create_session
from airflow.utils.state import TaskInstanceState

from tests_common.test_utils.db import clear_db_assets, clear_db_connections, clear_db_variables

pytestmark = pytest.mark.db_test

MAPPED_VALUES = ["a", "b"]
SLASHED_KEY = "nested/key"


class TestXComOperations:
    @pytest.fixture(autouse=True)
    def dag_run(self, dag_maker, session):
        with dag_maker(dag_id="dag", serialized=True):
            EmptyOperator(task_id="plain")
            PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
        dag_run = dag_maker.create_dagrun(run_id="runid")
        for ti in dag_run.get_task_instances(session=session):
            value = "plain" if ti.task_id == "plain" else MAPPED_VALUES[ti.region_index]
            session.add(XComModelV2(key=XCOM_RETURN_KEY, value=value, task_instance_id=ti.id))
            if ti.task_id == "mapped":
                session.add(XComModelV2(key=SLASHED_KEY, value=value, task_instance_id=ti.id))
        session.commit()
        return dag_run

    @pytest.mark.parametrize(
        ("task_id", "map_index", "expected"),
        [
            pytest.param("mapped", 1, "b", id="mapped-one"),
            pytest.param("mapped", 2, None, id="mapped-past-end"),
            pytest.param("plain", None, "plain", id="unmapped-omitted"),
            pytest.param("plain", 0, None, id="unmapped-with-index"),
        ],
    )
    def test_get(self, task_sdk_client, task_id, map_index, expected):
        result = task_sdk_client.xcoms.get("dag", "runid", task_id, XCOM_RETURN_KEY, map_index)
        assert result == XComResponse(key=XCOM_RETURN_KEY, value=expected)

    @pytest.mark.parametrize("key", [XCOM_RETURN_KEY, SLASHED_KEY])
    def test_get_mapped_omitted(self, task_sdk_client, key):
        result = task_sdk_client.xcoms.get("dag", "runid", "mapped", key)
        assert result == XComSequenceSliceResponse(MAPPED_VALUES)

    def test_get_missing_key(self, task_sdk_client):
        result = task_sdk_client.xcoms.get("dag", "runid", "plain", "missing")
        assert result == XComResponse(key="missing", value=None)

    @pytest.mark.parametrize(
        ("offset", "expected"),
        [
            pytest.param(0, "a", id="first"),
            pytest.param(-1, "b", id="last"),
        ],
    )
    def test_get_sequence_item(self, task_sdk_client, offset, expected):
        result = task_sdk_client.xcoms.get_sequence_item("dag", "runid", "mapped", XCOM_RETURN_KEY, offset)
        assert result == XComSequenceIndexResponse(expected)

    @pytest.mark.parametrize(
        ("key", "offset"),
        [
            pytest.param(XCOM_RETURN_KEY, 2, id="out-of-range"),
            pytest.param("missing", 0, id="missing-key"),
        ],
    )
    def test_get_sequence_item_not_found(self, task_sdk_client, key, offset):
        result = task_sdk_client.xcoms.get_sequence_item("dag", "runid", "mapped", key, offset)
        assert result == ErrorResponse(
            error=ErrorType.XCOM_NOT_FOUND,
            detail={"dag_id": "dag", "run_id": "runid", "task_id": "mapped", "key": key, "offset": offset},
        )

    @pytest.mark.parametrize(
        ("key", "start", "expected"),
        [
            pytest.param(XCOM_RETURN_KEY, None, MAPPED_VALUES, id="all"),
            pytest.param(XCOM_RETURN_KEY, 1, MAPPED_VALUES[1:], id="from-one"),
            pytest.param("missing", None, [], id="missing-key"),
        ],
    )
    def test_get_sequence_slice(self, task_sdk_client, key, start, expected):
        result = task_sdk_client.xcoms.get_sequence_slice("dag", "runid", "mapped", key, start, None, None)
        assert result == XComSequenceSliceResponse(expected)

    @pytest.mark.parametrize(
        ("task_id", "key", "expected"),
        [
            pytest.param("mapped", XCOM_RETURN_KEY, len(MAPPED_VALUES), id="mapped"),
            pytest.param("plain", XCOM_RETURN_KEY, 1, id="unmapped"),
            pytest.param("mapped", "missing", 0, id="missing-key"),
        ],
    )
    def test_head(self, task_sdk_client, task_id, key, expected):
        result = task_sdk_client.xcoms.head("dag", "runid", task_id, key)
        assert result == XComCountResponse(len=expected)


class TestVariableOperations:
    @pytest.fixture(autouse=True)
    def _clear_variables(self):
        clear_db_variables()
        yield
        clear_db_variables()

    def test_get(self, task_sdk_client, session):
        session.add(Variable(key="var", val="value"))
        session.commit()
        result = task_sdk_client.variables.get("var")
        assert result == VariableResponse(key="var", value="value")

    def test_get_not_found(self, task_sdk_client):
        result = task_sdk_client.variables.get("missing")
        assert result == ErrorResponse(error=ErrorType.VARIABLE_NOT_FOUND, detail={"key": "missing"})


class TestConnectionOperations:
    @pytest.fixture(autouse=True)
    def _clear_connections(self):
        clear_db_connections(add_default_connections_back=False)
        yield
        clear_db_connections(add_default_connections_back=False)

    def test_get(self, task_sdk_client, session):
        session.add(Connection(conn_id="conn", conn_type="http", host="localhost", port=8080))
        session.commit()
        result = task_sdk_client.connections.get("conn")
        assert result == ConnectionResponse(
            conn_id="conn",
            conn_type="http",
            host="localhost",
            schema=None,
            login=None,
            password=None,
            port=8080,
            extra=None,
        )

    def test_get_not_found(self, task_sdk_client):
        result = task_sdk_client.connections.get("missing")
        assert result == ErrorResponse(error=ErrorType.CONNECTION_NOT_FOUND, detail={"conn_id": "missing"})


class TestTaskStateStoreOperations:
    @pytest.fixture(autouse=True)
    def ti(self, create_task_instance, session):
        session.execute(delete(TaskStateStoreModel))
        ti = create_task_instance(session=session)
        for key, value in [("job_id", "spark_001"), ("stored_null", None)]:
            session.add(
                TaskStateStoreModel(
                    dag_run_id=ti.dag_run.id,
                    dag_id=ti.dag_id,
                    run_id=ti.run_id,
                    task_id=ti.task_id,
                    region_id=ti.region_id,
                    region_index=ti.region_index,
                    key=key,
                    value=json.dumps(value),
                    updated_at=timezone.utcnow(),
                )
            )
        session.commit()
        yield ti
        with create_session() as cleanup:
            cleanup.execute(delete(TaskStateStoreModel))

    def test_get(self, task_sdk_client, ti):
        result = task_sdk_client.task_state_store.get(ti.id, "job_id")
        assert result == TaskStateStoreResponse(value="spark_001")

    @pytest.mark.parametrize("key", ["missing", "stored_null"])
    def test_get_not_found(self, task_sdk_client, ti, key):
        result = task_sdk_client.task_state_store.get(ti.id, key)
        assert result == ErrorResponse(error=ErrorType.TASK_STORE_NOT_FOUND, detail={"key": key})

    def test_get_missing_task_instance(self, task_sdk_client):
        """A task instance that doesn't exist reads the same as a missing key."""
        result = task_sdk_client.task_state_store.get(uuid4(), "job_id")
        assert result == ErrorResponse(error=ErrorType.TASK_STORE_NOT_FOUND, detail={"key": "job_id"})


@pytest.fixture
def asset(session):
    clear_db_assets()
    asset = AssetModel(name="asset", uri="s3://bucket/asset", group="asset")
    session.add(asset)
    session.flush()
    session.add(AssetActive.for_asset(asset))
    session.commit()
    yield asset
    clear_db_assets()


@pytest.mark.usefixtures("asset")
class TestAssetStateStoreOperations:
    @pytest.fixture(autouse=True)
    def _store_entries(self, asset, session):
        session.execute(delete(AssetStateStoreModel))
        session.add(AssetStateStoreModel(asset_id=asset.id, key="watermark", value=json.dumps("2026-04-29")))
        session.add(AssetStateStoreModel(asset_id=asset.id, key="stored_null", value=json.dumps(None)))
        session.commit()
        yield
        with create_session() as cleanup:
            cleanup.execute(delete(AssetStateStoreModel))

    @pytest.mark.parametrize("by", ["name", "uri"])
    def test_get(self, task_sdk_client, asset, by):
        result = task_sdk_client.asset_state_store.get("watermark", **{by: getattr(asset, by)})
        assert result == AssetStateStoreResponse(value="2026-04-29")

    @pytest.mark.parametrize("key", ["missing", "stored_null"])
    def test_get_not_found(self, task_sdk_client, asset, key):
        result = task_sdk_client.asset_state_store.get(key, name=asset.name)
        assert result == ErrorResponse(error=ErrorType.ASSET_STORE_NOT_FOUND, detail={"key": key})

    @pytest.mark.parametrize("by", [{"name": "missing"}, {"uri": "s3://bucket/missing"}])
    def test_get_missing_asset(self, task_sdk_client, by):
        """An asset that doesn't exist reads the same as a missing key."""
        result = task_sdk_client.asset_state_store.get("watermark", **by)
        assert result == ErrorResponse(error=ErrorType.ASSET_STORE_NOT_FOUND, detail={"key": "watermark"})


class TestTaskInstanceOperations:
    @pytest.mark.parametrize("state", [TaskInstanceState.RUNNING, TaskInstanceState.RESTARTING])
    def test_start_running_elsewhere(self, task_sdk_client, create_task_instance, session, state):
        ti = create_task_instance(state=state, hostname="other-host", pid=1, session=session)
        session.commit()
        with pytest.raises(TaskAlreadyRunningError):
            task_sdk_client.task_instances.start(ti.id, 2, timezone.utcnow())

    def test_start_finished(self, task_sdk_client, create_task_instance, session):
        ti = create_task_instance(state=TaskInstanceState.SUCCESS, session=session)
        session.commit()
        with pytest.raises(ServerResponseError):
            task_sdk_client.task_instances.start(ti.id, 1, timezone.utcnow())


class TestDagRunOperations:
    @pytest.fixture(autouse=True)
    def _create_dag(self, dag_maker, session):
        with dag_maker(dag_id="target", session=session, serialized=True):
            EmptyOperator(task_id="task")
        session.commit()

    def test_trigger_existing_run(self, task_sdk_client):
        assert task_sdk_client.dag_runs.trigger("target", "runid") == OKResponse(ok=True)
        result = task_sdk_client.dag_runs.trigger("target", "runid")
        assert result == ErrorResponse(error=ErrorType.DAGRUN_ALREADY_EXISTS)

    def test_trigger_existing_run_with_reset(self, task_sdk_client):
        task_sdk_client.dag_runs.trigger("target", "runid")
        result = task_sdk_client.dag_runs.trigger("target", "runid", reset_dag_run=True)
        assert result == OKResponse(ok=True)


@pytest.mark.usefixtures("asset")
class TestAssetOperations:
    @pytest.mark.parametrize("by", ["name", "uri"])
    def test_get(self, task_sdk_client, asset, by):
        result = task_sdk_client.assets.get(**{by: getattr(asset, by)})
        assert result == AssetResponse(name="asset", uri="s3://bucket/asset", group="asset", extra={})

    @pytest.mark.parametrize("by", [{"name": "missing"}, {"uri": "s3://bucket/missing"}])
    def test_get_not_found(self, task_sdk_client, by):
        result = task_sdk_client.assets.get(**by)
        assert result == ErrorResponse(error=ErrorType.ASSET_NOT_FOUND, detail=by)


def _contract_sync_callback():
    pass


class TestCallbackOperations:
    @pytest.fixture
    def queued_callback(self, session):
        from airflow.models.callback import CallbackFetchMethod, ExecutorCallback
        from airflow.sdk.definitions.callback import SyncCallback
        from airflow.utils.state import CallbackState

        from tests_common.test_utils.db import clear_db_callbacks

        clear_db_callbacks()
        callback = ExecutorCallback(
            callback_def=SyncCallback(_contract_sync_callback, kwargs={}),
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
        )
        callback.data["dag_id"] = "test_dag"
        callback.state = CallbackState.QUEUED
        session.add(callback)
        session.commit()
        yield callback
        clear_db_callbacks()

    def test_callback_run_start_finish_lifecycle(self, session, queued_callback):
        from unittest import mock

        import attrs
        import jwt
        import svcs

        from airflow.api_fastapi.auth.tokens import JWTValidator
        from airflow.api_fastapi.execution_api.app import create_task_execution_api_app, lifespan
        from airflow.api_fastapi.execution_api.in_process import InProcessExecutionAPI
        from airflow.sdk.api.client import Client
        from airflow.sdk.api.datamodels._generated import CallbackTerminalState
        from airflow.utils.state import CallbackState

        validator = mock.AsyncMock(spec=JWTValidator)
        validator.avalidated_claims.side_effect = lambda token, _required: jwt.decode(
            token, options={"verify_signature": False}
        )
        registry = svcs.Registry()
        app = create_task_execution_api_app(lifespan=attrs.evolve(lifespan, registry=registry))
        registry.register_value(JWTValidator, validator)
        api = InProcessExecutionAPI(app=app)

        initial_token = jwt.encode(
            {
                "sub": str(queued_callback.id),
                "scope": "callback",
                "exp": 9999999999,
                "iat": 1000000000,
                "nbf": 1000000000,
            },
            "test-secret-key-at-least-32-bytes!",
            algorithm="HS256",
        )
        client = Client(base_url=None, token=initial_token, dry_run=True, transport=api.transport)
        client.base_url = "http://in-process.invalid./"

        with client:
            attempt_id = client.callbacks.run(queued_callback.id)
            assert attempt_id is not None
            assert client.auth is not None
            claims = jwt.decode(client.auth.token, options={"verify_signature": False})
            assert claims["attempt_id"] == str(attempt_id)

            session.expire_all()
            session.refresh(queued_callback)
            assert queued_callback.state == CallbackState.RUNNING
            assert queued_callback.attempt_id == attempt_id
            assert queued_callback.reports_start is True
            assert queued_callback.started_at is None

            client.callbacks.start(queued_callback.id)
            session.expire_all()
            session.refresh(queued_callback)
            assert queued_callback.started_at is not None

            # Keep the old execution token to verify stale attempt rejection after re-dispatch.
            stale_token = client.auth.token
            client.callbacks.finish(
                queued_callback.id,
                state=CallbackTerminalState.SUCCESS,
                output="done",
            )
            session.expire_all()
            session.refresh(queued_callback)
            assert queued_callback.state == CallbackState.SUCCESS
            assert queued_callback.output == "done"

            # Simulate re-dispatch issuing a new attempt_id; the stale token must be rejected.
            queued_callback.state = CallbackState.RUNNING
            queued_callback.attempt_id = uuid4()
            queued_callback.started_at = None
            session.commit()

            client.auth = client_module.BearerAuth(stale_token)
            with pytest.raises(ServerResponseError) as start_err:
                client.callbacks.start(queued_callback.id)
            assert start_err.value.response.status_code == 401

            with pytest.raises(ServerResponseError) as finish_err:
                client.callbacks.finish(
                    queued_callback.id,
                    state=CallbackTerminalState.FAILED,
                    output="stale",
                )
            assert finish_err.value.response.status_code == 401

            session.expire_all()
            session.refresh(queued_callback)
            assert queued_callback.state == CallbackState.RUNNING
            assert queued_callback.started_at is None
            assert queued_callback.output == "done"


def _exception_names(node: ast.expr | None) -> set[str]:
    if isinstance(node, ast.Name):
        return {node.id}
    if isinstance(node, ast.Attribute):
        return {node.attr}
    if isinstance(node, ast.Tuple):
        return {name for elt in node.elts for name in _exception_names(elt)}
    return set()


def _find_methods_handling_server_errors() -> set[str]:
    tree = ast.parse(Path(client_module.__file__).read_text())
    classes = {node.name: node for node in tree.body if isinstance(node, ast.ClassDef)}
    properties = {
        node.name: stmt.value.func.id
        for node in classes["Client"].body
        if isinstance(node, ast.FunctionDef)
        for stmt in node.body
        if isinstance(stmt, ast.Return)
        and isinstance(stmt.value, ast.Call)
        and isinstance(stmt.value.func, ast.Name)
        and stmt.value.func.id.endswith("Operations")
    }
    return {
        f"{prop}.{method.name}"
        for prop, cls_name in properties.items()
        for method in classes[cls_name].body
        if isinstance(method, ast.FunctionDef)
        and any(
            isinstance(handler, ast.ExceptHandler) and "ServerResponseError" in _exception_names(handler.type)
            for handler in ast.walk(method)
        )
    }


def test_every_client_method_handling_server_errors_has_a_contract_test():
    """
    Fail if a client method catches ``ServerResponseError`` but no test in this file calls it.

    Such a method relies on the server's status codes or error body, so it needs a contract test.
    """
    tree = ast.parse(Path(__file__).read_text())
    called = {
        f"{node.value.attr}.{node.attr}"
        for node in ast.walk(tree)
        if isinstance(node, ast.Attribute)
        and isinstance(node.value, ast.Attribute)
        and isinstance(node.value.value, ast.Name)
        and node.value.value.id == "task_sdk_client"
    }
    assert _find_methods_handling_server_errors() - called == set()
