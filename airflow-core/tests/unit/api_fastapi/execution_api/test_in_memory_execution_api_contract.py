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
Contract test between the Task SDK's in-memory Execution API and this tree's Execution API.

Each scenario runs the same task instance twice in a forked task process under the real supervisor, which
answers its requests from the in-memory API in one run and from the real API and database in the other. The
in-memory API starts with what the database holds just before the task starts, so the two runs differ only in
the API that answers.
"""

from __future__ import annotations

import json
import os
import re
import signal
from collections import defaultdict
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import UnionType
from typing import TYPE_CHECKING, Annotated, Any, Union, get_args, get_origin

import attrs
import httpx2
import pytest
import structlog
import time_machine
from fastapi.openapi.utils import get_openapi
from fastapi.routing import APIRoute, iter_route_contexts
from pydantic import BaseModel
from sqlalchemy import delete, select
from structlog.testing import CapturingLogger

from airflow.api_fastapi.execution_api.routes import execution_api_router
from airflow.api_fastapi.execution_api.services.task_instances import (
    get_execution_timeout,
    get_needs_mapped_length,
    get_params,
)
from airflow.executors.workloads.task import ExecuteTask
from airflow.models.connection import Connection
from airflow.models.dagrun import DagRun
from airflow.models.renderedtifields import RenderedTaskInstanceFields
from airflow.models.task_state_store import TaskStateStoreModel
from airflow.models.taskinstance import TaskInstance
from airflow.models.taskreschedule import TaskReschedule
from airflow.models.trigger import Trigger
from airflow.models.variable import Variable
from airflow.models.xcom import XCOM_RETURN_KEY, XComModelV2
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.standard.sensors.external_task import ExternalTaskMarker
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.providers.standard.triggers.temporal import TimeDeltaTrigger
from airflow.sdk import (
    DAG,
    NEVER_EXPIRE,
    Asset,
    BaseOperator,
    Connection as SDKConnection,
    Variable as SDKVariable,
    get_current_context,
    task,
    task_group,
)
from airflow.sdk.api._in_memory import REFUSED_ROUTES, ROUTES, InMemoryExecutionAPI
from airflow.sdk.api.datamodels._generated import (
    BundleInfo,
    TaskInstance as TIModel,
    TaskStateStorePutBody,
    TIDeferredStatePayload,
    TIRescheduleStatePayload,
    TIRunContext,
)
from airflow.sdk.exceptions import AirflowRuntimeError, AirflowSkipException, DownstreamTasksSkipped
from airflow.sdk.execution_time.supervisor import ActivitySubprocess
from airflow.sdk.execution_time.task_runner import main
from airflow.sdk.execution_time.xcom import XCom
from airflow.sdk.serde import deserialize
from airflow.utils.state import DagRunState, TaskInstanceState
from airflow.utils.types import DagRunType

from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_assets, clear_db_connections, clear_db_variables

if TYPE_CHECKING:
    from airflow.sdk.api.client import Client
    from airflow.serialization.serialized_objects import SerializedOperator

pytestmark = pytest.mark.db_test

LOGICAL_DATE = datetime(2026, 3, 5, tzinfo=UTC)
NOW = datetime(2026, 3, 5, 8, 30, tzinfo=UTC)

XCOM_ROUTE = "/xcoms/{dag_id}/{run_id}/{task_id}/{key:path}"
STORE_ROUTE = "/store/ti/{task_instance_id}"


@attrs.frozen
class Scenario:
    """
    A task to run against both APIs.

    :param build: Adds the task and those around it to the current Dag, and returns the task to run.
    :param routes: The answered routes this scenario is the evidence for.
    :param task_state: What the task state store holds when the task starts.
    :param config: The Airflow configuration of both runs.
    """

    build: Callable[[], Any]
    routes: tuple[str, ...] = ()
    map_index: int = -1
    try_number: int = 1
    task_state: dict[str, TaskStateStorePutBody] = attrs.field(factory=dict)
    config: dict[tuple[str, str], str] = attrs.field(factory=dict)
    state: TaskInstanceState = TaskInstanceState.SUCCESS


SCENARIOS: list[Scenario] = []


def scenario(*routes: str, **setup: Any) -> Callable[[Callable], Callable]:
    def register(build: Callable) -> Callable:
        SCENARIOS.append(Scenario(build, routes, **setup))
        return build

    return register


@scenario(
    "PATCH /task-instances/{task_instance_id}/run",
    "PATCH /task-instances/{task_instance_id}/state",
    "PUT /task-instances/{task_instance_id}/heartbeat",
    "GET /connections/{connection_id:path}",
    "GET /variables/{variable_key:path}",
)
def read_run_variable_and_connection():
    @task
    def read(dag_run, ti, params):
        return [
            dag_run.model_dump(mode="json"),
            ti.expanded_ti_count,
            params["limit"],
            SDKVariable.get("table"),
            SDKConnection.get("warehouse").get_uri(),
        ]

    return read()


@scenario(state=TaskInstanceState.FAILED)
def read_missing_variable_and_connection():
    @task
    def read():
        SDKVariable.set("default", SDKVariable.get("nope", default="none"))
        return SDKConnection.get("nope").host

    return read()


@scenario("GET /task-instances/{task_instance_id}/previous-successful-dagrun")
def read_previous_success():
    @task
    def read(
        prev_start_date_success,
        prev_end_date_success,
        prev_data_interval_start_success,
        prev_data_interval_end_success,
    ):
        return [
            str(prev_start_date_success),
            str(prev_end_date_success),
            str(prev_data_interval_start_success),
            str(prev_data_interval_end_success),
        ]

    return read()


@scenario(
    "GET /variables/keys", "PUT /variables/{variable_key:path}", "DELETE /variables/{variable_key:path}"
)
def write_variables():
    @task
    def rotate():
        SDKVariable.set("table", "customers")
        SDKVariable.set("tablet", "new")
        SDKVariable.delete("previous")
        return [SDKVariable.get("table"), list(SDKVariable.keys()), list(SDKVariable.keys(prefix="tablet"))]

    return rotate()


@scenario(state=TaskInstanceState.SKIPPED)
def skip():
    @task
    def nothing():
        raise AirflowSkipException("no data")

    return nothing()


@scenario(state=TaskInstanceState.UP_FOR_RETRY)
def fail_with_a_retry_left():
    @task(retries=1)
    def boom(ti):
        ti.xcom_push(key="before", value="kept")
        raise ValueError("bad")

    return boom()


@scenario(try_number=2, state=TaskInstanceState.FAILED)
def fail_after_the_last_retry():
    @task(retries=1)
    def boom():
        raise ValueError("bad")

    return boom()


@scenario("PATCH /task-instances/{task_instance_id}/skip-downstream")
def branch():
    @task.branch
    def choose():
        return "path_a"

    op = choose()
    mapped = EmptyOperator.partial(task_id="path_c").expand(doc=["a", "b"])
    op >> [EmptyOperator(task_id="path_a"), EmptyOperator(task_id="path_b"), mapped]
    return op


@scenario()
def skip_mapped_tasks():
    @task
    def choose():
        raise DownstreamTasksSkipped(tasks=["every", ("one", 1)])

    op = choose()
    op >> [EmptyOperator.partial(task_id=name).expand(doc=["a", "b"]) for name in ("every", "one")]
    return op


@scenario("GET /task-instances/{task_instance_id}/validate-inlets-and-outlets")
def write_an_asset():
    @task(outlets=[Asset("s3://bucket/orders")])
    def publish(*, outlet_events):
        outlet_events[Asset("s3://bucket/orders")].extra = {"rows": 3}

    return publish()


@scenario("PUT /task-instances/{task_instance_id}/rtif")
def render_a_template():
    return BashOperator(task_id="echo", bash_command="echo {{ ds }}")


@scenario(map_index=1)
def name_the_map_index():
    @task(map_index_template="{{ name }}")
    def load(name):
        get_current_context()["name"] = name

    return load.expand(name=["a.csv", "b.csv"])


def build_load_that_empties_its_name(*, fail: bool, retries: int = 0):
    @task(retries=retries, map_index_template="{{ '' if done is defined else 'waiting' }}")
    def load(x):
        get_current_context()["done"] = True
        if fail:
            raise ValueError(x)

    return load.expand(x=[5])


@scenario(map_index=0)
def empty_the_name_of_the_map_index():
    return build_load_that_empties_its_name(fail=False)


@scenario(map_index=0, state=TaskInstanceState.FAILED)
def empty_the_name_of_the_map_index_and_fail():
    return build_load_that_empties_its_name(fail=True)


@scenario(map_index=0, state=TaskInstanceState.UP_FOR_RETRY)
def empty_the_name_of_the_map_index_and_retry():
    return build_load_that_empties_its_name(fail=True, retries=1)


class Wait(BaseOperator):
    def execute(self, context):
        context["deferred"] = True
        self.defer(
            trigger=TimeDeltaTrigger(timedelta(minutes=5)),
            method_name="finish",
            kwargs={"payload": ("a", "b"), "when": LOGICAL_DATE},
            timeout=timedelta(hours=1),
        )


@scenario(state=TaskInstanceState.DEFERRED)
def defer():
    return Wait(task_id="wait")


@scenario(
    "PATCH /task-instances/{task_instance_id}/rendered-map-index",
    map_index=0,
    state=TaskInstanceState.DEFERRED,
)
def defer_and_empty_the_name_of_the_map_index():
    template = "{{ '' if deferred is defined else 'waiting' }}"
    return Wait.partial(task_id="wait", map_index_template=template).expand(doc=["a"])


@scenario(state=TaskInstanceState.UP_FOR_RESCHEDULE)
def reschedule():
    return PythonSensor(task_id="not_yet", python_callable=lambda: False, mode="reschedule")


@scenario()
def mark_external_task():
    return ExternalTaskMarker(task_id="mark", external_dag_id="child", external_task_id="child_task")


@scenario("GET /dag-runs/count", "POST /dag-runs/{dag_id}/{run_id}")
def trigger_dag_run():
    return TriggerDagRunOperator(
        task_id="trigger",
        trigger_dag_id="contract",
        trigger_run_id="triggered",
        logical_date="2026-03-06",
        conf={"day": "{{ ds }}"},
        # The import that adds the parent info aborts a forked process on macOS.
        openlineage_inject_parent_info=False,
    )


@scenario(state=TaskInstanceState.FAILED)
def trigger_own_run():
    return TriggerDagRunOperator(
        task_id="trigger",
        trigger_dag_id="contract",
        trigger_run_id="{{ run_id }}",
        openlineage_inject_parent_info=False,
    )


@scenario(map_index=1, config={("core", "multi_team"): "True"})
def read_own_mapping():
    @task(retries=2)
    def read(x, ti):
        count = ti.get_ti_count(dag_id=ti.dag_id, task_ids=[ti.task_id], run_ids=[ti.run_id])
        multi_team = ti._ti_context_from_server.multi_team
        return [x, count, ti.map_index, ti.try_number, ti.max_tries, ti.expanded_ti_count, multi_team]

    return read.expand(x=[10, 20, 30])


@scenario(map_index=1)
def start_with_own_xcoms():
    @task
    def push(ti):
        for map_index in (0, 1):
            XCom.set("old", 1, dag_id=ti.dag_id, run_id=ti.run_id, task_id="load", map_index=map_index)

    @task
    def load(x, ti):
        return ti._ti_context_from_server.xcom_keys_to_clear

    push() >> (op := load.expand(x=[1, 2]))
    return op


def build_extract(values):
    @task
    def extract(x, ti):
        for key in ("a/b?", ".", ".."):
            ti.xcom_push(key=key, value=[key, x])
        return x

    return extract.expand(x=values)


@scenario(
    f"HEAD {XCOM_ROUTE}", f"GET {XCOM_ROUTE}", f"GET {XCOM_ROUTE}/item/{{offset}}", f"GET {XCOM_ROUTE}/slice"
)
def read_mapped_upstream():
    @task
    def read(values, ti):
        with pytest.raises(IndexError):
            values[-len(values) - 1]
        return [
            len(values),
            list(values),
            values[1],
            values[-1],
            list(values[1:]),
            list(values[:1]),
            list(values[::-1]),
            ti.xcom_pull(task_ids="extract", map_indexes=1, default="no xcom"),
            ti.xcom_pull(task_ids="extract", map_indexes=2),
            list(ti.xcom_pull(task_ids="extract")),
        ]

    return read(build_extract([10, None, 30]))


@scenario()
def read_mapped_upstream_without_map_index():
    @task
    def read(ti):
        return [
            XCom.get_one(key=key, dag_id=ti.dag_id, run_id=ti.run_id, task_id="extract")
            for key in (XCOM_RETURN_KEY, "a/b?", ".", "..", "nope")
        ]

    build_extract([1, 2, 3]) >> (op := read())
    return op


@scenario()
def read_mapped_upstream_without_instances():
    @task
    def read(values, ti):
        return [list(values), len(values), ti.xcom_pull(task_ids="extract", default="no xcom")]

    return read(build_extract([]))


@scenario()
def read_unmapped_upstream():
    @task
    def push(ti):
        ti.xcom_push(key="report", value={"pages": 2})
        return "done"

    @task
    def push_nothing():
        return None

    @task
    def read(value, nothing, ti):
        return [
            value,
            nothing,
            ti.xcom_pull(task_ids="push", key="report"),
            ti.xcom_pull(task_ids="push_nothing", default="no xcom"),
            ti.xcom_pull(task_ids="push", map_indexes=-1, include_prior_dates=True),
        ]

    return read(push(), push_nothing())


@scenario(f"POST {XCOM_ROUTE}", f"DELETE {XCOM_ROUTE}")
def write_xcoms():
    @task
    def push(ti):
        ti.xcom_push(key="none", value=None)
        ti.xcom_push(key="kept", value=1)
        ti.xcom_push(key="dropped", value=2)
        XCom.delete(key="dropped", task_id=ti.task_id, dag_id=ti.dag_id, run_id=ti.run_id)

    return push()


def get_errors(*requests: Callable[[], Any]) -> list[str]:
    """Return the text of the error that each request raises in the task."""
    errors = []
    for send in requests:
        with pytest.raises(AirflowRuntimeError) as error:
            send()
        errors.append(str(error.value))
    return errors


@scenario()
def read_xcom_keys_that_look_like_the_item_route():
    @task
    def read(ti):
        own = {"dag_id": ti.dag_id, "run_id": ti.run_id, "task_id": ti.task_id}
        for key in ("report/item", "report/item/latest"):
            ti.xcom_push(key=key, value=3)
        return get_errors(
            lambda: XCom.get_all(key="report/item", **own),
            lambda: XCom.get_one(key="report/item/latest", **own),
        )

    return read()


@scenario()
def use_an_empty_key():
    @task
    def use(ti):
        return get_errors(lambda: SDKVariable.set("", "v"), lambda: ti.xcom_push(key="", value=1))

    return use()


@scenario(map_index=1, state=TaskInstanceState.FAILED)
def write_xcom_of_an_instance_the_run_does_not_have():
    @task
    def write(x, ti):
        XCom.set(key="k", value=x, dag_id=ti.dag_id, run_id=ti.run_id, task_id=ti.task_id, map_index=-1)

    return write.expand(x=[11, 22])


@scenario(state=TaskInstanceState.FAILED)
def write_a_reserved_loop_key():
    @task
    def write(ti):
        ti.xcom_push(key="_airflow_loop_probe", value=17)

    return write()


@scenario(state=TaskInstanceState.FAILED)
def delete_the_reserved_clear_key():
    @task
    def remove(ti):
        XCom.delete(
            key="_airflow_external_clear_target", task_id=ti.task_id, dag_id=ti.dag_id, run_id=ti.run_id
        )

    return remove()


@scenario(config={("core", "max_map_length"): "2"}, state=TaskInstanceState.FAILED)
def return_more_values_than_can_be_mapped():
    @task
    def produce():
        return [1, 2, 3]

    @task
    def consume(value):
        return value

    op = produce()
    consume.expand(value=op)
    return op


@scenario("GET /task-instances/count", map_index=1)
def read_upstream_in_the_same_mapped_group():
    @task
    def double(x):
        return x * 2

    @task
    def describe(doubled):
        return f"got {doubled}"

    @task_group
    def group(x):
        return describe(double(x))

    return group.expand(x=[1, 2, 3])


@scenario(
    f"GET {STORE_ROUTE}/{{key:path}}",
    f"PUT {STORE_ROUTE}/{{key:path}}",
    f"DELETE {STORE_ROUTE}/{{key:path}}",
    task_state={
        "job_id": TaskStateStorePutBody(value="abc-123", expires_at=NOW + timedelta(days=1)),
        "expired": TaskStateStorePutBody(value="kept", expires_at=NOW - timedelta(days=1)),
        "dropped": TaskStateStorePutBody(value=1),
        "progress": TaskStateStorePutBody(value={"rows": 3}),
    },
)
def resume_from_task_state():
    @task
    def resume(task_state_store):
        found = [task_state_store.get(key) for key in ("job_id", "expired", "progress", "nope")]
        task_state_store.set("progress", {"rows": 4})
        task_state_store.set("job_id", "def-456", retention=NEVER_EXPIRE)
        task_state_store.delete("dropped")
        return [*found, task_state_store.get("progress"), task_state_store.get("dropped")]

    return resume()


@scenario(f"DELETE {STORE_ROUTE}", task_state={"job_id": TaskStateStorePutBody(value="abc-123")})
def clear_task_state():
    @task
    def clear(task_state_store):
        task_state_store.clear()
        task_state_store.set("step", 2)
        return task_state_store.get("job_id")

    return clear()


@scenario(state=TaskInstanceState.FAILED)
def store_nan_as_task_state():
    @task
    def store(task_state_store):
        task_state_store.set("ratio", float("nan"))

    return store()


@scenario(config={("state_store", "clear_on_success"): "True"})
def clear_task_state_on_success():
    def observe(context):
        SDKVariable.set("observed", context["task_state_store"].get("step", default="missing"))

    @task(on_success_callback=observe)
    def save(task_state_store):
        task_state_store.set("step", "saved")

    return save()


def stub_with_arguments():
    @task
    def extract():
        return ["order"]

    @task.stub(execution_timeout=timedelta(minutes=5), params={"table": "orders"})
    def load(rows: list, country: str, limit: int = 10): ...

    return load(extract(), "tw")


def stub_without_arguments():
    @task.stub
    def load(): ...

    return load()


def mapped_stub():
    @task.stub
    def load(rows: list, country: str, limit: int = 10): ...

    return load.partial(country="tw").expand(rows=[["order"], ["refund"]])


def stub_that_a_task_maps_over():
    @task.stub
    def extract(): ...

    @task
    def load(row): ...

    load.expand(row=(op := extract()))
    return op


def read_another_run():
    @task
    def read(ti):
        return ti.xcom_pull(task_ids="extract", run_id="earlier")

    build_extract([1, 2]) >> (op := read())
    return op


def build_read_of_prior_dates(**pull):
    @task
    def push(ti):
        if ti.run_id == "earlier":
            ti.xcom_push(key="watermark", value=5)

    @task
    def read(ti):
        return ti.xcom_pull(task_ids="push", key="watermark", include_prior_dates=True, **pull)

    push() >> (op := read())
    return op


def read_prior_dates():
    return build_read_of_prior_dates()


def read_prior_dates_of_one_map_index():
    return build_read_of_prior_dates(map_indexes=-1)


def trigger_without_a_count():
    return TriggerDagRunOperator(
        task_id="trigger", trigger_dag_id="contract", durable=False, openlineage_inject_parent_info=False
    )


def build_dag(build: Callable) -> DAG:
    with DAG("contract", schedule=None, params={"limit": 10}) as dag:
        build()
    return dag


def write_dag_file(folder: Path, build: Callable) -> Path:
    path = folder / "contract.py"
    path.write_text(
        f"from {__name__} import build_dag, {build.__name__}\n\ndag = build_dag({build.__name__})\n"
    )
    return path


def run_in_task_process(ti: TaskInstance, dag_file: Path, client: Client) -> tuple[str, str] | None:
    """
    Run a task instance as a worker does, with ``client`` answering the requests of the supervisor.

    Return the class name and text of the exception that the task log reports, or None. The task process is
    forked, also on macOS where a worker starts a new interpreter, so that it keeps the clock and the
    configuration of the test.
    """
    client.headers["X-Airflow-In-Process-Attempt-Id"] = str(ti.id)
    bundle = {
        "name": "contract",
        "classpath": "airflow.dag_processing.bundles.local.LocalDagBundle",
        "kwargs": {"path": str(dag_file.parent)},
    }
    task_log = CapturingLogger()
    with (
        conf_vars({("dag_processor", "dag_bundle_config_list"): json.dumps([bundle])}),
        time_machine.travel(NOW, tick=False),
    ):
        process = ActivitySubprocess.start(
            what=TIModel.model_validate(ExecuteTask.make(ti).ti.model_dump()),
            dag_rel_path=dag_file.name,
            bundle_info=BundleInfo(name="contract", version=None),
            client=client,
            target=main,
            logger=structlog.wrap_logger(task_log, processors=[]),
        )
        try:
            exit_code = process.wait()
        except BaseException:
            os.killpg(process.pid, signal.SIGKILL)
            raise
    assert exit_code == 0
    for call in task_log.calls:
        if call.kwargs.get("event") == "Task failed with exception":
            error = call.kwargs["error_detail"][0]
            return error["exc_type"], error["exc_value"]
    return None


def create_server_run(
    scenario: Scenario, dag_maker, session, dag_file: Path, client: Client
) -> tuple[DagRun, TaskInstance]:
    """Create the Dag run and an earlier one that succeeded, run the upstream tasks, and queue the task."""
    with dag_maker("contract", schedule=None, params={"limit": 10}, serialized=True):
        op = scenario.build()
    operator = getattr(op, "operator", op)
    earlier = dag_maker.create_dagrun(
        run_id="earlier",
        logical_date=LOGICAL_DATE - timedelta(days=1),
        state=DagRunState.SUCCESS,
        start_date=LOGICAL_DATE - timedelta(hours=23),
    )
    earlier.end_date = LOGICAL_DATE - timedelta(hours=22)
    dag_run = dag_maker.create_dagrun(run_id="this", logical_date=LOGICAL_DATE, conf={"limit": 99})
    session.add_all(Variable(key=key, val=val) for key, val in {"table": "orders", "previous": "v0"}.items())
    session.add(Connection("warehouse", conn_type="postgres", host="wh", schema="dw", extra='{"a": 1}'))
    upstream = operator.get_flat_relative_ids(upstream=True)
    for run in (earlier, dag_run):
        tis = run.get_task_instances(session=session)
        for upstream_task in dag_maker.dag.topological_sort():
            for ti in tis:
                # A mapped task without instances is skipped from the start.
                if ti.task_id == upstream_task.task_id and ti.task_id in upstream and ti.state is None:
                    ti.state, ti.try_number = TaskInstanceState.QUEUED, 1
                    session.commit()
                    assert run_in_task_process(ti, dag_file, client) is None
    ti = dag_run.get_task_instance(operator.task_id, map_index=scenario.map_index, session=session)
    ti.state, ti.try_number = TaskInstanceState.QUEUED, scenario.try_number
    session.commit()
    for key, entry in scenario.task_state.items():
        client.task_state_store.set(ti.id, key, entry.value, expires_at=entry.expires_at)
    return dag_run, ti


def get_xcoms(session) -> dict[tuple[str, str, str, str, int], Any]:
    rows = session.execute(
        select(
            TaskInstance.dag_id,
            TaskInstance.run_id,
            TaskInstance.task_id,
            XComModelV2.key,
            TaskInstance.map_index,
            XComModelV2.value,
        )
        .join(TaskInstance, TaskInstance.id == XComModelV2.task_instance_id)
        .where(TaskInstance.run_id == "this")
        # A retry archives the attempt that ran.
        .execution_options(include_all_attempts=True)
    )
    return {tuple(key): value for *key, value in rows}


def get_variables(session) -> dict[str, str]:
    return {row.key: row.val for row in session.scalars(select(Variable))}


def get_task_state(ti: TaskInstance, session) -> dict[str, TaskStateStorePutBody]:
    rows = session.scalars(
        select(TaskStateStoreModel).filter_by(
            dag_id=ti.dag_id,
            run_id=ti.run_id,
            task_id=ti.task_id,
            region_id=ti.region_id,
            region_index=ti.region_index,
        )
    )
    return {
        row.key: TaskStateStorePutBody(value=json.loads(row.value), expires_at=row.expires_at) for row in rows
    }


STUB_FIELDS = {"arg_bindings", "execution_timeout", "needs_mapped_length", "params"}


def get_stub_fields(task: SerializedOperator) -> dict[str, Any]:
    """Return what the run context of a stub task takes from its serialized Dag."""
    if not task.is_stub:
        return {}
    params = get_params(task).items()
    return {
        "arg_bindings": task.arg_bindings,
        "execution_timeout": get_execution_timeout(task),
        "needs_mapped_length": get_needs_mapped_length(task),
        "params": {name: param.model_dump(mode="json", exclude_unset=True) for name, param in params},
    }


def build_api(
    dag_run: DagRun,
    ti: TaskInstance,
    session,
    client: Client,
    *,
    record_dag_run_triggers: bool = True,
    **run_context: Any,
) -> InMemoryExecutionAPI:
    """Build the in-memory API from what the server holds before the task instance starts."""
    assert dag_run.dag is not None
    task_instances = defaultdict(list)
    for other in dag_run.get_task_instances(session=session):
        task_instances[other.task_id].append(other.map_index)
    api = InMemoryExecutionAPI(
        TIRunContext(
            dag_run=client.dag_runs.get_detail(dag_run.dag_id, dag_run.run_id),
            max_tries=ti.max_tries,
            should_retry=ti.try_number <= ti.max_tries,
            **get_stub_fields(dag_run.dag.get_task(ti.task_id)),
            **run_context,
        ),
        task_coordinates=(ti.task_id, ti.map_index),
        task_instances=task_instances,
        record_dag_run_triggers=record_dag_run_triggers,
    )
    api.xcoms.update(get_xcoms(session))
    api.variables.update(get_variables(session))
    api.task_state.update(get_task_state(ti, session))
    api.connections["warehouse"] = client.connections.get("warehouse")
    api.previous_success = client.task_instances.get_previous_successful_dagrun(ti.id)
    return api


def get_in_memory_result(api: InMemoryExecutionAPI) -> dict[str, Any]:
    update = api.state_updates[-1]
    return {
        "state": update.state,
        "xcoms": api.xcoms,
        "skipped": sorted(
            (task_id, map_index)
            for task_id, map_indexes in api.task_instances.items()
            for map_index in map_indexes or ()
            if not {task_id, (task_id, map_index)}.isdisjoint(api.skipped_downstream)
        ),
        "rendered_fields": api.rendered_fields,
        "rendered_map_index": api.rendered_map_index,
        "variables": api.variables,
        "task_state": api.task_state,
        "deferral": (
            update.classpath,
            deserialize(update.trigger_kwargs),
            update.trigger_timeout,
            update.next_method,
            deserialize(update.next_kwargs),
        )
        if isinstance(update, TIDeferredStatePayload)
        else None,
        "reschedule_date": update.reschedule_date if isinstance(update, TIRescheduleStatePayload) else None,
        "triggered_dag_runs": [
            (dag_id, run_id, body.conf, body.logical_date) for dag_id, run_id, body in api.triggered_dag_runs
        ],
    }


def get_server_result(dag_run: DagRun, ti: TaskInstance, attempt_id, session) -> dict[str, Any]:
    session.expire_all()
    tis = dag_run.get_task_instances(session=session)
    [ran] = [t for t in tis if (t.task_id, t.map_index) == (ti.task_id, ti.map_index)]
    assert dag_run.dag is not None
    downstream = dag_run.dag.get_task(ti.task_id).get_flat_relative_ids(upstream=False)
    rendered = RenderedTaskInstanceFields.get_for_attempt(attempt_id, session=session)
    trigger = session.get(Trigger, ran.trigger_id) if ran.trigger_id else None
    return {
        "state": ran.state,
        "xcoms": get_xcoms(session),
        "skipped": sorted(
            (t.task_id, t.map_index)
            for t in tis
            if t.state == TaskInstanceState.SKIPPED and t.task_id in downstream
        ),
        "rendered_fields": rendered.rendered_fields if rendered else None,
        # The property gives the map index when no label is stored.
        "rendered_map_index": ran._rendered_map_index,
        "variables": get_variables(session),
        "task_state": get_task_state(ti, session),
        "deferral": (
            trigger.classpath,
            trigger.kwargs,
            ran.trigger_timeout - NOW if ran.trigger_timeout else None,
            ran.next_method,
            deserialize(ran.next_kwargs),
        )
        if trigger
        else None,
        "reschedule_date": session.scalar(
            select(TaskReschedule.reschedule_date).where(TaskReschedule.ti_id == attempt_id)
        ),
        "triggered_dag_runs": [
            (run.dag_id, run.run_id, run.conf, run.logical_date)
            for run in session.scalars(
                select(DagRun).where(DagRun.run_type == DagRunType.OPERATOR_TRIGGERED).order_by(DagRun.id)
            )
        ],
    }


@pytest.fixture(autouse=True)
def _clean_db(session):
    def clean():
        clear_db_assets()
        clear_db_variables()
        clear_db_connections(add_default_connections_back=False)
        session.execute(delete(TaskStateStoreModel))
        session.commit()

    clean()
    yield
    clean()


@pytest.mark.parametrize("scenario", [pytest.param(s, id=s.build.__name__) for s in SCENARIOS])
def test_in_memory_matches_server(scenario, dag_maker, session, tmp_path, task_sdk_client):
    dag_file = write_dag_file(tmp_path, scenario.build)
    requests: list[httpx2.Request] = []
    with conf_vars(scenario.config):
        dag_run, ti = create_server_run(scenario, dag_maker, session, dag_file, task_sdk_client)
        api = build_api(dag_run, ti, session, task_sdk_client)
        in_memory_client = api.build_client()
        in_memory_client.event_hooks["request"].append(requests.append)
        # A retry gives the task instance a new id.
        attempt_id = ti.id
        session.commit()
        in_memory_error = run_in_task_process(ti, dag_file, in_memory_client)
        server_error = run_in_task_process(ti, dag_file, task_sdk_client)

    api.raise_if_unhandled()
    assert in_memory_error == server_error
    server_result = get_server_result(dag_run, ti, attempt_id, session)
    assert get_in_memory_result(api) == server_result
    assert server_result["state"] == scenario.state
    assert set(scenario.routes) <= {api._match_route(request)[0] for request in requests}


@pytest.mark.parametrize(
    ("build", "map_index", "resumed", "stub_fields"),
    [
        pytest.param(
            stub_with_arguments,
            -1,
            {},
            {"arg_bindings", "execution_timeout", "needs_mapped_length", "params"},
            id="stub",
        ),
        pytest.param(
            stub_without_arguments, -1, {}, {"needs_mapped_length", "params"}, id="stub-without-arguments"
        ),
        pytest.param(mapped_stub, 1, {}, {"arg_bindings", "needs_mapped_length", "params"}, id="mapped-stub"),
        pytest.param(
            stub_that_a_task_maps_over,
            -1,
            {},
            {"needs_mapped_length", "params"},
            id="stub-that-a-task-maps-over",
        ),
        pytest.param(
            start_with_own_xcoms,
            1,
            {"next_method": "finish", "next_kwargs": {"event": 1}, "start_date": LOGICAL_DATE},
            set(),
            id="resumed-after-a-deferral",
        ),
    ],
)
def test_start_response_matches_server(
    build, map_index, resumed, stub_fields, dag_maker, session, tmp_path, task_sdk_client
):
    dag_file = write_dag_file(tmp_path, build)
    scenario = Scenario(build, map_index=map_index)
    dag_run, ti = create_server_run(scenario, dag_maker, session, dag_file, task_sdk_client)
    for name, value in resumed.items():
        setattr(ti, name, value)
    api = build_api(dag_run, ti, session, task_sdk_client, **resumed)
    session.commit()

    in_memory_start, server_start = (
        # The task process receives only the fields that are set.
        client.task_instances.start(ti.id, 1, NOW).model_dump(exclude_unset=True)
        for client in (api.build_client(), task_sdk_client)
    )

    assert in_memory_start == server_start
    assert server_start.keys() & STUB_FIELDS == stub_fields


@pytest.mark.parametrize(
    ("build", "message"),
    [
        pytest.param(
            read_another_run,
            f"a task that reads an XCom of another Dag run (request: GET {XCOM_ROUTE}/slice)",
            id="read_another_run",
        ),
        pytest.param(
            read_prior_dates,
            f"a task that reads an XCom of another Dag run (request: GET {XCOM_ROUTE}/slice)",
            id="read_prior_dates",
        ),
        pytest.param(
            read_prior_dates_of_one_map_index,
            f"a task that reads an XCom of another Dag run (request: GET {XCOM_ROUTE})",
            id="read_prior_dates_of_one_map_index",
        ),
        pytest.param(
            trigger_dag_run,
            "a task that counts runs of a Dag, as TriggerDagRunOperator does before it triggers one"
            " (request: GET /dag-runs/count)",
            id="trigger_dag_run",
        ),
        pytest.param(
            trigger_without_a_count,
            "a task that triggers a Dag run (request: POST /dag-runs/{dag_id}/{run_id})",
            id="trigger_without_a_count",
        ),
    ],
)
def test_in_memory_refuses_what_only_the_server_can_answer(
    build, message, dag_maker, session, tmp_path, task_sdk_client
):
    dag_file = write_dag_file(tmp_path, build)
    dag_run, ti = create_server_run(Scenario(build), dag_maker, session, dag_file, task_sdk_client)
    api = build_api(dag_run, ti, session, task_sdk_client, record_dag_run_triggers=False)
    session.commit()

    run_in_task_process(ti, dag_file, api.build_client())

    with pytest.raises(NotImplementedError, match=re.escape(message)):
        api.raise_if_unhandled()
    assert run_in_task_process(ti, dag_file, task_sdk_client) is None
    assert api.triggered_dag_runs == []


def get_body_shape(annotation: Any) -> Any:
    """Name the models of a request body, as the server and the Task SDK each have their own classes."""
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation.__name__
    if get_origin(annotation) is Annotated:
        return get_body_shape(get_args(annotation)[0])
    if get_origin(annotation) in (Union, UnionType):
        return frozenset(map(get_body_shape, get_args(annotation)))
    return annotation


def get_task_routes() -> dict[str, tuple[set[str], Any]]:
    """Return the query parameters and the body of each real route that the token of a task may call."""
    contexts = [
        context
        for context in iter_route_contexts(list(execution_api_router.routes))
        if isinstance(context.original_route, APIRoute)
    ]
    paths = get_openapi(title="", version="", routes=contexts)["paths"]
    routes = {}
    for context in contexts:
        token_types = getattr(context.original_route, "allowed_token_types", {"execution"})
        for method in context.methods or ():
            operation = paths[context.path_format][method.lower()]
            requirements = operation.get("security", [])
            self_scopes = {
                scope
                for requirement in requirements
                for scopes in requirement.values()
                for scope in scopes
                if scope.endswith(":self")
            }
            if requirements and "execution" in token_types and self_scopes <= {"ti:self"}:
                query = {param["name"] for param in operation.get("parameters", []) if param["in"] == "query"}
                body = None if context.body_field is None else context.body_field.field_info.annotation
                routes[f"{method} {context.path}"] = (query, get_body_shape(body))
    return routes


def test_every_declared_route_matches_the_real_server():
    task_routes = get_task_routes()

    assert ROUTES.keys().isdisjoint(REFUSED_ROUTES)
    assert (ROUTES.keys() | REFUSED_ROUTES.keys()) - task_routes.keys() == set()
    assert {
        route: ({*spec.query, *spec.refused_query} - task_routes[route][0], get_body_shape(spec.body))
        for route, spec in ROUTES.items()
    } == {route: (set(), task_routes[route][1]) for route in ROUTES}


def test_every_undeclared_route_is_refused():
    api = InMemoryExecutionAPI(
        TIRunContext.model_construct(), task_coordinates=("task", -1), task_instances={"task": [-1]}
    )
    swallowed = {}
    for route in get_task_routes().keys() - ROUTES.keys() - REFUSED_ROUTES.keys():
        method, template = route.split(" ", 1)
        request = httpx2.Request(method, f"http://in-memory.invalid{re.sub(r'{[^}]+}', 'x', template)}")
        if (matched := api._match_route(request)[0]) in ROUTES:
            swallowed[route] = matched

    assert swallowed == {}, (
        "The in-memory Execution API answers each of these real routes as the declared route it maps to. "
        "Declare each in REFUSED_ROUTES of airflow.sdk.api._in_memory, or in ROUTES ahead of the route that "
        "swallows it."
    )


def test_every_answered_route_has_a_scenario():
    assert {route for scenario in SCENARIOS for route in scenario.routes} == ROUTES.keys()
