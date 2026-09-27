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

import logging
import re
import urllib.parse
from unittest.mock import patch
from uuid import uuid4

import pytest
from fastapi import FastAPI, HTTPException, Path, Request, status
from fastapi.testclient import TestClient
from sqlalchemy import delete, event, func, select, update
from sqlalchemy.orm import Session

from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.tokens import JWTValidator
from airflow.api_fastapi.execution_api.datamodels.token import ExecutionToken, TIClaims, TIToken
from airflow.api_fastapi.execution_api.datamodels.xcom import MAX_XCOM_KEYS_PER_REQUEST, XComResponse
from airflow.api_fastapi.execution_api.in_process import TRIGGER_TI_ID_HEADER, InProcessExecutionAPI
from airflow.api_fastapi.execution_api.security import _jwt_bearer, require_auth
from airflow.exceptions import TaskNotFound
from airflow.models.callback import CallbackFetchMethod, ExecutorCallback
from airflow.models.dag import DagModel
from airflow.models.dagrun import DagRun
from airflow.models.dynamic_region import SENTINEL_REGION_ID, AmbiguousProducerError, DynamicRegion
from airflow.models.task_coordinates import TaskCoordinateResolver
from airflow.models.taskinstance import LegacyTaskDataOwner, TaskInstance
from airflow.models.trigger import Trigger
from airflow.models.xcom import (
    EXTERNAL_CLEAR_TARGET_XCOM_KEY,
    XCOM_RETURN_KEY,
    XComModel,
    XComModelV1,
    XComModelV2,
    xcom_entity,
)
from airflow.providers.standard.operators.empty import EmptyOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import task_group
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.sdk.definitions.callback import SyncCallback
from airflow.sdk.serde import deserialize, serialize
from airflow.utils.session import create_session
from airflow.utils.state import DagRunState, TaskInstanceState

from tests_common.test_utils.asserts import capture_orm_selects
from tests_common.test_utils.config import conf_vars
from tests_common.test_utils.db import clear_db_triggers

pytestmark = pytest.mark.db_test

TRIGGERER_ID = 7


@pytest.mark.parametrize("suffix", ["", "/item/0", "/item/-1", "/slice"])
def test_regional_mapped_xcom_reads_resolve_live_producers_before_slicing(client, dag_maker, session, suffix):
    with dag_maker(serialized=True):
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
    dr = dag_maker.create_dagrun()
    first = DynamicRegion.get_or_create(dag_id=dr.dag_id, run_id=dr.run_id, node_id="mapped", session=session)
    session.add(first)
    session.flush()
    replacement = DynamicRegion(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id="mapped", forked_from_region_id=first.id
    )
    session.add(replacement)
    session.flush()
    tis = sorted(dr.task_instances, key=lambda ti: ti.region_index)
    tis[0].region_id = first.id
    tis[1].region_id = replacement.id
    superseded = TaskInstance(
        tis[0].task, tis[0].dag_version_id, run_id=dr.run_id, map_index=1, region_id=first.id
    )
    session.add(superseded)
    session.flush()
    for ti, value in [(tis[0], "zero"), (superseded, "archived"), (tis[1], "one")]:
        XComModel.set_for_attempt(
            task_instance_id=ti.id, key="key", value=value, serialize=False, session=session
        )
    superseded.archive(reason="test", session=session)
    session.commit()
    url = f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/mapped/key"

    assert client.head(url).headers["Content-Range"] == "map_indexes 2"
    response = client.get(url + suffix, params={"map_index": 0} if not suffix else {})
    assert response.status_code == 200
    expected = {
        "": {"key": "key", "value": "zero"},
        "/item/0": "zero",
        "/item/-1": "one",
        "/slice": ["zero", "one"],
    }
    assert response.json() == expected[suffix]


@pytest.fixture
def loop_xcoms(dag_maker, session, authenticate_as):
    @task_group
    def body():
        EmptyOperator(task_id="producer") >> EmptyOperator(task_id="consumer")

    with dag_maker(serialized=True) as dag:
        EmptyOperator(task_id="outside") >> create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    first = DynamicRegion.get_or_create(dag_id=dr.dag_id, run_id=dr.run_id, node_id="body", session=session)
    session.add(first)
    session.flush()
    replacement = DynamicRegion(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id="body", forked_from_region_id=first.id
    )
    session.add(replacement)
    session.flush()
    tis = {ti.task_id: ti for ti in dr.task_instances}
    producer, consumer = tis["body.producer"], tis["body.consumer"]
    producer.region_id, producer.region_index = first.id, 2
    consumer.region_id, consumer.region_index = replacement.id, 2
    previous = TaskInstance(
        task=dag.get_task(producer.task_id), run_id=dr.run_id, dag_version_id=producer.dag_version_id
    )
    previous.region_id, previous.region_index = first.id, 1
    session.add(previous)
    session.flush()
    for ti, value in [(producer, "current"), (previous, "previous"), (tis["outside"], "outside")]:
        XComModel.set_for_attempt(
            task_instance_id=ti.id, key="key", value=value, serialize=False, session=session
        )
    session.commit()
    authenticate_as(consumer)
    return dr, producer, consumer, previous


@pytest.mark.parametrize("suffix", ["", "/item/0", "/item/-1", "/slice"])
def test_previous_iteration_xcom_uses_retained_predecessor(client, loop_xcoms, suffix):
    dr, producer, _, _ = loop_xcoms
    url = f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/{producer.task_id}/key"
    params = {"previous_iteration": True}

    response = client.get(url + suffix, params=params)

    assert response.status_code == 200
    expected = {"": {"key": "key", "value": "previous"}, "/slice": ["previous"]}
    assert response.json() == expected.get(suffix, "previous")
    assert client.head(url, params=params).headers["Content-Range"] == "map_indexes 1"


def test_previous_iteration_of_the_first_pass_finds_nothing(client, loop_xcoms, authenticate_as):
    """Asking the first pass for its predecessor asks for a pass below the first, which has none."""
    dr, _, _, previous = loop_xcoms
    authenticate_as(previous)

    response = client.get(
        f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/{previous.task_id}/key",
        params={"previous_iteration": True},
    )

    assert response.status_code == 404


def test_previous_iteration_rejects_prior_dates(client, loop_xcoms):
    dr, producer, _, _ = loop_xcoms

    response = client.get(
        f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/{producer.task_id}/key",
        params={"previous_iteration": True, "include_prior_dates": True},
    )

    assert response.status_code == 400


def test_previous_mapped_iteration_reads_retained_slots_before_count_and_slice(
    client, dag_maker, session, authenticate_as
):
    @task_group
    def body():
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(
            op_args=[[1], [2]]
        ) >> EmptyOperator(task_id="consumer")

    with dag_maker(serialized=True) as dag:
        create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    parent = DynamicRegion.get_or_create(dag_id=dr.dag_id, run_id=dr.run_id, node_id="body", session=session)
    session.add(parent)
    session.flush()
    previous = DynamicRegion.get_or_create(
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        node_id="body.mapped",
        parent_region_id=parent.id,
        parent_region_index=1,
        session=session,
    )
    current = DynamicRegion.get_or_create(
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        node_id="body.mapped",
        parent_region_id=parent.id,
        parent_region_index=2,
        session=session,
    )
    session.add_all([previous, current])
    session.flush()
    replacement = DynamicRegion(
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        node_id="body.mapped",
        parent_region_id=parent.id,
        parent_region_index=1,
        forked_from_region_id=previous.id,
    )
    session.add(replacement)
    session.flush()
    consumer = next(ti for ti in dr.task_instances if ti.task_id == "body.consumer")
    consumer.region_id, consumer.region_index = parent.id, 2
    for ti in dr.task_instances:
        if ti.task_id == "body.mapped":
            ti.region_id = current.id
    producers = {}
    for region, index in [(previous, 0), (previous, 1), (replacement, 1)]:
        ti = TaskInstance(
            task=dag.get_task("body.mapped"), run_id=dr.run_id, dag_version_id=consumer.dag_version_id
        )
        ti.region_id, ti.region_index = region.id, index
        session.add(ti)
        producers[region.id, index] = ti
    session.flush()
    producers[previous.id, 1].archive(reason="cleared", session=session)
    for (region, index), value in [
        ((previous, 0), "retained"),
        ((previous, 1), "archived"),
        ((replacement, 1), "replacement"),
    ]:
        XComModel.set_for_attempt(
            task_instance_id=producers[region.id, index].id,
            key="key",
            value=value,
            serialize=False,
            session=session,
        )
    session.commit()
    authenticate_as(consumer)
    url = f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/body.mapped/key"
    params = {"previous_iteration": True}
    assert client.head(url, params=params).headers["Content-Range"] == "map_indexes 2"
    assert client.get(url + "/slice", params=params).json() == ["retained", "replacement"]
    assert client.get(url + "/item/-1", params=params).json() == "replacement"


LOOP_SEQUENCES = {
    "unmapped": ("body.step", ["step-1", "step-2", "step-3"]),
    "mapped": ("body.fanout", ["1-0", "1-1", "2-0", "2-1", "3-0", "3-1"]),
}


@pytest.fixture
def outside_loop_run(dag_maker, session, authenticate_as):
    @task_group
    def body():
        EmptyOperator(task_id="step") >> PythonOperator.partial(task_id="fanout", python_callable=str).expand(
            op_args=[[1], [2]]
        )

    with dag_maker(serialized=True) as dag:
        loop = create_loop(body, max_iterations=3)
        PythonOperator(
            task_id="outside",
            python_callable=list,
            op_args=[loop["step"].output, loop["fanout"].output],
        )
    dr = dag_maker.create_dagrun()
    root = session.scalar(
        select(DynamicRegion).where(
            DynamicRegion.dag_id == dr.dag_id,
            DynamicRegion.run_id == dr.run_id,
            DynamicRegion.node_id == "body",
        )
    )
    tis = {(ti.task_id, ti.region_id, ti.region_index): ti for ti in dr.task_instances}
    steps = {1: tis["body.step", root.id, 1]}
    fanouts = {(1, ti.region_index): ti for ti in dr.task_instances if ti.task_id == "body.fanout"}
    for iteration in (2, 3):
        steps[iteration] = TaskInstance(
            dag.get_task("body.step"),
            dr.created_dag_version_id,
            run_id=dr.run_id,
            region_id=root.id,
            region_index=iteration,
        )
        nested = DynamicRegion.get_or_create(
            dag_id=dr.dag_id,
            run_id=dr.run_id,
            node_id="body.fanout",
            parent_region_id=root.id,
            parent_region_index=iteration,
            session=session,
        )
        session.add_all([steps[iteration], nested])
        session.flush()
        for slot in range(2):
            fanouts[iteration, slot] = TaskInstance(
                dag.get_task("body.fanout"),
                dr.created_dag_version_id,
                run_id=dr.run_id,
                region_id=nested.id,
                region_index=slot,
            )
            session.add(fanouts[iteration, slot])
    session.flush()
    for iteration in (3, 2, 1):
        XComModel.set_for_attempt(
            task_instance_id=steps[iteration].id,
            key="key",
            value=f"step-{iteration}",
            serialize=False,
            session=session,
        )
        XComModel.set_for_attempt(
            task_instance_id=steps[iteration].id,
            key=XCOM_RETURN_KEY,
            value=f"returned-{iteration}",
            serialize=False,
            session=session,
        )
        for slot in (1, 0):
            XComModel.set_for_attempt(
                task_instance_id=fanouts[iteration, slot].id,
                key="key",
                value=f"{iteration}-{slot}",
                serialize=False,
                session=session,
            )
    session.commit()
    outside = next(ti for ti in dr.task_instances if ti.task_id == "outside")
    authenticate_as(outside)
    return dr, dag, root, steps, authenticate_as


def get_loop_url(dr, task_id):
    return f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/{task_id}/key"


@pytest.mark.parametrize("shape", LOOP_SEQUENCES)
def test_outside_caller_reads_every_iteration_of_a_loop_task(client, outside_loop_run, shape):
    dr = outside_loop_run[0]
    task_id, expected = LOOP_SEQUENCES[shape]
    url = get_loop_url(dr, task_id)

    assert client.head(url).headers["Content-Range"] == f"map_indexes {len(expected)}"
    assert client.get(f"{url}/slice").json() == expected
    for offset, value in enumerate(expected):
        assert client.get(f"{url}/item/{offset}").json() == value
        assert client.get(f"{url}/item/{offset - len(expected)}").json() == value
    assert client.get(f"{url}/item/{len(expected)}").status_code == 404
    assert client.get(url, params={"offset": -1}).json() == {"key": "key", "value": expected[-1]}


@pytest.mark.parametrize("shape", LOOP_SEQUENCES)
@pytest.mark.parametrize(
    ("method", "suffix"), [("HEAD", ""), ("GET", "/slice"), ("GET", "/item/-1"), ("GET", "?offset=-1")]
)
def test_parsing_attempt_id_does_not_select_a_loop_iteration(
    client, session, outside_loop_run, shape, method, suffix
):
    dr, _, _, steps, _ = outside_loop_run
    token = ExecutionToken.model_validate(
        {
            "id": steps[1].id,
            "claims": {
                "scope": "dag_parse",
                "exp": 2000000000,
                "dag_bundles": [session.get(DagModel, dr.dag_id).bundle_name],
                "job_id": 1,
                "session_id": steps[1].id,
                "relative_fileloc": "dag.py",
            },
        }
    )
    exec_app = client.app.routes[-1].app
    exec_app.dependency_overrides[require_auth] = lambda: token
    task_id, _ = LOOP_SEQUENCES[shape]
    url = get_loop_url(dr, task_id)

    response = client.request(method, f"{url}{suffix}")

    assert response.status_code == 400
    if method != "HEAD":
        assert response.json()["detail"] == (
            "A loop producer requires an explicit scope or a consumer inside the loop"
        )


def test_outside_task_that_uses_loop_outputs_waits_for_the_gate_and_reads_the_loop_task_xcom(
    client, dag_maker, outside_loop_run
):
    dr = outside_loop_run[0]
    consumer = dag_maker.serialized_dag.get_task("outside")

    assert consumer.upstream_task_ids == {"body.__loop_gate"}
    url = f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/body.step/{XCOM_RETURN_KEY}"
    assert client.head(url).headers["Content-Range"] == "map_indexes 3"
    assert client.get(f"{url}/slice").json() == ["returned-1", "returned-2", "returned-3"]
    assert client.get(f"{url}/item/-1").json() == "returned-3"


@pytest.mark.parametrize("shape", LOOP_SEQUENCES)
@pytest.mark.parametrize(
    "params",
    [
        {"start": 1},
        {"stop": 3},
        {"stop": -1},
        {"start": -2},
        {"start": 1, "stop": -1},
        {"start": -3, "stop": 2},
        {"step": -1},
        {"step": 2},
    ],
)
def test_outside_caller_slices_a_loop_task_depth_first(client, outside_loop_run, shape, params):
    dr = outside_loop_run[0]
    task_id, expected = LOOP_SEQUENCES[shape]

    response = client.get(f"{get_loop_url(dr, task_id)}/slice", params=params)

    assert response.json() == expected[slice(params.get("start"), params.get("stop"), params.get("step"))]


@pytest.mark.parametrize("shape", LOOP_SEQUENCES)
def test_outside_caller_reads_a_forked_loop_from_the_region_that_owns_each_pass(
    client, session, outside_loop_run, shape
):
    dr, dag, root, steps, _ = outside_loop_run
    fork = DynamicRegion(
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        node_id="body",
        forked_from_region_id=root.id,
        resumes_from_index=3,
    )
    nested = DynamicRegion(
        dag_id=dr.dag_id,
        run_id=dr.run_id,
        node_id="body.fanout",
        parent_region_id=None,
        parent_region_index=None,
    )
    session.add(fork)
    session.flush()
    nested.parent_region_id, nested.parent_region_index = fork.id, 3
    session.add(nested)
    session.flush()
    replacements = [
        TaskInstance(
            dag.get_task("body.step"),
            dr.created_dag_version_id,
            run_id=dr.run_id,
            region_id=fork.id,
            region_index=3,
        ),
        *(
            TaskInstance(
                dag.get_task("body.fanout"),
                dr.created_dag_version_id,
                run_id=dr.run_id,
                region_id=nested.id,
                region_index=slot,
            )
            for slot in range(2)
        ),
    ]
    session.add_all(replacements)
    session.flush()
    for ti, value in zip(replacements, ["step-3-again", "3-0-again", "3-1-again"]):
        XComModel.set_for_attempt(
            task_instance_id=ti.id, key="key", value=value, serialize=False, session=session
        )
    session.commit()
    task_id = LOOP_SEQUENCES[shape][0]
    expected = {
        "unmapped": ["step-1", "step-2", "step-3-again"],
        "mapped": ["1-0", "1-1", "2-0", "2-1", "3-0-again", "3-1-again"],
    }[shape]
    url = get_loop_url(dr, task_id)

    assert client.head(url).headers["Content-Range"] == f"map_indexes {len(expected)}"
    assert client.get(f"{url}/slice").json() == expected
    assert client.get(f"{url}/item/-1").json() == expected[-1]


def test_outside_caller_cannot_read_a_single_value_of_a_loop_task(client, outside_loop_run):
    dr = outside_loop_run[0]

    assert client.get(get_loop_url(dr, "body.step")).status_code == 400


@pytest.mark.parametrize("iteration", [1, 2, 3])
def test_outside_caller_reads_one_pass_of_a_loop_task_it_names(client, outside_loop_run, iteration):
    """
    A value pointing at other XComs of its producer (an iterated task's result) names the producer's
    region and pass, so its reads resolve there whoever makes them, a caller outside the loop included.
    """
    dr, _, root, _, _ = outside_loop_run

    response = client.get(
        get_loop_url(dr, "body.step"), params={"region_id": str(root.id), "region_index": iteration}
    )

    assert response.status_code == 200, response.json()
    assert response.json() == {"key": "key", "value": f"step-{iteration}"}


@pytest.mark.parametrize(
    "region_index",
    [
        pytest.param(0, id="before-the-first-pass"),
        pytest.param(4, id="after-the-last-pass"),
        pytest.param(-1, id="negative"),
    ],
)
def test_a_pass_the_loop_did_not_run_is_not_found(client, outside_loop_run, region_index):
    """A pass outside the ones the loop ran is not found, rather than answered from another pass."""
    dr, _, root, _, _ = outside_loop_run

    response = client.get(
        get_loop_url(dr, "body.step"), params={"region_id": str(root.id), "region_index": region_index}
    )

    assert response.status_code == 404, response.json()
    assert response.json()["detail"]["reason"] == "not_found"


def test_a_pass_that_is_not_an_integer_is_refused(client, outside_loop_run):
    dr, _, root, _, _ = outside_loop_run

    response = client.get(
        get_loop_url(dr, "body.step"), params={"region_id": str(root.id), "region_index": "first"}
    )

    assert response.status_code == 422


def test_loop_task_inside_the_loop_reads_another_pass_it_names(client, outside_loop_run):
    dr, _, root, steps, authenticate_as = outside_loop_run
    authenticate_as(steps[3])

    response = client.get(
        get_loop_url(dr, "body.step"), params={"region_id": str(root.id), "region_index": 1}
    )

    assert response.status_code == 200, response.json()
    assert response.json() == {"key": "key", "value": "step-1"}


@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"include_prior_dates": True}, id="prior-dates"),
        pytest.param({"previous_iteration": True}, id="previous-iteration"),
    ],
)
def test_a_named_pass_cannot_be_combined_with_a_relative_scope(client, outside_loop_run, params):
    dr, _, root, _, _ = outside_loop_run

    response = client.get(
        get_loop_url(dr, "body.step"), params={"region_id": str(root.id), "region_index": 1, **params}
    )

    assert response.status_code == 400


@pytest.fixture
def plain_task_xcom_url(create_task_instance, session):
    """The URL of an XCom pushed by a task outside any region."""
    ti = create_task_instance()
    session.add(XComModelV2(key="xcom_1", value="top-level", task_instance_id=ti.id))
    session.commit()
    return f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1"


@pytest.mark.parametrize(
    ("params", "status_code"),
    [
        pytest.param({"region_id": str(uuid4()), "region_index": 1}, 404, id="unknown-region"),
        pytest.param({"region_id": str(uuid4())}, 400, id="region-without-a-pass"),
        pytest.param({"region_index": 1}, 400, id="pass-without-a-region"),
    ],
)
def test_a_named_region_is_checked_for_a_task_without_regions(
    client, plain_task_xcom_url, params, status_code
):
    """An explicit region is refused or not found for a plain task, rather than answered with its top-level value."""
    response = client.get(plain_task_xcom_url, params=params)

    assert response.status_code == status_code, response.json()


def test_a_task_without_regions_is_read_in_its_own_region(client, plain_task_xcom_url):
    response = client.get(plain_task_xcom_url, params={"region_id": str(SENTINEL_REGION_ID)})

    assert response.status_code == 200, response.json()
    assert response.json()["value"] == "top-level"


def test_a_region_without_its_pass_is_refused_for_a_loop_task(client, outside_loop_run):
    """A region alone names every pass: a read of one value would answer with an arbitrary one."""
    dr, _, root, _, _ = outside_loop_run

    response = client.get(get_loop_url(dr, "body.step"), params={"region_id": str(root.id)})

    assert response.status_code == 400
    assert response.json()["detail"] == "An explicit producer region_id requires its region_index"


def test_a_region_with_prior_dates_is_refused_for_a_task_without_regions(client, plain_task_xcom_url):
    response = client.get(
        plain_task_xcom_url, params={"region_id": str(SENTINEL_REGION_ID), "include_prior_dates": True}
    )

    assert response.status_code == 400
    assert response.json()["detail"] == "An explicit producer region cannot be combined with prior dates"


def test_outside_caller_cannot_read_the_previous_iteration_of_a_loop_task(client, outside_loop_run):
    dr = outside_loop_run[0]

    response = client.get(f"{get_loop_url(dr, 'body.step')}/slice", params={"previous_iteration": True})

    assert response.status_code == 400


def test_outside_caller_cannot_read_a_loop_with_several_executions(client, session, outside_loop_run):
    dr, _, root, _, _ = outside_loop_run
    session.add(
        DynamicRegion(
            dag_id=dr.dag_id,
            run_id=dr.run_id,
            node_id="body",
            parent_region_id=root.id,
            parent_region_index=1,
        )
    )
    session.commit()

    response = client.get(f"{get_loop_url(dr, 'body.step')}/slice")

    assert response.status_code == 400
    assert "several executions" in response.json()["detail"]


def test_loop_task_reads_from_inside_the_loop_stay_on_one_pass(client, outside_loop_run):
    dr, _, _, steps, authenticate_as = outside_loop_run
    authenticate_as(steps[2])
    step_url = get_loop_url(dr, "body.step")
    fanout_url = get_loop_url(dr, "body.fanout")

    assert client.head(step_url).headers["Content-Range"] == "map_indexes 1"
    assert client.get(f"{step_url}/slice").json() == ["step-2"]
    assert client.get(f"{step_url}/slice", params={"previous_iteration": True}).json() == ["step-1"]
    assert client.get(f"{fanout_url}/slice").json() == ["2-0", "2-1"]
    assert client.get(f"{fanout_url}/item/-1").json() == "2-1"


def test_outside_caller_reads_every_iteration_of_a_mapped_loop_task(client, outside_loop_run):
    dr = outside_loop_run[0]
    url = get_loop_url(dr, "body.fanout")

    response = client.get(url)

    assert [r.status_code for r in response.history] == [307]
    assert response.json() == LOOP_SEQUENCES["mapped"][1]
    assert response.json() == client.get(f"{url}/slice").json()


@pytest.mark.parametrize(
    ("task_id", "params", "expected"),
    [
        pytest.param("body.step", {}, "step-2", id="unmapped"),
        pytest.param("body.fanout", {"map_index": 1}, "2-1", id="mapped-one"),
    ],
)
def test_inside_caller_reads_a_loop_task_on_its_own_pass(client, outside_loop_run, task_id, params, expected):
    dr, _, _, steps, authenticate_as = outside_loop_run
    authenticate_as(steps[2])

    response = client.get(get_loop_url(dr, task_id), params=params)

    assert response.status_code == 200
    assert response.json() == {"key": "key", "value": expected}


def test_inside_caller_reads_every_instance_of_a_loop_task_on_its_own_pass(client, outside_loop_run):
    dr, _, _, steps, authenticate_as = outside_loop_run
    authenticate_as(steps[2])

    response = client.get(get_loop_url(dr, "body.fanout"))

    assert [r.status_code for r in response.history] == [307]
    assert response.json() == ["2-0", "2-1"]


def test_inside_caller_reads_a_map_index_past_the_expansion_as_not_found(client, outside_loop_run):
    dr, _, _, steps, authenticate_as = outside_loop_run
    authenticate_as(steps[2])

    response = client.get(get_loop_url(dr, "body.fanout"), params={"map_index": 2})

    assert response.status_code == 404


@pytest.fixture
def deferred_loop_pass(session, outside_loop_run):
    dr, _, _, steps, _ = outside_loop_run
    trigger = Trigger(classpath="airflow.triggers.testing.SuccessTrigger", kwargs={})
    trigger.triggerer_id = TRIGGERER_ID
    session.add(trigger)
    session.flush()
    steps[2].state = TaskInstanceState.DEFERRED
    steps[2].trigger_id = trigger.id
    session.commit()
    yield dr, steps, trigger
    clear_db_triggers()


def test_trigger_in_a_loop_reads_and_writes_as_its_deferred_pass(session, deferred_loop_pass):
    dr, steps, _ = deferred_loop_pass
    headers = {TRIGGER_TI_ID_HEADER: str(steps[2].id)}
    step_url = f"/xcoms/{dr.dag_id}/{dr.run_id}/body.step/key"

    sessions_begun = []

    def record(api_session, *_):
        sessions_begun.append(api_session)

    with TestClient(InProcessExecutionAPI(triggerer_id=TRIGGERER_ID).app) as api:
        event.listen(Session, "after_begin", record)
        try:
            with capture_orm_selects("task_instance") as task_instance_selects:
                assert api.get(step_url, headers=headers).json() == {"key": "key", "value": "step-2"}
            assert api.head(step_url, headers=headers).headers["Content-Range"] == "map_indexes 1"
            assert api.get(f"{step_url}/slice", headers=headers).json() == ["step-2"]
            assert api.get(f"{step_url}/item/0", headers=headers).json() == "step-2"
            assert api.post(f"{step_url}-written", json="from-trigger", headers=headers).status_code == 201
            assert api.delete(step_url, headers=headers).status_code == 200
        finally:
            event.remove(Session, "after_begin", record)

    liveness_checks = [
        statement
        for statement in task_instance_selects
        if statement.startswith("SELECT task_instance.working_set FROM")
    ]
    assert len(liveness_checks) == 1
    assert len(set(map(id, sessions_begun))) == 6
    session.expire_all()
    assert XComModelV2.get_for_attempt(steps[2].id, "key-written", session=session).value == "from-trigger"
    assert XComModelV2.get_for_attempt(steps[2].id, "key", session=session) is None
    assert XComModelV2.get_for_attempt(steps[1].id, "key", session=session).value == "step-1"


@pytest.mark.parametrize(
    ("api_triggerer_id", "header", "expected_status"),
    [
        pytest.param(None, None, 403, id="api-without-triggerer-id"),
        pytest.param(TRIGGERER_ID, "not-a-uuid", 400, id="malformed-header"),
    ],
)
def test_trigger_ti_id_header_rejected(deferred_loop_pass, api_triggerer_id, header, expected_status):
    dr, steps, _ = deferred_loop_pass

    with TestClient(InProcessExecutionAPI(triggerer_id=api_triggerer_id).app) as api:
        response = api.get(
            f"/xcoms/{dr.dag_id}/{dr.run_id}/body.step/key",
            headers={TRIGGER_TI_ID_HEADER: header or str(steps[2].id)},
        )

    assert response.status_code == expected_status


NOT_DEFERRED_ON_THIS_TRIGGERER = "Task instance is not deferred on a trigger assigned to this triggerer"
NOT_A_LIVE_ATTEMPT = "Task instance is not a live attempt"


@pytest.mark.parametrize(
    ("method", "change", "expected_status", "expected_value", "expected_denial"),
    [
        pytest.param(
            "post",
            {"triggerer_id": TRIGGERER_ID + 1},
            403,
            None,
            NOT_DEFERRED_ON_THIS_TRIGGERER,
            id="write-trigger-assigned-to-another-triggerer",
        ),
        pytest.param(
            "post",
            {"state": TaskInstanceState.RUNNING},
            403,
            None,
            NOT_DEFERRED_ON_THIS_TRIGGERER,
            id="write-task-not-deferred",
        ),
        pytest.param(
            "delete",
            {"state": TaskInstanceState.RUNNING},
            403,
            None,
            NOT_DEFERRED_ON_THIS_TRIGGERER,
            id="delete-task-not-deferred",
        ),
        pytest.param(
            "get",
            {"state": TaskInstanceState.FAILED, "trigger_removed": True},
            200,
            "step-2",
            None,
            id="read-live-task-no-longer-deferred",
        ),
        pytest.param(
            "head",
            {"state": TaskInstanceState.FAILED, "trigger_removed": True},
            200,
            None,
            None,
            id="head-live-task-no-longer-deferred",
        ),
        pytest.param("get", {"archived": True}, 403, None, NOT_A_LIVE_ATTEMPT, id="read-archived-try"),
    ],
)
def test_trigger_ti_id_claim_check(
    session, deferred_loop_pass, method, change, expected_status, expected_value, expected_denial
):
    dr, steps, trigger = deferred_loop_pass
    trigger.triggerer_id = change.get("triggerer_id", TRIGGERER_ID)
    steps[2].state = change.get("state", TaskInstanceState.DEFERRED)
    if change.get("trigger_removed"):
        steps[2].trigger_id = None
        session.delete(trigger)
    session.commit()
    if change.get("archived"):
        steps[2].archive(reason="cleared", session=session)
        session.commit()

    with TestClient(InProcessExecutionAPI(triggerer_id=TRIGGERER_ID).app) as api:
        response = api.request(
            method,
            f"/xcoms/{dr.dag_id}/{dr.run_id}/body.step/key",
            headers={TRIGGER_TI_ID_HEADER: str(steps[2].id)},
            json="from-trigger" if method == "post" else None,
        )

    body = response.json() if response.content else {}
    denial = body.get("detail", {}).get("message") if expected_status == 403 else None
    assert (response.status_code, body.get("value"), denial) == (
        expected_status,
        expected_value,
        expected_denial,
    )


def test_normal_xcom_push_rejects_loop_reserved_prefix(client, create_task_instance):
    ti = create_task_instance()
    response = client.post(
        f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/_airflow_loop_decision_reason", json="forged"
    )
    assert response.status_code == 400


def test_normal_xcom_push_rejects_the_external_clear_target_key(client, create_task_instance):
    ti = create_task_instance()
    forged = {"dag_id": "other", "task_id": "t", "logical_date": "2026-10-01T00:00:00Z", "recursion_depth": 1}

    response = client.post(
        f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/{EXTERNAL_CLEAR_TARGET_XCOM_KEY}", json=forged
    )

    assert (response.status_code, response.json()["detail"]) == (400, "Reserved XCom key")


def test_loop_result_item_read_loads_no_producer_rows(dag_maker, session, client, authenticate_as):
    @task_group
    def body():
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2], [3]]) >> (
            EmptyOperator(task_id="consumer")
        )

    with dag_maker(serialized=True) as dag:
        create_loop(body, max_iterations=3)
    dr = dag_maker.create_dagrun()
    tis = {(ti.task_id, ti.map_index): ti for ti in dr.task_instances}
    consumer = tis["body.consumer", 1]
    loop_region = DynamicRegion.get_or_create(
        dag_id=dr.dag_id, run_id=dr.run_id, node_id="body", session=session
    )
    session.add(loop_region)
    session.flush()
    consumer.region_id, consumer.region_index = loop_region.id, 2
    mapped_task = dag.get_task("body.mapped")
    for iteration in range(1, 4):
        region = DynamicRegion.get_or_create(
            dag_id=dr.dag_id,
            run_id=dr.run_id,
            node_id="body.mapped",
            parent_region_id=loop_region.id,
            parent_region_index=iteration,
            session=session,
        )
        session.add(region)
        session.flush()
        for map_index in range(3):
            ti = tis.get(("body.mapped", map_index)) if iteration == 1 else None
            if ti is None:
                ti = TaskInstance(mapped_task, consumer.dag_version_id, run_id=dr.run_id, map_index=map_index)
                session.add(ti)
            ti.region_id = region.id
            session.flush()
            XComModel.set_for_attempt(
                task_instance_id=ti.id,
                key="return_value",
                value=f"{iteration}-{map_index}",
                serialize=False,
                session=session,
            )
    session.commit()
    authenticate_as(consumer)
    session.expunge_all()
    loaded = []

    def record(_, instance):
        if isinstance(instance, TaskInstance) and instance.task_id == "body.mapped":
            loaded.append(instance.id)

    event.listen(Session, "loaded_as_persistent", record)
    try:
        response = client.get(f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/body.mapped/return_value/item/0")
    finally:
        event.remove(Session, "loaded_as_persistent", record)

    assert response.json() == "2-0"
    assert loaded == []


def test_loop_xcom_omission_uses_consumer_pass_and_retained_region(client, loop_xcoms):
    dr, producer, consumer, _ = loop_xcoms
    base = f"/execution/xcoms/{dr.dag_id}/{dr.run_id}"

    assert client.get(f"{base}/{producer.task_id}/key").json() == {"key": "key", "value": "current"}
    assert client.post(f"{base}/{consumer.task_id}/key", json="consumer").status_code == 201
    assert client.get(f"{base}/{consumer.task_id}/key").json() == {"key": "key", "value": "consumer"}


def test_loop_prior_dates_are_unsupported_but_allowed_for_outside_producer(client, loop_xcoms):
    dr, producer, _, _ = loop_xcoms
    base = f"/execution/xcoms/{dr.dag_id}/{dr.run_id}"

    response = client.get(f"{base}/{producer.task_id}/key", params={"include_prior_dates": True})
    assert response.status_code == 400
    assert "not supported for tasks inside a loop" in response.json()["detail"]
    assert client.get(f"{base}/outside/key", params={"include_prior_dates": True}).json() == {
        "key": "key",
        "value": "outside",
    }


def test_loop_prior_dates_for_unknown_target_run_falls_through_to_plain_read(client, loop_xcoms):
    dr, producer, _, _ = loop_xcoms

    response = client.get(
        f"/execution/xcoms/{dr.dag_id}/other_dag_run/{producer.task_id}/key",
        params={"include_prior_dates": True},
    )

    assert response.status_code == 404


@pytest.fixture
def single_pass_loop(dag_maker, session, authenticate_as):
    @task_group
    def body():
        EmptyOperator(task_id="step")

    with dag_maker(serialized=True):
        create_loop(body, max_iterations=3)
        EmptyOperator(task_id="outside")
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2]])
    dr = dag_maker.create_dagrun()
    session.commit()
    tis = {(ti.task_id, ti.map_index): ti for ti in dr.task_instances}
    return dr, tis, authenticate_as


@pytest.mark.parametrize("method", ["post", "delete"])
def test_xcom_change_to_a_loop_task_from_outside_the_loop_is_rejected(client, single_pass_loop, method):
    dr, tis, authenticate_as = single_pass_loop
    authenticate_as(tis["outside", -1])
    url = get_loop_url(dr, "body.step")

    response = client.post(url, json="value") if method == "post" else client.delete(url)

    assert response.status_code == 400
    assert "consumer inside the loop" in response.json()["detail"]


@pytest.mark.parametrize(
    ("caller", "target", "params"),
    [
        pytest.param(("body.step", 1), "body.step", {}, id="own-xcom-inside-loop"),
        pytest.param(("body.step", 1), "outside", {}, id="from-inside-loop-to-outside"),
        pytest.param(("outside", -1), "mapped", {"map_index": 1}, id="mapped-task-outside-loops"),
    ],
)
def test_xcom_writes_outside_another_tasks_loop_are_allowed(client, single_pass_loop, caller, target, params):
    dr, tis, authenticate_as = single_pass_loop
    authenticate_as(tis[caller])

    response = client.post(get_loop_url(dr, target), json="value", params=params)

    assert response.status_code == 201


@pytest.mark.parametrize("method", ["post", "delete"])
@pytest.mark.parametrize("several", ["ambiguous-producer", "several-task-instances"])
def test_write_and_delete_conflict_when_several_task_instances_match(
    client, single_pass_loop, mocker, method, several
):
    dr, tis, authenticate_as = single_pass_loop
    authenticate_as(tis["outside", -1])
    select_producer_ids = mocker.patch.object(TaskCoordinateResolver, "select_producer_ids", autospec=True)
    if several == "ambiguous-producer":
        select_producer_ids.side_effect = AmbiguousProducerError("several live gates")
    else:
        select_producer_ids.return_value = select(TaskInstance.id).where(
            TaskInstance.dag_id == dr.dag_id, TaskInstance.run_id == dr.run_id
        )
    url = get_loop_url(dr, "mapped")

    response = (
        client.post(url, json="value", params={"map_index": 1})
        if method == "post"
        else client.delete(url, params={"map_index": 1})
    )

    assert response.status_code == 409


def test_archived_attempt_in_a_loop_keeps_writing_its_own_xcom(client, single_pass_loop, session):
    dr, tis, authenticate_as = single_pass_loop
    step = tis["body.step", 1]
    authenticate_as(step)
    step.archive(reason="test", session=session)
    session.commit()

    response = client.post(get_loop_url(dr, "body.step"), json="late")

    assert response.status_code == 201
    assert XComModelV2.get_for_attempt(step.id, "key", session=session).value == "late"


def test_loop_xcom_write_and_delete_resolve_to_the_callers_iteration(client, loop_xcoms, session):
    dr, producer, _, previous = loop_xcoms
    url = f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/{producer.task_id}/key"

    assert client.post(url, json="rewritten").status_code == 201
    session.expire_all()
    assert XComModelV2.get_for_attempt(producer.id, "key", session=session).value == "rewritten"
    assert XComModelV2.get_for_attempt(previous.id, "key", session=session).value == "previous"

    assert client.delete(url).status_code == 200
    session.expire_all()
    assert XComModelV2.get_for_attempt(producer.id, "key", session=session) is None
    assert XComModelV2.get_for_attempt(previous.id, "key", session=session).value == "previous"


@pytest.mark.parametrize("current_regional", [False, True])
@pytest.mark.parametrize("removed_from_pinned_dag", [False, True])
def test_prior_dates_resolves_mapped_region_separately_for_each_run(
    client, dag_maker, session, mocker, current_regional, removed_from_pinned_dag
):
    with dag_maker(serialized=True):
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1]])
    old = dag_maker.create_dagrun(run_id="old", logical_date=timezone.datetime(2026, 1, 1))
    current = dag_maker.create_dagrun(run_id="current", logical_date=timezone.datetime(2026, 1, 2))
    if not current_regional:
        current.task_instances[0].region_id = SENTINEL_REGION_ID
        session.flush()
    producer = old.task_instances[0]
    XComModel.set_for_attempt(
        task_instance_id=producer.id, key="key", value="old", serialize=False, session=session
    )
    session.commit()
    if removed_from_pinned_dag:
        mocker.patch.object(
            TaskCoordinateResolver, "get_task", autospec=True, side_effect=TaskNotFound("removed")
        )

    response = client.get(
        f"/execution/xcoms/{current.dag_id}/{current.run_id}/mapped/key",
        params={"map_index": 0, "include_prior_dates": True},
    )

    assert response.status_code == 200
    assert response.json() == {"key": "key", "value": "old"}


@pytest.mark.parametrize("archived_run", ["old", "current"])
def test_prior_dates_ignores_values_of_archived_expansion_task_instances(
    client, dag_maker, session, archived_run
):
    with dag_maker(serialized=True):
        PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1]])
    old = dag_maker.create_dagrun(run_id="old", logical_date=timezone.datetime(2026, 1, 1))
    current = dag_maker.create_dagrun(run_id="current", logical_date=timezone.datetime(2026, 1, 2))
    dr = old if archived_run == "old" else current
    archived = dr.task_instances[0]
    XComModel.set_for_attempt(
        task_instance_id=archived.id, key="key", value=99, serialize=False, session=session
    )
    archived.archive(reason="retry", session=session)
    session.commit()

    response = client.get(
        f"/execution/xcoms/{current.dag_id}/{current.run_id}/mapped/key",
        params={"map_index": 0, "include_prior_dates": True},
    )

    assert response.status_code == 404


@pytest.fixture(autouse=True)
def reset_db():
    """Reset XCom entries."""
    with create_session() as session:
        session.execute(delete(DagRun))
        session.execute(delete(XComModelV2))


@pytest.fixture
def authenticate_as(exec_app):
    def bind(ti):
        async def authenticated_token(request: Request) -> TIToken:
            return TIToken(id=ti.id, claims=TIClaims(scope="execution"))

        exec_app.dependency_overrides[require_auth] = authenticated_token

    return bind


@pytest.fixture
def access_denied(client):
    from airflow.api_fastapi.execution_api.routes.xcoms import has_xcom_access
    from airflow.api_fastapi.execution_api.security import CurrentTIToken

    last_route = client.app.routes[-1]
    assert isinstance(last_route.app, FastAPI)
    exec_app = last_route.app

    def _(
        request: Request,
        dag_id: str = Path(),
        run_id: str = Path(),
        task_id: str = Path(),
        token=CurrentTIToken,
    ):
        with create_session() as session:
            has_xcom_access(dag_id, run_id, task_id, request, session, token)
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail={
                "reason": "access_denied",
            },
        )

    exec_app.dependency_overrides[has_xcom_access] = _

    yield

    exec_app.dependency_overrides = {}


class TestXComsGetEndpoint:
    @pytest.mark.parametrize(
        ("db_value"),
        [
            ("value1"),
            ({"key2": "value2"}),
            ({"key2": "value2", "key3": ["value3"]}),
            (["value1"]),
        ],
    )
    def test_xcom_get_from_db(self, client, create_task_instance, session, db_value):
        """Test that XCom value is returned from the database in JSON-compatible format."""
        # The tests expect serialised strings because v2 serialised and stored in the DB
        ti = create_task_instance()

        x = XComModelV2(
            key="xcom_1",
            value=db_value,
            task_instance_id=ti.id,
        )
        session.add(x)
        session.commit()

        response = client.get(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1")

        assert response.status_code == 200
        assert response.json() == {"key": "xcom_1", "value": db_value}

    def test_xcom_not_found(self, client, create_task_instance):
        response = client.get("/execution/xcoms/dag/runid/task/xcom_non_existent")

        assert response.status_code == 404
        assert response.json() == {
            "detail": {
                "message": "XCom with key='xcom_non_existent' map_index=-1 not found for task 'task' in DAG run 'runid' of 'dag'",
                "reason": "not_found",
            }
        }

    @pytest.mark.usefixtures("access_denied")
    def test_xcom_access_denied(self, client, caplog):
        with caplog.at_level(logging.DEBUG):
            response = client.get("/execution/xcoms/dag/runid/task/xcom_perms")

        assert response.status_code == 403, response.json()
        assert response.json() == {
            "detail": {
                "reason": "access_denied",
            }
        }
        assert any(msg.startswith("Checking read XCom access") for msg in caplog.messages)

    @pytest.mark.parametrize(
        ("offset", "expected_status", "expected_json"),
        [
            pytest.param(
                -4,
                404,
                {
                    "detail": {
                        "reason": "not_found",
                        "message": (
                            "XCom with key='xcom_1' offset=-4 not found "
                            "for task 'task' in DAG run 'runid' of 'dag'"
                        ),
                    },
                },
                id="-4",
            ),
            pytest.param(-3, 200, "f", id="-3"),
            pytest.param(-2, 200, "o", id="-2"),
            pytest.param(-1, 200, "b", id="-1"),
            pytest.param(0, 200, "f", id="0"),
            pytest.param(1, 200, "o", id="1"),
            pytest.param(2, 200, "b", id="2"),
            pytest.param(
                3,
                404,
                {
                    "detail": {
                        "reason": "not_found",
                        "message": (
                            "XCom with key='xcom_1' offset=3 not found "
                            "for task 'task' in DAG run 'runid' of 'dag'"
                        ),
                    },
                },
                id="3",
            ),
        ],
    )
    def test_xcom_get_with_offset(
        self,
        client,
        dag_maker,
        session,
        offset,
        expected_status,
        expected_json,
    ):
        xcom_values = ["f", None, "o", "b"]

        class MyOperator(EmptyOperator):
            def __init__(self, *, x, **kwargs):
                super().__init__(**kwargs)
                self.x = x

        with dag_maker(dag_id="dag"):
            MyOperator.partial(task_id="task").expand(x=xcom_values)
        dag_run = dag_maker.create_dagrun(run_id="runid")
        tis = {ti.region_index: ti for ti in dag_run.task_instances}

        for map_index, db_value in enumerate(xcom_values):
            if db_value is None:  # We don't put None to XCom.
                continue
            ti = tis[map_index]
            x = XComModelV2(
                key="xcom_1",
                value=db_value,
                task_instance_id=ti.id,
            )
            session.add(x)
        session.commit()

        response = client.get(f"/execution/xcoms/dag/runid/task/xcom_1/item/{offset}")
        assert response.status_code == expected_status
        assert response.json() == expected_json

    @pytest.mark.parametrize(
        "key",
        [
            pytest.param(slice(None, None, None), id=":"),
            pytest.param(slice(None, None, -2), id="::-2"),
            pytest.param(slice(None, 2, None), id=":2"),
            pytest.param(slice(None, 2, -1), id=":2:-1"),
            pytest.param(slice(None, -2, None), id=":-2"),
            pytest.param(slice(None, -2, -1), id=":-2:-1"),
            pytest.param(slice(1, None, None), id="1:"),
            pytest.param(slice(2, None, -1), id="2::-1"),
            pytest.param(slice(1, 2, None), id="1:2"),
            pytest.param(slice(2, 1, None), id="2:1"),
            pytest.param(slice(1, -1, -1), id="1:-1:-1"),
            pytest.param(slice(-1, -2, None), id="-1:-2"),
            pytest.param(slice(-3, -1, -1), id="-3:-1:-1"),
            pytest.param(slice(2, 1, -1), id="2:1:-1"),
            pytest.param(slice(1, -1, None), id="1:-1"),
            pytest.param(slice(2, -2, -1), id="2:-2:-1"),
            pytest.param(slice(-2, None, None), id="-2:"),
            pytest.param(slice(-1, None, -1), id="-1::-1"),
            pytest.param(slice(-2, -1, None), id="-2:-1"),
            pytest.param(slice(-1, -3, -1), id="-1:-3:-1"),
            pytest.param(slice(-2, 10, None), id="-2:10"),
            pytest.param(slice(2, -10, -1), id="2:-10:-1"),
            pytest.param(slice(1, -10, -1), id="1:-10:-1"),
        ],
    )
    def test_xcom_get_with_slice(self, client, dag_maker, session, key):
        xcom_values = ["f", None, "o", "b"]

        class MyOperator(EmptyOperator):
            def __init__(self, *, x, **kwargs):
                super().__init__(**kwargs)
                self.x = x

        with dag_maker(dag_id="dag"):
            MyOperator.partial(task_id="task").expand(x=xcom_values)
        dag_run = dag_maker.create_dagrun(run_id="runid")
        tis = {ti.region_index: ti for ti in dag_run.task_instances}

        for map_index, db_value in enumerate(xcom_values):
            if db_value is None:  # We don't put None to XCom.
                continue
            ti = tis[map_index]
            x = XComModelV2(
                key="xcom_1",
                value=db_value,
                task_instance_id=ti.id,
            )
            session.add(x)
        session.commit()

        qs = {}
        if key.start is not None:
            qs["start"] = key.start
        if key.stop is not None:
            qs["stop"] = key.stop
        if key.step is not None:
            qs["step"] = key.step

        response = client.get(f"/execution/xcoms/dag/runid/task/xcom_1/slice?{urllib.parse.urlencode(qs)}")
        assert response.status_code == 200
        assert response.json() == ["f", "o", "b"][key]

    @pytest.mark.parametrize(
        ("include_prior_dates", "expected_xcoms"),
        [[True, ["earlier_value", "later_value"]], [False, ["later_value"]]],
    )
    def test_xcom_get_slice_accepts_include_prior_dates(
        self, client, dag_maker, session, include_prior_dates, expected_xcoms
    ):
        """Test that the slice endpoint accepts include_prior_dates parameter and works correctly."""

        with dag_maker(dag_id="dag"):
            EmptyOperator(task_id="task")

        earlier_run = dag_maker.create_dagrun(
            run_id="earlier_run", logical_date=timezone.parse("2024-01-01T00:00:00Z")
        )
        later_run = dag_maker.create_dagrun(
            run_id="later_run", logical_date=timezone.parse("2024-01-02T00:00:00Z")
        )

        earlier_ti = earlier_run.get_task_instance("task")
        later_ti = later_run.get_task_instance("task")

        earlier_xcom = XComModelV2(
            key="test_key",
            value="earlier_value",
            task_instance_id=earlier_ti.id,
        )
        later_xcom = XComModelV2(
            key="test_key",
            value="later_value",
            task_instance_id=later_ti.id,
        )
        session.add_all([earlier_xcom, later_xcom])
        session.commit()

        response = client.get(
            f"/execution/xcoms/dag/later_run/task/test_key/slice?include_prior_dates={include_prior_dates}"
        )
        assert response.status_code == 200

        assert set(response.json()) == set(expected_xcoms)

    @pytest.mark.parametrize("offset", [0, 2, -1])
    def test_xcom_get_by_index_query_is_bounded(self, client, dag_maker, session, offset):
        """Reading one item of a mapped XCom must ask the database for one row, not every row after ``offset``."""
        xcom_values = ["f", "o", "o", "b"]

        class MyOperator(EmptyOperator):
            def __init__(self, *, x, **kwargs):
                super().__init__(**kwargs)
                self.x = x

        with dag_maker(dag_id="dag"):
            MyOperator.partial(task_id="task").expand(x=xcom_values)
        dag_run = dag_maker.create_dagrun(run_id="runid")
        for ti in dag_run.task_instances:
            session.add(
                XComModelV2(
                    key="xcom_1",
                    value=xcom_values[ti.map_index],
                    task_instance_id=ti.id,
                )
            )
        session.commit()

        with capture_orm_selects("xcom_v2") as statements:
            response = client.get(f"/execution/xcoms/dag/runid/task/xcom_1/item/{offset}")

        assert response.status_code == 200
        assert response.json() == xcom_values[offset]
        assert statements, "expected the endpoint to query the xcom table"
        for sql in statements:
            assert re.search(r"\bLIMIT 1\b", sql), f"XCom lookup is not bounded to one row: {sql}"

    @pytest.mark.parametrize(
        "query_string",
        [
            pytest.param("", id="map_index"),
            pytest.param("?include_prior_dates=true", id="include_prior_dates"),
            pytest.param("?offset=0", id="offset"),
        ],
    )
    def test_xcom_get_query_is_bounded(self, client, dag_maker, session, query_string):
        """Reading one XCom value must ask the database for one row, however many rows match the filters."""
        with dag_maker(dag_id="dag"):
            EmptyOperator(task_id="task")

        for run_id, logical_date, value in [
            ("earlier_run", "2024-01-01T00:00:00Z", "earlier_value"),
            ("later_run", "2024-01-02T00:00:00Z", "later_value"),
        ]:
            dag_run = dag_maker.create_dagrun(run_id=run_id, logical_date=timezone.parse(logical_date))
            session.add(
                XComModelV2(
                    key="xcom_1",
                    value=value,
                    task_instance_id=dag_run.get_task_instance("task", session=session).id,
                )
            )
        session.commit()

        with capture_orm_selects("xcom_v2") as statements:
            response = client.get(f"/execution/xcoms/dag/later_run/task/xcom_1{query_string}")

        assert response.status_code == 200
        assert response.json() == {"key": "xcom_1", "value": "later_value"}
        assert statements, "expected the endpoint to query the xcom table"
        for sql in statements:
            assert re.search(r"\bLIMIT 1\b", sql), f"XCom lookup is not bounded to one row: {sql}"

    @pytest.mark.parametrize(
        ("version", "expected_status"),
        [("2025-04-11", 404), ("2026-06-30", 404), ("2026-10-30", 410)],
    )
    def test_archived_attempt_read_response_by_version(
        self, client, exec_app, monkeypatch, create_task_instance, session, version, expected_status
    ):
        attempt = create_task_instance(state=TaskInstanceState.RUNNING)
        attempt.prepare_db_for_next_try(session)
        session.commit()

        async def authenticated_token():
            return TIToken(id=attempt.id, claims=TIClaims())

        monkeypatch.delitem(exec_app.dependency_overrides, require_auth)
        monkeypatch.setitem(exec_app.dependency_overrides, _jwt_bearer, authenticated_token)

        with patch.object(
            JWTValidator,
            "avalidated_claims",
            autospec=True,
            return_value={"sub": str(attempt.id), "scope": "execution"},
        ):
            response = client.get(
                f"/execution/xcoms/{attempt.dag_id}/{attempt.run_id}/{attempt.task_id}/key",
                headers={"Airflow-API-Version": version},
            )

        assert response.status_code == expected_status, response.text

    def test_parsing_attempt_id_is_not_treated_as_an_archived_task(
        self, client, exec_app, create_task_instance, session
    ):
        attempt = create_task_instance(state=TaskInstanceState.RUNNING)
        attempt.prepare_db_for_next_try(session)
        session.commit()
        token = ExecutionToken.model_validate(
            {
                "id": attempt.id,
                "claims": {
                    "scope": "dag_parse",
                    "exp": 2000000000,
                    "dag_bundles": [session.get(DagModel, attempt.dag_id).bundle_name],
                    "job_id": 1,
                    "session_id": attempt.id,
                    "relative_fileloc": "dag.py",
                },
            }
        )
        exec_app.dependency_overrides[require_auth] = lambda: token

        response = client.get(
            f"/execution/xcoms/{attempt.dag_id}/{attempt.run_id}/{attempt.task_id}/missing_key"
        )

        assert response.status_code == 404
        assert "XCom" in response.json()["detail"]["message"]


class TestXComsGetOmittedMapIndex:
    """An omitted map index reads a task's value by how the task is defined."""

    @pytest.fixture(autouse=True)
    def dag_run(self, dag_maker, session):
        with dag_maker(dag_id="dag", serialized=True):
            EmptyOperator(task_id="plain")
            PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2], [3]])
            PythonOperator.partial(task_id="empty", python_callable=str).expand(op_args=[])

            @task_group
            def group(value):
                PythonOperator(task_id="inner", python_callable=str)
                PythonOperator(task_id="sibling", python_callable=str)

            group.expand(value=[1, 2])
        dag_run = dag_maker.create_dagrun(run_id="runid")
        tis = {(ti.task_id, ti.region_index): ti for ti in dag_run.get_task_instances(session=session)}
        # The mapped task's instance 1 pushes nothing.
        values = {
            ("plain", -1): "plain",
            ("mapped", 0): "mapped 0",
            ("mapped", 2): "mapped 2",
            ("group.inner", 0): "inner 0",
            ("group.inner", 1): "inner 1",
        }
        for coordinates, value in values.items():
            session.add(XComModelV2(key=XCOM_RETURN_KEY, value=value, task_instance_id=tis[coordinates].id))
        session.commit()
        return dag_run

    @staticmethod
    def get(client, task_id, *, dag_id="dag", run_id="runid", **params):
        return client.get(
            f"/execution/xcoms/{dag_id}/{run_id}/{task_id}/{XCOM_RETURN_KEY}",
            params=params,
            follow_redirects=False,
        )

    @staticmethod
    def assert_redirected_to_slice(response):
        assert response.status_code == 307
        location = response.headers["location"]
        assert not urllib.parse.urlsplit(location).netloc  # Relative, so a proxy's URL is kept.
        target = response.request.url.join(location)
        assert target.path == f"{response.request.url.path}/slice"
        assert target.query == response.request.url.query

    @pytest.mark.parametrize(
        ("task_id", "params", "expected"),
        [
            pytest.param("plain", {}, "plain", id="unmapped"),
            pytest.param("plain", {"map_index": -1}, "plain", id="unmapped-minus-one"),
            pytest.param("plain", {"map_index": 0}, None, id="unmapped-index"),
            pytest.param("mapped", {"map_index": 0}, "mapped 0", id="mapped-one"),
            pytest.param("mapped", {"map_index": 1}, None, id="mapped-one-not-pushed"),
            pytest.param("mapped", {"map_index": 3}, None, id="mapped-past-end"),
            pytest.param("mapped", {"map_index": -1}, None, id="mapped-minus-one"),
            pytest.param("mapped", {"offset": -1}, "mapped 2", id="mapped-offset"),
            pytest.param("mapped", {"include_prior_dates": True}, None, id="mapped-prior-dates"),
            pytest.param("group.inner", {"map_index": 1}, "inner 1", id="mapped-group-one"),
            pytest.param("missing", {}, None, id="unknown-task"),
        ],
    )
    def test_read(self, client, task_id, params, expected):
        response = self.get(client, task_id, **params)

        if expected is None:
            assert response.status_code == 404
            assert response.json()["detail"]["reason"] == "not_found"
        else:
            assert response.status_code == 200
            assert response.json() == {"key": XCOM_RETURN_KEY, "value": expected}

    @pytest.mark.parametrize(
        ("task_id", "params"),
        [
            pytest.param("mapped", {}, id="mapped"),
            pytest.param("mapped", {"previous_iteration": True}, id="mapped-keeps-query"),
            pytest.param("empty", {}, id="mapped-to-none"),
            pytest.param("group.inner", {}, id="mapped-group"),
        ],
    )
    def test_every_instance_is_redirected_to_the_slice(self, client, task_id, params):
        self.assert_redirected_to_slice(self.get(client, task_id, **params))

    @pytest.mark.parametrize(
        "region",
        [{"region_id": str(uuid4()), "region_index": 0}, {"region_index": 0}],
        ids=["region-and-pass", "pass-alone"],
    )
    def test_every_instance_of_a_mapped_task_cannot_be_read_for_a_region(self, client, region):
        """The slice takes no region: redirected there, the read would be answered from another pass."""
        response = self.get(client, "mapped", **region)

        assert response.status_code == 400
        assert "cannot be combined with a read of every instance" in response.json()["detail"]

    @pytest.mark.parametrize(
        ("sent_key", "expected"),
        [
            pytest.param("a%2Fb", "a%2Fb/slice", id="slash"),
            pytest.param("%2E", "%2E/slice", id="dot"),
            pytest.param("my%20key", "my%20key/slice", id="space"),
        ],
    )
    def test_redirect_quotes_the_key_as_one_segment(self, client, sent_key, expected):
        response = client.get(f"/execution/xcoms/dag/runid/mapped/{sent_key}", follow_redirects=False)
        assert response.status_code == 307
        assert response.headers["location"] == expected

    @pytest.mark.parametrize("task_id", ["plain", "missing"])
    def test_task_without_regional_instances_does_not_load_the_dag(self, client, mocker, task_id):
        get_task = mocker.spy(TaskCoordinateResolver, "get_task")
        self.get(client, task_id)
        assert get_task.call_count == 0

    @pytest.mark.parametrize("same_run_caller", [True, False], ids=["same-run-caller", "no-caller"])
    def test_same_run_caller_reads_by_its_own_dag_version(
        self, client, mocker, session, dag_run, authenticate_as, same_run_caller
    ):
        # The task's live instances disagree on its definition across Dag versions.
        mocker.patch.object(
            TaskCoordinateResolver, "_producer_task", side_effect=AmbiguousProducerError("differ")
        )
        if same_run_caller:
            authenticate_as(dag_run.get_task_instance("plain", session=session))

        response = self.get(client, "mapped")

        if same_run_caller:
            self.assert_redirected_to_slice(response)
        else:
            assert response.status_code == 409

    def test_caller_in_the_same_mapped_group_reads_every_instance(
        self, client, session, dag_run, authenticate_as
    ):
        """The caller's own map index doesn't narrow an omitted one, even for a task in its mapped group."""
        sibling = next(
            ti
            for ti in dag_run.get_task_instances(session=session)
            if ti.task_id == "group.sibling" and ti.region_index == 1
        )
        authenticate_as(sibling)

        response = self.get(client, "group.inner")

        self.assert_redirected_to_slice(response)

    def test_another_dag_is_read_by_its_own_definition(
        self, client, dag_maker, session, dag_run, authenticate_as
    ):
        # "plain" is mapped in the other Dag, and not in the caller's.
        with dag_maker(dag_id="other", serialized=True):
            PythonOperator.partial(task_id="plain", python_callable=str).expand(op_args=[[1], [2]])
        other_run = dag_maker.create_dagrun(run_id="other_run")
        for ti in other_run.get_task_instances(session=session):
            session.add(
                XComModelV2(key=XCOM_RETURN_KEY, value=f"other {ti.region_index}", task_instance_id=ti.id)
            )
        session.commit()
        authenticate_as(dag_run.get_task_instance("plain", session=session))

        other = self.get(client, "plain", dag_id="other", run_id="other_run")
        own = self.get(client, "plain")

        self.assert_redirected_to_slice(other)
        assert own.status_code == 200
        assert own.json() == {"key": XCOM_RETURN_KEY, "value": "plain"}


class TestXComsStoredNull:
    """A null a producer stores is a value like any other: only a missing row is not found."""

    @pytest.fixture(autouse=True)
    def dag_run(self, dag_maker, session):
        with dag_maker(dag_id="dag", serialized=True):
            PythonOperator.partial(task_id="mapped", python_callable=str).expand(op_args=[[1], [2], [3], [4]])
            PythonOperator(task_id="plain", python_callable=str)
        dag_run = dag_maker.create_dagrun(run_id="runid")
        tis = {(ti.task_id, ti.region_index): ti for ti in dag_run.get_task_instances(session=session)}
        # The mapped task's instance 2 stores no row at all.
        values = {("mapped", 0): "a", ("mapped", 1): None, ("mapped", 3): "d", ("plain", -1): None}
        for coordinates, value in values.items():
            XComModel.set_for_attempt(
                task_instance_id=tis[coordinates].id,
                key=XCOM_RETURN_KEY,
                value=value,
                serialize=False,
                session=session,
            )
        session.commit()
        return dag_run

    @staticmethod
    def url(task_id, suffix=""):
        return f"/execution/xcoms/dag/runid/{task_id}/{XCOM_RETURN_KEY}{suffix}"

    @staticmethod
    def count_sql_nulls(session):
        """Count the rows that hold SQL NULL, which a JSON null is not."""
        return session.scalar(
            select(func.count()).select_from(XComModelV2).where(XComModelV2.value.is_(None))
        )

    def test_a_stored_null_is_not_a_missing_value(self, client, session):
        assert self.count_sql_nulls(session) == 0

        stored = client.get(self.url("plain"))
        missing = client.get(self.url("mapped", "?map_index=2"))

        assert (stored.status_code, stored.json()) == (200, {"key": XCOM_RETURN_KEY, "value": None})
        assert (missing.status_code, missing.json()["detail"]["reason"]) == (404, "not_found")

    @pytest.mark.parametrize(
        ("map_index", "expected"),
        [(0, "a"), (1, None), (3, "d")],
    )
    def test_the_value_of_a_mapped_instance_can_be_null(self, client, map_index, expected):
        response = client.get(self.url("mapped"), params={"map_index": map_index})

        assert (response.status_code, response.json()) == (200, {"key": XCOM_RETURN_KEY, "value": expected})

    @pytest.mark.parametrize(
        ("offset", "expected"),
        [(0, "a"), (1, None), (2, "d"), (-1, "d"), (-2, None), (-3, "a")],
    )
    def test_an_offset_counts_a_stored_null(self, client, offset, expected):
        response = client.get(self.url("mapped"), params={"offset": offset})

        assert (response.status_code, response.json()) == (200, {"key": XCOM_RETURN_KEY, "value": expected})

    @pytest.mark.parametrize("offset", [3, -4])
    def test_an_offset_past_the_rows_is_not_found(self, client, offset):
        assert client.get(self.url("mapped"), params={"offset": offset}).status_code == 404

    @pytest.mark.parametrize(
        ("offset", "expected"),
        [(0, "a"), (1, None), (2, "d"), (-1, "d"), (-2, None)],
    )
    def test_a_sequence_item_can_be_null(self, client, offset, expected):
        response = client.get(self.url("mapped", f"/item/{offset}"))

        assert (response.status_code, response.json()) == (200, expected)

    def test_a_sequence_item_past_the_rows_is_not_found(self, client):
        response = client.get(self.url("mapped", "/item/3"))

        assert (response.status_code, response.json()["detail"]["reason"]) == (404, "not_found")

    @pytest.mark.parametrize("suffix", ["", "/slice"])
    def test_every_instance_lists_a_stored_null_and_skips_a_missing_row(self, client, suffix):
        response = client.get(self.url("mapped", suffix))

        assert (response.status_code, response.json()) == (200, ["a", None, "d"])

    def test_the_count_includes_a_stored_null(self, client):
        assert client.head(self.url("mapped")).headers["Content-Range"] == "map_indexes 3"

    def test_a_null_that_replaces_a_value_is_a_json_null(self, client, session, dag_run):
        ti = dag_run.get_task_instance("mapped", map_index=3, session=session)

        XComModel.set_for_attempt(
            task_instance_id=ti.id, key=XCOM_RETURN_KEY, value=None, serialize=False, session=session
        )
        session.commit()

        assert self.count_sql_nulls(session) == 0
        assert client.get(self.url("mapped", "/slice")).json() == ["a", None, None]

    @pytest.mark.parametrize("body", [{"content": "null"}, {"json": None}], ids=["null-body", "empty-body"])
    def test_a_posted_null_is_stored_as_a_json_null(self, client, session, dag_run, authenticate_as, body):
        """The API client sends a null value as no body at all, which reads as null as well."""
        ti = dag_run.get_task_instance("mapped", map_index=2, session=session)
        authenticate_as(ti)

        posted = client.post(
            self.url("mapped", "?map_index=2"), headers={"content-type": "application/json"}, **body
        )

        assert posted.status_code == 201
        assert self.count_sql_nulls(session) == 0
        assert client.get(self.url("mapped", "?map_index=2")).json() == {
            "key": XCOM_RETURN_KEY,
            "value": None,
        }
        assert client.get(self.url("mapped", "/slice")).json() == ["a", None, None, "d"]


class TestXComsSetEndpoint:
    @pytest.mark.parametrize(
        ("value", "expected_value"),
        [
            ('"value1"', '"value1"'),
            ('{"key2": "value2"}', '{"key2": "value2"}'),
            ('{"key2": "value2", "key3": ["value3"]}', '{"key2": "value2", "key3": ["value3"]}'),
            ('["value1"]', '["value1"]'),
            (None, None),
        ],
    )
    def test_xcom_set(self, client, create_task_instance, authenticate_as, session, value, expected_value):
        """
        Test that XCom value is set correctly. The request body can be either:
        - a JSON string (e.g. '"value"', '{"k":"v"}', '[1]'), which is stored as-is (a string) in the DB
        - the JSON literal null, which is stored as a None

        This mirrors the Execution API contract where the body is the JSON value itself; Task SDKs may send
        pre-serialized JSON strings or null.
        """
        ti = create_task_instance()
        session.commit()
        authenticate_as(ti)
        value = serialize(value)
        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1",
            json=value,
        )

        assert response.status_code == 201
        assert response.json() == {"message": "XCom successfully set"}

        xcom = XComModelV2.get_for_attempt(ti.id, "xcom_1", session=session)
        assert xcom.value == expected_value
        assert xcom.mapped_length is None, "Should not be mapped"

    def test_xcom_set_rejects_non_json_body(self, client, create_task_instance, authenticate_as, session):
        """
        A body that is not JSON must be rejected with 422, as it was before the XCom value
        stopped being re-validated. A ``text/plain`` body reaches the endpoint as raw bytes,
        which are not a JSON value and must never reach the database.
        """
        ti = create_task_instance()
        session.commit()
        authenticate_as(ti)

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1",
            content=b"hello",
            headers={"Content-Type": "text/plain"},
        )

        assert response.status_code == 422

    @pytest.mark.parametrize(
        ("orig_value", "ser_value", "deser_value"),
        [
            pytest.param(1, 1, 1, id="int"),
            pytest.param(1.0, 1.0, 1.0, id="float"),
            pytest.param("string", "string", "string", id="str"),
            pytest.param(True, True, True, id="bool"),
            pytest.param({"key": "value"}, {"key": "value"}, {"key": "value"}, id="dict"),
            pytest.param([1, 2], [1, 2], [1, 2], id="list"),
            pytest.param(
                (1, 2),
                # Client serializes tuple as encoded list, send the encoded list to the API
                {"__classname__": "builtins.tuple", "__data__": [1, 2], "__version__": 1},
                # The API will send the encoded list to the DB and sends the same encoded list back
                # during the response to the client as it is the clients responsibility to
                # serialize it into a JSON object & deserialize value into a native object.
                {"__classname__": "builtins.tuple", "__data__": [1, 2], "__version__": 1},
                id="tuple",
            ),
        ],
    )
    def test_xcom_round_trip(
        self, client, create_task_instance, authenticate_as, session, orig_value, ser_value, deser_value
    ):
        """
        Test that deserialization works when XCom values are stored directly in the DB with API Server.

        This tests the case where the XCom value is stored from the Task API where the value is serialized
        via Client SDK into JSON object and passed via the API Server to the DB. It bypasses
        the XComModel.serialize_value and stores valid Python JSON compatible objects to DB.

        This test is to ensure that the deserialization works correctly in this case as well as
        checks that the value is stored correctly before it hits the API.
        """

        ti = create_task_instance()
        session.commit()
        authenticate_as(ti)

        # Serialize the value to simulate the client SDK
        value = serialize(orig_value)

        # Test that the value is serialized correctly
        assert value == ser_value

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1",
            json=value,
        )

        assert response.status_code == 201

        read = XComModel.get_many(
            key="xcom_1",
            dag_ids=ti.dag_id,
            task_ids=ti.task_id,
            run_id=ti.run_id,
        )
        entity = xcom_entity(read)
        stored_value = session.execute(read.with_only_columns(entity.value)).first()
        deserialized_value = XComModel.deserialize_value(stored_value)

        assert deserialized_value == deser_value

        # Ensure that the deserialized value on the client side is the same as the original value
        assert deserialize(deserialized_value) == orig_value

    def test_xcom_set_mapped(self, client, create_task_instance, authenticate_as, session):
        ti = create_task_instance()
        session.commit()
        authenticate_as(ti)

        value = serialize("value1")

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/{XCOM_RETURN_KEY}",
            params={"map_index": -1, "mapped_length": 3},
            json=value,
        )

        assert response.status_code == 201
        assert response.json() == {"message": "XCom successfully set"}

        xcom = XComModelV2.get_for_attempt(ti.id, XCOM_RETURN_KEY, session=session)
        assert xcom.value == "value1"
        read = XComModel.get_many(
            run_id=ti.run_id, task_ids=ti.task_id, dag_ids=ti.dag_id, key=XCOM_RETURN_KEY
        )
        logical = session.scalars(read).one()
        assert (logical.dag_id, logical.run_id, logical.task_id, logical.map_index) == (
            ti.dag_id,
            ti.run_id,
            ti.task_id,
            -1,
        )
        assert xcom.mapped_length == 3

    def test_xcom_set_mapped_rejects_non_return_value_key(
        self, client, create_task_instance, authenticate_as, session
    ):
        """Only the return value expands a downstream, so a length under any other key is refused."""
        ti = create_task_instance()
        session.commit()
        authenticate_as(ti)

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1",
            params={"map_index": -1, "mapped_length": 3},
            json=serialize("value1"),
        )

        assert response.status_code == 400
        assert response.json()["detail"]["reason"] == "invalid_mapped_length_key"

        assert XComModelV2.get_for_attempt(ti.id, "xcom_1", session=session) is None

    @pytest.mark.parametrize(
        ("length", "expected_status"),
        [
            pytest.param(20, 201, id="20-success"),
            pytest.param(2000, 400, id="2000-too-long"),
        ],
    )
    def test_xcom_set_downstream_of_mapped(
        self, client, create_task_instance, authenticate_as, session, length, expected_status
    ):
        """
        Test that XCom value is set correctly. The value is passed as a JSON string in the request body.
        XCom.set then uses json.dumps to serialize it and store the value in the database.
        This is done so that Task SDK in multiple languages can use the same API to set XCom values.
        """
        ti = create_task_instance()
        session.commit()
        authenticate_as(ti)

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/{XCOM_RETURN_KEY}",
            json='"valid json"',
            params={"mapped_length": length},
        )
        assert response.status_code == expected_status

        xcom = XComModelV2.get_for_attempt(ti.id, XCOM_RETURN_KEY, session=session)
        if expected_status < 400:
            assert xcom.mapped_length == length
        else:
            assert xcom is None, "Nothing should be written when the length is rejected"

    @pytest.mark.usefixtures("access_denied")
    def test_xcom_access_denied(self, client, caplog):
        with caplog.at_level(logging.DEBUG):
            response = client.post(
                "/execution/xcoms/dag/runid/task/xcom_perms",
                json='"value1"',
            )

        assert response.status_code == 403
        assert response.json() == {
            "detail": {
                "reason": "access_denied",
            }
        }
        assert any(msg.startswith("Checking write XCom access") for msg in caplog.messages)

    @pytest.mark.parametrize(
        ("value", "expected_value"),
        [
            ('"value1"', '"value1"'),
            ('{"key2": "value2"}', '{"key2": "value2"}'),
            ('{"key2": "value2", "key3": ["value3"]}', '{"key2": "value2", "key3": ["value3"]}'),
            ('["value1"]', '["value1"]'),
        ],
    )
    def test_xcom_roundtrip(
        self, client, create_task_instance, authenticate_as, session, value, expected_value
    ):
        """
        Test that XCom value is set and retrieved correctly using API.

        This test sets an XCom value using the API and then retrieves it using the API so we can
        ensure client and server are working correctly together. The server expects a JSON string
        and it will also return a JSON string. It is the client's responsibility to parse the JSON
        string into a native object. This is useful for Task SDKs in other languages.
        """
        ti = create_task_instance()

        value = serialize(value)
        session.commit()
        authenticate_as(ti)
        client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/test_xcom_roundtrip",
            json=value,
        )

        xcom = XComModelV2.get_for_attempt(ti.id, "test_xcom_roundtrip", session=session)
        assert xcom.value == expected_value

        response = client.get(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/test_xcom_roundtrip")

        assert response.status_code == 200
        assert XComResponse.model_validate_json(response.read()).value == expected_value

    def test_xcom_dag_result(self, client, create_task_instance, authenticate_as, session):
        """
        Test that the dag_result flag propagates to XComModel.
        """
        ti = create_task_instance()
        session.commit()
        authenticate_as(ti)
        client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/return_value",
            params={"dag_result": True},
            json=123,
        )

        dag_result = XComModelV2.get_for_attempt(ti.id, "return_value", session=session).dag_result
        assert dag_result is True


class TestXComsDeleteEndpoint:
    def test_xcom_delete_endpoint(self, client, create_task_instance, authenticate_as, session):
        """Test that XCom value is deleted when Delete API is called."""
        ti = create_task_instance()
        ti.xcom_push(key="xcom_1", value='"value1"', session=session)
        session.add(
            LegacyTaskDataOwner(
                dag_id=ti.dag_id,
                task_id=ti.task_id,
                run_id=ti.run_id,
                map_index=ti.map_index,
                task_instance_id=ti.id,
            )
        )
        session.add(
            XComModelV1(
                dag_run_id=ti.dag_run.id,
                dag_id=ti.dag_id,
                task_id=ti.task_id,
                run_id=ti.run_id,
                map_index=ti.map_index,
                key="xcom_1",
                value="legacy",
            )
        )

        ti1 = create_task_instance(dag_id="my_dag_1", task_id="task_1")
        ti1.xcom_push(key="xcom_1", value='"value2"', session=session)
        session.commit()
        authenticate_as(ti)

        xcoms = session.scalars(select(XComModel).where(XComModel.key == "xcom_1")).all()
        assert xcoms is not None
        assert len(xcoms) == 2

        response = client.delete(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1")

        assert response.status_code == 200
        assert response.json() == {"message": "XCom with key: xcom_1 successfully deleted."}

        with create_session(scoped=False) as verify:
            assert XComModelV2.get_for_attempt(ti.id, "xcom_1", session=verify) is None
            assert verify.get(XComModelV1, (ti.dag_run.id, ti.task_id, ti.map_index, "xcom_1")) is None
            assert XComModelV2.get_for_attempt(ti1.id, "xcom_1", session=verify) is not None

    @pytest.mark.parametrize(
        ("key", "detail"),
        [
            ("_airflow_loop_decision_reason", "Reserved loop XCom key"),
            (EXTERNAL_CLEAR_TARGET_XCOM_KEY, "Reserved XCom key"),
        ],
    )
    def test_xcom_delete_rejects_reserved_key(
        self, client, create_task_instance, authenticate_as, session, key, detail
    ):
        ti = create_task_instance()
        ti.xcom_push(key=key, value='"reason"', session=session)
        session.commit()
        authenticate_as(ti)

        response = client.delete(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/{key}")

        assert response.status_code == 400
        assert response.json()["detail"] == detail
        with create_session(scoped=False) as verify:
            assert XComModelV2.get_for_attempt(ti.id, key, session=verify) is not None

    @pytest.mark.parametrize(
        ("target_task_id", "ti_map_index"),
        [
            pytest.param("missing_task", -1, id="task-not-in-run"),
            pytest.param("op1", 0, id="mapped-task-with-default-map-index"),
        ],
    )
    def test_xcom_delete_without_a_matching_task_instance_is_a_no_op(
        self, client, create_task_instance, authenticate_as, session, target_task_id, ti_map_index
    ):
        ti = create_task_instance(map_index=ti_map_index)
        ti.xcom_push(key="xcom_1", value='"value1"', session=session)
        session.commit()
        authenticate_as(ti)

        response = client.delete(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{target_task_id}/xcom_1")

        assert response.status_code == 200
        assert response.json() == {"message": "XCom with key: xcom_1 successfully deleted."}
        with create_session(scoped=False) as verify:
            assert XComModelV2.get_for_attempt(ti.id, "xcom_1", session=verify) is not None


class TestXComTeamAccess:
    """Multi-team isolation for the Execution API XCom routes (no cross-team sharing)."""

    @staticmethod
    def _make_dag(session, dag_maker, dag_id, team_name):
        """
        Create a dag (with a running dag run and a ``task`` TI) owned by ``team_name``.

        ``team_name=None`` leaves the dag global (its bundle has no team). Always
        assigns a fresh bundle so the dag's team ownership is independent of any
        shared default bundle state. Returns ``(dag_run, task_instance)``.
        """
        from airflow.models import DagModel
        from airflow.models.dagbundle import DagBundleModel
        from airflow.models.team import Team

        with dag_maker(dag_id=dag_id, session=session):
            EmptyOperator(task_id="task")
        dr = dag_maker.create_dagrun(run_id="run1", state=DagRunState.RUNNING)
        ti = dr.get_task_instance("task")

        bundle_name = f"bundle-{dag_id}"
        bundle = DagBundleModel(name=bundle_name)
        if team_name is not None:
            team = session.scalar(select(Team).where(Team.name == team_name)) or Team(name=team_name)
            bundle.teams.append(team)
        session.add(bundle)
        session.flush()
        session.execute(update(DagModel).where(DagModel.dag_id == dag_id).values(bundle_name=bundle_name))
        session.commit()
        return dr, ti

    @staticmethod
    def _insert_xcom(session, dag_run, key="k", value="v"):
        session.add(
            XComModelV2(
                key=key,
                value=value,
                task_instance_id=dag_run.get_task_instance("task", session=session).id,
            )
        )
        session.commit()

    @staticmethod
    def _authenticate_as(exec_app, ti_id):
        async def _auth(request: Request) -> TIToken:
            return TIToken(id=ti_id, claims=TIClaims(scope="execution"))

        exec_app.dependency_overrides[require_auth] = _auth

    @staticmethod
    def _url(dag_id, key="k"):
        return f"/execution/xcoms/{dag_id}/run1/task/{key}"

    @staticmethod
    def _make_callback(session, bundle_name):
        callback = ExecutorCallback(
            callback_def=SyncCallback("os.getpid", kwargs={}),
            fetch_method=CallbackFetchMethod.IMPORT_PATH,
        )
        callback.bundle_name = bundle_name
        session.add(callback)
        session.commit()
        return callback

    def test_multi_team_disabled_allows_cross_team(self, client, exec_app, session, dag_maker):
        """With multi-team disabled, the check is a no-op even across teams."""
        _, requester_ti = self._make_dag(session, dag_maker, f"req_{uuid4().hex}", "team_a")
        target_dag = f"tgt_{uuid4().hex}"
        target_dr, _ = self._make_dag(session, dag_maker, target_dag, "team_b")
        self._insert_xcom(session, target_dr)
        self._authenticate_as(exec_app, requester_ti.id)

        with conf_vars({("core", "multi_team"): "False"}):
            response = client.get(self._url(target_dag))

        assert response.status_code == 200, response.json()
        assert response.json() == {"key": "k", "value": "v"}

    def test_same_team_read_write_delete_allowed(self, client, exec_app, session, dag_maker):
        """A task may read, write, and delete XCom within its own team."""
        dag_id = f"dag_{uuid4().hex}"
        dag_run, ti = self._make_dag(session, dag_maker, dag_id, "team_a")
        self._insert_xcom(session, dag_run, key="existing", value="v")
        self._authenticate_as(exec_app, ti.id)

        with conf_vars({("core", "multi_team"): "True"}):
            read = client.get(self._url(dag_id, key="existing"))
            write = client.post(self._url(dag_id, key="newkey"), json="w")
            delete_ = client.delete(self._url(dag_id, key="existing"))

        assert read.status_code == 200, read.json()
        assert read.json() == {"key": "existing", "value": "v"}
        assert write.status_code == 201, write.json()
        assert delete_.status_code == 200, delete_.json()

    def test_same_team_cross_dag_read_allowed(self, client, exec_app, session, dag_maker):
        """A task may read another dag's XCom when both dags belong to the same team."""
        _, requester_ti = self._make_dag(session, dag_maker, f"req_{uuid4().hex}", "team_a")
        target_dag = f"tgt_{uuid4().hex}"
        target_dr, _ = self._make_dag(session, dag_maker, target_dag, "team_a")
        self._insert_xcom(session, target_dr)
        self._authenticate_as(exec_app, requester_ti.id)

        with conf_vars({("core", "multi_team"): "True"}):
            response = client.get(self._url(target_dag))

        assert response.status_code == 200, response.json()
        assert response.json() == {"key": "k", "value": "v"}

    @pytest.mark.parametrize("method", ["get", "post", "delete"])
    def test_cross_team_access_forbidden(self, client, exec_app, session, dag_maker, method):
        """A task cannot read, write, or delete another team's XCom."""
        _, requester_ti = self._make_dag(session, dag_maker, f"req_{uuid4().hex}", "team_a")
        target_dag = f"tgt_{uuid4().hex}"
        self._make_dag(session, dag_maker, target_dag, "team_b")
        self._authenticate_as(exec_app, requester_ti.id)

        kwargs = {"json": "v"} if method == "post" else {}
        with conf_vars({("core", "multi_team"): "True"}):
            response = getattr(client, method)(self._url(target_dag), **kwargs)

        assert response.status_code == 403, response.json()
        assert response.json()["detail"]["reason"] == "access_denied"

    def test_global_dag_read_allowed_but_write_forbidden(self, client, exec_app, session, dag_maker):
        """A team task may read a global (teamless) dag's XCom but not mutate it."""
        _, requester_ti = self._make_dag(session, dag_maker, f"req_{uuid4().hex}", "team_a")
        global_dag = f"global_{uuid4().hex}"
        global_dr, _ = self._make_dag(session, dag_maker, global_dag, None)
        self._insert_xcom(session, global_dr, key="k", value="v")
        self._authenticate_as(exec_app, requester_ti.id)

        with conf_vars({("core", "multi_team"): "True"}):
            read = client.get(self._url(global_dag, key="k"))
            write = client.post(self._url(global_dag, key="k2"), json="w")
            delete_ = client.delete(self._url(global_dag, key="k"))

        assert read.status_code == 200, read.json()
        assert write.status_code == 403, write.json()
        assert delete_.status_code == 403, delete_.json()

    @pytest.mark.parametrize(
        ("target_team", "expected_status"),
        [pytest.param(None, 200, id="global-dag"), pytest.param("team_b", 403, id="other-team")],
    )
    def test_reading_by_keys_is_checked_as_a_read(
        self, client, exec_app, session, dag_maker, target_team, expected_status
    ):
        """The keys endpoint is a POST but only reads, so a team task reads a global dag's XComs through it."""
        _, requester_ti = self._make_dag(session, dag_maker, f"req_{uuid4().hex}", "team_a")
        target_dag = f"tgt_{uuid4().hex}"
        target_dr, _ = self._make_dag(session, dag_maker, target_dag, target_team)
        self._insert_xcom(session, target_dr, key="k", value="v")
        self._authenticate_as(exec_app, requester_ti.id)

        with conf_vars({("core", "multi_team"): "True"}):
            response = client.post(f"/execution/xcoms/{target_dag}/run1/task", json={"keys": ["k"]})

        assert response.status_code == expected_status, response.json()
        if expected_status == 200:
            assert response.json() == ["v"]

    def test_teamless_requester_scoping(self, client, session, dag_maker):
        """A teamless requester (default token) reaches global dags but not team dags."""
        team_dag = f"team_{uuid4().hex}"
        self._make_dag(session, dag_maker, team_dag, "team_b")
        global_dag = f"global_{uuid4().hex}"
        global_dr, _ = self._make_dag(session, dag_maker, global_dag, None)
        self._insert_xcom(session, global_dr, key="k", value="v")

        with conf_vars({("core", "multi_team"): "True"}):
            forbidden = client.get(self._url(team_dag, key="k"))
            allowed = client.get(self._url(global_dag, key="k"))

        assert forbidden.status_code == 403, forbidden.json()
        assert allowed.status_code == 200, allowed.json()

    def test_callback_requester_team_scoping(self, client, exec_app, session, dag_maker):
        """An execution token exchanged for a callback resolves its team via Callback.bundle_name."""
        team_a_dag = f"team_a_{uuid4().hex}"
        team_a_dr, _ = self._make_dag(session, dag_maker, team_a_dag, "team_a")
        self._insert_xcom(session, team_a_dr, key="k", value="v")

        team_b_dag = f"team_b_{uuid4().hex}"
        self._make_dag(session, dag_maker, team_b_dag, "team_b")

        callback = self._make_callback(session, f"bundle-{team_a_dag}")
        self._authenticate_as(exec_app, callback.id)

        with conf_vars({("core", "multi_team"): "True"}):
            same_team = client.get(self._url(team_a_dag, key="k"))
            other_team = client.get(self._url(team_b_dag, key="k"))

        assert same_team.status_code == 200, same_team.json()
        assert same_team.json() == {"key": "k", "value": "v"}
        assert other_team.status_code == 403, other_team.json()

    def test_callback_same_team_write_delete_allowed(self, client, exec_app, session, dag_maker):
        """A callback may write and delete XCom within its own team."""
        dag_id = f"dag_{uuid4().hex}"
        dag_run, _ = self._make_dag(session, dag_maker, dag_id, "team_a")
        self._insert_xcom(session, dag_run, key="existing", value="v")
        callback = self._make_callback(session, f"bundle-{dag_id}")
        self._authenticate_as(exec_app, callback.id)

        with conf_vars({("core", "multi_team"): "True"}):
            write = client.post(self._url(dag_id, key="newkey"), json="w")
            delete_ = client.delete(self._url(dag_id, key="existing"))

        assert write.status_code == 201, write.json()
        assert delete_.status_code == 200, delete_.json()

    @pytest.mark.parametrize("method", ["post", "delete"])
    @pytest.mark.parametrize(
        "target_team",
        [pytest.param(None, id="global"), pytest.param("team_b", id="other-team")],
    )
    def test_callback_mutation_forbidden(self, client, exec_app, session, dag_maker, target_team, method):
        """A team callback cannot write or delete a global or another team's XCom."""
        requester_dag = f"req_{uuid4().hex}"
        self._make_dag(session, dag_maker, requester_dag, "team_a")
        target_dag = f"tgt_{uuid4().hex}"
        target_dr, _ = self._make_dag(session, dag_maker, target_dag, target_team)
        self._insert_xcom(session, target_dr)
        callback = self._make_callback(session, f"bundle-{requester_dag}")
        self._authenticate_as(exec_app, callback.id)

        kwargs = {"json": "w"} if method == "post" else {}
        with conf_vars({("core", "multi_team"): "True"}):
            response = getattr(client, method)(self._url(target_dag), **kwargs)

        assert response.status_code == 403, response.json()
        assert response.json()["detail"]["reason"] == "access_denied"


class TestGetXComByKeys:
    """Tests for the POST /{dag_id}/{run_id}/{task_id} batched-fetch endpoint."""

    def _insert_xcom(self, session, ti, key, value):
        session.add(XComModelV2(key=key, value=value, task_instance_id=ti.id))

    def test_returns_values_in_request_key_order(self, client, create_task_instance, session):
        """Values are returned in the same order as the requested keys."""
        ti = create_task_instance()
        self._insert_xcom(session, ti, "return_value_0", "alpha")
        self._insert_xcom(session, ti, "return_value_1", "beta")
        self._insert_xcom(session, ti, "return_value_2", "gamma")
        session.commit()

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}",
            json={"keys": ["return_value_2", "return_value_0", "return_value_1"]},
        )

        assert response.status_code == 200
        assert response.json() == ["gamma", "alpha", "beta"]

    def test_missing_key_returned_as_none(self, client, create_task_instance, session):
        """Keys not found in the database are returned as null (None)."""
        ti = create_task_instance()
        self._insert_xcom(session, ti, "return_value_0", "exists")
        session.commit()

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}",
            json={"keys": ["return_value_0", "return_value_1"]},
        )

        assert response.status_code == 200
        assert response.json() == ["exists", None]

    @pytest.mark.parametrize(("previous_iteration", "expected"), [(False, ["current"]), (True, ["previous"])])
    def test_reads_the_callers_iteration_inside_a_loop(
        self, client, loop_xcoms, previous_iteration, expected
    ):
        """The producer is resolved as for a single-key read: this iteration's, or the previous one."""
        dr, producer, _, _ = loop_xcoms

        response = client.post(
            f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/{producer.task_id}",
            params={"previous_iteration": True} if previous_iteration else {},
            json={"keys": ["key"]},
        )

        assert response.status_code == 200
        assert response.json() == expected

    @pytest.mark.parametrize("iteration", [1, 2, 3])
    def test_reads_the_pass_it_names_from_outside_the_loop(self, client, outside_loop_run, iteration):
        """An iterated task's result names its producer's region and pass, so batched reads resolve there."""
        dr, _, root, _, _ = outside_loop_run

        response = client.post(
            f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/body.step",
            params={"region_id": str(root.id), "region_index": iteration},
            json={"keys": ["key"]},
        )

        assert response.status_code == 200, response.json()
        assert response.json() == [f"step-{iteration}"]

    def test_a_loop_task_read_from_outside_without_a_named_pass_is_refused(self, client, outside_loop_run):
        """As for a single-key read: the caller is in no pass of the loop, so it has to name one."""
        dr = outside_loop_run[0]

        response = client.post(f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/body.step", json={"keys": ["key"]})

        assert response.status_code == 400

    def test_empty_key_list_returns_empty_list(self, client, create_task_instance, session):
        ti = create_task_instance()
        session.commit()

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}",
            json={"keys": []},
        )

        assert response.status_code == 200
        assert response.json() == []

    def test_more_keys_than_one_request_may_name_are_refused(self, client, create_task_instance, session):
        """The reader asks in chunks; a list that long would be one unbounded query and response."""
        ti = create_task_instance()
        session.commit()

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}",
            json={"keys": [f"return_value_{i}" for i in range(MAX_XCOM_KEYS_PER_REQUEST + 1)]},
        )

        assert response.status_code == 422

    def test_map_index_filter(self, client, dag_maker, session):
        """Only XCom rows matching the requested map_index are returned."""

        class MyOperator(EmptyOperator):
            def __init__(self, *, x, **kwargs):
                super().__init__(**kwargs)
                self.x = x

        with dag_maker(dag_id="dag"):
            MyOperator.partial(task_id="task").expand(x=["a", "b"])
        dag_run = dag_maker.create_dagrun(run_id="run")
        tis = {ti.map_index: ti for ti in dag_run.task_instances}

        # Insert XComs for map_index=0 and map_index=1 (both have real TI rows).
        # map_index=-1 has no TI row for a mapped task, so it is not inserted.
        session.add(XComModelV2(key="return_value_0", value="for_index_0", task_instance_id=tis[0].id))
        session.add(XComModelV2(key="return_value_0", value="for_index_1", task_instance_id=tis[1].id))
        session.commit()

        dag_id = tis[0].dag_id
        task_id = tis[0].task_id

        # Default map_index=-1: no rows stored there, so null is returned.
        response_default = client.post(
            f"/execution/xcoms/{dag_id}/{dag_run.run_id}/{task_id}",
            json={"keys": ["return_value_0"]},
        )
        response_index_0 = client.post(
            f"/execution/xcoms/{dag_id}/{dag_run.run_id}/{task_id}",
            params={"map_index": 0},
            json={"keys": ["return_value_0"]},
        )
        response_index_1 = client.post(
            f"/execution/xcoms/{dag_id}/{dag_run.run_id}/{task_id}",
            params={"map_index": 1},
            json={"keys": ["return_value_0"]},
        )

        assert response_default.json() == [None]
        assert response_index_0.json() == ["for_index_0"]
        assert response_index_1.json() == ["for_index_1"]

    def test_does_not_return_other_tasks_xcoms(self, client, create_task_instance, session):
        """Keys from a different task_id are not returned."""
        ti = create_task_instance()
        other_ti = create_task_instance(dag_id="other_dag", task_id="other_task")
        self._insert_xcom(session, other_ti, "return_value_0", "not_mine")
        session.commit()

        response = client.post(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}",
            json={"keys": ["return_value_0"]},
        )

        assert response.status_code == 200
        assert response.json() == [None]

    def test_an_xcom_named_keys_can_still_be_pushed_and_read(self, client, create_task_instance, session):
        """The endpoint sits outside the ``{key:path}`` routes, so ``keys`` stays a usable XCom key."""
        ti = create_task_instance()
        url = f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/keys"

        assert client.post(url, json="a value").status_code == 201
        response = client.get(url)

        assert response.status_code == 200
        assert response.json()["value"] == "a value"

    def test_an_archived_attempt_reads_by_keys_as_it_reads_a_slice(
        self, client, exec_app, monkeypatch, create_task_instance, session
    ):
        """Only writes require a live attempt: the keys endpoint reads, so it skips that check like a GET."""
        attempt = create_task_instance(state=TaskInstanceState.RUNNING)
        self._insert_xcom(session, attempt, "return_value_0", "alpha")
        attempt.prepare_db_for_next_try(session)
        session.commit()

        async def authenticated_token():
            return TIToken(id=attempt.id, claims=TIClaims())

        monkeypatch.delitem(exec_app.dependency_overrides, require_auth)
        monkeypatch.setitem(exec_app.dependency_overrides, _jwt_bearer, authenticated_token)

        with patch.object(
            JWTValidator,
            "avalidated_claims",
            autospec=True,
            return_value={"sub": str(attempt.id), "scope": "execution"},
        ):
            response = client.post(
                f"/execution/xcoms/{attempt.dag_id}/{attempt.run_id}/{attempt.task_id}",
                json={"keys": ["return_value_0"]},
            )

        assert response.status_code == 200, response.text
