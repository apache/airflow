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

import asyncio
import logging
import re
import urllib.parse
from unittest.mock import patch
from uuid import uuid4

import pytest
from fastapi import FastAPI, HTTPException, Path, Request, status
from fastapi.testclient import TestClient
from sqlalchemy import delete, event, select, update
from sqlalchemy.orm import Session

from airflow import settings
from airflow._shared.timezones import timezone
from airflow.api_fastapi.auth.tokens import JWTValidator
from airflow.api_fastapi.execution_api import security as execution_api_security
from airflow.api_fastapi.execution_api.datamodels.token import ExecutionToken, TIClaims, TIToken
from airflow.api_fastapi.execution_api.datamodels.xcom import XComResponse
from airflow.api_fastapi.execution_api.in_process import TRIGGER_TI_ID_HEADER, InProcessExecutionAPI
from airflow.api_fastapi.execution_api.routes import xcoms as xcoms_routes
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

from tests_common.test_utils.asserts import assert_queries_count, capture_orm_selects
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
    # Four regional reads use a worker session; own-attempt writes stay on the route's async session.
    assert len(set(map(id, sessions_begun))) == 16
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


def _is_event_loop_running() -> bool:
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return False
    return True


def _build_call_recorder(name: str, calls: list[tuple[str, bool]]):
    original = getattr(xcoms_routes, name)

    def record(*args, **kwargs):
        calls.append((name, _is_event_loop_running()))
        return original(*args, **kwargs)

    return record


@pytest.mark.parametrize(
    ("method", "suffix", "expected_calls", "query_limits"),
    [
        pytest.param("get", "", [("_build_xcom_read", True), ("_render_json", False)], (3, 3), id="get"),
        pytest.param(
            "get", "/item/0", [("_build_xcom_read", True), ("_render_json", False)], (2, 2), id="item"
        ),
        pytest.param(
            "get", "/slice", [("_build_xcom_read", True), ("_render_json", False)], (2, 2), id="slice"
        ),
        pytest.param("head", "", [("_build_xcom_read", True)], (2, 2), id="head"),
        pytest.param("post", "", [("_find_writer_id", True)], (2, 4), id="post"),
        # MySQL needs a SELECT before the ORM-synchronized DELETE.
        pytest.param("delete", "", [("_find_writer_id", True)], (4, 6), id="delete"),
    ],
)
@pytest.mark.parametrize("own_xcom", [False, True])
def test_ordinary_xcom_lookups_use_async_database_and_offload_only_rendering(
    client,
    create_task_instance,
    session,
    mocker,
    authenticate_as,
    method,
    suffix,
    expected_calls,
    query_limits,
    own_xcom,
):
    ti = create_task_instance(state=TaskInstanceState.RUNNING)
    XComModel.set_for_attempt(
        task_instance_id=ti.id, key="xcom_1", value="v", serialize=False, session=session
    )
    session.commit()
    if own_xcom:
        authenticate_as(ti)
    calls: list[tuple[str, bool]] = []
    for name in ("_build_xcom_read", "_find_writer_id", "_render_json"):
        mocker.patch.object(xcoms_routes, name, autospec=True, side_effect=_build_call_recorder(name, calls))

    own_limit, other_limit = query_limits
    with assert_queries_count(own_limit if own_xcom else other_limit):
        response = getattr(client, method)(
            f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1{suffix}",
            **({"json": "v"} if method == "post" else {}),
        )

    assert response.is_success, response.text
    assert calls == expected_calls


@pytest.mark.parametrize("method", ["post", "delete"])
def test_legacy_writer_keeps_the_preflight_result_when_regions_change(
    client, create_task_instance, session, mocker, method
):
    ti = create_task_instance(state=TaskInstanceState.RUNNING)
    XComModel.set_for_attempt(
        task_instance_id=ti.id, key="key", value="old", serialize=False, session=session
    )
    session.commit()
    mocker.patch.object(TaskCoordinateResolver, "has_regions", autospec=True, side_effect=[False, True])
    get_dag = mocker.patch.object(
        TaskCoordinateResolver, "get_dag", autospec=True, side_effect=AssertionError("Unexpected Dag loading")
    )

    response = client.request(
        method,
        f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/key",
        json="new" if method == "post" else None,
    )

    assert response.is_success, response.text
    get_dag.assert_not_called()
    stored = XComModelV2.get_for_attempt(ti.id, "key", session=session)
    if method == "post":
        assert stored.value == "new"
    else:
        assert stored is None


@pytest.mark.parametrize("multi_team", [False, True])
@pytest.mark.parametrize(
    ("method", "suffix"),
    [("get", ""), ("get", "/item/0"), ("get", "/slice"), ("head", ""), ("post", ""), ("delete", "")],
)
def test_regional_xcom_lookup_offloads_without_holding_an_async_connection(
    client, loop_xcoms, mocker, multi_team, method, suffix
):
    """The checks before the lookup release their connections, so no async connection idles across it."""
    dr, producer, _, _ = loop_xcoms
    if method in ("post", "delete"):
        lookup = "_find_writer_id"
    elif method == "get" and not suffix:
        lookup = "_build_single_xcom_read"
    else:
        lookup = "_build_xcom_read"
    checked_out: list[int] = []
    calls: list[bool] = []
    original = getattr(xcoms_routes, lookup)

    def record(*args, **kwargs):
        calls.append(_is_event_loop_running())
        if kwargs.get("allow_dag_loading", True):
            checked_out.append(settings.async_engine.pool.checkedout())
        return original(*args, **kwargs)

    mocker.patch.object(xcoms_routes, lookup, autospec=True, side_effect=record)
    get_dag = TaskCoordinateResolver.get_dag

    def load_dag(resolver, *args, **kwargs):
        assert not _is_event_loop_running()
        return get_dag(resolver, *args, **kwargs)

    dag_load = mocker.patch.object(TaskCoordinateResolver, "get_dag", autospec=True, side_effect=load_dag)

    with conf_vars({("core", "multi_team"): str(multi_team)}):
        response = getattr(client, method)(
            f"/execution/xcoms/{dr.dag_id}/{dr.run_id}/{producer.task_id}/key{suffix}",
            **({"json": "v"} if method == "post" else {}),
        )

    assert response.is_success, response.text
    assert calls == [True, False]
    assert checked_out == [0]
    dag_load.assert_called()


@pytest.mark.parametrize(
    ("method", "lookup", "expected_status", "expected_checks", "expected_calls"),
    [
        ("GET", "_build_single_xcom_read", 200, [0], [True, False]),
        ("POST", "_find_writer_id", 201, [], [True]),
    ],
)
def test_trigger_xcom_request_holds_no_route_connection_during_the_producer_lookup(
    deferred_loop_pass, mocker, method, lookup, expected_status, expected_checks, expected_calls
):
    """The trigger-identity check releases its connection, so no async connection idles across the lookup."""
    dr, steps, _ = deferred_loop_pass
    checked_out: list[int] = []
    calls: list[bool] = []
    original = getattr(xcoms_routes, lookup)

    def record(*args, **kwargs):
        calls.append(_is_event_loop_running())
        if kwargs.get("allow_dag_loading", True):
            checked_out.append(settings.async_engine.pool.checkedout())
        return original(*args, **kwargs)

    mocker.patch.object(xcoms_routes, lookup, autospec=True, side_effect=record)

    with TestClient(InProcessExecutionAPI(triggerer_id=TRIGGERER_ID).app) as api:
        response = api.request(
            method,
            f"/xcoms/{dr.dag_id}/{dr.run_id}/body.step/key",
            headers={TRIGGER_TI_ID_HEADER: str(steps[2].id)},
            json="from-trigger" if method == "POST" else None,
        )

    assert response.status_code == expected_status, response.text
    assert checked_out == expected_checks
    assert calls == expected_calls


@pytest.mark.parametrize("suffix", ["", "/item/0", "/slice"])
def test_xcom_rendering_holds_no_async_connection(client, create_task_instance, session, mocker, suffix):
    ti = create_task_instance(state=TaskInstanceState.RUNNING)
    XComModel.set_for_attempt(task_instance_id=ti.id, key="key", value="v", serialize=False, session=session)
    session.commit()
    checked_out = []
    original = xcoms_routes._render_json

    def record(content):
        checked_out.append(settings.async_engine.pool.checkedout())
        return original(content)

    mocker.patch.object(xcoms_routes, "_render_json", autospec=True, side_effect=record)
    response = client.get(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/key{suffix}")

    assert response.status_code == 200, response.text
    assert checked_out == [0]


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

    async def _(
        request: Request,
        dag_id: str = Path(),
        run_id: str = Path(),
        task_id: str = Path(),
        xcom_key: str = Path(alias="key"),
        token=CurrentTIToken,
    ):
        await has_xcom_access(dag_id, run_id, task_id, xcom_key, request, token)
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

    @pytest.mark.parametrize(
        ("path", "expected"),
        [
            pytest.param("", {"key": "xcom_1", "value": None}, id="get"),
            pytest.param("/item/0", None, id="item"),
        ],
    )
    def test_xcom_read_returns_a_stored_null_without_loading_xcom_entities(
        self, client, create_task_instance, session, path, expected
    ):
        """A stored NULL is a found value, not a missing row, and reading it selects the value column only."""
        ti = create_task_instance()
        session.add(XComModelV2(key="xcom_1", value=None, task_instance_id=ti.id))
        session.commit()
        loaded = []

        def record(_, instance):
            if isinstance(instance, XComModel):
                loaded.append(instance)

        event.listen(Session, "loaded_as_persistent", record)
        try:
            response = client.get(f"/execution/xcoms/{ti.dag_id}/{ti.run_id}/{ti.task_id}/xcom_1{path}")
        finally:
            event.remove(Session, "loaded_as_persistent", record)

        assert response.status_code == 200
        assert response.json() == expected
        assert loaded == []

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
    def test_every_instance_is_redirected_to_the_slice(self, client, mocker, task_id, params):
        get_task = TaskCoordinateResolver.get_task

        def load_task(resolver, *args, **kwargs):
            assert not _is_event_loop_running()
            assert settings.async_engine.pool.checkedout() == 0
            return get_task(resolver, *args, **kwargs)

        load = mocker.patch.object(TaskCoordinateResolver, "get_task", autospec=True, side_effect=load_task)
        self.assert_redirected_to_slice(self.get(client, task_id, **params))
        load.assert_called()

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

    @pytest.mark.parametrize(("method", "expected_status"), [("get", 200), ("post", 201), ("delete", 200)])
    def test_access_is_checked_once_per_request(
        self, client, exec_app, session, dag_maker, mocker, method, expected_status
    ):
        """Cadwyn solves the access check in two passes; the second reuses the first's grant."""
        dag_id = f"dag_{uuid4().hex}"
        dag_run, ti = self._make_dag(session, dag_maker, dag_id, "team_a")
        self._insert_xcom(session, dag_run)
        self._authenticate_as(exec_app, ti.id)
        target_team_query = mocker.spy(execution_api_security, "_team_name_for_dag_stmt")

        with conf_vars({("core", "multi_team"): "True"}):
            response = client.request(method, self._url(dag_id), json="w" if method == "post" else None)

        assert response.status_code == expected_status, response.json()
        assert target_team_query.call_count == 1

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
