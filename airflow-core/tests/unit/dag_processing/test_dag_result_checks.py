#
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

import pytest

from airflow.dag_processing.dag_result_checks import check_dag_result_tasks
from airflow.sdk import DAG, BaseOperator, result, task
from airflow.serialization.serialized_objects import DagSerialization


def _set_task_field(data: dict, task_id: str, key: str, value) -> None:
    task = next(task for task in data["dag"]["tasks"] if task["__var"]["task_id"] == task_id)
    task["__var"][key] = value


def _check(data: dict) -> None:
    check_dag_result_tasks(DagSerialization.validate_serialized_dag(data))


def _serialize_result_dag(**task_args) -> dict:
    @result
    @task(**task_args)
    def total():
        return 1

    with DAG("results", schedule=None) as dag:
        total()
    return DagSerialization.to_dict(dag)


def test_a_result_task_that_pushes_its_return_value_passes():
    data = _serialize_result_dag()

    _check(data)


def test_a_result_task_that_does_not_push_is_refused():
    data = _serialize_result_dag()
    _set_task_field(data, "total", "do_xcom_push", False)

    with pytest.raises(ValueError, match="Task 'total' is a Dag result but sets do_xcom_push to false"):
        _check(data)


def test_an_empty_result_task_is_refused():
    data = _serialize_result_dag()
    _set_task_field(data, "total", "_is_empty", True)

    with pytest.raises(ValueError, match="Task 'total' is a Dag result but is an empty task that never runs"):
        _check(data)


def test_a_task_that_is_not_a_result_may_skip_its_xcom():
    with DAG("no_results", schedule=None) as dag:
        BaseOperator(task_id="quiet", do_xcom_push=False)
    data = DagSerialization.to_dict(dag)

    _check(data)


@pytest.mark.parametrize(
    ("task_args", "refused"),
    [
        pytest.param({}, False, id="pushes-by-default"),
        pytest.param({"do_xcom_push": True}, False, id="pushes"),
        pytest.param({"do_xcom_push": False}, True, id="does-not-push"),
    ],
)
def test_a_mapped_result_task_is_judged_by_its_partial_arguments(task_args, refused):
    @result
    @task(**task_args)
    def total(x):
        return x

    with DAG("mapped_results", schedule=None) as dag:
        total.expand(x=[1, 2])
    data = DagSerialization.to_dict(dag)

    if refused:
        with pytest.raises(ValueError, match="Task 'total' is a Dag result but sets do_xcom_push to false"):
            _check(data)
    else:
        _check(data)
