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

from airflow.dag_processing.setup_teardown_checks import check_setup_teardown
from airflow.sdk import DAG, BaseOperator, TaskGroup, TriggerRule, task, task_group
from airflow.sdk.definitions._internal.loop import create_loop
from airflow.serialization.serialized_objects import DagSerialization


def _set_task_field(data: dict, task_id: str, key: str, value) -> None:
    task = next(task for task in data["dag"]["tasks"] if task["__var"]["task_id"] == task_id)
    task["__var"][key] = value


def _check(data: dict) -> None:
    check_setup_teardown(DagSerialization.validate_serialized_dag(data))


def _serialize_chain(**work_args) -> dict:
    """``create >> work >> delete``, with the teardown also after the setup."""
    with DAG("chain", schedule=None) as dag:
        create = BaseOperator(task_id="create")
        work = BaseOperator(task_id="work", **work_args)
        delete = BaseOperator(task_id="delete")
        create >> work >> delete.as_teardown(setups=create, on_failure_fail_dagrun=True)
    return DagSerialization.to_dict(dag)


def test_a_setup_work_teardown_chain_passes():
    _check(_serialize_chain())


def test_a_teardown_may_follow_a_setup_with_its_own_trigger_rule():
    with DAG("direct", schedule=None) as dag:
        BaseOperator(task_id="create").as_setup() >> BaseOperator(task_id="delete").as_teardown()
    data = DagSerialization.to_dict(dag)
    assert data["dag"]["tasks"][1]["__var"]["trigger_rule"] == "all_done_setup_success"

    _check(data)


def test_a_setup_and_a_teardown_in_a_task_group_pass():
    with DAG("grouped", schedule=None) as dag:
        with TaskGroup("job"):
            create = BaseOperator(task_id="create")
            work = BaseOperator(task_id="work")
            delete = BaseOperator(task_id="delete")
            create >> work >> delete.as_teardown(setups=create)

    _check(DagSerialization.to_dict(dag))


def test_a_task_after_a_setup_may_name_the_default_rule_as_an_enum():
    with DAG("enum_rule", schedule=None) as dag:
        BaseOperator(task_id="create").as_setup() >> BaseOperator(
            task_id="work", trigger_rule=TriggerRule.ALL_SUCCESS
        )

    _check(DagSerialization.to_dict(dag))


def test_a_task_that_is_both_a_setup_and_a_teardown_is_refused():
    data = _serialize_chain()
    _set_task_field(data, "create", "is_teardown", True)

    with pytest.raises(ValueError, match="Task 'create' cannot be both a setup and a teardown"):
        _check(data)


def test_on_failure_fail_dagrun_on_a_task_that_is_not_a_teardown_is_refused():
    data = _serialize_chain()
    _set_task_field(data, "work", "on_failure_fail_dagrun", True)

    with pytest.raises(ValueError, match="Task 'work' sets on_failure_fail_dagrun but is not a teardown"):
        _check(data)


@pytest.mark.parametrize(
    ("trigger_rule", "name"),
    [
        pytest.param("one_success", "one_success", id="string"),
        pytest.param(TriggerRule.ALL_DONE, "all_done", id="enum"),
    ],
)
def test_a_task_after_a_setup_with_another_trigger_rule_is_refused(trigger_rule, name):
    data = _serialize_chain(trigger_rule=trigger_rule)

    with pytest.raises(
        ValueError,
        match=f"Task 'work' follows setup 'create' and has trigger rule '{name}'; "
        "tasks after a setup must use all_success",
    ):
        _check(data)


def test_a_task_two_steps_after_a_setup_may_use_another_trigger_rule():
    with DAG("two_steps", schedule=None) as dag:
        (
            BaseOperator(task_id="create").as_setup()
            >> BaseOperator(task_id="work")
            >> BaseOperator(task_id="report", trigger_rule="all_done")
        )

    _check(DagSerialization.to_dict(dag))


def test_a_mapped_task_after_a_setup_is_judged_by_its_partial_arguments():
    @task(trigger_rule="one_success")
    def work(x):
        return x

    with DAG("mapped_after_setup", schedule=None) as dag:
        BaseOperator(task_id="create").as_setup() >> work.expand(x=[1, 2])
    data = DagSerialization.to_dict(dag)

    with pytest.raises(ValueError, match="Task 'work' follows setup 'create' and has trigger rule"):
        _check(data)


def test_the_first_refused_task_is_reported():
    data = _serialize_chain()
    _set_task_field(data, "work", "on_failure_fail_dagrun", True)
    _set_task_field(data, "create", "is_teardown", True)

    with pytest.raises(ValueError, match="Task 'create' cannot be both"):
        _check(data)


def _serialize_loop_dag(role: str) -> dict:
    @task_group
    def body():
        first = BaseOperator(task_id="first")
        terminal = BaseOperator(task_id="terminal")
        first >> terminal

    with DAG("looped", schedule=None) as dag:
        create_loop(body, max_iterations=2)
    data = DagSerialization.to_dict(dag)
    _set_task_field(data, "body.first", role, True)
    return data


@pytest.mark.parametrize("role", ["is_setup", "is_teardown"])
def test_a_setup_or_teardown_in_a_loop_is_refused(role):
    data = _serialize_loop_dag(role)

    with pytest.raises(
        ValueError,
        match="Task 'body.first' is a setup or teardown inside loop 'body'; "
        "loops cannot hold setup or teardown tasks",
    ):
        _check(data)


def test_a_setup_outside_a_loop_may_precede_it():
    @task_group
    def body():
        BaseOperator(task_id="first") >> BaseOperator(task_id="terminal")

    with DAG("setup_before_loop", schedule=None) as dag:
        BaseOperator(task_id="create").as_setup() >> create_loop(body, max_iterations=2)

    _check(DagSerialization.to_dict(dag))
