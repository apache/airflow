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
"""Stub Dags for the Java runner-behaviour E2E fixtures in the java-test-bundle."""

from __future__ import annotations

from airflow.sdk import dag, result, task, task_group


@task.stub(queue="java-test")
def missing_no_arg_constructor(): ...


@task.stub(queue="java-test")
def non_static_inner(): ...


@dag(dag_id="java_uninstantiable")
def java_uninstantiable():
    missing_no_arg_constructor()
    non_static_inner()


java_uninstantiable()


@task.stub(queue="java-test")
def write_and_delete(): ...


@dag(dag_id="java_variable_write")
def java_variable_write():
    write_and_delete()


java_variable_write()


@task.stub(queue="java-test")
def roundtrip_task_state(): ...


@dag(dag_id="java_task_state")
def java_task_state():
    roundtrip_task_state()


java_task_state()


@task.stub(queue="java-test")
def wait_for_stop_request(): ...


@dag(dag_id="java_stop_request")
def java_stop_request():
    wait_for_stop_request()


java_stop_request()


@task.stub(queue="java-test")
def block_until_killed(): ...


@dag(dag_id="java_stop_request_on_kill")
def java_stop_request_on_kill():
    block_until_killed()


java_stop_request_on_kill()


@task
def numbers():
    return [1, 2, 3]


@task
def owners():
    return {"a": 1, "b": 2}


@task.stub(queue="java-test")
def measure(value): ...


@task.stub(queue="java-test")
def describe(owner): ...


@task.stub(queue="java-test")
def total(sizes): ...


@task.stub(queue="java-test")
def in_loop(): ...


@dag(dag_id="java_mapped_stub")
def java_mapped_stub():
    sizes = measure.expand(value=numbers())
    describe.expand(owner=owners())
    total(sizes)

    @task_group
    def refine():
        return in_loop()

    refine.override(group_id="refine").loop(max_iterations=3)


java_mapped_stub()


@result
@task.stub(queue="java-test")
def summarize(): ...


@dag(dag_id="java_dag_result_stub")
def java_dag_result_stub():
    summarize()


java_dag_result_stub()
