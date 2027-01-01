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
A Python Dag whose result is a TypeScript stub task.

``@result`` sits above ``@task.stub``, so Airflow tells the TypeScript runtime that ``summarize`` returns the
Dag result. The handler is ``summarizeResult`` in ``src/dag-result.ts``.
"""

from __future__ import annotations

from airflow.sdk import dag, result, task


@result
@task.stub(queue="typescript")
def summarize(): ...


@dag(
    dag_id="typescript_dag_result_stub_example",
    schedule=None,
    catchup=False,
    tags=["typescript", "example", "dag-result"],
)
def typescript_dag_result_stub_example():
    summarize()


typescript_dag_result_stub_example()
