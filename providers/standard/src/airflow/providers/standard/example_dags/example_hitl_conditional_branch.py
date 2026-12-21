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
"""Example Dag that picks a branch on its own for small changes and asks a reviewer for large ones."""

from __future__ import annotations

import datetime

from airflow.providers.standard.operators.hitl import request_input
from airflow.sdk import DAG, task

with DAG(dag_id="example_hitl_conditional_branch", tags=["example", "HITL"]):
    # [START howto_hitl_conditional_branch]
    @task
    def compute_change() -> float:
        old_price, new_price = 100.0, 112.0
        return (new_price - old_price) / old_price

    @task.branch
    def route(change: float) -> str:
        if abs(change) < 0.05:
            return "apply_change"
        answer = request_input(
            subject="Price change needs review",
            body=f"The price changed by {change:.1%}, above the 5% limit.",
            options=["Approve", "Reject"],
            defaults="Reject",
            timeout=datetime.timedelta(days=3),
        )
        return "apply_change" if answer["chosen_options"] == ["Approve"] else "keep_current"

    @task
    def apply_change() -> None:
        print("Price updated")

    @task
    def keep_current() -> None:
        print("Price left as it is")

    route(compute_change()) >> [apply_change(), keep_current()]
    # [END howto_hitl_conditional_branch]
