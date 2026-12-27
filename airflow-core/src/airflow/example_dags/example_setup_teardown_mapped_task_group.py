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
"""Example Dag demonstrating setup and teardown tasks inside a mapped task group."""

from __future__ import annotations

# [START example_setup_teardown_mapped_task_group]
from airflow.sdk import DAG, setup, task, task_group, teardown

with DAG(dag_id="example_setup_teardown_mapped_task_group", tags=["example"]):

    @task
    def list_regions():
        return ["us", "eu", "ap"]

    @task_group
    def load_region(region):
        @setup
        def create_cluster(region):
            return f"cluster-{region}"

        @task
        def run_query(cluster_id):
            print(f"Running the query on {cluster_id}")

        @teardown
        def delete_cluster(cluster_id):
            print(f"Deleting {cluster_id}")

        cluster_id = create_cluster(region)
        run_query(cluster_id) >> delete_cluster(cluster_id)

    load_region.expand(region=list_regions())
# [END example_setup_teardown_mapped_task_group]
