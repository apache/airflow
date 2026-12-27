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
Example Dag reading a variable and a connection through the 1Password secrets backend.

Before running, configure Airflow with:

* ``AIRFLOW__SECRETS__BACKEND=airflow.providers.onepassword.secrets.onepassword.OnePasswordSecretsBackend``
* ``AIRFLOW__SECRETS__BACKEND_KWARGS={"vault": "<vault name>"}``
* ``OP_SERVICE_ACCOUNT_TOKEN`` set to a service account token with read access to that vault

and create two items in the vault:

* ``airflow-variables-system_test_variable`` with a text field labelled ``value``
* ``airflow-connections-system_test_connection``, a Database item with ``type``, ``server``
  and ``username`` filled in
"""

from __future__ import annotations

import os
from datetime import datetime

from airflow.providers.onepassword.secrets.onepassword import OnePasswordSecretsBackend
from airflow.sdk import DAG, Variable, task
from airflow.sdk.configuration import conf

ENV_ID = os.environ.get("SYSTEM_TESTS_ENV_ID") or "default"
DAG_ID = "example_onepassword_secrets_backend"
VARIABLE_KEY = os.environ.get("ONEPASSWORD_TEST_VARIABLE", "system_test_variable")
CONN_ID = os.environ.get("ONEPASSWORD_TEST_CONNECTION", "system_test_connection")


def configured_backend() -> OnePasswordSecretsBackend:
    """Build the backend from ``[secrets]``, so the test fails unless 1Password is the one configured."""
    backend_class = conf.getimport("secrets", "backend")
    if backend_class is not OnePasswordSecretsBackend:
        raise RuntimeError(f"[secrets] backend is {backend_class!r}, not the 1Password backend")
    return backend_class(**conf.getjson("secrets", "backend_kwargs", fallback={}))


with DAG(
    dag_id=DAG_ID,
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["example", "onepassword", ENV_ID],
) as dag:

    @task
    def read_variable() -> int:
        # Asked of the backend directly: Variable.get alone would also accept a value that
        # came from an environment variable or the metadata database.
        value = configured_backend().get_variable(VARIABLE_KEY)
        if not value:
            raise ValueError(f"Variable {VARIABLE_KEY!r} is not in 1Password")
        if Variable.get(VARIABLE_KEY) != value:
            raise ValueError("Airflow did not return the value held in 1Password")
        # The value itself is a secret, so only its length is reported.
        return len(value)

    @task
    def read_connection() -> str:
        connection = configured_backend().get_connection(CONN_ID)
        if connection is None or not connection.conn_type or not connection.host:
            raise ValueError(f"Connection {CONN_ID!r} is not a complete connection in 1Password")
        return connection.conn_type

    @task
    def read_missing_variable() -> None:
        if configured_backend().get_variable(f"{VARIABLE_KEY}_that_does_not_exist") is not None:
            raise ValueError("Expected no value for a variable that is not in the vault")

    read_variable() >> read_connection() >> read_missing_variable()

    from tests_common.test_utils.watcher import watcher

    # This test needs watcher in order to properly mark success/failure
    # when "tearDown" task with trigger rule is part of the DAG
    list(dag.tasks) >> watcher()

from tests_common.test_utils.system_tests import get_test_run  # noqa: E402

# Needed to run the example DAG with pytest (see: contributing-docs/testing/system_tests.rst)
test_run = get_test_run(dag)
