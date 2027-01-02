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

import json
import time
from datetime import UTC, datetime
from functools import cached_property
from http import HTTPStatus

import boto3
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from airflow_e2e_tests.constants import (
    AIRFLOW_WWW_USER_PASSWORD,
    AIRFLOW_WWW_USER_USERNAME,
    DOCKER_COMPOSE_HOST_PORT,
)


def get_s3_client():
    """Return a boto3 S3 client configured to use the local LocalStack endpoint."""
    return boto3.client(
        "s3",
        endpoint_url="http://localhost:4566",
        aws_access_key_id="test",
        aws_secret_access_key="test",
        region_name="us-east-1",
    )


def create_request_session_with_retries(status_forcelist: list[int]):
    """Create a requests Session with retry logic for handling transient errors."""
    Retry.DEFAULT_BACKOFF_MAX = 32
    retry_strategy = Retry(
        total=10,
        backoff_factor=1,
        status_forcelist=status_forcelist,
    )
    session = requests.Session()
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("http://", adapter)
    session.mount("https://", adapter)
    return session


class AirflowClient:
    """Client for interacting with the Airflow REST API."""

    def __init__(self):
        self.session = create_request_session_with_retries(status_forcelist=[429])

    @cached_property
    def token(self):
        session = create_request_session_with_retries(status_forcelist=[429, 500, 502, 503, 504])

        api_server_url = DOCKER_COMPOSE_HOST_PORT
        if not api_server_url.startswith(("http://", "https://")):
            api_server_url = "http://" + DOCKER_COMPOSE_HOST_PORT

        url = f"{api_server_url}/auth/token"

        login_response = session.post(
            url,
            json={"username": AIRFLOW_WWW_USER_USERNAME, "password": AIRFLOW_WWW_USER_PASSWORD},
        )
        access_token = login_response.json().get("access_token")

        assert access_token, (
            f"Failed to get JWT token from redirect url {url} with status code {login_response}"
        )
        return access_token

    def _make_request(
        self,
        method: str,
        endpoint: str,
        base_url: str = f"http://{DOCKER_COMPOSE_HOST_PORT}/api/v2",
        **kwargs,
    ):
        response = requests.request(
            method=method,
            url=f"{base_url}/{endpoint}",
            headers={"Authorization": f"Bearer {self.token}", "Content-Type": "application/json"},
            **kwargs,
        )
        response.raise_for_status()
        # DELETE and other no-content responses (204) have an empty body; json() would choke on it.
        return response.json() if response.content else None

    def get_dag(self, dag_id: str):
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}")

    def wait_for_dag(self, dag_id: str, timeout: int = 120, check_interval: int = 3):
        """Poll until *dag_id* is registered (parsed & serialized) and reachable via the API.

        On remote CI runners the Dag processor may need extra time to parse & serialize
        new Dag files, so calling ``un_pause_dag`` immediately can return a 404. Retry
        until the Dag exists or *timeout* seconds elapse.
        """
        start = time.monotonic()
        last_error: Exception | None = None
        while time.monotonic() - start < timeout:
            try:
                return self.get_dag(dag_id)
            except requests.HTTPError as exc:
                if exc.response is None or exc.response.status_code != 404:
                    raise
                last_error = exc
            time.sleep(check_interval)
        raise TimeoutError(f"Dag {dag_id} was not registered within {timeout}s. Last error: {last_error}")

    def list_dag_ids(self, tags: list[str]) -> set[str]:
        """List the IDs of the live Dags with any of *tags*; the API leaves out stale Dags by default."""
        dag_ids: set[str] = set()
        limit = 100
        offset = 0
        while True:
            resp = self._make_request(
                method="GET", endpoint="dags", params={"tags": tags, "limit": limit, "offset": offset}
            )
            dag_ids |= {dag["dag_id"] for dag in resp["dags"]}
            offset += len(resp["dags"])
            if not resp["dags"] or offset >= resp["total_entries"]:
                return dag_ids

    def wait_for_dag_ids(
        self, expected: set[str], tags: list[str], timeout: int = 120, check_interval: int = 3
    ):
        """Poll until the live Dags with *tags* are exactly *expected*.

        Raises ``TimeoutError`` naming the expected and the last seen Dag IDs after *timeout* seconds.
        """
        start = time.monotonic()
        seen: set[str] = set()
        while time.monotonic() - start < timeout:
            seen = self.list_dag_ids(tags)
            if seen == expected:
                return
            time.sleep(check_interval)
        raise TimeoutError(
            f"Dag IDs did not become {sorted(expected)} within {timeout}s. Last seen: {sorted(seen)}"
        )

    def un_pause_dag(self, dag_id: str):
        self.wait_for_dag(dag_id)
        return self._make_request(
            method="PATCH",
            endpoint=f"dags/{dag_id}",
            json={"is_paused": False},
        )

    def trigger_dag(self, dag_id: str, json=None):
        self.un_pause_dag(dag_id)

        if json is None:
            json = {}

        return self._make_request(method="POST", endpoint=f"dags/{dag_id}/dagRuns", json=json)

    def wait_for_dag_run(self, dag_id: str, run_id: str, timeout=300, check_interval=5):
        start_time = time.time()
        while time.time() - start_time < timeout:
            state = self.get_dag_run(dag_id=dag_id, run_id=run_id).get("state")
            if state in {"success", "failed"}:
                return state
            time.sleep(check_interval)
        raise TimeoutError(f"DAG run {run_id} for DAG {dag_id} did not complete within {timeout} seconds.")

    def get_xcom_value(self, dag_id: str, task_id: str, run_id: str, key: str, map_index=-1):
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/xcomEntries/{key}?map_index={map_index}",
        )

    def get_dag_run_result(self, dag_id: str, run_id: str, timeout: float = 600) -> dict:
        """
        Wait for a Dag run to end and return the last line the ``wait`` endpoint streams.

        The line holds the run's ``state`` and, when a task is marked as the Dag result, ``results``, which
        maps each result task's id to its return value.
        """
        # TODO: Cover a mapped result task, whose value is a list, once the language SDKs support them.
        deadline = time.monotonic() + timeout
        last_line = b""
        with requests.get(
            f"http://{DOCKER_COMPOSE_HOST_PORT}/api/v2/dags/{dag_id}/dagRuns/{run_id}/wait",
            headers={"Authorization": f"Bearer {self.token}"},
            params={"interval": 1},
            stream=True,
            timeout=timeout,
        ) as response:
            response.raise_for_status()
            for line in response.iter_lines():
                if line:
                    last_line = line
                if time.monotonic() > deadline:
                    raise TimeoutError(f"Dag run {run_id} of {dag_id} did not finish within {timeout}s")
        return json.loads(last_line)

    def get_variable(self, key: str):
        """Get an Airflow Variable via API."""
        return self._make_request(method="GET", endpoint=f"variables/{key}")

    def get_task_state_store(
        self, dag_id: str, run_id: str, task_id: str, key: str | None = None, map_index: int = -1
    ):
        """Get task state store entries, or a single key, for a task instance via API."""
        endpoint = f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/state-store"
        if key is not None:
            endpoint = f"{endpoint}/{key}"
        return self._make_request(method="GET", endpoint=f"{endpoint}?map_index={map_index}")

    def set_variable(self, key: str, value: str, description: str | None = None):
        """Create or replace an Airflow Variable via API."""
        body = {"key": key, "value": value, "description": description}
        try:
            return self._make_request(method="POST", endpoint="variables", json=body)
        except requests.HTTPError as exc:
            # 409 == it already exists, from an earlier run of the same suite.
            if exc.response is None or exc.response.status_code != HTTPStatus.CONFLICT:
                raise
            return self._make_request(method="PATCH", endpoint=f"variables/{key}", json=body)

    def get_tasks(self, dag_id: str):
        """List a Dag's tasks, with the edges each one carries."""
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}/tasks")

    def get_task_instance_links(self, dag_id: str, run_id: str, task_id: str):
        """Get the extra links of a task instance, keyed by link name."""
        return self._make_request(
            method="GET", endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/links"
        )

    def get_dag_details(self, dag_id: str):
        """Get a Dag's details, which include its params."""
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}/details")

    def get_dag_source(self, dag_id: str):
        """Get the source code stored for a Dag's latest version."""
        return self._make_request(method="GET", endpoint=f"dagSources/{dag_id}")

    def get_dag_run(self, dag_id: str, run_id: str):
        """Get a Dag run, with its state, run type and conf."""
        return self._make_request(method="GET", endpoint=f"dags/{dag_id}/dagRuns/{run_id}")

    def trigger_dag_and_wait(self, dag_id: str, json=None):
        """Trigger a DAG and wait for it to complete."""
        self.un_pause_dag(dag_id)

        resp = self.trigger_dag(dag_id, json=json or {"logical_date": datetime.now(UTC).isoformat()})

        # Wait for the DAG run to complete
        return self.wait_for_dag_run(
            dag_id=dag_id,
            run_id=resp["dag_run_id"],
        )

    def get_task_instances(self, dag_id: str, run_id: str):
        """Get task instances for a given DAG run."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances",
        )

    def set_task_instance_state(self, dag_id: str, run_id: str, task_id: str, state: str):
        """Set the state of a task instance, as marking it in the UI does."""
        return self._make_request(
            method="PATCH",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}",
            json={"new_state": state},
        )

    def get_hitl_detail(self, dag_id: str, run_id: str, task_id: str, map_index: int = -1):
        """Get the Human-in-the-loop request of a task instance."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
        )

    def respond_to_hitl(
        self,
        dag_id: str,
        run_id: str,
        task_id: str,
        chosen_options: list[str],
        params_input: dict | None = None,
        map_index: int = -1,
    ):
        """Answer the Human-in-the-loop request of a task instance."""
        return self._make_request(
            method="PATCH",
            endpoint=f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/{map_index}/hitlDetails",
            json={"chosen_options": chosen_options, "params_input": params_input or {}},
        )

    def list_dag_runs(self, dag_id: str, limit: int = 100):
        """List Dag runs for a given Dag."""
        return self._make_request(
            method="GET",
            endpoint=f"dags/{dag_id}/dagRuns?limit={limit}",
        )

    def get_task_logs(
        self, dag_id: str, run_id: str, task_id: str, try_number: int = 1, map_index: int | None = None
    ):
        """Get task logs via API."""
        endpoint = f"dags/{dag_id}/dagRuns/{run_id}/taskInstances/{task_id}/logs/{try_number}"
        if map_index is not None:
            endpoint += f"?map_index={map_index}"
        return self._make_request(
            method="GET",
            endpoint=endpoint,
        )

    def get_assets(self, name_pattern: str) -> list[dict]:
        """List the assets whose name matches *name_pattern*, each with its watchers."""
        return self._make_request(method="GET", endpoint="assets", params={"name_pattern": name_pattern})[
            "assets"
        ]

    def get_trigger_logs(self, trigger_id: int):
        """Get the newest lines a trigger logged; for an asset watcher, the lines of its own log."""
        return self._make_request(method="GET", endpoint=f"triggers/{trigger_id}/logs")

    def get_event_logs(self, dag_id: str, run_id: str, task_id: str | None = None) -> list[dict]:
        """List the audit log events of a Dag run, or of one of its tasks, oldest first."""
        params = {"dag_id": dag_id, "run_id": run_id, "order_by": "event_log_id"}
        if task_id is not None:
            params["task_id"] = task_id
        return self._make_request(method="GET", endpoint="eventLogs", params=params)["event_logs"]

    def clear_task_instances(self, dag_id: str, run_id: str, **options):
        """
        Clear task instances of a Dag run and queue the Dag run again.

        By default the endpoint turns on ``dry_run`` and ``only_failed``. With these defaults it only lists
        the failed task instances that a clear would select. This method turns both options off and clears
        the selected task instances in any state.
        """
        return self._make_request(
            method="POST",
            endpoint=f"dags/{dag_id}/clearTaskInstances",
            json={"dag_run_id": run_id, "dry_run": False, "only_failed": False, **options},
        )


class TaskSDKClient:
    """Client for interacting with the Task SDK API."""

    def __init__(self):
        pass

    @cached_property
    def client(self):
        from airflow.sdk.api.client import Client

        client = Client(base_url=f"http://{DOCKER_COMPOSE_HOST_PORT}/execution", token="not-a-token")
        return client

    def health_check(self):
        response = self.client.get("health/ping", headers={"Airflow-API-Version": "2025-08-10"})
        return response
