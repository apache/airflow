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
"""Operator that triggers a Dag in another Airflow instance through its REST API."""

from __future__ import annotations

import datetime
import hashlib
import json
import re
import time
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any, Literal, NoReturn
from urllib.parse import quote

from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from airflow.providers.common.compat.sdk import (
    AirflowFailException,
    AirflowSkipException,
    BaseOperator,
    DagRunState,
    conf as airflow_conf,
    timezone,
)
from airflow.providers.http.exceptions import RemoteDagRunFailedError
from airflow.providers.http.utils.remote_airflow import (
    RemoteAirflowApiMixin,
    _retrying_adapter,
    _validate_api_version,
)
from airflow.providers.http.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.sdk import Context

XCOM_RUN_ID = "trigger_run_id"
_FINISHED_STATES = frozenset({DagRunState.SUCCESS.value, DagRunState.FAILED.value})


def _adapter_for_fixed_run_id() -> HTTPAdapter:
    """
    Resend the trigger request only when the remote Airflow surely did not act on it.

    That is a connection that was never made, or a 429. After a read timeout or a 5xx the Dag run may
    exist; sending the request again would then answer 409, which looks like a run of somebody else.
    """
    return HTTPAdapter(
        max_retries=Retry(
            total=3,
            connect=3,
            read=0,
            other=0,
            backoff_factor=1,
            status_forcelist=(429,),
            allowed_methods=None,
            raise_on_status=False,
            respect_retry_after_header=False,
        )
    )


class RemoteTriggerDagRunOperator(RemoteAirflowApiMixin, BaseOperator):
    """
    Trigger a Dag run in another Airflow instance.

    A counterpart of :class:`~airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator`
    that uses the REST API of a remote Airflow. It does not subclass it on purpose: Airflow records every
    ``TriggerDagRunOperator`` as a dependency on a local Dag with the id ``trigger_dag_id``, which would be
    wrong for a Dag in another Airflow.

    A retry of the task does not trigger the Dag twice. Without ``trigger_run_id``, the run ID is derived
    from the task instance, so it is the same on every retry: the retry finds the run an earlier try
    triggered and goes on with it, even if the answer to the trigger request was lost. Only a run that
    failed is replaced by a new one, when the task waits for completion. Clearing the task triggers a new
    run.

    The remote Airflow is reached through an HTTP connection, as in
    :class:`~airflow.providers.http.sensors.remote_external_task.RemoteExternalTaskSensor`.

    The run ID of the remote Dag run is pushed to XCom with the key ``trigger_run_id``.

    .. seealso::
        For more information on how to use this operator, take a look at the guide:
        :ref:`howto/operator:RemoteTriggerDagRunOperator`

    :param http_conn_id: The :ref:`HTTP connection <howto/connection:http>` to the remote Airflow. (templated)
    :param trigger_dag_id: The id of the Dag to trigger in the remote Airflow. (templated)
    :param trigger_run_id: The run ID of the remote Dag run. Generated if not given. (templated)
    :param conf: Configuration for the remote Dag run: a dictionary, or a string with a JSON object.
        (templated)
    :param logical_date: The logical date of the remote Dag run, default is the time of the trigger.
        (templated)
    :param skip_when_already_exists: Skip the task, instead of failing it, if the remote Dag already has a
        run with ``trigger_run_id`` or with ``logical_date`` that this task did not trigger.
    :param wait_for_completion: Wait until the remote Dag run finishes.
    :param poke_interval: Seconds between two checks of the remote Dag run when waiting.
    :param allowed_states: Final states of the remote Dag run that let the task succeed when waiting,
        default ``["success"]``. Any other final state fails the task.
    :param api_version: ``"v1"`` for a remote Airflow 2, ``"v2"`` for a remote Airflow 3.
    """

    template_fields: Sequence[str] = (
        "http_conn_id",
        "trigger_dag_id",
        "trigger_run_id",
        "conf",
        "logical_date",
    )
    template_fields_renderers = {"conf": "py"}
    ui_color = "#ffefeb"

    def __init__(
        self,
        *,
        http_conn_id: str,
        trigger_dag_id: str,
        trigger_run_id: str | None = None,
        conf: dict[str, Any] | str | None = None,
        logical_date: datetime.datetime | str | None = None,
        skip_when_already_exists: bool = False,
        wait_for_completion: bool = False,
        poke_interval: float = 60,
        allowed_states: Iterable[str] | None = None,
        api_version: Literal["v1", "v2"] = "v2",
        **kwargs: Any,
    ) -> None:
        _validate_api_version(api_version)
        super().__init__(**kwargs)
        self.http_conn_id = http_conn_id
        self.trigger_dag_id = trigger_dag_id
        self.trigger_run_id = trigger_run_id
        self.conf = conf
        self.logical_date = logical_date
        self.skip_when_already_exists = skip_when_already_exists
        self.wait_for_completion = wait_for_completion
        self.poke_interval = poke_interval
        self.allowed_states = [DagRunState(state).value for state in allowed_states or ["success"]]
        if not set(self.allowed_states) <= _FINISHED_STATES:
            raise ValueError(f"allowed_states must be final Dag run states: {sorted(_FINISHED_STATES)}")
        self.api_version = api_version

    def execute(self, context: Context) -> None:
        self._validate_rendered_fields()
        # Built once: a wrong conf or date fails the task before any request.
        body = self._build_trigger_body()
        self._connect_to_remote()

        run_id, state = self._trigger_or_find_run(context, body)
        # Before waiting, so that the run ID is known also when the remote run fails.
        context["ti"].xcom_push(key=XCOM_RUN_ID, value=run_id)
        if self.wait_for_completion:
            self._wait_until_finished(run_id, state)

    def _validate_rendered_fields(self) -> None:
        """Fail on ids that templates rendered to an empty string."""
        if not str(self.trigger_dag_id or "").strip():
            raise AirflowFailException("trigger_dag_id is empty after rendering the templates.")
        if self.trigger_run_id is not None and not str(self.trigger_run_id).strip():
            raise AirflowFailException("trigger_run_id is empty after rendering the templates.")

    def _build_trigger_body(self) -> dict[str, Any]:
        conf = self.conf
        if isinstance(conf, str):
            try:
                conf = json.loads(conf)
            except ValueError as e:
                raise AirflowFailException(f"conf is not valid JSON: {e}")
        if conf is not None and not isinstance(conf, dict):
            raise AirflowFailException(f"conf must be a dictionary, got {type(conf).__name__}.")
        try:
            json.dumps(conf)
        except (TypeError, ValueError) as e:
            raise AirflowFailException(f"conf must be JSON serializable: {e}")

        if self.logical_date is None:
            logical_date = timezone.utcnow()
        elif isinstance(self.logical_date, str):
            try:
                logical_date = timezone.parse(self.logical_date)
            except ValueError as e:
                raise AirflowFailException(f"logical_date is not a valid date: {e}")
        else:
            # A naive date is read in Airflow's default time zone, as everywhere in Airflow.
            logical_date = timezone.coerce_datetime(self.logical_date)
        return {"conf": conf or {}, "logical_date": logical_date.astimezone(datetime.UTC).isoformat()}

    # --- run IDs -------------------------------------------------------------------------------------

    @staticmethod
    def _get_first_try_number(ti: Any) -> int:
        """
        Return the number of the first try since the task instance was last cleared.

        Clearing a task instance keeps ``try_number`` and raises ``max_tries`` by the retries of the task.
        """
        return ti.max_tries - (ti.task.retries or 0) + 1

    def _generate_run_id(self, context: Context, attempt: int) -> str:
        """
        Run ID that is the same on every retry of this task instance, and different for any other.

        ``attempt`` counts the remote runs the same task instance triggered because the one before failed.
        """
        ti = context["ti"]
        # Inside a loop (Airflow 3.4+) every pass is a task instance of its own with the same ids.
        loop = getattr(ti, "loop", None)
        identity = [
            # Two Airflow instances, such as staging and production, can run the same Dag.
            # ``[webserver] base_url`` is deprecated in Airflow 3: reading it there logs a warning.
            airflow_conf.get("api" if AIRFLOW_V_3_0_PLUS else "webserver", "base_url", fallback=None),
            ti.dag_id,
            ti.run_id,
            ti.task_id,
            ti.map_index,
            # Set when the operator is iterated inside one task instance (Airflow 3.4+).
            getattr(ti, "index", None),
            [str(loop.region_id), loop.index] if loop else None,
            self._get_first_try_number(ti),
            self.http_conn_id,
            self.trigger_dag_id,
            attempt,
        ]
        digest = hashlib.sha256(json.dumps(identity).encode()).hexdigest()[:32]
        # The readable part only helps people; it is limited as a run ID has at most 250 characters of a
        # restricted set.
        source = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{ti.dag_id}.{ti.task_id}")[:150]
        return f"remote__{source}__{digest}"

    # --- asking the remote Airflow -------------------------------------------------------------------

    def _build_runs_endpoint(self, run_id: str | None = None) -> str:
        endpoint = f"dags/{quote(str(self.trigger_dag_id), safe='')}/dagRuns"
        if run_id is not None:
            endpoint = f"{endpoint}/{quote(run_id, safe='')}"
        return self._build_remote_api_endpoint(endpoint)

    def _trigger_run(self, run_id: str, body: dict[str, Any]) -> str | None:
        """Trigger the remote Dag; return the state of its new run, or ``None`` if the remote answers 409."""
        response = self._send(
            "POST",
            self._build_runs_endpoint(),
            json={"dag_run_id": run_id, **body},
            # A generated run ID is only ever used by this task, so sending it twice is safe.
            adapter=_adapter_for_fixed_run_id() if self.trigger_run_id else _retrying_adapter(),
            expected_errors={409},
        )
        if response.status_code == 409:
            self.log.info("The remote Airflow refused a new Dag run: %s", response.text[:500])
            return None
        self.log.info("Triggered run %s of Dag %s in the remote Airflow", run_id, self.trigger_dag_id)
        return response.json()["state"]

    def _get_run_state(self, run_id: str) -> str | None:
        """State of a remote Dag run, or ``None`` if there is no such run."""
        response = self._send("GET", self._build_runs_endpoint(run_id), expected_errors={404})
        return None if response.status_code == 404 else response.json()["state"]

    def _trigger_or_find_run(self, context: Context, body: dict[str, Any]) -> tuple[str, str]:
        """Trigger the remote Dag, or find the run an earlier try triggered; return its run ID and state."""
        attempt = 1
        while True:
            run_id = str(self.trigger_run_id or self._generate_run_id(context, attempt))
            state = self._trigger_run(run_id, body)
            if state is not None:
                return run_id, state

            state = self._get_run_state(run_id)
            if state is None:
                # The remote Dag has no run with this ID, so another run has the same logical date.
                self._handle_run_of_others(f"a run with the logical date {body['logical_date']}")
            if self.trigger_run_id and context["ti"].try_number <= self._get_first_try_number(context["ti"]):
                self._handle_run_of_others(f"a run with the ID {run_id}")

            can_trigger_again = self.trigger_run_id is None and self.logical_date is None
            if self.wait_for_completion and self._is_failed(state) and can_trigger_again:
                self.log.info("Run %s, triggered by an earlier try, failed: triggering a new one", run_id)
                attempt += 1
                continue
            self.log.info("Going on with run %s, triggered by an earlier try (state: %s)", run_id, state)
            return run_id, state

    def _handle_run_of_others(self, what: str) -> NoReturn:
        message = f"Dag {self.trigger_dag_id} already has {what} in the remote Airflow."
        if self.skip_when_already_exists:
            raise AirflowSkipException(f"{message} Skipping due to skip_when_already_exists.")
        raise AirflowFailException(message)

    # --- waiting -------------------------------------------------------------------------------------

    def _is_failed(self, state: str) -> bool:
        return state in _FINISHED_STATES and state not in self.allowed_states

    def _wait_until_finished(self, run_id: str, state: str | None) -> None:
        while state not in _FINISHED_STATES:
            self.log.info(
                "Run %s of Dag %s is %s; next check in %s seconds",
                run_id,
                self.trigger_dag_id,
                state,
                self.poke_interval,
            )
            time.sleep(self.poke_interval)
            # For a fresh token: the remote run can take longer than a token lives.
            self._connect_to_remote()
            state = self._get_run_state(run_id)
            if state is None:
                raise RemoteDagRunFailedError(
                    f"Run {run_id} of Dag {self.trigger_dag_id} was deleted in the remote Airflow."
                )
        if self._is_failed(state):
            raise RemoteDagRunFailedError(
                f"Run {run_id} of Dag {self.trigger_dag_id} finished in the remote Airflow as {state}."
            )
        self.log.info("Run %s of Dag %s finished as %s", run_id, self.trigger_dag_id, state)
