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
import uuid
from collections.abc import Iterable, Sequence
from typing import TYPE_CHECKING, Any, Literal, NoReturn
from urllib.parse import quote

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
    _validate_api_version,
)
from airflow.providers.http.version_compat import AIRFLOW_V_3_0_PLUS

if TYPE_CHECKING:
    from airflow.sdk import Context

XCOM_RUN_ID = "trigger_run_id"
_FAILED = DagRunState.FAILED.value
_FINISHED_STATES = frozenset({DagRunState.SUCCESS.value, _FAILED})


class RemoteTriggerDagRunOperator(RemoteAirflowApiMixin, BaseOperator):
    """
    Trigger a Dag run in another Airflow instance.

    A counterpart of :class:`~airflow.providers.standard.operators.trigger_dagrun.TriggerDagRunOperator`
    that uses the REST API of a remote Airflow. It does not subclass it on purpose: Airflow records every
    ``TriggerDagRunOperator`` as a dependency on a local Dag with the id ``trigger_dag_id``, which would be
    wrong for a Dag in another Airflow.

    A retry of the task does not trigger the Dag twice. Without ``trigger_run_id``, the run ID is derived
    from the task instance, so it is the same on every retry: the retry finds the run an earlier try
    triggered and goes on with it, even if the answer to the trigger request was lost. Only if that run
    failed, and the task waits for completion, the retry triggers an additional run. The operator never
    clears, changes or deletes a run that exists. Clearing the task triggers an additional run too, but only
    without ``trigger_run_id`` and ``logical_date``: the remote Dag can have one run per ID and per date.

    The note of the remote Dag run says which task instance triggered it. With ``trigger_run_id`` the
    operator also recognizes its own run by that note.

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
        run with ``trigger_run_id`` or with ``logical_date``. A run an earlier try of this task triggered
        does not count, unless the task was cleared since.
    :param wait_for_completion: Wait until the remote Dag run finishes.
    :param poke_interval: Seconds between two checks of the remote Dag run when waiting.
    :param allowed_states: Final states of the remote Dag run that let the task succeed when waiting,
        default ``["success"]``. Any other final state fails the task.
    :param api_version: ``"v1"`` for a remote Airflow 2 (2.5.2 or later), ``"v2"`` for a remote Airflow 3.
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
            json.dumps(conf, allow_nan=False)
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
            # Changes when the task instance is cleared and stays the same on a retry, also if the retries of
            # the task change in between. Clearing it after lowering the retries can leave it as it was, and so
            # does clearing it while it runs in some Airflow versions.
            ti.max_tries,
            self.http_conn_id,
            self.trigger_dag_id,
            attempt,
        ]
        digest = hashlib.sha256(json.dumps(identity).encode()).hexdigest()[:32]
        # The readable part only helps people; it is limited as a run ID has at most 250 characters of a
        # restricted set.
        source = re.sub(r"[^A-Za-z0-9_.-]", "_", f"{ti.dag_id}.{ti.task_id}")[:150]
        return f"remote__{source}__{digest}"

    @staticmethod
    def _build_note(context: Context, marker: str, execution_id: str) -> str:
        ti = context["ti"]
        source = f"Triggered by task {ti.task_id} of Dag {ti.dag_id}, run {ti.run_id}, in another Airflow."
        # A note has at most 1000 characters, and both ids must survive.
        return f"{source[:700]} {marker} {execution_id}"

    # --- asking the remote Airflow -------------------------------------------------------------------

    def _build_runs_endpoint(self, run_id: str | None = None) -> str:
        endpoint = f"dags/{quote(str(self.trigger_dag_id), safe='')}/dagRuns"
        if run_id is not None:
            endpoint = f"{endpoint}/{quote(run_id, safe='')}"
        return self._build_remote_api_endpoint(endpoint)

    def _trigger_run(self, run_id: str, body: dict[str, Any]) -> str | None:
        """Trigger the remote Dag; return the state of its new run, or ``None`` if the remote answers 409."""
        # Safe to send again after a lost answer: the remote has one run per ID, and the caller recognizes it.
        response = self._send(
            "POST", self._build_runs_endpoint(), json={"dag_run_id": run_id, **body}, expected_errors={409}
        )
        if response.status_code == 409:
            self.log.info("The remote Airflow refused a new Dag run: %s", response.text[:500])
            return None
        self.log.info("Triggered run %s of Dag %s in the remote Airflow", run_id, self.trigger_dag_id)
        return response.json()["state"]

    def _get_run(self, run_id: str) -> dict[str, Any] | None:
        """Get a remote Dag run, or ``None`` if there is no such run."""
        response = self._send("GET", self._build_runs_endpoint(run_id), expected_errors={404})
        return None if response.status_code == 404 else response.json()

    def _trigger_or_find_run(self, context: Context, body: dict[str, Any]) -> tuple[str, str]:
        """Trigger the remote Dag, or find the run an earlier try triggered; return its run ID and state."""
        # Tells a run of this execution from a run of an earlier try. The try number cannot: a retry policy
        # can run the task again with the same one.
        execution_id = uuid.uuid4().hex
        attempt = 1
        while True:
            # Names this task instance in the note of the run, also when the run ID itself does not.
            marker = self._generate_run_id(context, attempt)
            run_id = str(self.trigger_run_id or marker)
            state = self._trigger_run(
                run_id, {**body, "note": self._build_note(context, marker, execution_id)}
            )
            if state is not None:
                return run_id, state

            run = self._get_run(run_id)
            if run is None:
                # Refused, but not because of the run ID: another run has the same logical date. Or the run
                # was deleted between the two requests, which looks the same.
                self._fail_or_skip(
                    f"Dag {self.trigger_dag_id} already has a run with the logical date {body['logical_date']} "
                    f"in the remote Airflow, or its run {run_id} was deleted just now."
                )
            note = run.get("note") or ""
            if self.trigger_run_id and marker not in note:
                self._fail_or_skip(
                    f"Dag {self.trigger_dag_id} already has a run with the ID {run_id} in the remote Airflow."
                )

            state = run["state"]
            can_trigger_again = self.trigger_run_id is None and self.logical_date is None
            if (
                self.wait_for_completion
                and state == _FAILED
                and state not in self.allowed_states
                and can_trigger_again
                # Otherwise the HTTP client sent the trigger request again after a lost answer, and the run
                # it had triggered has failed since: that is for the retries of the task, not for this try.
                and execution_id not in note
            ):
                self.log.info("Run %s, triggered earlier by this task, failed: triggering a new one", run_id)
                attempt += 1
                continue
            self.log.info("Going on with run %s, triggered earlier by this task (state: %s)", run_id, state)
            return run_id, state

    def _fail_or_skip(self, message: str) -> NoReturn:
        if self.skip_when_already_exists:
            raise AirflowSkipException(f"{message} Skipping due to skip_when_already_exists.")
        raise AirflowFailException(message)

    # --- waiting -------------------------------------------------------------------------------------

    def _wait_until_finished(self, run_id: str, state: str) -> None:
        while state not in _FINISHED_STATES:
            self.log.info(
                "Run %s of Dag %s is %s; next check in %s seconds",
                run_id,
                self.trigger_dag_id,
                state,
                self.poke_interval,
            )
            time.sleep(self.poke_interval)
            run = self._get_run(run_id)
            if run is None:
                raise RemoteDagRunFailedError(
                    f"Run {run_id} of Dag {self.trigger_dag_id} was deleted in the remote Airflow."
                )
            state = run["state"]
        if state not in self.allowed_states:
            raise RemoteDagRunFailedError(
                f"Run {run_id} of Dag {self.trigger_dag_id} finished in the remote Airflow as {state}."
            )
        self.log.info("Run %s of Dag %s finished as %s", run_id, self.trigger_dag_id, state)
