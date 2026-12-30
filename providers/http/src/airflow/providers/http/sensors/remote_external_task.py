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
"""Sensor that waits for a DAG or tasks in another Airflow instance through its REST API."""

from __future__ import annotations

import datetime
import re
from collections.abc import Callable, Collection, Iterable, Sequence
from typing import TYPE_CHECKING, Any, Literal
from urllib.parse import quote

from requests.adapters import HTTPAdapter
from requests.auth import AuthBase
from urllib3.util.retry import Retry

from airflow.providers.common.compat.sdk import (
    AirflowFailException,
    AirflowSkipException,
    BaseSensorOperator,
    DagRunState,
    TaskInstanceState,
    determine_kwargs,
    timezone,
)
from airflow.providers.http.exceptions import (
    RemoteAirflowApiUnavailableException,
    RemoteExternalTaskFailedError,
)
from airflow.providers.http.hooks.http import HttpHook, _parse_retry_after

if TYPE_CHECKING:
    from requests import PreparedRequest, Response

    from airflow.sdk import Context

SUPPORTED_API_VERSIONS = ("v1", "v2")
# 429 Too Many Requests can be a temporary problem of the remote Airflow, like any 5xx answer (checked
# separately): let the task retries handle them.
RETRYABLE_STATUS_CODES = frozenset({429})
TASK_INSTANCES_PAGE_LIMIT = 100
# Used when the connection extra has no "timeout"; without one a stalled remote would hang the poke.
DEFAULT_REQUEST_TIMEOUT_SECONDS = 60
# Map indexes left over from a longer expansion are set to "removed" when a mapped task is rerun with fewer
# items. The remote run ignores them when it decides its own state, so the sensor ignores them too.
IGNORED_TASK_STATES = frozenset({TaskInstanceState.REMOVED.value})
_TASK_INSTANCE_STATES = frozenset(state.value for state in TaskInstanceState)
_DAG_RUN_STATES = frozenset(state.value for state in DagRunState)

# Task id and map index of one remote task instance.
_TaskInstanceKey = tuple[str, int]
# The detail of the 404 an Airflow 3 list endpoint answers for a DAG that does not exist. The wording
# changed between versions ("The DAG with dag_id: `x`", "Dag with id x", "The Dag with ID: `x`").
_MISSING_DAG_DETAIL = re.compile(
    r"\bdag with (?:dag_)?id:? `?(?P<dag_id>[^`]+?)`? was not found", re.IGNORECASE
)


def _retrying_adapter() -> HTTPAdapter:
    """
    Retry a request a few times on connection errors, read timeouts, 429 and 5xx before giving up.

    A sensor polls across a network for hours, so one blip should not fail the try. ``allowed_methods=None``
    retries every method: the list endpoints of the v1 API are POSTs, which urllib3 does not retry by
    default, and all requests of this sensor are reads. ``Retry-After`` is not honoured here: a server
    asking for an hour would hold the worker slot inside one request for each retry, even in reschedule
    mode. It is kept on the error raised after the retries instead, for an ``HttpStatusRetryPolicy``.
    """
    return HTTPAdapter(
        max_retries=Retry(
            total=3,
            backoff_factor=1,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=None,
            raise_on_status=False,
            respect_retry_after_header=False,
        )
    )


def _request_timeout(value: Any) -> float | tuple[float, float]:
    """
    Return the ``timeout`` of the connection extra as requests takes it: seconds, or a (connect, read) pair.

    JSON has no tuples, so a pair arrives as a list, and a number typed in a form can arrive as a string;
    requests takes neither.
    """
    if isinstance(value, (list, tuple)):
        connect, read = value
        return float(connect), float(read)
    return float(value)


def _state_values(states: Iterable[str] | None) -> list[str]:
    """States as plain strings: the API filters by value, and enum members may be passed."""
    return [str(getattr(state, "value", state)) for state in states or []]


class _BearerTokenAuth(AuthBase):
    """Send an Airflow 3 API access token in the ``Authorization`` header."""

    def __init__(self, token: str) -> None:
        self.token = token

    def __call__(self, request: PreparedRequest) -> PreparedRequest:
        request.headers["Authorization"] = f"Bearer {self.token}"
        return request


class RemoteExternalTaskSensor(BaseSensorOperator):
    """
    Wait for a DAG, or tasks of a DAG, in another Airflow instance to reach a state.

    Works like :class:`~airflow.providers.standard.sensors.external_task.ExternalTaskSensor` and takes
    the same arguments (except ``external_task_group_id`` and ``deferrable``), but reads the states from
    the REST API of a remote Airflow instead of the metadata database of the Airflow the sensor runs in.

    It does not subclass ``ExternalTaskSensor`` on purpose: Airflow records every ``ExternalTaskSensor``
    as a dependency on a local DAG with the id ``external_dag_id``, and links it to the local UI, which
    would be wrong for a DAG in another Airflow.

    The remote Airflow is reached through an HTTP connection: host (and port) of its API server or
    webserver, and a login and password if the remote needs them.

    * ``api_version="v1"`` for a remote Airflow 2: the stable REST API ``/api/v1``. The login and
      password, if set, are sent with basic authentication.
    * ``api_version="v2"`` for a remote Airflow 3: the public REST API ``/api/v2``. The login and
      password, if set, are exchanged for an access token at ``/auth/token`` on every poke.

    The external DAG run is matched by its logical date (``execution_date`` in Airflow 2), computed
    from the logical date of the sensor's own run with ``execution_delta`` or ``execution_date_fn``
    exactly as in ``ExternalTaskSensor``.

    .. seealso::
        For more information on how to use this sensor, take a look at the guide:
        :ref:`howto/operator:RemoteExternalTaskSensor`

    :param http_conn_id: The :ref:`HTTP connection <howto/connection:http>` to the remote Airflow. (templated)
    :param external_dag_id: The id of the DAG in the remote Airflow. (templated)
    :param external_task_id: The id of the task to wait for. (templated)
    :param external_task_ids: The ids of the tasks to wait for; either this or ``external_task_id``.
        Without either, the sensor waits for the DAG run. (templated)
    :param allowed_states: States the DAG run or every task instance must reach, default ``["success"]``.
    :param skipped_states: States that skip the sensor when the DAG run or any task instance reaches them.
    :param failed_states: States that fail the sensor when the DAG run or any task instance reaches them.
    :param execution_delta: How far before the logical date of the sensor's run the remote run is, for
        example ``timedelta(days=1)`` for the run of the day before. Either this or ``execution_date_fn``.
    :param execution_date_fn: Function that receives the logical date of the sensor's run as the first
        positional argument (and optionally any context variables as keyword arguments) and returns the
        logical date, or a list of logical dates, of the remote runs to wait for.
    :param check_existence: Check before the first poke that the remote DAG and tasks exist and fail
        right away if not. Otherwise a DAG or task that does not exist (yet) only makes the sensor wait.
    :param api_version: ``"v1"`` for a remote Airflow 2, ``"v2"`` for a remote Airflow 3.
    """

    template_fields: Sequence[str] = (
        "external_dag_id",
        "external_task_id",
        "external_task_ids",
        "http_conn_id",
    )
    ui_color = "#4db7db"

    def __init__(
        self,
        *,
        http_conn_id: str,
        external_dag_id: str,
        external_task_id: str | None = None,
        external_task_ids: Collection[str] | None = None,
        allowed_states: Iterable[str] | None = None,
        skipped_states: Iterable[str] | None = None,
        failed_states: Iterable[str] | None = None,
        execution_delta: datetime.timedelta | None = None,
        execution_date_fn: Callable[..., datetime.datetime | list[datetime.datetime]] | None = None,
        check_existence: bool = False,
        api_version: Literal["v1", "v2"] = "v2",
        **kwargs: Any,
    ) -> None:
        if api_version not in SUPPORTED_API_VERSIONS:
            raise ValueError(
                f"api_version must be one of {SUPPORTED_API_VERSIONS}: "
                "'v1' for a remote Airflow 2, 'v2' for a remote Airflow 3."
            )
        if external_task_id is not None and external_task_ids is not None:
            raise ValueError("Only one of `external_task_id` or `external_task_ids` may be provided.")
        if execution_delta is not None and execution_date_fn is not None:
            raise ValueError("Only one of `execution_delta` or `execution_date_fn` may be provided.")
        super().__init__(**kwargs)

        self.allowed_states = _state_values(allowed_states) or [TaskInstanceState.SUCCESS.value]
        self.skipped_states = _state_values(skipped_states)
        self.failed_states = _state_values(failed_states)
        all_states = [*self.allowed_states, *self.skipped_states, *self.failed_states]
        if len(set(all_states)) != len(all_states):
            raise ValueError(
                "Duplicate values provided across allowed_states, skipped_states and failed_states."
            )

        # Only whether task ids are passed is known here: templates are rendered after __init__.
        waits_for_tasks = external_task_id is not None or external_task_ids is not None
        valid_states = _TASK_INSTANCE_STATES if waits_for_tasks else _DAG_RUN_STATES
        if not set(all_states) <= valid_states:
            target = "task instance" if waits_for_tasks else "DAG run"
            raise ValueError(
                f"allowed_states, skipped_states and failed_states must be {target} states: "
                f"{sorted(valid_states)}"
            )

        self.http_conn_id = http_conn_id
        self.api_version = api_version
        self.external_dag_id = external_dag_id
        self.external_task_id = external_task_id
        self.external_task_ids = external_task_ids
        self.execution_delta = execution_delta
        self.execution_date_fn = execution_date_fn
        self.check_existence = check_existence
        self._has_checked_existence = False
        # The dates of the last poke, as in ExternalTaskSensor: listeners (OpenLineage) read this attribute.
        self.external_dates_filter: str | None = None
        self._access_token: str | None = None
        self._request_timeout: float | tuple[float, float] = DEFAULT_REQUEST_TIMEOUT_SECONDS

    @property
    def _task_ids(self) -> list[str]:
        """The rendered external task ids: ``external_task_id`` or ``external_task_ids``; none for the DAG."""
        if self.external_task_id is not None:
            return [self.external_task_id]
        return list(self.external_task_ids or [])

    # --- connecting to the remote Airflow ------------------------------------------------------------

    def _get_remote_api_hook(self, method: str, *, authenticated: bool = True) -> HttpHook:
        """HttpHook for the remote Airflow, authenticated for the configured API version, with retries."""
        hook_kwargs: dict[str, Any] = {}
        if authenticated and self.api_version == "v2" and self._access_token:
            token = self._access_token
            hook_kwargs["auth_type"] = lambda *_: _BearerTokenAuth(token)
        # Otherwise HttpHook sends the login with basic authentication (v1), or no authentication at all.
        return HttpHook(
            method=method, http_conn_id=self.http_conn_id, adapter=_retrying_adapter(), **hook_kwargs
        )

    def _send(
        self,
        method: str,
        endpoint: str,
        *,
        params: dict[str, Any] | None = None,
        json: dict[str, Any] | None = None,
        authenticated: bool = True,
        not_found_message: str | None = None,
    ) -> Response:
        """Send one request to the remote Airflow and fail the task on an error answer."""
        response = self._get_remote_api_hook(method, authenticated=authenticated).run(
            endpoint,
            data=params,
            json=json,
            extra_options={"check_response": False, "timeout": self._request_timeout},
        )
        if not_found_message and response.status_code == 404:
            raise AirflowFailException(f"{not_found_message}: {response.url}")
        self._raise_for_remote_error(response)
        return response

    def _list_under_dag(self, method: str, endpoint: str, **request: Any) -> dict[str, Any] | None:
        """
        Read one page of a list endpoint under the external DAG; ``None`` if the DAG does not exist.

        A remote Airflow 3 answers 404 on these endpoints when the DAG does not exist, for example while it
        is not deployed yet; Airflow 2 returns an empty list. Both mean "no run yet", so the sensor keeps
        waiting, as ``ExternalTaskSensor`` does; ``check_existence=True`` fails right away instead.

        Any other 404 fails the task: an unknown route (a wrong path prefix behind a proxy, or ``v2``
        pointed at an Airflow 2 webserver) would otherwise look like a DAG that is not deployed yet.
        """
        response = self._get_remote_api_hook(method).run(
            endpoint,
            extra_options={"check_response": False, "timeout": self._request_timeout},
            **request,
        )
        if response.status_code == 404 and self._is_missing_dag_answer(response):
            self.log.warning(
                "DAG %s was not found in the remote Airflow (%s); waiting for it to be deployed. "
                "Set check_existence=True to fail instead.",
                self.external_dag_id,
                response.url,
            )
            return None
        self._raise_for_remote_error(response)
        return response.json()

    def _is_missing_dag_answer(self, response: Response) -> bool:
        """Whether a 404 says that the external DAG does not exist, rather than that the route is unknown."""
        if self.api_version != "v2":
            return False
        try:
            detail = response.json().get("detail")
        except (ValueError, AttributeError):
            return False
        if isinstance(detail, dict):
            detail = detail.get("message")
        match = _MISSING_DAG_DETAIL.search(detail) if isinstance(detail, str) else None
        return match is not None and match.group("dag_id") == str(self.external_dag_id)

    def _fetch_access_token(self) -> str | None:
        """Exchange the connection login and password for an Airflow 3 API access token."""
        conn = HttpHook.get_connection(self.http_conn_id)
        if not conn.login:
            return None
        response = self._send(
            "POST",
            "auth/token",
            json={"username": conn.login, "password": conn.password or ""},
            authenticated=False,
        )
        return response.json()["access_token"]

    def _build_remote_api_endpoint(self, path: str) -> str:
        return f"api/{self.api_version}/{path.lstrip('/')}"

    def _build_remote_dag_endpoint(self, path: str = "") -> str:
        """Endpoint under the external DAG; its id is quoted, as DAG ids may contain URL characters."""
        dag_path = f"dags/{quote(str(self.external_dag_id), safe='')}"
        return self._build_remote_api_endpoint(f"{dag_path}/{path}" if path else dag_path)

    @staticmethod
    def _raise_for_remote_error(response: Response) -> None:
        if response.status_code < 400:
            return
        message = (
            f"{response.request.method} {response.url} returned {response.status_code}: {response.text[:500]}"
        )
        if response.status_code >= 500 or response.status_code in RETRYABLE_STATUS_CODES:
            # Still failing after the retries of the adapter: fail this try, keep the task retries. The
            # status and Retry-After let an HttpStatusRetryPolicy on the sensor decide on the retry.
            raise RemoteAirflowApiUnavailableException(
                message,
                http_status_code=response.status_code,
                retry_after=_parse_retry_after(response.headers.get("Retry-After")),
            )
        # A wrong URL, filter or credentials give the same error on the next try: fail without retries.
        raise AirflowFailException(message)

    # --- dates ---------------------------------------------------------------------------------------

    def _get_logical_date(self, context: Context) -> datetime.datetime:
        """Logical date of the sensor's own run, as ``ExternalTaskSensor`` reads it."""
        logical_date = context.get("logical_date")
        if logical_date:
            return logical_date
        # Airflow 3 runs without a logical date (asset-triggered, or triggered without one).
        run_after = getattr(context.get("dag_run"), "run_after", None)
        if run_after:
            return run_after
        raise AirflowFailException("The context has neither a logical date nor dag_run.run_after.")

    def _get_remote_dates(self, context: Context) -> list[datetime.datetime]:
        """Logical dates of the remote runs to wait for."""
        logical_date = self._get_logical_date(context)
        if self.execution_delta:
            return [logical_date - self.execution_delta]
        if self.execution_date_fn:
            # As in ExternalTaskSensor: the logical date first, then the context variables the function
            # asks for, and the whole context as "context".
            kwargs = {k: v for k, v in context.items() if k not in {"execution_date", "logical_date"}}
            kwargs["context"] = context
            result = self.execution_date_fn(
                logical_date, **determine_kwargs(self.execution_date_fn, [logical_date], kwargs)
            )
            return result if isinstance(result, list) else [result]
        return [logical_date]

    def _build_exact_date_filter(self, date: datetime.datetime) -> dict[str, str]:
        """Filter that matches exactly this date: the list endpoints only have from/to date filters."""
        date_field = "execution_date" if self.api_version == "v1" else "logical_date"
        # A naive date (e.g. from a user's execution_date_fn) is read in Airflow's default time zone,
        # as everywhere in Airflow, not in the time zone of the worker host.
        date_in_utc = timezone.coerce_datetime(date).astimezone(datetime.UTC).isoformat()
        return {f"{date_field}_gte": date_in_utc, f"{date_field}_lte": date_in_utc}

    # --- asking the remote Airflow -------------------------------------------------------------------

    def _count_remote_dag_runs_in_states(self, dates: Sequence[datetime.datetime], states: list[str]) -> int:
        """
        Count remote DAG runs on exactly these dates that are in these states.

        A DAG has at most one run per logical date (unique ``dag_id``, ``logical_date``), so the count is
        the number of dates whose run is in one of the states.
        """
        # GET under the DAG's own path, not POST dags/~/dagRuns/list: the batch endpoint authorizes "~" and
        # then drops the runs of DAGs the user cannot read, so missing access would look like "no run yet"
        # instead of a 403. Only the total is needed: total_entries is the full count even with limit=1.
        count = 0
        for date in dates:
            body = self._list_under_dag(
                "GET",
                self._build_remote_dag_endpoint("dagRuns"),
                data={**self._build_exact_date_filter(date), "state": states, "limit": 1},
            )
            count += int(body["total_entries"]) if body else 0
        return count

    def _get_remote_task_states(self, date: datetime.datetime) -> dict[str, list[str | None]] | None:
        """
        Return the states of all remote task instances of ``external_task_ids`` on exactly this date.

        Keyed by task id. A mapped task has one task instance per map index, so it can have several states.
        ``None`` if the task instances could not be read consistently; the date then counts as not done.
        """
        if self.api_version == "v1":
            # Airflow 2 has no task_id filter on GET .../taskInstances. Its batch endpoint answers 403 for a
            # DAG the user cannot read and writes no audit log, so it is used there.
            task_instances = self._read_task_instances(
                "POST",
                self._build_remote_api_endpoint("dags/~/dagRuns/~/taskInstances/list"),
                lambda offset: {
                    "json": {
                        "dag_ids": [self.external_dag_id],
                        "task_ids": self._task_ids,
                        **self._build_exact_date_filter(date),
                        "page_offset": offset,
                        "page_limit": TASK_INSTANCES_PAGE_LIMIT,
                    }
                },
            )
        else:
            # Airflow 3: GET under the DAG's own path, one call per task id. The batch endpoint
            # (POST dags/~/dagRuns/~/taskInstances/list) writes an audit log row on every poke and,
            # authorizing "~", returns nothing instead of a 403 for a DAG the user cannot read.
            task_instances = {}
            for task_id in self._task_ids:

                def page_request(offset: int, task_id: str = task_id) -> dict[str, Any]:
                    return {
                        "data": {
                            "task_id": task_id,
                            **self._build_exact_date_filter(date),
                            "offset": offset,
                            "limit": TASK_INSTANCES_PAGE_LIMIT,
                        }
                    }

                task_instances_of_task = self._read_task_instances(
                    "GET", self._build_remote_dag_endpoint("dagRuns/~/taskInstances"), page_request
                )
                if task_instances_of_task is None:
                    return None
                task_instances.update(task_instances_of_task)
        if task_instances is None:
            return None
        states_by_task: dict[str, list[str | None]] = {}
        for (task_id, _), state in task_instances.items():
            states_by_task.setdefault(task_id, []).append(state)
        return states_by_task

    def _read_task_instances(
        self, method: str, endpoint: str, page_request: Callable[[int], dict[str, Any]]
    ) -> dict[_TaskInstanceKey, str | None] | None:
        """
        Read every page of a task instances list: the state of each task instance by task id and map index.

        A task inside a loop (Airflow 3.4+) keeps a row for every pass, and passes share a map index. As
        in core, only the latest pass of each task counts, so a superseded pass cannot hide the current one.

        Rows are counted by their id (by task id and map index on Airflow 2, whose rows have no id), which
        drops one seen on two pages. The Airflow 2 batch endpoint pages without an ORDER BY, so if the
        remote updates rows between two requests, a row can show up twice and another not at all. Then
        fewer rows are read than the list counts, and ``None`` is returned: a running map index could be
        the missing one, so the date must not count as done on this poke.
        """
        rows: dict[Any, tuple[str, int, int, str | None]] = {}
        offset = total_entries = 0
        while True:
            body = self._list_under_dag(method, endpoint, **page_request(offset))
            if body is None:
                return {}
            page = body["task_instances"]
            total_entries = body["total_entries"]
            for task_instance in page:
                task_id, map_index = task_instance["task_id"], task_instance.get("map_index", -1)
                loop_pass = (task_instance.get("loop_iteration") or {}).get("iteration", -1)
                row_id = task_instance.get("id") or (task_id, map_index)
                rows[row_id] = (task_id, map_index, loop_pass, task_instance["state"])
            offset += len(page)
            if not page or offset >= total_entries:
                break
        if len(rows) != total_entries:
            self.log.warning(
                "Read %s distinct task instances from %s, but the remote counts %s: the list changed while "
                "it was read. Checking again on the next poke.",
                len(rows),
                endpoint,
                total_entries,
            )
            return None
        latest_pass: dict[str, int] = {}
        for task_id, _, loop_pass, _ in rows.values():
            latest_pass[task_id] = max(loop_pass, latest_pass.get(task_id, loop_pass))
        return {
            (task_id, map_index): state
            for task_id, map_index, loop_pass, state in rows.values()
            if loop_pass == latest_pass[task_id]
        }

    @staticmethod
    def _count_dates_with_any_task_in_states(
        task_states_by_date: list[dict[str, list[str | None]] | None], states: list[str]
    ) -> int:
        """Count dates on which at least one task instance (any map index) is in these states."""
        return sum(
            any(state in states for task_states in states_by_task.values() for state in task_states)
            for states_by_task in task_states_by_date
            if states_by_task
        )

    def _count_dates_with_all_tasks_in_states(
        self, task_states_by_date: list[dict[str, list[str | None]] | None], states: list[str]
    ) -> int:
        """
        Count dates on which every external task is in these states.

        A task counts only if it has task instances on that date and all of them (every map index of a
        mapped task, except ``removed`` ones) are in the states, so extra map indexes of one task cannot
        stand in for another task.
        """

        def is_done(task_states: list[str | None]) -> bool:
            current = [s for s in task_states if s not in IGNORED_TASK_STATES or s in states]
            return bool(current) and all(state in states for state in current)

        return sum(
            states_by_task is not None
            and all(is_done(states_by_task.get(task_id, [])) for task_id in self._task_ids)
            for states_by_task in task_states_by_date
        )

    def _check_remote_dag_and_tasks_exist(self) -> None:
        """Fail right away if the remote DAG or one of the external tasks does not exist."""
        self._send(
            "GET",
            self._build_remote_dag_endpoint(),
            not_found_message=f"DAG {self.external_dag_id} does not exist in the remote Airflow",
        )
        for task_id in self._task_ids:
            self._send(
                "GET",
                self._build_remote_dag_endpoint(f"tasks/{quote(str(task_id), safe='')}"),
                not_found_message=(
                    f"Task {task_id} does not exist in DAG {self.external_dag_id} in the remote Airflow"
                ),
            )

    # --- sensor --------------------------------------------------------------------------------------

    def _validate_rendered_ids(self) -> None:
        """
        Fail on ids that are only known after templating: empty, blank or duplicated.

        ``__init__`` runs before templates such as ``{{ params.task_id }}`` are rendered; an empty id would
        otherwise be sent to the remote API.
        """
        if not str(self.external_dag_id or "").strip():
            raise AirflowFailException("external_dag_id is empty after rendering the templates.")
        task_ids = self._task_ids
        if self.external_task_ids is not None and not task_ids:
            raise AirflowFailException("external_task_ids is empty after rendering the templates.")
        if any(not str(task_id).strip() for task_id in task_ids):
            raise AirflowFailException(
                f"external_task_ids contains an empty task id after rendering the templates: {task_ids}"
            )
        if len(task_ids) != len(set(task_ids)):
            raise AirflowFailException(f"Duplicate task ids in external_task_ids: {task_ids}")

    def _describe_target(self) -> str:
        if self._task_ids:
            return f"Some of the external tasks {self._task_ids} in DAG {self.external_dag_id}"
        return f"The external DAG {self.external_dag_id}"

    def _handle_failed_states(self, count_failed: int) -> None:
        if count_failed:
            message = f"{self._describe_target()} failed in the remote Airflow."
            if self.soft_fail:
                raise AirflowSkipException(f"{message} Skipping due to soft_fail.")
            raise RemoteExternalTaskFailedError(message)

    def _handle_skipped_states(self, count_skipped: int) -> None:
        if count_skipped:
            raise AirflowSkipException(
                f"{self._describe_target()} reached a state in skipped_states in the remote Airflow. Skipping."
            )

    def poke(self, context: Context) -> bool:
        self._validate_rendered_ids()
        dates = self._get_remote_dates(context)
        self.external_dates_filter = ",".join(date.isoformat() for date in dates)
        target = f"tasks {self._task_ids}" if self._task_ids else "DAG run"
        self.log.info(
            "Poking remote Airflow (connection %s, API %s) for %s of DAG %s on %s",
            self.http_conn_id,
            self.api_version,
            target,
            self.external_dag_id,
            ", ".join(date.isoformat() for date in dates),
        )

        extra = HttpHook.get_connection(self.http_conn_id).extra_dejson
        self._request_timeout = _request_timeout(extra.get("timeout", DEFAULT_REQUEST_TIMEOUT_SECONDS))

        if self.api_version == "v2":
            # A fresh token on every poke: a sensor can wait longer than a token lives.
            self._access_token = self._fetch_access_token()

        if self.check_existence and not self._has_checked_existence:
            self._check_remote_dag_and_tasks_exist()
            self._has_checked_existence = True

        if self._task_ids:
            # The states of all external tasks per date, mapped ones included.
            task_states_by_date = [self._get_remote_task_states(date) for date in dates]
            if self.failed_states:
                self._handle_failed_states(
                    self._count_dates_with_any_task_in_states(task_states_by_date, self.failed_states)
                )
            if self.skipped_states:
                self._handle_skipped_states(
                    self._count_dates_with_any_task_in_states(task_states_by_date, self.skipped_states)
                )
            completed_dates = self._count_dates_with_all_tasks_in_states(
                task_states_by_date, self.allowed_states
            )
        else:
            if self.failed_states:
                self._handle_failed_states(self._count_remote_dag_runs_in_states(dates, self.failed_states))
            if self.skipped_states:
                self._handle_skipped_states(self._count_remote_dag_runs_in_states(dates, self.skipped_states))
            completed_dates = self._count_remote_dag_runs_in_states(dates, self.allowed_states)
        self.log.info(
            "Remote %s in states %s: %s of %s dates", target, self.allowed_states, completed_dates, len(dates)
        )
        return completed_dates == len(dates)
