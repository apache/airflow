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
import logging
import math
import os
from collections.abc import Callable
from datetime import datetime
from functools import cache
from http import HTTPStatus
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote, urlencode, urljoin
from uuid import UUID

from aiohttp import (
    ClientConnectionError,
    ClientConnectorError,
    ClientResponseError,
    ClientSSLError,
    ClientTimeout,
    ConnectionTimeoutError,
    ServerFingerprintMismatch,
    request,
)
from retryhttp import retry, wait_retry_after
from tenacity import before_sleep_log, retry_if_exception, wait_random_exponential

from airflow.api_fastapi.auth.tokens import JWTGenerator
from airflow.providers.common.compat.sdk import conf
from airflow.providers.edge3.models.edge_worker import (
    EdgeWorkerDuplicateException,
    EdgeWorkerVersionException,
)
from airflow.providers.edge3.worker_api.datamodels import (
    EdgeJobFetched,
    PushLogsBody,
    WorkerQueuesBody,
    WorkerRegistrationReturn,
    WorkerSetStateReturn,
    WorkerStateBody,
)
from airflow.utils.state import TaskInstanceState

if TYPE_CHECKING:
    from airflow.providers.common.compat.sdk import TaskInstanceKey
    from airflow.providers.edge3.models.edge_worker import EdgeWorkerState

logger = logging.getLogger(__name__)


# Hidden config options for Edge Worker how retries on HTTP requests should be handled
# Note: Given defaults make attempts after 1, 3, 7, 15, 31seconds, 1:03, 2:07, 3:37 and fails after 5:07min
# So far there is no other config facility in Task SDK we use ENV for the moment
# TODO: Consider these env variables jointly in task sdk together with task_sdk/src/airflow/sdk/api/client.py
API_RETRIES = int(
    os.getenv("AIRFLOW__EDGE__API_RETRIES", os.getenv("AIRFLOW__WORKERS__API_RETRIES", str(10)))
)
API_RETRY_WAIT_MIN = float(
    os.getenv(
        "AIRFLOW__EDGE__API_RETRY_WAIT_MIN", os.getenv("AIRFLOW__WORKERS__API_RETRY_WAIT_MIN", str(1.0))
    )
)
API_RETRY_WAIT_MAX = float(
    os.getenv(
        "AIRFLOW__EDGE__API_RETRY_WAIT_MAX", os.getenv("AIRFLOW__WORKERS__API_RETRY_WAIT_MAX", str(90.0))
    )
)


_default_wait = wait_random_exponential(min=API_RETRY_WAIT_MIN, max=API_RETRY_WAIT_MAX)


def is_recoverable_error(error: BaseException) -> bool:
    """Determine whether an Edge API operation can recover after a communication outage."""
    if isinstance(error, (ClientSSLError, ServerFingerprintMismatch)):
        return False
    if isinstance(error, ClientResponseError):
        return error.status == HTTPStatus.TOO_MANY_REQUESTS or 500 <= error.status < 600
    return isinstance(error, (ClientConnectionError, TimeoutError))


def _is_unprocessed_request_error(error: BaseException) -> bool:
    """Determine whether an error shows that the Edge API did not act on the request."""
    if isinstance(error, ClientResponseError):
        return error.status == HTTPStatus.TOO_MANY_REQUESTS
    return isinstance(error, (ClientConnectorError, ConnectionTimeoutError)) and is_recoverable_error(error)


@cache
def get_client_timeout(*, limit_response_time: bool) -> ClientTimeout:
    """
    Build the HTTP timeout from ``[edge] api_request_timeout``.

    Without ``limit_response_time`` the configured value limits only the connection setup, and the request as
    a whole gets the default limit of aiohttp.
    """
    seconds = conf.getfloat("edge", "api_request_timeout", fallback=5.0)
    if not math.isfinite(seconds) or seconds <= 0:
        raise ValueError("[edge] api_request_timeout must be greater than zero")
    if limit_response_time:
        return ClientTimeout(total=seconds)
    return ClientTimeout(total=300, sock_connect=seconds)


@cache
def jwt_generator() -> JWTGenerator:
    return JWTGenerator(
        secret_key=conf.get("api_auth", "jwt_secret"),
        valid_for=conf.getint("api_auth", "jwt_leeway", fallback=30),
        audience="api",
    )


def _retry_requests(is_retryable: Callable[[BaseException], bool]) -> Callable:
    return retry(
        reraise=True,
        max_attempt_number=API_RETRIES,
        retry=retry_if_exception(is_retryable),
        server_error_codes=tuple(range(500, 600)),
        wait_server_errors=_default_wait,
        wait_network_errors=_default_wait,
        wait_timeouts=_default_wait,
        wait_rate_limited=wait_retry_after(fallback=_default_wait),  # No infinite timeout on HTTP 429
        before_sleep=before_sleep_log(logger, logging.WARNING),
        network_errors=ClientConnectionError,
        timeouts=TimeoutError,
    )


async def _send_request(
    method: str,
    rest_path: str,
    data: str | None = None,
    params: dict[str, str] | None = None,
    *,
    limit_response_time: bool = False,
) -> Any:
    authorization = jwt_generator().generate({"method": rest_path})
    api_url = conf.get("edge", "api_url")
    content_type = {"Content-Type": "application/json"} if data else {}
    headers = {
        **content_type,
        "Accept": "application/json",
        "Authorization": authorization,
    }
    api_endpoint = urljoin(api_url, rest_path)
    if params:
        api_endpoint = f"{api_endpoint}?{urlencode(params)}"
    async with request(
        method,
        url=api_endpoint,
        data=data,
        headers=headers,
        timeout=get_client_timeout(limit_response_time=limit_response_time),
    ) as response:
        response.raise_for_status()
        if response.status == HTTPStatus.NO_CONTENT:
            return None
        return await response.json()


_make_generic_request = _retry_requests(is_recoverable_error)(_send_request)
# For requests that change something on each call, such as claiming a job.
_make_unrepeatable_request = _retry_requests(_is_unprocessed_request_error)(_send_request)


async def worker_register(
    hostname: str,
    state: EdgeWorkerState,
    queues: list[str] | None,
    sysinfo: dict,
    team_name: str | None = None,
) -> WorkerRegistrationReturn:
    """Register worker with the Edge API."""
    try:
        # The response time is not limited: a retry after a slow success is refused as a duplicate worker.
        result = await _make_generic_request(
            "POST",
            f"worker/{quote(hostname)}",
            WorkerStateBody(
                state=state, jobs_active=0, queues=queues, sysinfo=sysinfo, team_name=team_name
            ).model_dump_json(exclude_unset=True),
        )
    except ClientResponseError as e:
        if e.status == HTTPStatus.BAD_REQUEST:
            raise EdgeWorkerVersionException(str(e))
        if e.status == HTTPStatus.CONFLICT:
            raise EdgeWorkerDuplicateException(
                f"A worker with the name '{hostname}' is already active. "
                "Please ensure worker names are unique, or stop the existing worker before starting a new one."
            )
        raise e
    return WorkerRegistrationReturn(**result)


async def worker_set_state(
    hostname: str,
    state: EdgeWorkerState,
    jobs_active: int,
    queues: list[str] | None,
    sysinfo: dict[str, str | int | float | datetime],
    maintenance_comments: str | None = None,
    team_name: str | None = None,
) -> WorkerSetStateReturn:
    """Update the state of the worker in the central site and thereby implicitly heartbeat."""
    try:
        result = await _make_generic_request(
            "PATCH",
            f"worker/{quote(hostname)}",
            WorkerStateBody(
                state=state,
                jobs_active=jobs_active,
                queues=queues,
                sysinfo=sysinfo,
                maintenance_comments=maintenance_comments,
                team_name=team_name,
            ).model_dump_json(exclude_unset=True),
            limit_response_time=True,
        )
    except ClientResponseError as e:
        if e.status == HTTPStatus.BAD_REQUEST:
            raise EdgeWorkerVersionException(str(e))
        raise e
    return WorkerSetStateReturn(**result)


async def jobs_fetch(
    hostname: str,
    queues: list[str] | None,
    free_concurrency: int,
    team_name: str | None = None,
    *,
    supports_task_instance_uuid: bool = False,
) -> EdgeJobFetched | None:
    """Fetch a job to execute on the edge worker."""
    result = await _make_unrepeatable_request(
        "POST",
        f"jobs/fetch/{quote(hostname)}",
        WorkerQueuesBody(
            queues=queues,
            free_concurrency=free_concurrency,
            team_name=team_name,
            supports_task_instance_uuid=supports_task_instance_uuid,
        ).model_dump_json(exclude_unset=True),
    )
    if result:
        return EdgeJobFetched(**result)
    return None


async def jobs_set_state(
    key: TaskInstanceKey, state: TaskInstanceState, *, task_instance_id: UUID | None = None
) -> None:
    """Set the state of a job."""
    await _make_generic_request(
        "PATCH",
        f"jobs/state/{key.dag_id}/{key.task_id}/{key.run_id}/{key.try_number}/{key.map_index}/{state}",
        json.dumps({"task_instance_id": str(task_instance_id)}) if task_instance_id else None,
        limit_response_time=True,
    )


async def jobs_hand_back(
    worker_name: str, key: TaskInstanceKey, *, task_instance_id: UUID | None = None
) -> None:
    """Return a claimed job that was not started to the queue."""
    body = {"worker_name": worker_name}
    if task_instance_id:
        body["task_instance_id"] = str(task_instance_id)
    await _make_generic_request(
        "PATCH",
        f"jobs/state/{key.dag_id}/{key.task_id}/{key.run_id}/{key.try_number}/{key.map_index}/{TaskInstanceState.QUEUED}",
        json.dumps(body),
        limit_response_time=True,
    )


async def logs_logfile_path(task: TaskInstanceKey, *, task_instance_id: UUID | None = None) -> Path:
    """Elaborate the path and filename to expect from task execution."""
    result = await _make_generic_request(
        "GET",
        f"logs/logfile_path/{task.dag_id}/{task.task_id}/{task.run_id}/{task.try_number}/{task.map_index}",
        params={"task_instance_id": str(task_instance_id)} if task_instance_id else None,
        limit_response_time=True,
    )
    base_log_folder = conf.get("logging", "base_log_folder", fallback="NOT AVAILABLE")
    return Path(base_log_folder, result)


async def logs_push(
    task: TaskInstanceKey,
    log_chunk_time: datetime,
    log_chunk_data: str,
    *,
    task_instance_id: UUID | None = None,
) -> None:
    """Push an incremental log chunk from Edge Worker to central site."""
    await _make_generic_request(
        "POST",
        f"logs/push/{task.dag_id}/{task.task_id}/{task.run_id}/{task.try_number}/{task.map_index}",
        PushLogsBody(
            log_chunk_time=log_chunk_time, log_chunk_data=log_chunk_data, task_instance_id=task_instance_id
        ).model_dump_json(exclude_unset=True),
    )
