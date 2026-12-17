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
"""Run trusted tasks in threads and let Celery retry when all bundle hosts are busy."""

from __future__ import annotations

import logging
import random
import threading
from functools import partial
from time import monotonic, time
from typing import TYPE_CHECKING, Any

import jwt
from celery import current_task
from celery.exceptions import Ignore

from airflow.providers.common.compat.sdk import AirflowOptionalProviderFeatureException, Stats, conf

try:
    from airflow.sdk.coordinators.threaded import ThreadCoordinator, ThreadHostCapacityError
except ModuleNotFoundError as exc:
    if exc.name not in {"airflow.sdk", "airflow.sdk.coordinators", "airflow.sdk.coordinators.threaded"}:
        raise
    raise AirflowOptionalProviderFeatureException(
        "This worker needs a Task SDK with ThreadCoordinator"
    ) from exc

from airflow.sdk.api.client import BearerAuth

if TYPE_CHECKING:
    from airflow.sdk.api.client import Client
    from airflow.sdk.execution_time.coordinator import BaseCoordinator

log = logging.getLogger(__name__)
_capacity_lock = threading.Lock()
_capacity_retries = 0
_next_warning = 0.0


def _record_capacity(delay: float | None = None) -> None:
    """Count published retries across this worker until a first delivery succeeds."""
    global _capacity_retries, _next_warning
    with _capacity_lock:
        if delay is None:
            if not _capacity_retries:
                return
            _capacity_retries = 0
        else:
            _capacity_retries += 1
            now = monotonic()
            if now >= _next_warning:
                _next_warning = now + 60
                log.warning("All bundle hosts busy, requeued workload for %.2f seconds", delay)
        try:
            Stats.gauge(
                "thread_worker.host_capacity_retries",
                _capacity_retries,
                tags={"worker": current_task.request.hostname},
            )
        except Exception:
            # A metrics failure must not turn a published retry into a failed task.
            log.exception("Could not report bundle host capacity")


def _check_queue_time(client: Client, delay: float = 0) -> None:
    # The original token gives a scheduling deadline only. The Execution API authenticates the task.
    if not isinstance(client.auth, BearerAuth):
        raise Ignore("Missing workload token")
    try:
        claims = jwt.decode(client.auth.token, options={"verify_signature": False})
    except jwt.InvalidTokenError:
        raise Ignore("Invalid workload token") from None
    issued, expires = claims.get("iat"), claims.get("exp")
    if type(issued) is not int or type(expires) is not int:
        raise Ignore("Missing workload deadline")
    deadline = min(expires, issued + conf.getfloat("scheduler", "task_queued_timeout"))
    # Leave time for retiring an idle host, starting Python and claiming the task.
    if time() + delay + 30 >= deadline:
        raise Ignore("Insufficient queue time to start a bundle host")


class CeleryThreadCoordinator(ThreadCoordinator):
    """Return work for a new bundle version to its queue until a host becomes available."""

    def __init__(self, *, max_hosts: int = 24, idle_seconds: float = 60) -> None:
        super().__init__(max_hosts=max_hosts, idle_seconds=idle_seconds)

    def execute_task(self, *, client: Client, **kwargs: Any) -> BaseCoordinator.ExecutionResult:
        """Retry the original delivery before the Execution API starts an Airflow attempt."""
        if not current_task or current_task.request.called_directly:
            return super().execute_task(client=client, **kwargs)
        retries = current_task.request.retries
        before_start = None
        if retries:
            _check_queue_time(client)
            before_start = partial(_check_queue_time, client)
        try:
            result = super().execute_task(client=client, before_start=before_start, **kwargs)
        except ThreadHostCapacityError:
            delay = random.uniform(2, 5)
            _check_queue_time(client, delay)
            # Celery reuses the delivery's route, ID and arguments. Only authorize the next retry.
            retry = current_task.retry(
                countdown=delay, max_retries=retries + 1, argsrepr="(<workload>,)", throw=False
            )
            _record_capacity(delay)
            raise retry from None
        if not retries and result.exit_code == 0:
            _record_capacity()
        return result
