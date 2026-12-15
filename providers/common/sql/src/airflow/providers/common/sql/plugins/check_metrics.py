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
"""
Send the metrics of the SQL check operators once Airflow has decided the state of the task.

The check operators only fill ``check_results`` and mark them as ready. The listener sends them
after the task attempt has ended, when Airflow has already decided whether the task is retried
(from the retries left, the retry policy of the task...), so ``final_attempt`` is that decision.
"""

from __future__ import annotations

import logging
from typing import Any

from airflow.providers.common.compat.sdk import AirflowPlugin, hookimpl

log = logging.getLogger(__name__)


def _send_check_metrics(task_instance: Any, final_attempt: bool) -> None:
    # Only a check operator that ran its checks in this process has the flag set. The listener
    # is also called when the state of a task is changed by hand (on the API server) or for a
    # task that failed before its checks ran: there is nothing to send then.
    task: Any = getattr(task_instance, "task", None)
    if not getattr(task, "_check_metrics_pending", False):
        return
    task._check_metrics_pending = False
    try:
        task._emit_check_metrics(final_attempt=final_attempt)
    except Exception:
        log.warning("Failed to send the check metrics of %s", task_instance, exc_info=True)


class CheckMetricsListener:
    """Send the metrics of the SQL check operators after Airflow has decided the task state."""

    @hookimpl
    def on_task_instance_success(self, previous_state: Any, task_instance: Any) -> None:
        _send_check_metrics(task_instance, final_attempt=True)

    @hookimpl
    def on_task_instance_failed(self, previous_state: Any, task_instance: Any) -> None:
        # Airflow sets the state before it calls the listeners: up_for_retry when the task
        # will be retried, failed when it will not.
        state = getattr(task_instance.state, "value", task_instance.state)
        _send_check_metrics(task_instance, final_attempt=state != "up_for_retry")


class CommonSQLCheckMetricsPlugin(AirflowPlugin):
    """Register the listener that sends the metrics of the SQL check operators."""

    name = "common_sql_check_metrics"
    listeners = [CheckMetricsListener()]
