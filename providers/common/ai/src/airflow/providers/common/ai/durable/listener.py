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
The listener that deletes a task's durable journal once the task has succeeded.

A plain ``@task`` cannot tell from inside whether it will succeed: it may still fail after the
agent has answered. The task runner knows, and tells listeners after it has reported the state.

:func:`~airflow.providers.common.ai.durable.journal.current_journal` registers the listener when it
opens a journal to keep; no plugin does. A run with ``keep_until_task_succeeds=False`` that
succeeds, with no person asked about it, has deleted its own steps before this runs.
"""

from __future__ import annotations

from typing import Any

from airflow.providers.common.ai.utils.task_logger import get_task_logger
from airflow.providers.common.compat.sdk import hookimpl

log = get_task_logger()


class _DurableJournalListener:
    """Delete the journal :func:`~airflow.providers.common.ai.durable.journal.current_journal` kept for a task."""

    # First, since an exception in another plugin's listener stops the listeners after it.
    @hookimpl(tryfirst=True)
    def on_task_instance_success(self, previous_state: Any, task_instance: Any) -> None:
        self._delete_journal(task_instance)

    # A task that skips itself is not retried either.
    @hookimpl(tryfirst=True)
    def on_task_instance_skipped(self, previous_state: Any, task_instance: Any) -> None:
        self._delete_journal(task_instance)

    @staticmethod
    def _delete_journal(task_instance: Any) -> None:
        # The journal module imports this one.
        from airflow.providers.common.ai.durable.journal import _delete_ended_task_journal

        try:
            _delete_ended_task_journal(task_instance)
        except Exception:
            # The task has already succeeded. Airflow 2 does not catch what a listener raises.
            log.warning("Durable: could not delete the task's journal", exc_info=True)


_durable_journal_listener = _DurableJournalListener()
