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
"""

from __future__ import annotations

import sys
from typing import Any

from airflow.providers.common.ai.utils.task_logger import get_task_logger
from airflow.providers.common.compat.sdk import hookimpl

log = get_task_logger()

_JOURNAL_MODULE = "airflow.providers.common.ai.durable.journal"


class DurableJournalListener:
    """Delete the journal :func:`~airflow.providers.common.ai.durable.journal.current_journal` kept for a task."""

    # First, since an exception in another plugin's listener stops the listeners after it.
    @hookimpl(tryfirst=True)
    def on_task_instance_success(self, previous_state: Any, task_instance: Any) -> None:
        self._delete_journal(previous_state, task_instance)

    # A task that skips itself is not retried either.
    @hookimpl(tryfirst=True)
    def on_task_instance_skipped(self, previous_state: Any, task_instance: Any) -> None:
        self._delete_journal(previous_state, task_instance)

    @staticmethod
    def _delete_journal(previous_state: Any, task_instance: Any) -> None:
        # Only the process that ran the task knows its previous state: a person marking the task
        # calls the same hooks from the API server. Every task calls them, so the journal module
        # is not imported for one that never used it.
        if previous_state != "running" or (journal_module := sys.modules.get(_JOURNAL_MODULE)) is None:
            return
        try:
            journal_module.delete_ended_task_journal(task_instance)
        except Exception:
            # The task has already succeeded. Airflow 2 does not catch what a listener raises.
            log.warning("Durable: could not delete the task's journal", exc_info=True)


durable_journal_listener = DurableJournalListener()
