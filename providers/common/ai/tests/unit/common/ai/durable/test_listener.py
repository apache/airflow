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
"""The listener that deletes a task's journal; ``test_task_journal.py`` runs it with real task attempts."""

from __future__ import annotations

from typing import TYPE_CHECKING
from unittest import mock

import pytest

from airflow.providers.common.ai.durable.journal import DurableJournal
from airflow.providers.common.ai.durable.listener import _DurableJournalListener
from airflow.providers.common.compat.sdk import get_listener_manager, hookimpl
from airflow.utils.state import TaskInstanceState

from unit.common.ai.durable.task_journal import open_task_journal

if TYPE_CHECKING:
    from unit.common.ai.durable.memory_storage import MemoryStorage

pytestmark = pytest.mark.usefixtures("listener_manager")


@pytest.mark.parametrize("hook", ["on_task_instance_success", "on_task_instance_skipped"])
def test_the_listener_deletes_the_journal_of_a_task_that_ran(task_storage: MemoryStorage, hook):
    journal, ti = open_task_journal()
    journal.start_run()
    assert task_storage.entries

    getattr(_DurableJournalListener(), hook)(previous_state=TaskInstanceState.RUNNING, task_instance=ti)

    assert task_storage.entries == {}


@pytest.mark.usefixtures("task_storage")
def test_a_failed_delete_does_not_raise():
    journal, ti = open_task_journal()

    with mock.patch.object(DurableJournal, "cleanup", autospec=True, side_effect=OSError("gone")) as cleanup:
        _DurableJournalListener().on_task_instance_success(
            previous_state=TaskInstanceState.RUNNING, task_instance=ti
        )

    cleanup.assert_called_once_with(journal)


@pytest.mark.parametrize("hook", ["on_task_instance_success", "on_task_instance_skipped"])
def test_the_journal_goes_before_another_listener_can_raise(task_storage: MemoryStorage, hook):
    class FailingListener:
        # Also first: of two such listeners the one registered later runs first.
        @hookimpl(tryfirst=True)
        def on_task_instance_success(self, previous_state, task_instance):
            raise RuntimeError("listener failed")

        @hookimpl(tryfirst=True)
        def on_task_instance_skipped(self, previous_state, task_instance):
            raise RuntimeError("listener failed")

    manager = get_listener_manager()
    manager.add_listener(FailingListener())
    journal, ti = open_task_journal()
    journal.start_run()
    assert task_storage.entries

    with pytest.raises(RuntimeError, match="listener failed"):
        getattr(manager.hook, hook)(previous_state=TaskInstanceState.RUNNING, task_instance=ti)

    assert task_storage.entries == {}
