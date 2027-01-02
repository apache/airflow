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

from unittest import mock

import pytest

from airflow.providers.common.ai.durable import journal as journal_module

from unit.common.ai.durable.memory_storage import MemoryStorage


@pytest.fixture(autouse=True)
def _no_listener_left_registered(unregister_journal_listener):
    """Unregister the journal listener after each test: a journal a test opens may register it."""


@pytest.fixture(autouse=True)
def _no_journal_of_another_test(monkeypatch):
    monkeypatch.setattr(journal_module, "_task_journal", None)


@pytest.fixture
def memory_storage() -> MemoryStorage:
    return MemoryStorage()


@pytest.fixture
def task_storage(memory_storage):
    """Where the journal of a task goes, on every Airflow version."""
    with mock.patch.object(journal_module, "build_task_storage", autospec=True, return_value=memory_storage):
        yield memory_storage
