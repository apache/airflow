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

from dataclasses import replace

import pytest

from airflow.providers.common.ai.utils.structured_memory import MemoryRecord, SqliteStructuredMemory


@pytest.fixture
def record():
    return MemoryRecord("r1", "episodic", "orders input missing", "run-1", 100, 200)


def test_persistent_isolated_retry_safe_memory(tmp_path, record):
    path = tmp_path / "memory.db"
    store = SqliteStructuredMemory(path, "sales")
    store.remember(record)
    store.remember(record)
    assert SqliteStructuredMemory(path, "sales").recall("orders", now=110) == [record]
    assert SqliteStructuredMemory(path, "finance").recall("orders", now=110) == []
    with pytest.raises(ValueError, match="different content"):
        store.remember(replace(record, text="changed"))


def test_kind_expiration_and_prune(tmp_path, record):
    path = tmp_path / "memory.db"
    store = SqliteStructuredMemory(path, "sales")
    store.remember(record)
    other = SqliteStructuredMemory(path, "finance")
    other.remember(record)
    assert store.recall("orders", now=110, kind="semantic") == []
    assert store.recall("orders", now=200) == []
    assert store.prune(now=200) == 1
    assert store.prune(now=200) == 0
    assert other.recall("orders", now=110) == [record]


def test_ranking(tmp_path, record):
    store = SqliteStructuredMemory(tmp_path / "memory.db", "sales")
    store.remember(record)
    second = replace(record, record_id="r2", text="orders", created_at=150)
    store.remember(second)
    assert store.recall("orders missing", now=160, limit=1) == [record]
    assert store.recall("orders", now=160) == [second, record]


@pytest.mark.parametrize("kwargs", [{"record_id": ""}, {"kind": "other"}, {"expires_at": 100}])
def test_invalid_records(tmp_path, record, kwargs):
    store = SqliteStructuredMemory(tmp_path / "memory.db", "sales")
    with pytest.raises(ValueError):
        store.remember(replace(record, **kwargs))


@pytest.mark.parametrize("query,limit", [("", 1), ("orders", 0), ("orders", 101)])
def test_invalid_query(tmp_path, query, limit):
    store = SqliteStructuredMemory(tmp_path / "memory.db", "sales")
    with pytest.raises(ValueError):
        store.recall(query, now=100, limit=limit)
