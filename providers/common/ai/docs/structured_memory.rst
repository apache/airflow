 .. Licensed to the Apache Software Foundation (ASF) under one
    or more contributor license agreements.  See the NOTICE file
    distributed with this work for additional information
    regarding copyright ownership.  The ASF licenses this file
    to you under the Apache License, Version 2.0 (the
    "License"); you may not use this file except in compliance
    with the License.  You may obtain a copy of the License at

 ..   http://www.apache.org/licenses/LICENSE-2.0

 .. Unless required by applicable law or agreed to in writing,
    software distributed under the License is distributed on an
    "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
    KIND, either express or implied.  See the License for the
    specific language governing permissions and limitations
    under the License.

Structured agent memory
=======================

The SQLite helper provides structured, persistent semantic, episodic and
procedural records with provenance, expiry, namespace scoping and stable
record IDs. Use it in ordinary Dag tasks to collect approved historical
context before an agent task and persist reviewed results after it.

.. code-block:: python

    from dataclasses import asdict
    from airflow.providers.common.ai.utils.structured_memory import (
        MemoryRecord, SqliteStructuredMemory,
    )

    store = SqliteStructuredMemory("/opt/airflow/memory/triage.db", "sales")
    store.remember(MemoryRecord(
        "run-2026-12-16", "episodic", "Orders input arrived late.",
        "daily_orders.extract", 1797379200,
    ))
    context = [asdict(row) for row in store.recall("orders input", now=1797465600)]

Use stable IDs derived from the original event, not task attempt numbers.
Retry writes with identical contents are safe; conflicting writes fail.
Recall ranks lexical overlap among up to 1000 recent, unexpired records.
It does not provide embeddings. Namespace scoping is not database-level
access control. Use separate authorized storage for separate trust domains.
SQLite is suitable for local single-machine deployment, not multi-host
distributed workers. Existing framework memory remains supported. This is
an initial structured-memory helper, not a new general plugin system.
