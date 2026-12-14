<!--
 Licensed to the Apache Software Foundation (ASF) under one
 or more contributor license agreements.  See the NOTICE file
 distributed with this work for additional information
 regarding copyright ownership.  The ASF licenses this file
 to you under the Apache License, Version 2.0 (the
 "License"); you may not use this file except in compliance
 with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

 Unless required by applicable law or agreed to in writing,
 software distributed under the License is distributed on an
 "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 KIND, either express or implied.  See the License for the
 specific language governing permissions and limitations
 under the License.
 -->


# ADR-0023: Setup and Teardown Across Lang SDKs

## Status

Proposed.

## Context

Core reads four task fields for setup and teardown: `is_setup`, `is_teardown`, `on_failure_fail_dagrun` and the
teardown's `all_done_setup_success` trigger rule. The scheduler, the Dag run state and clearing work from those
fields and the task graph. The task runner reads none of them.

A Python Dag with stub TaskHandler already has setup and teardown, because the flags are on the Python stub task.
A Dag definition has neither: all three SDKs leave the three fields out of their task spec.

## Decision

1. **Only Dag definitions change.** The scheduler, the supervisor protocol and the SDK runtimes stay as they are,
   and a setup or teardown task runs like any other task.
2. **The role is declared with the task**, with `setup` and `teardown` beside `task`, as Python's `@setup` and
   `@teardown` do. A setup writes `is_setup`. A teardown writes `is_teardown` and the `all_done_setup_success`
   trigger rule. SDKs add no `as_setup()` or `as_teardown()` on a task reference.
3. **`on_failure_fail_dagrun` is an ordinary task option**, as it is on Python's `BaseOperator`. Setting it on a
   task that is not a teardown fails when the Dag is defined, as Python's setter does. A trigger rule set on a
   teardown fails the same way, because Python documents the teardown rule as not configurable.
4. **A teardown's setups are the setup tasks upstream of it.** Python's `as_teardown(setups=...)` only draws that
   edge, so a data or order-only edge from the setup is the pairing, and SDKs add no API for it.
5. **SDKs have no scope form.** Python's `with setup >> teardown:` only draws edges from the setup to the work and
   from the work to the teardown, which an author draws directly.
6. **Task groups hold setups and teardowns, and are never one.** Python has no group-level setup or teardown. An
   edge into a group goes to its roots, setups included. An edge out of a group leaves from its last tasks that
   are not teardowns (`TaskGroup.get_leaves`), so a group's teardown runs beside what follows the group. Every
   SDK task group gets `setup` and `teardown`, and its leaf lookup skips teardowns.
7. **The Dag processor checks what Python checks**, beside the loop checks of
   [ADR-0017](0017-task-loops-across-lang-sdks.md): `on_failure_fail_dagrun` only on a teardown, and
   `all_success` on every task downstream of a setup that is not a teardown. It also rejects a setup or teardown
   task inside a loop body, which Python has no rule for.

## Consequences

- `on_failure_fail_dagrun` leaves each SDK's excluded field list and becomes a generated task option.
  `is_setup` and `is_teardown` stay excluded, and the serializer writes them from the verb.
- `lang_sdk_processor.py` gains a setup and teardown check next to `normalize_loops`.
- Mapped setup and teardown tasks are out of scope.
