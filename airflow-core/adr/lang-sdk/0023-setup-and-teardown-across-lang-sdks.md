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

A setup task creates a resource, and its teardown task removes it even when the work in between
fails. Core reads four task fields to do this: `is_setup`, `is_teardown`, `on_failure_fail_dagrun`
and the teardown's `all_done_setup_success` trigger rule. The trigger rule check, the Dag run state
and clearing all work from those fields and the task graph. The task runner reads none of them.

A Python Dag with stub TaskHandler already has setup and teardown, because the flags are on the
Python stub task. A Dag definition has neither. All three SDKs leave the flags out of their task
spec on purpose (`EXCLUDED_TASK_FIELDS` in TypeScript, `excludedTaskKeys` in Java, the `genspec`
exclusion list in Go) until they model them.

## Decision

1. **Only Dag definitions change.** The scheduler, the supervisor protocol and the SDK runtimes stay
   as they are, and a setup or teardown task runs like any other task.
2. **SDKs write Python's serialized fields.** A setup task sets `is_setup`. A teardown task sets
   `is_teardown`, the `all_done_setup_success` trigger rule and, when the author asks,
   `on_failure_fail_dagrun`. An author can't give a teardown another trigger rule.
3. **The role is declared with the task**, as Python's `@setup` and `@teardown` do. SDKs add no
   `as_setup()` or `as_teardown()` on a task reference.
4. **A teardown's setups are the setup tasks upstream of it.** Python's `as_teardown(setups=...)`
   only draws that edge, so a data or order-only edge from the setup to the teardown is the pairing,
   and SDKs add no API for it.
5. **SDKs have no scope form.** Python's `with setup >> teardown:` only draws edges from the setup to
   the work and from the work to the teardown, which an author draws directly.
6. **An edge out of a task group leaves from its last work tasks, not its teardowns**, as Python's
   `TaskGroup.get_leaves` does. SDKs already find a group's roots and leaves themselves, so they
   apply this rule there.
7. **The Dag processor checks what Python checks**, beside the loop checks of
   [ADR-0017](0017-task-loops-across-lang-sdks.md): `on_failure_fail_dagrun` only on a teardown, and
   `all_success` on every task downstream of a setup that is not a teardown. An SDK may check first
   for earlier feedback.

## Consequences

- Each SDK adds `setup` and `teardown` beside `task` (see the per-SDK ADRs). The three flags stay
  out of the generic task spec, and the serializer writes them from the verb.
- `lang_sdk_processor.py` gains a setup and teardown check next to `normalize_loops`.
- Mapped setup and teardown tasks, and ones inside a loop body, are out of scope.
