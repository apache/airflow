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

# ADR-0029: Lang SDK Tasks Cannot Defer Yet

## Status

Proposed.

## Context

A Python operator defers by raising `TaskDeferred` with a trigger, a `method_name` and kwargs. The
task runner sends `DeferTask` (`classpath`, `trigger_kwargs`, `next_method`, `next_kwargs`), the
triggerer runs the trigger in Python, and the next run calls `resume_execution` with `next_method`
from the run context.

The Lang SDKs already send `DeferTask` for one built-in: a deferrable `TriggerDagRun` defers to the
standard provider's `DagStateTrigger` and resumes with `execute_complete`
([ADR-0008](0008-control-flow-constructs.md)). Dag authors have no way to defer a task of their own.

## Decision

A task that runs in a Lang SDK runtime cannot defer yet. The future path below could add it.

Whether a task can defer depends on where it runs:

| Task | Runs on | Can defer |
|---|---|---|
| Task a Dag author writes in a Lang SDK | Lang SDK runtime | Not yet |
| Built-in operator, such as a deferrable `TriggerDagRun` | Lang SDK runtime | Yes, to a fixed Python trigger |
| Provider operator generated under [ADR-0009](0009-provider-operators-as-generated-dsl.md) | Python worker | Yes, as in Python |
| Python operator in a Python Dag that uses `@task.stub` | Python worker | Yes |

- A Lang SDK has no trigger interface, and the triggerer runs no Lang SDK code.
- A Dag author's task cannot defer, even to an existing Python trigger.
- A built-in operator's trigger must ship in the standard provider, as `DagStateTrigger` does, so a built-in never needs another provider installed on the triggerer.
- A resumed task accepts only `execute_complete` and `__fail__` as `next_method`. Any other value fails the task with an error naming the method, and `execute` does not run again.

The likely future path is a public `defer` that names a Python trigger by classpath and kwargs and
resumes through the operator lifecycle of ADR-0027.
Resumable jobs (`ResumableJobMixin`) are covered by ADR-0030.

## Consequences

- A long wait in a Lang SDK task holds a worker slot. Authors can use sensors in reschedule mode (ADR-0028), run poke-mode sensors in a dedicated pool on a high-concurrency worker, or split the work across tasks.
- Adding a public `defer` later is additive. The protocol already carries `DeferTask`.
- Every Lang SDK hardcodes the classpath of `DagStateTrigger`, the keys of its `serialize()` and the shape of the event it fires. A standard provider release that changes any of them, major or not, breaks `TriggerDagRun` in those SDKs until they release a matching change. Two ways to catch this:
  - A unit test that fails when that interface changes.
  - A "standard" provider on the Lang SDK runtime side: a small shim that works like the Python standard provider.

## Rejected alternatives

**Run the Lang SDK runtime on the triggerer.** Each SDK would need a trigger interface and a protocol for it, and the triggerer would need every SDK's runtime installed. Poke-mode sensors in a dedicated pool on a high-concurrency worker already handle polling at scale, with no change to the triggerer.
