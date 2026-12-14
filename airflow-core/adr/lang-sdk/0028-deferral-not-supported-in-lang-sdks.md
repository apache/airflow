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

# ADR-0028: Deferral Is Not Supported in Lang SDKs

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

Lang SDKs do not support deferral for now.

- A Lang SDK has no trigger interface, and the triggerer runs no Lang SDK code.
- A Dag author's task cannot defer, even to an existing Python trigger.
- Built-in operators the SDK owns, such as `TriggerDagRun`, keep deferring to a fixed Python trigger.
  That trigger must ship in the standard provider, as `DagStateTrigger` does, so a built-in never needs
  another provider installed on the triggerer.
- A Python Dag with stub TaskHandlers is unaffected, and its Python operators still defer.
- A Lang SDK task that starts with a `next_method` it cannot resume fails with an error naming the
  method. It does not run `execute` again.

The likely future path is a public `defer` that names a Python trigger by classpath and kwargs and
resumes through the operator lifecycle of ADR-0026.
Resumable jobs (`ResumableJobMixin`) are covered by ADR-0029.

## Consequences

- A long wait in a Lang SDK task holds a worker slot. Authors can use sensors in reschedule mode
  (ADR-0027) or split the work across tasks instead.
- Adding a public `defer` later is additive. The protocol already carries `DeferTask`.
