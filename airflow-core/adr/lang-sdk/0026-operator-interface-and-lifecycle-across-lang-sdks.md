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

# ADR-0026: Operator Interface and Lifecycle Across Lang SDKs

## Status

Proposed.

## Context

Python's task runner drives every operator the same way. It renders `template_fields`
(`task_runner.py:2380`), then calls `pre_execute`, `execute` and `post_execute` (`task_runner.py:3340-3350`). It
pushes the `return_value` XCom (`task_runner.py:2574`) and calls `on_kill` when the task is stopped
(`task_runner.py:2522`). A stub task skips the operator hooks and only runs its handler (`task_runner.py:3311`).

A Lang SDK runs task functions and stub TaskHandlers today, and provider operators on the draft provider branch.
Each runs through its own path, and only `execute` exists.

## Decision

1. **Each SDK has one operator interface, the equivalent of Python's `BaseOperator`.** `execute` is required.
   `preExecute`, `postExecute` and `onKill` are optional. The operator also declares its template fields. Its
   methods get the task context the way the SDK's task functions do: `getContext()` in TypeScript, an argument in
   Go and Java.
2. **Scheduling arguments are not part of the interface.** `retries`, `queue`, `pool` and the rest are set where
   the task is added to a Dag, and are serialized with the task, as they are today. For a Python Dag, they are
   arguments of the Python stub or wrapper.
3. **Every task runs through the same steps, in Python's order.**

   ```
   resolve       find the operator: task function, TaskHandler or provider operator (ADR-0025)
   construct     decode the argument bindings (ADR-0007)
   render        render template fields in Python through the supervisor
   preExecute?   (args)
   execute       (args) -> result, under execution_timeout
   postExecute?  (args)
   report        push return_value, then SucceedTask, RetryTask or TaskState

   onKill?       on SIGTERM or timeout, after the SDK's cancel signal fires
   ```

   An error in `preExecute`, `execute` or `postExecute` fails the task, or retries it, and pushes no XCom.
   `postExecute` gets no result, as Python's runner calls an overridden `post_execute` without one
   (`task_runner.py:3444`).
4. **A task function and a stub TaskHandler are adapted to the interface.** The adapter gives them `execute`, and
   `onKill` where the SDK already has one (Java's `StoppableTask`). They keep their authoring shape and get no
   template fields, `preExecute` or `postExecute`, as Python's stub path does.
5. **Later ADRs add optional methods:** `poke` for sensors (ADR-0027), deferral (ADR-0028) and resumable jobs
   (ADR-0029). Discovery and packaging are in ADR-0025.

| | Interface | Template fields | Task adapter |
|---|---|---|---|
| TypeScript | `BaseOperator<TArgs, TResult>`, the fields of `defineProviderOperator` | `templateFields: [...]` | `operatorOfTask(fn)` |
| Go | `airflow.Operator[A, R]` plus optional interfaces | fields of type `airflow.Templated[T]` | `funcOperator` |
| Java | `Operator<R>` with default methods | `@Param(templated = true)` | `TaskOperator(Task)` |

## Consequences

- Cancellation, retries and the `return_value` XCom behave the same for every kind of task.
- Python operator authors find the same hooks in the same order.
- The operator interface builds on the draft provider API (`defineProviderOperator`, `provider.Define`,
  `Operator<R>`), which ADR-0025 owns.
