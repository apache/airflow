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

The Python task runner runs an operator in a fixed order. It renders the template fields, calls `pre_execute`,
calls `execute` under the execution timeout, calls `post_execute`, then pushes the `return_value` XCom and reports
the state. `on_kill` runs when the task is terminated or times out. A stub task skips everything but its handler.

A Lang SDK runs only task handlers today: a function that takes its arguments and returns a value. Provider
operators implemented in a Lang SDK need template fields and the other hooks too. Without one interface, each SDK
and each kind of task would grow its own order.

## Decision

1. **An operator has one required method, `execute`.** It also declares its Python class path, its parameters and
   its template fields. `preExecute`, `postExecute` and `onKill` are optional. Scheduling arguments, such as
   `retries`, `pool` and `queue`, stay in the serialized task and are not part of this interface.
2. **Every operator runs in the Python order.**

   ```
   resolve       find the implementation                     (ADR-0025)
   construct     decode the argument bindings                (ADR-0007)
   render        render template fields in Python through the supervisor (RenderTemplateFields)
   preExecute?   (context, args)
   execute       (context, args) -> result, under execution_timeout
   postExecute?  (context, args, result)
   report        push return_value, then SucceedTask, RetryTask or TaskState

   onKill?       on SIGTERM or timeout, after the SDK's cancel signal fires
   ```

   An error in `preExecute`, `execute` or `postExecute` fails the task, or retries it, and pushes no XCom.
3. **A task handler is an operator without template fields.** It has `execute`, and may have `onKill`, as a Java
   `StoppableTask` does today. Its authoring shape does not change. Stub TaskHandlers, Dag definition tasks and
   provider operators share one runtime path.
4. **Later ADRs add optional methods to this interface:** `poke` for sensors (ADR-0027), deferral (ADR-0028) and
   resumable jobs (ADR-0029). Discovery and packaging are in ADR-0025.

## Consequences

- Cancellation, retries and the `return_value` XCom behave the same for every kind of task.
- Python operator authors find the same hooks in the same order.
- Each SDK spells the optional methods its own way. The per-SDK ADRs record that.
