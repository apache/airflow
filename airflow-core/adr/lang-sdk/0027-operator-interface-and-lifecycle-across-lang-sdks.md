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


# ADR-0027: Operator Interface and Lifecycle Across Lang SDKs

## Status

Proposed.

## Context

Python's task runner drives every operator the same way. It renders `template_fields`
([task_runner.py#L2357](https://github.com/apache/airflow/blob/b181181061355ac2e4dbd63211ee9ef4090cc013/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2357)), then calls `pre_execute`, `execute` and `post_execute`
([task_runner.py#L3317-L3327](https://github.com/apache/airflow/blob/b181181061355ac2e4dbd63211ee9ef4090cc013/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3317-L3327)). It pushes the `return_value` XCom unless the result is `None`
([task_runner.py#L3452-L3466](https://github.com/apache/airflow/blob/b181181061355ac2e4dbd63211ee9ef4090cc013/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3452-L3466)), and calls `on_kill` when the task gets SIGTERM
([task_runner.py#L2499](https://github.com/apache/airflow/blob/b181181061355ac2e4dbd63211ee9ef4090cc013/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2499)). A stub task skips the operator hooks and only runs its handler
([task_runner.py#L3288-L3289](https://github.com/apache/airflow/blob/b181181061355ac2e4dbd63211ee9ef4090cc013/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3288-L3289)).

On main, a Lang SDK runs task functions and the handlers behind `@task.stub` tasks, plus a few built-ins such as `triggerDagRun`. Each
has only `execute`, and there is no interface for a provider operator.

## Decision

1. **Each SDK has one operator interface, the equivalent of Python's `BaseOperator`.** `execute` is required.
   `preExecute`, `postExecute` and `onKill` are optional. Its methods get the task context the way the SDK's
   task functions do: `getContext()` in TypeScript, an argument in Go and Java. One operator instance serves one
   task run, so `execute` and `onKill` can share state.
2. **Scheduling arguments are not part of the interface.** `retries`, `queue`, `pool` and the rest are set where
   the task is added to a Dag, as they are today. For a Python Dag, they are arguments of the Python stub or binding.
3. **Every task runs through the same steps, in Python's order.**

   ```
   resolve       find the operator: TaskOperator for a normal task, or a provider operator (ADR-0026)
   construct     decode the argument bindings (ADR-0007)
   render        render template fields in Python through the supervisor
   preExecute?   (args)
   execute       (args) -> result, under execution_timeout
   postExecute?  (args)
   report        push return_value unless null, then SucceedTask, RetryTask or TaskState

   onKill?       on SIGTERM or timeout, after the SDK's cancel signal fires
   ```

   An error in `preExecute`, `execute` or `postExecute` fails the task, or retries it, and pushes no XCom.
   `postExecute` gets no result, because Python's runner calls an overridden `post_execute` without one
   ([task_runner.py#L3420-L3421](https://github.com/apache/airflow/blob/b181181061355ac2e4dbd63211ee9ef4090cc013/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3420-L3421)).
4. **A normal task runs as a `TaskOperator`.** A task function, the handler behind a `@task.stub` task and a Java `Task` keep their
   authoring shape. `TaskOperator` gives them `execute`, which returns the task's result, and `onKill` where the
   SDK already has one (Java's `StoppableTask`). They get no template fields, `preExecute` or `postExecute`, as
   Python's stub path does.
5. **Operator arguments are typed per SDK.** An argument marked as a template field is rendered before
   `preExecute`. An argument can also take another task's result. How a provider names its operator and its
   arguments is in ADR-0026.
6. **Later ADRs add to the interface:** sensors (ADR-0028), deferral (ADR-0029) and resumable jobs (ADR-0030).

| | Interface | Template fields | Normal task |
|---|---|---|---|
| TypeScript | abstract class `BaseOperator<TArgs, TResult>` | `templateFields` of the operator's meta | `TaskOperator` |
| Go | `airflow.Operator[A, R]` plus optional interfaces | fields of type `airflow.Templated[T]` | `execution.TaskOperator` |
| Java | `Operator<R>` with default methods | `@Param(templated = true)` | `TaskOperator` |

## Consequences

- Cancellation, retries and the `return_value` XCom behave the same for every kind of task.
- Python operator authors find the same hooks in the same order.
- A Java task method's return value is pushed by the runner, not by generated `client.setXCom` code.
