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
([task_runner.py#L2375](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2375)), then calls `pre_execute`, `execute` and `post_execute`
([task_runner.py#L3335-L3345](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3335-L3345)). It pushes the `return_value` XCom unless `do_xcom_push` is false or the result is `None`
([task_runner.py#L3470-L3484](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3470-L3484)), and calls `on_kill` when the task gets SIGTERM
([task_runner.py#L2517](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L2517)). A stub task skips the operator hooks and only runs its handler
([task_runner.py#L3306-L3307](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3306-L3307)).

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
   render        render template fields in Python through the supervisor (decision 4)
   preExecute?   (args)
   execute       (args) -> result, under execution_timeout
   postExecute?  (args, result)
   report        push return_value (rules below), then SucceedTask, RetryTask or TaskState

   onKill?       on SIGTERM or timeout, after the SDK's cancel signal fires (decision 5)
   ```

   An error in `preExecute`, `execute` or `postExecute` fails the task, or retries it, and pushes no XCom.
   `report` pushes `return_value` unless `do_xcom_push` is false or the result is the SDK's "no value": `undefined` in
   TypeScript, nil in Go and null in Java. TypeScript still pushes `null`.
   The runtime learns `do_xcom_push` from the run context. `TIRunContext` gains a new field,
   `do_xcom_push: bool = True`, read from the deserialized task inside the `ti.is_stub` gate, in a new Execution API
   version, as ADR-0024 does for `returns_dag_result`. A mapped stub keeps it in `partial_kwargs`, which the
   deserialized task reads too. A handler behind `@task.stub(do_xcom_push=False)` then pushes
   nothing. Today the TypeScript runtime reads the flag only from its own Dag definition, and always pushes for a
   Python Dag ([runtime.ts#L511-L517](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/ts-sdk/src/coordinator/runtime.ts#L511-L517)).
   `postExecute` gets the result, as `BaseOperator.post_execute` documents. Python's runner calls an overridden
   `post_execute` without it ([task_runner.py#L3438-L3439](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3438-L3439)), which
   [#73471](https://github.com/apache/airflow/issues/73471) reports as a bug and
   [#73473](https://github.com/apache/airflow/pull/73473) proposes to fix.
4. **The supervisor renders template fields in the Python sidecar.** A runtime has no Jinja. After `construct` it sends
   its template fields to the supervisor as `RenderTemplateFields`. Only literals render. A field bound to another
   task's result is already decoded, and Python does not render a resolved `XComArg` either, so the runtime sends it
   as `resolved` and the Rendered Template tab shows it as is. The supervisor adds the task instance and the
   `TIRunContext` it already holds to the sidecar call.

   ```
   runtime                          supervisor                             Python sidecar
   construct: decode bindings
   RenderTemplateFields{
     literals: {name: value},
     resolved: {name: value} } ---> SidecarCall RenderTemplateFields{
                                      literals, ti, ti_context } --------> builds the template context
                                    (ti, ti_context: what the              from ti and ti_context (ds, ti,
                                     supervisor holds already)             dag_run, params, macros, var, conn),
                                                                           renders strings, walks lists/dicts
                                    <--- GetConnection, GetVariable, GetXCom,
                                         GetXComSequenceSlice
                                         (conn, var, ti.xcom_pull) while it renders
                                    ---> ConnectionResult, VariableResult, XComResult,
                                         XComSequenceSliceResult
                                    <--- RenderedFields{name: value} -------
                                    SetRenderedFields(literals+resolved,
                                      masked as Python does) -> Rendered Template tab
   <--- RenderedTemplateFields{name: value}
   preExecute ...
   ```

   The sidecar builds the template context from the task instance and the run context. A Lang SDK template can use
   `ds` and the other date keys, `ti`, `dag_run`, `params`, `macros`, `var` and `conn`. `dag`, `task`, `inlets` and
   `outlets` are not available, because the sidecar has no Dag or task object. The macros are the built-in ones.
   The sidecar has no `user_defined_macros` or `user_defined_filters`, no `template_searchpath` and no
   `render_template_as_native_obj`, so a template renders to a string.
   `ti.xcom_pull` works in a template. Today the sidecar asks the supervisor only for connections and variables
   ([process.py#L86](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/coordinators/_sidecar/process.py#L86)).
   `GetXCom` ([comms.py#L1099](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/comms.py#L1099)) and
   `GetXComSequenceSlice` ([comms.py#L1145](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/comms.py#L1145)) join them,
   and the supervisor answers them as it does for a task process. The usual `ti.xcom_pull(task_ids="extract")`
   sends the second one, because it reads every map index
   ([task_runner.py#L635](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L635)).
   `xcom_pull` also asks the Dag whether the task is mapped or in a loop
   ([task_runner.py#L536-L560](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L536-L560)).
   The sidecar's `ti` has no Dag, so `xcom_pull` treats the task as unmapped and outside a loop, as it already does
   for a task of another run, and the server decides from what is stored.

   A sidecar call has no time limit by default
   ([comms.py#L77](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/coordinators/_sidecar/comms.py#L77)),
   so the render call gets one: the task's `execution_timeout`, when the task sets it. A template that never finishes,
   or a slow secrets backend behind `{{ conn }}`, then ends the call and does not block the task. Running out of time
   is a render error, so it fails the try and retries apply. With none set, the call has no limit, as rendering has
   none in Python, where `execution_timeout` covers only `execute`
   ([task_runner.py#L3263-L3275](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/task_runner.py#L3263-L3275)).
   A stub stores `None` as 0, and the sidecar client takes only a positive timeout
   ([client.py#L76](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/coordinators/_sidecar/client.py#L76)), so a timeout of 0 gives
   the call no limit too. An operator that Python implements (ADR-0025) renders on the Python worker, as any Python
   task does.
   `SidecarCall` ([comms.py#L49](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/coordinators/_sidecar/comms.py#L49)) and `SetRenderedFields` ([comms.py#L1290](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/execution_time/comms.py#L1290)) exist on main.
   `RenderTemplateFields`, `RenderedFields` and `RenderedTemplateFields` are new.
5. **The runner waits for `onKill` before it reports the final state and exits.** On SIGTERM the SDK fires its cancel
   signal, then calls `onKill`. Java waits for `onKill` today. In TypeScript and Go the signal usually ends `execute`
   first, so without the wait the process could exit while a remote cancel is still running. `onKill` has to finish
   within the SDK's grace period and `killed_task_cleanup_time`, whichever is shorter. A runtime cannot read Airflow's
   config, so the coordinator passes `killed_task_cleanup_time`, in seconds, to the runtime process as
   `AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME`, as it does for `[operators] default_deferrable`
   ([_subprocess.py#L277-L298](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/task-sdk/src/airflow/sdk/coordinators/_subprocess.py#L277-L298)).
   The variable is new. TypeScript's limit today is `ABORT_GRACE_PERIOD_MS`, 30 s ([runtime.ts#L89](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/ts-sdk/src/coordinator/runtime.ts#L89)).
6. **A normal task runs as a `TaskOperator`.** A task function, the handler behind a `@task.stub` task and a Java `Task` keep their
   authoring shape. `TaskOperator` gives them `execute`, which returns the task's result, and `onKill` where the
   SDK already has one (Java's `StoppableTask`). They get no template fields, `preExecute` or `postExecute`, as
   Python's stub path does.
7. **Operator arguments are typed per SDK.** An argument marked as a template field is rendered before
   `preExecute` (decision 4). An argument can also take another task's result. How a provider names its operator and
   its arguments is in ADR-0026.
8. **Only sensors add to the interface for now.** ADR-0028 adds them. Lang SDK tasks cannot defer yet (ADR-0029), and
   resumable jobs (ADR-0030) are a helper that `execute` calls, so neither changes the lifecycle.

| | Interface | Template fields | Normal task |
|---|---|---|---|
| TypeScript | abstract class `BaseOperator<TArgs, TResult>` | `templateFields` of the operator's meta | `TaskOperator` |
| Go | `airflow.Operator[A, R]` plus optional interfaces | fields of type `airflow.Templated[T]` | `execution.TaskOperator` |
| Java | `Operator<R>` with default methods | `@Param(templated = true)` | `TaskOperator` |

## Consequences

- Cancellation, retries and the `return_value` XCom behave the same for every kind of task.
- Python operator authors find the same hooks in the same order.
- A Lang SDK operator's template fields show in the Rendered Template tab, with secrets masked as Python masks them.
- A Java task method's return value is pushed by the runner, not by generated `client.setXCom` code.
