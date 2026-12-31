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


# ADR-0024: Dag Result Across Lang SDKs

## Status

Accepted

## Context

Since Airflow 3.3.0 a Dag can name the tasks whose return values are its result. Python marks them
with `@result`, `dag.add_result(ref)` or by returning a task reference from a `@dag` function. Each
sets `returns_dag_result` on the serialized task. The task runner then pushes the task's XComs with
`dag_result=True`, and `GET /api/v2/dags/{dag_id}/dagRuns/{dag_run_id}/wait` without `result`
returns the flagged `return_value` XComs keyed by task id. A task inside a task loop cannot be a
result (ADR-0017).

The Lang SDKs keep `returns_dag_result` off their task options because their runtimes never set
`dag_result` on `SetXCom`. A Python Dag that puts `@result` on a `@task.stub` already serializes the
flag, but the Lang SDK task pushes its value unflagged, so the run reports no result. The supervisor
schema's `DagResult` message is the reply to `GetDag` and is unrelated.

## Decision

1. **The server tells the task.** `TIRunContext` gains `returns_dag_result: bool = False`, filled
   from the serialized task inside the `ti.is_stub` gate that already fills `arg_bindings`, in a new
   Execution API version. Dag definitions and Python Dags with stub TaskHandlers both run stub tasks,
   so one path serves both. The SDK does not read its own Dag definition at run time.
2. **The SDK runtime passes it on.** When `ti_context.returns_dag_result` is true, every `SetXCom`
   the task sends carries `dag_result: true`, as Python does. Only `return_value` is read back.
3. **Authoring marks the task where it is declared, as `@result` does.**

   | SDK | Spelling |
   |---|---|
   | TypeScript | `returnsDagResult: true` in the task options |
   | Go | `ReturnsDagResult: true` in `airflow.TaskSpec` |
   | Java, annotations | `@Airflow.Result` on the `@Airflow.Task`, `@Airflow.Setup` or `@Airflow.Teardown` method |
   | Java, interface | `dag.task(...).result()`, interface style only |

   TypeScript and Go take `returns_dag_result` off their excluded task keys. Java keeps it off
   `@Airflow.Task` and `config()`, so each style has one spelling. Python's `add_result` and `@dag`
   return spellings are not copied.
4. **A Dag may have several result tasks, as in Python.** `/wait` returns one entry per task id,
   and a list for a mapped task.
5. **The Dag processor validates result tasks.** Its `normalize_loops` already rejects a result task
   inside a loop. It also rejects a result task with `do_xcom_push` off (TypeScript `doXcomPush`, Go
   `DoXComPush`, Java `config("do_xcom_push", false)`). A Python Dag that does this now gets a
   `RemovedInAirflow4Warning`, which Airflow 4 turns into an error. A Lang SDK Dag is rejected now
   because it has no older Dags to keep working. The Dag processor also rejects a condition or a
   switch, for the reasons in decision 6. A TypeScript `approval()` can skip tasks too, but stays a
   valid result because it returns the response whenever it succeeds without skipping a task. The
   response is a reviewer's, or the `defaults` on a timeout.
6. **Each SDK refuses some result tasks when the Dag is declared.** A condition, a switch, a loop's
   gate, a task in a loop's body and a TriggerDagRun task cannot be a result task, so the author
   learns of it before the Dag processor reads the Dag. Python's `add_result` also refuses a task in
   a loop. It accepts a branch operator, but the SDKs refuse a condition or a switch: that keeps the
   interface small, and allowing one later breaks no Dag, where refusing one later would. A
   TriggerDagRun task returns no value. The Dag processor refuses a condition or a switch too
   (decision 5), which covers an SDK that misses the rule.

```
Dag definition / Python Dag --> serialized task: returns_dag_result
run endpoint (is_stub gate) --> TIRunContext.returns_dag_result
SDK runtime                 --> SetXCom(return_value, dag_result=true)
/dagRuns/{run_id}/wait      --> {"state": "success", "results": {"total": 16}}
```

## Consequences

- Python tasks are unchanged, because the field is filled only for stub tasks.
- A Python Dag with stub TaskHandlers gets its result from the runtime change alone.
- The SDK reading the flag from its own bundle was rejected, because a stub TaskHandler has no Dag
  on the SDK side.
- The XCom route looking the flag up on every write was rejected, because it loads the Dag once per
  push.
