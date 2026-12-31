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


# 16. Dag result authoring interface

Date: 2026-12-14

## Status

Proposed.

## Context

A Dag result is the set of task return values a Dag run reports. What it means, and how the flag
reaches a running task, are in
[`airflow-core/adr/lang-sdk/0024`](../../airflow-core/adr/lang-sdk/0024-dag-result-across-lang-sdks.md).
This ADR records the Go spelling.

## Decision

1. **`ReturnsDagResult: true` in `airflow.TaskSpec` marks a result task.** It is the generated
   field for `returns_dag_result`, removed from the excluded keys in `internal/genspec`.
2. **The runtime sets `dag_result` on the task's XCom pushes** when `ti_context.returns_dag_result`
   is true. The client's `SetXCom` does not take the flag.
3. **Only a task from `Task`, `Setup` or `Teardown` that runs a Go function takes the flag.** `If`,
   `Switch` and the `Until` of a loop panic when their `airflow.TaskSpec` sets `ReturnsDagResult`, on
   a `DagRef` and on a `TaskGroupRef`, and so does any task that decides, a kind added later
   included. So does a task from `airflow.TriggerDagRun`, which returns no value, and a task that sets
   `DoXComPush` to `false`, which pushes none. The Dag processor refuses that last one too; the panic
   tells the author before the Dag is deployed.
4. **`Loop` panics for a group that holds a result task**, as Python's `@result` refuses a task in a
   loop. The tasks of a Go loop's body are added before `Loop` makes the group a loop, so `Loop` is
   where the check runs.

## Signature

```go
// airflow/spec.gen.go, generated
type TaskSpec struct {
    // ...existing fields

    // ReturnsDagResult corresponds to the JSON schema field "returns_dag_result".
    ReturnsDagResult bool
}

// airflow/dag.go, unchanged
func (d *DagRef) Task(fn any, opts ...TaskOption) *TaskRef
```

## Example

```go
func extract(_ airflow.Context) ([]int, error) { return []int{3, 5, 8}, nil }

func total(_ airflow.Context, rows []int) (int, error) {
    sum := 0
    for _, r := range rows {
        sum += r
    }
    return sum, nil
}

func newSalesDag() *airflow.DagRef {
    dag := airflow.Dag("go_sales", airflow.DagSpec{Schedule: "@daily"})
    rows := dag.Task(extract)
    dag.Task(total, airflow.TaskSpec{ReturnsDagResult: true}, airflow.Inputs(rows))
    return dag
}
```

`/wait` then returns `{"state": "success", "results": {"total": 16}}`.

## Consequences

A Python Dag that marks a `@task.stub` with `@result` needs no Go change beyond the runtime.
