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


# 15. Setup and teardown authoring interface

Date: 2026-12-14

## Status

Proposed.

## Context

[`airflow-core/adr/lang-sdk/0023`](../../airflow-core/adr/lang-sdk/0023-setup-and-teardown-across-lang-sdks.md)
defines setup and teardown for every SDK. This ADR records the Go spelling.

## Decision

1. **`Setup` and `Teardown` take what `Task` takes** and return a `*TaskRef`, on `*DagRef` and on
   `*TaskGroupRef`.
2. **`TaskSpec` gains the generated `OnFailureFailDagrun`.** `Task`, `Setup`, `If` and `Switch` panic when it is
   `true`, and `Teardown` panics on a `TaskSpec` that sets `TriggerRule`, as `Task` already panics on a bad option.
   Go has no way to drop one field from a struct type, so making this a compile error would need a separate
   `TeardownSpec`. Then one shared `TaskSpec` could no longer be passed to every task, teardowns included.
3. **Pairing uses the edges that already exist.** A teardown that takes a setup's result through `Inputs`, or runs
   `After` it, is paired with it.

## Example

```go
func createCluster(actx airflow.Context) (string, error)         { return startCluster() }
func runQuery(actx airflow.Context, clusterID string) error      { return query(clusterID) }
func deleteCluster(actx airflow.Context, clusterID string) error { return stopCluster(clusterID) }
func report(actx airflow.Context) error                          { return nil }

func newDag() *airflow.DagRef {
    dag := airflow.Dag("go_cluster_job")

    created := dag.Setup(createCluster)
    queried := dag.Task(runQuery, airflow.Inputs(created))
    dag.Teardown(deleteCluster, airflow.Inputs(created), airflow.TaskSpec{OnFailureFailDagrun: true}).
        After(queried)

    job := dag.TaskGroup("job")
    jobCreated := job.Setup(createCluster)
    jobQueried := job.Task(runQuery, airflow.Inputs(jobCreated))
    job.Teardown(deleteCluster, airflow.Inputs(jobCreated)).After(jobQueried)
    job.Before(dag.Task(report))
    return dag
}
```

The first block is Python's `create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)`. In
the group, `job.Before` starts from `runQuery`, so the group's `deleteCluster` runs beside `report`.

## Signature

```go
func (d *DagRef) Setup(fn any, opts ...TaskOption) *TaskRef
func (d *DagRef) Teardown(fn any, opts ...TaskOption) *TaskRef
func (g *TaskGroupRef) Setup(fn any, opts ...TaskOption) *TaskRef
func (g *TaskGroupRef) Teardown(fn any, opts ...TaskOption) *TaskRef

type TaskSpec struct {
    // Existing fields are unchanged.

    // OnFailureFailDagrun fails the Dag run when this teardown fails. Only a teardown may set it.
    OnFailureFailDagrun bool
}
```

## Consequences

- `on_failure_fail_dagrun` leaves the exclusion list in `genspec/authoring.go`. `is_setup` and `is_teardown` stay,
  and the serializer writes them from the method.
- The group leaf lookup in `task_group.go` skips teardowns.
