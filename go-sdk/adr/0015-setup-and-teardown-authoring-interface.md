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

What setup and teardown tasks are, and what every SDK writes for them, is in
[`airflow-core/adr/lang-sdk/0023`](../../airflow-core/adr/lang-sdk/0023-setup-and-teardown-across-lang-sdks.md).
This ADR records the Go spelling.

## Decision

1. **`dag.Setup` and `dag.Teardown` take the same arguments as `dag.Task`** and return a `*TaskRef`.
   `*TaskGroupRef` has both too.
2. **`TeardownSpec{OnFailureFailDagrun: true}` is a `TaskOption` that only `Teardown` accepts.**
   `Teardown` panics on a `TaskSpec` that sets `TriggerRule`, and `Task` and `Setup` panic on a
   `TeardownSpec`, as `Task` already panics on a bad option.
3. **Pairing uses the edges that already exist.** A teardown that takes a setup's result through
   `Inputs`, or sits `After` it, is paired with it.

## Example

```go
created := dag.Setup(createCluster)
queried := dag.Task(runQuery, airflow.Inputs(created))
dag.Teardown(deleteCluster, airflow.Inputs(created), airflow.TeardownSpec{OnFailureFailDagrun: true}).
    After(queried)
```

```go
func createCluster(actx airflow.Context) (string, error) { return startCluster() }
func runQuery(actx airflow.Context, clusterID string) error { return query(clusterID) }
func deleteCluster(actx airflow.Context, clusterID string) error { return stopCluster(clusterID) }
```

This is Python's `create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)`.
`deleteCluster` takes the cluster id from `createCluster`, which pairs them, and `After(queried)`
puts the query between them.

## Signature

```go
func (d *DagRef) Setup(fn any, opts ...TaskOption) *TaskRef
func (d *DagRef) Teardown(fn any, opts ...TaskOption) *TaskRef
func (g *TaskGroupRef) Setup(fn any, opts ...TaskOption) *TaskRef
func (g *TaskGroupRef) Teardown(fn any, opts ...TaskOption) *TaskRef

// TeardownSpec configures a teardown task. Only Teardown accepts it.
type TeardownSpec struct {
    // OnFailureFailDagrun fails the Dag run when this teardown fails.
    OnFailureFailDagrun bool
}
```

## Consequences

- `is_setup`, `is_teardown` and `on_failure_fail_dagrun` stay excluded from the generated
  `TaskSpec`, with the reason in `genspec/authoring.go` updated, and the serializer writes them from
  the verb.
- The group root and leaf lookup in `task_group.go` skips teardowns when it finds a group's leaves.
