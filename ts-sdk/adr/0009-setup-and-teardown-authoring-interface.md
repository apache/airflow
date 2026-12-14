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


# ADR-0009: Setup and Teardown, TypeScript Authoring Interface

## Status

Proposed.

## Context

What setup and teardown tasks are, and what every SDK writes for them, is in
[`airflow-core/adr/lang-sdk/0023`](../../airflow-core/adr/lang-sdk/0023-setup-and-teardown-across-lang-sdks.md).
This ADR records the TypeScript spelling.

## Decision

1. **`dag.setup(...)` and `dag.teardown(...)` take the same arguments as `dag.task(...)`** and return
   the same factory. `TaskGroupRef` has both too.
2. **`dag.teardown` takes `TeardownOptions`**: `TaskOptions` without `triggerRule`, plus
   `onFailureFailDagrun`. A trigger rule on a teardown is a type error.
3. **Pairing uses the edges that already exist.** A teardown that reads a setup's result, or sits
   `after` it, is paired with it.

## Example

```ts
const dag = new Dag("ts_cluster_job", { schedule: "@daily" });

const createCluster = dag.setup("create_cluster", async (): Promise<string> => startCluster());
const runQuery = dag.task("run_query", async ({ clusterId }: { clusterId: string }) => query(clusterId));
const deleteCluster = dag.teardown(
  "delete_cluster",
  async ({ clusterId }: { clusterId: string }) => stopCluster(clusterId),
  { onFailureFailDagrun: true },
);

const clusterId = createCluster();
const queried = runQuery({ clusterId });
deleteCluster({ clusterId }).after(queried);
```

This is Python's `create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)`.
`delete_cluster` reads `clusterId`, which pairs it with `create_cluster`, and `after(queried)` puts
the query between them.

## Signature

```ts
interface TeardownOptions extends Omit<TaskOptions, "triggerRule"> {
  /** Fail the Dag run when this teardown fails. */
  readonly onFailureFailDagrun?: boolean;
}

// On Dag and TaskGroupRef, with the same overloads as task():
setup<TArgs extends object | void = void, TReturn = unknown>(
  taskId: string,
  handler: (args: TArgs) => TReturn | Promise<TReturn>,
  options?: TaskOptions,
): TaskFactory<TArgs, TReturn>;
teardown<TArgs extends object | void = void, TReturn = unknown>(
  taskId: string,
  handler: (args: TArgs) => TReturn | Promise<TReturn>,
  options?: TeardownOptions,
): TaskFactory<TArgs, TReturn>;
```

## Consequences

- `is_setup`, `is_teardown` and `on_failure_fail_dagrun` stay in `EXCLUDED_TASK_FIELDS`, with the
  reason updated, and the serializer writes them from the verb.
- `dag-graph.ts` skips teardowns when it finds a group's leaves.
