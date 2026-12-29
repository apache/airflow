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

[`airflow-core/adr/lang-sdk/0023`](../../airflow-core/adr/lang-sdk/0023-setup-and-teardown-across-lang-sdks.md)
defines setup and teardown for every SDK. This ADR records the TypeScript spelling.

## Decision

1. **`setup` and `teardown` take the same arguments as `task`** and return the same `TaskRef`, on `Dag` and on
   `TaskGroupRef`. `teardown` takes `TeardownOptions` in place of `TaskOptions`. An operator such as
   `triggerDagRun(spec)` can be a setup or a teardown, as Python's `as_setup` and `as_teardown` allow.
2. **`TeardownOptions` is `TaskOptions` without `triggerRule`, plus `onFailureFailDagrun`.** Either option in the
   wrong place is a type error. For untyped callers, `task` and `setup` throw on `onFailureFailDagrun: true`, as
   Python's `on_failure_fail_dagrun` setter does, and accept and ignore `false` and `undefined`. `teardown`
   throws on a `triggerRule`, as Python's `@teardown` decorator does; Python's `as_teardown` overrides it
   without a word, which a typed caller never reaches. A value whose declared type is `TaskOptions` still
   type-checks as `TeardownOptions`, because an object type allows properties it does not name; a
   `triggerRule` in it throws when the Dag is defined.
3. **Pairing uses the edges that already exist.** A teardown that reads a setup's result, or runs `after` it, is
   paired with it.

## Example

```ts
const dag = new Dag("ts_cluster_job", { schedule: "@daily" });

const clusterId = dag.setup("create_cluster", async (): Promise<string> => startCluster());
const queried = dag.task("run_query", async ({ clusterId }: { clusterId: string }) => query(clusterId), {
  clusterId,
});
dag
  .teardown("delete_cluster", async ({ clusterId }: { clusterId: string }) => stopCluster(clusterId), { clusterId }, {
    onFailureFailDagrun: true,
  })
  .after(queried);
```

This is Python's `create_cluster >> run_query >> delete_cluster.as_teardown(setups=create_cluster)`.

In a task group, `job.before(...)` starts from `run_query`, so `delete_cluster` runs beside `report`:

```ts
const job = dag.taskGroup("job");
const jobCluster = job.setup("create_cluster", async (): Promise<string> => startCluster());
const jobQuery = job.task("run_query", async ({ clusterId }: { clusterId: string }) => query(clusterId), {
  clusterId: jobCluster,
});
job
  .teardown("delete_cluster", async ({ clusterId }: { clusterId: string }) => stopCluster(clusterId), {
    clusterId: jobCluster,
  })
  .after(jobQuery);
job.before(dag.task("report", async () => {}));
```

## Signature

`dag.task` places the task and returns its `TaskRef`, so `setup` and `teardown` do the same, and take what
follows the handler as `task` does: its inputs, then its options.

```ts
// Written by hand; TaskOptions does not gain onFailureFailDagrun.
type TeardownOptions = Omit<TaskOptions, "triggerRule"> & {
  /** Fail the Dag run when this teardown fails. */
  readonly onFailureFailDagrun?: boolean;
};
// TaskArgs with TeardownOptions in place of TaskOptions.
type TeardownArgs<TArgs extends object | void> = [TArgs] extends [void]
  ? [inputs?: undefined, options?: TeardownOptions]
  : [inputs: TaskInputs<TArgs>, options?: TeardownOptions];

// On Dag and TaskGroupRef, beside task(), each with the two operator overloads that task() has first.
setup<TArgs extends object | void = void, TReturn = unknown>(
  taskId: string,
  handler: (args: TArgs) => TReturn | Promise<TReturn>,
  ...args: TaskArgs<NoInfer<TArgs>>
): TaskRef<TReturn>;
setup<TArgs extends object | void = void, TReturn = unknown>(
  handler: (args: TArgs) => TReturn | Promise<TReturn>,
  ...args: TaskArgs<NoInfer<TArgs>>
): TaskRef<TReturn>;
teardown<TArgs extends object | void = void, TReturn = unknown>(
  taskId: string,
  handler: (args: TArgs) => TReturn | Promise<TReturn>,
  ...args: TeardownArgs<NoInfer<TArgs>>
): TaskRef<TReturn>;
teardown<TArgs extends object | void = void, TReturn = unknown>(
  handler: (args: TArgs) => TReturn | Promise<TReturn>,
  ...args: TeardownArgs<NoInfer<TArgs>>
): TaskRef<TReturn>;
```

## Consequences

- `on_failure_fail_dagrun`, `is_setup` and `is_teardown` stay in `EXCLUDED_TASK_FIELDS`, with the reason
  updated. The serializer writes them from the verb and `TeardownOptions`.
- `dag-graph.ts` skips teardowns when it finds a group's leaves. An edge out of a group whose last tasks are all
  teardowns that follow only setups, with no task upstream of the group, or of a group that holds it, either,
  throws whatever it leads to. Python leaves from the last tasks of the whole Dag there, which fails with a cycle
  error or draws edges from unrelated tasks.
- Serializing a Dag throws when a task after a setup has a trigger rule other than `all_success` and is not a
  teardown, as Python's `DAG.validate_setup_teardown` does, with the rule spelled `"all_success"`.
  `finalizeDag` throws, before that, when a loop body holds a setup or a teardown. The Dag processor does not
  make the checks ADR-0023 section 7 gives it, and this change leaves core as it is.
