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


# ADR-0010: Dag Result TypeScript Authoring Interface

## Status

Proposed.

## Context

A Dag result is the set of task return values a Dag run reports. What it means, and how the flag
reaches a running task, are in
[`airflow-core/adr/lang-sdk/0024`](../../airflow-core/adr/lang-sdk/0024-dag-result-across-lang-sdks.md).
This ADR records the TypeScript spelling.

## Decision

1. **`returnsDagResult: true` in the task options marks a result task.** It is the generated field
   for `returns_dag_result`, removed from `EXCLUDED_TASK_FIELDS`. TypeScript decorators only apply to
   classes and class members, and a task is a plain function, so this option is the closest
   spelling to `@result`.
2. **The runtime sets `dag_result` on the task's XCom pushes** when `ti_context.returns_dag_result`
   is true. `client.setXCom()` does not take the flag.
3. **Only a task, a setup or a teardown takes the option.** `if` and `switch`, on a Dag and on a
   task group, take `DeciderOptions`: the task options without `returnsDagResult`, and a loop's
   `LoopOptions` leave it out for the gate. Declaring a condition, a switch or a gate with it from
   plain JavaScript throws.

## Signature

```ts
// src/generated/dag-schema-fields.ts, generated
export interface GeneratedTaskFields {
  // ...existing fields
  readonly returnsDagResult?: boolean;
}

// src/sdk/dag.ts, unchanged
export type TaskOptions = TaskSpec;

export type TaskArgs<TArgs extends object | void> = [TArgs] extends [void]
  ? [inputs?: undefined, options?: TaskOptions]
  : [inputs: TaskInputs<TArgs>, options?: TaskOptions];

// src/sdk/dag.ts, new
export type DeciderOptions = Omit<TaskOptions, "returnsDagResult">;

export type DeciderArgs<TArgs extends object | void> = [TArgs] extends [void]
  ? [inputs?: undefined, options?: DeciderOptions]
  : [inputs: TaskInputs<TArgs>, options?: DeciderOptions];

export declare class Dag {
  task<TArgs extends object | void = void, TReturn = unknown>(
    taskId: string,
    handler: (args: TArgs) => TReturn | Promise<TReturn>,
    ...args: TaskArgs<NoInfer<TArgs>>
  ): TaskRef<TReturn>;
  // ...the operator overloads and the handler-name overload
  if<TArgs extends object | void = void>(
    taskId: string,
    handler: (args: TArgs) => boolean | Promise<boolean>,
    ...args: DeciderArgs<NoInfer<TArgs>>
  ): Condition;
  switch<TArgs extends object | void = void>(
    taskId: string,
    handler: (args: TArgs) => TaskRef | Promise<TaskRef>,
    ...args: DeciderArgs<NoInfer<TArgs>>
  ): Branch;
  // ...the handler-name overloads, and the same on TaskGroupRef
}
```

## Example

```ts
const dag = new Dag("ts_sales", { schedule: "@daily" });

const extracted = dag.task("extract", async (): Promise<number[]> => [3, 5, 8]);
dag.task(
  "total",
  async ({ rows }: { rows: number[] }) => rows.reduce((a, b) => a + b, 0),
  { rows: extracted },
  { returnsDagResult: true },
);
```

`/wait` then returns `{"state": "success", "results": {"total": 16}}`.

## Consequences

A Python Dag that marks a `@task.stub` with `@result` needs no TypeScript change beyond the
runtime.
