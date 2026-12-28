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

# ADR-0008: Dag Params TypeScript Authoring Interface

## Status

Proposed.

## Context

Under [`airflow-core/adr/lang-sdk/0018`](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md),
a Dag definition serializes its params, and the worker resolves them for each task. Without an
authoring interface, TypeScript Dag serialization writes `params: []`, so a Dag definition gets no
trigger form and no validation.

## Decision

1. A param is a `Param` object, `{ value, description, schema }`. It is a plain object, the same shape
   as `HITLParam`, and its name matches Python's `Param` class. `DagSpec.params` and
   `TaskSpec.params` take a record of them. A param has either a `value`, where `null` is a default
   like any other, or `required: true`, which means the run's conf must supply it. Airflow checks the
   conf against the Dag's params when it creates a run, and the worker fails a task before it starts
   when the conf leaves out a required param of that task. The type rejects a param with neither or both.
2. A task reads the resolved values from `getContext().ti.params`. `getParams<T>()` returns the same
   object typed as `T`, the way `getLoop()` returns the loop context. Both work in a stub
   TaskHandler too. The SDK does not implement this decision: the worker sends the resolved params to
   the runtime in the run context, as `airflow-core/adr/lang-sdk/0018` describes, but the SDK does not
   hand them to the task, so a task cannot read its params. The Signature and Example below show the
   interface decided here, not what the SDK provides.
3. A Dag with a schedule cannot have a param with no default, as in Python, so `new Dag` throws;
   only a Dag with no schedule can. The SDK does not check a default against its schema, since it
   has no JSON Schema validator: Airflow validates the Dag's params when it creates a run, so for
   such a default the scheduler logs "Failed creating DagRun" and creates no run, and a manual
   trigger that does not give a valid value is refused with a 400. For a task's param, the run is
   created, and unless its conf gives a valid value, the worker fails the task before it starts. A
   param name cannot be empty, which Python allows.

## Signature

The `TaskInstance.params` and `getParams` declarations are the decided interface; this change does
not provide them.

```ts
/** One Dag or task param, as Python's `Param` holds it. */
export type Param = {
  readonly description?: string;
  /** JSON Schema keys, such as `type`, `enum` and `minimum`. */
  readonly schema?: Readonly<Record<string, JsonValue>>;
} & (
  /** Default value; `null` is a default like any other. */
  | { readonly value: JsonValue; readonly required?: never }
  /** No default: the run's conf must supply it. */
  | { readonly required: true; readonly value?: never }
);

export interface DagSpec extends GeneratedDagFields {
  readonly params?: Readonly<Record<string, Param>>;
}
export interface TaskSpec extends GeneratedTaskFields {
  readonly params?: Readonly<Record<string, Param>>;
}
export interface TaskInstance {
  readonly params: Readonly<Record<string, JsonValue>>;
}
export declare function getParams<TParams extends object = Readonly<Record<string, JsonValue>>>(): TParams;
```

## Example

The task below reads its params with `getParams`, the interface decided above. This change does not
provide `getParams`, so the example does not run against the SDK as it is.

```ts
import { Dag, getParams } from "@apache-airflow/ts-sdk";

interface ReportParams {
  region: "us" | "eu";
  days: number;
}

const dag = new Dag("report", {
  params: {
    region: { value: "us", schema: { enum: ["us", "eu"] } },
    days: { value: 7, description: "Days to report", schema: { type: "integer", minimum: 1 } },
    owner: { required: true, schema: { type: "string" } },
  },
});

dag.task(
  "report",
  async ({ title }: { title: string }) => {
    const { region, days } = getParams<ReportParams>();
    console.log(`${title}: ${days} days for ${region}`);
  },
  { title: "Weekly report" },
  { params: { dryRun: { value: false } } },
);
```

## Consequences

The serializer writes params in Python's `[name, { __class, default, description, schema, source }]`
shape, so the trigger form and conf validation work with no server change.
