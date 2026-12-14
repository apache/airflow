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

[`airflow-core/adr/lang-sdk/0018`](../../airflow-core/adr/lang-sdk/0018-task-execution-context-across-lang-sdks.md)
has a Dag definition serialize its params and has the server resolve them for each task. TypeScript
Dag serialization writes `params: []` today, so a Dag definition has no trigger form or validation.

## Decision

1. `DagSpec.params` and `TaskSpec.params` take a record of `param(default, { description, ...schema })`.
   The schema keys are JSON Schema keys, as in Python's `Param`. A plain JSON value becomes a param
   with no schema.
2. A task reads the resolved values from `getContext().ti.params`, typed with a generic the same way
   `conf` is. This also works in a stub TaskHandler, whose params come from the Python Dag.
3. Only the server validates params.

## Example

```ts
import { Dag, getContext, param } from "@apache-airflow/ts-sdk";

const dag = new Dag("report", {
  params: {
    region: param("us", { enum: ["us", "eu"] }),
    days: param(7, { type: "integer", minimum: 1, description: "Days to report" }),
    dryRun: false,
  },
});

const report = dag.task("report", async () => {
  const { region, days } = getContext<{ params: { region: string; days: number } }>().ti.params;
});
```

## Consequences

The serializer writes params in Python's `[name, { __class, default, description, schema, source }]`
shape, so the trigger form and `conf` validation work without server changes.
