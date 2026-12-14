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

# ADR-0012: Operator Interface, TypeScript

## Status

Proposed.

## Context

The operator interface and its lifecycle are in
[`airflow-core/adr/lang-sdk/0026`](../../airflow-core/adr/lang-sdk/0026-operator-interface-and-lifecycle-across-lang-sdks.md). This ADR records the TypeScript spelling.

## Decision

1. **An operator is the object given to `defineProviderOperator`.** `execute(args, ctx)` is required.
   `preExecute(args, ctx)`, `postExecute(args, ctx, result)` and `onKill(ctx)` are optional fields, and each may
   return a promise.
2. **`ctx.signal` aborts first, then `onKill` runs.** `onKill` is for cleanup that the signal cannot reach, such
   as cancelling a remote job.
3. **A task handler is wrapped as `{ execute }`.** Its authoring shape stays as
   [ADR-0002](0002-native-dag-interface.md) defines it.

```ts
export const RunJobOperator = defineProviderOperator<RunJobArgs, string>({
  module: "airflow.providers.example.operators.job",
  className: "RunJobOperator",
  params: { name: { name: "name", required: true } },
  templateFields: ["name"],
  execute: async (args, ctx) => submitAndWait(args.name, ctx.signal),
  onKill: async () => cancelJob(),
});
```

## Consequences

- Existing provider operators keep working, since they have only `execute`.
- `onKill` must finish before Airflow sends SIGKILL.
