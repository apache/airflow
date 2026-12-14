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

Core ADR-0026 defines the operator interface and its lifecycle. This ADR records the TypeScript spelling. The
`ts-sdk/src/sdk/operator.ts` `Operator` stays the internal interface of built-in operators such as `triggerDagRun`.

## Decision

1. `BaseOperator<TArgs, TResult>` is exported from `@apache-airflow/ts-sdk/provider`. The definition given to
   `defineProviderOperator` extends it, so an operator is a plain object.
2. `execute` gets the rendered arguments and a `ProviderOperatorContext`. `getContext()` and `getClient()` work
   inside every method, as in a task function.
3. `ctx.signal` aborts first, then `onKill` runs. `onKill` is for cleanup that the signal cannot reach, such as
   cancelling a remote job. It must finish before Airflow sends SIGKILL.
4. Scheduling arguments are the `TaskSpec` given to `dag.task(taskId, operator, options)`.

## Signature

```ts
export interface BaseOperator<TArgs, TResult> {
  readonly execute: (args: TArgs, ctx: ProviderOperatorContext) => TResult | Promise<TResult>;
  readonly preExecute?: (args: TArgs, ctx: ProviderOperatorContext) => void | Promise<void>;
  readonly postExecute?: (
    args: TArgs,
    ctx: ProviderOperatorContext,
    result: TResult,
  ) => void | Promise<void>;
  /** Runs after `ctx.signal` aborts, when the task is killed or times out. */
  readonly onKill?: (ctx: ProviderOperatorContext) => void | Promise<void>;
}

export interface ProviderOperatorDefinition<TArgs extends object = object, TResult = unknown>
  extends Partial<BaseOperator<ResolvedArgs<TArgs>, TResult>> {
  readonly module: string;
  readonly className: string;
  readonly implementationModule?: string;
  readonly params: Readonly<Record<string, ProviderParamDefinition>>;
  readonly templateFields: readonly string[];
  // templateExt, templateFieldsRenderers, uiColor, uiFgcolor, operatorName, isSensor, canSkipDownstream
}

export function defineProviderOperator<TArgs extends object, TResult = unknown>(
  definition: ProviderOperatorDefinition<TArgs, TResult>,
): ProviderOperatorBinding<TArgs, TResult>;
```

A definition without `execute` binds an operator that another runtime implements (ADR-0025).

## Tasks as operators

```ts
// coordinator/runtime.ts, internal
export function operatorOfTask<TArgs, TReturn>(fn: TaskFunction<TArgs, TReturn>): BaseOperator<TArgs, TReturn> {
  return { execute: (args) => fn(args) };
}
```

| Task | Becomes |
|---|---|
| `dag.task(taskId, fn, options)` | `operatorOfTask(fn)` |
| `new TaskHandler(dagId, taskId, fn)` | `operatorOfTask(getTaskHandlerFunction(handler))` |
| `defineProviderOperator({...})` | the definition itself |

`runHandler` in `coordinator/runtime.ts` becomes the one runner of the ADR-0026 steps, and `handleTask` picks the
operator. `runProviderImplementation` on the provider branch calls the same runner.

## Reference implementations

```ts
import { spawn } from "node:child_process";

import { Dag, getClient } from "@apache-airflow/ts-sdk";
import { defineProviderOperator, type Templated } from "@apache-airflow/ts-sdk/provider";

const module = "airflow.providers.ts.example.operators";

export interface BashOperatorArgs {
  readonly bashCommand: Templated<string>;
  readonly env?: Readonly<Record<string, string>>;
}

export const BashOperator = defineProviderOperator<BashOperatorArgs, string>({
  module,
  className: "BashOperator",
  params: { bashCommand: { name: "bash_command", required: true }, env: { name: "env" } },
  templateFields: ["bash_command", "env"],
  execute: ({ bashCommand, env }, ctx) =>
    new Promise((resolve, reject) => {
      const child = spawn("bash", ["-c", bashCommand], { env: { ...env }, signal: ctx.signal });
      let out = "";
      child.stdout.on("data", (chunk: Buffer) => (out += chunk.toString()));
      child.on("error", reject);
      child.on("close", (code) =>
        code === 0 ? resolve(out.trim().split("\n").at(-1) ?? "") : reject(new Error(`exit ${code}`)),
      );
    }),
});

export interface SubmitJobOperatorArgs {
  readonly connId?: string;
  readonly job: Templated<string>;
}

// One task runs per process, so state that onKill reads belongs to that task.
let baseUrl = "";
let jobId: string | undefined;

export const SubmitJobOperator = defineProviderOperator<SubmitJobOperatorArgs, string>({
  module,
  className: "SubmitJobOperator",
  params: { connId: { name: "conn_id" }, job: { name: "job", required: true } },
  templateFields: ["job"],
  async preExecute({ connId = "job_default" }) {
    const conn = await getClient().getConnectionOrThrow(connId);
    baseUrl = `https://${conn.host}:${conn.port}`;
  },
  async execute({ job }, ctx) {
    const res = await fetch(`${baseUrl}/jobs?wait=true`, {
      method: "POST",
      body: JSON.stringify({ job }),
      signal: ctx.signal,
    });
    const body = (await res.json()) as { id: string; state: string };
    jobId = body.id;
    return body.state;
  },
  async onKill() {
    if (jobId) await fetch(`${baseUrl}/jobs/${jobId}`, { method: "DELETE" });
  },
});

const dag = new Dag("reference_operators", { queue: "typescript" });
const hello = dag.task("hello", BashOperator({ bashCommand: "echo {{ run_id }}" }), { retries: 2 });
dag.task("submit", SubmitJobOperator({ job: hello() }));
```

## Consequences

- Existing provider operators keep working, since they only set `execute`.
