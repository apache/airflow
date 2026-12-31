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

Core ADR-0027 defines the operator interface and its lifecycle. This ADR records the TypeScript spelling. On main, a
task is a function, and `Operator` in `ts-sdk/src/sdk/operator.ts` is the internal shape of built-ins such as
`triggerDagRun`. That internal shape stays.

## Decision

1. `BaseOperator<TArgs, TResult>` is an abstract class exported from `@apache-airflow/ts-sdk`. The runtime creates
   one instance per task run, so `execute` and `onKill` share state through instance fields, as in Go and Java.
   A provider declares an operator class with `defineProviderOperator(meta, OperatorClass)` (TS ADR-0011).
2. Every method takes only the rendered arguments, the same shape as a task function, and reads the context with
   `getContext()` and the client with `getClient()`. Go and Java pass the context as an argument because their
   task functions do.
3. On SIGTERM `onKill` runs first, while `execute` is still running, and `getContext().signal` aborts when `onKill`
   returns. On a timeout the signal aborts first. `onKill` is for cleanup that the signal cannot reach, such as
   cancelling a remote job. The runner waits for it before it reports the final state (ADR-0027). It has to
   finish within the shorter of the runtime's grace period and `killed_task_cleanup_time`, which the coordinator
   passes as `AIRFLOW__CORE__KILLED_TASK_CLEANUP_TIME`. For now the limit is `ABORT_GRACE_PERIOD_MS`, 30 s ([runtime.ts#L89](https://github.com/apache/airflow/blob/ce43c1301395a8224508aac4335252bcbecb4472/ts-sdk/src/coordinator/runtime.ts#L89)), which ends the process before the default 60 s SIGKILL.
4. A provider operator is an `Operator<TArgs, TResult>` value, as `triggerDagRun(spec)` is. Its inputs and the
   scheduling arguments go where a handler's go, in `dag.task(taskId, operator, inputs, options)`, which returns a
   `TaskRef`.

## Signature

```ts
// @apache-airflow/ts-sdk
export abstract class BaseOperator<TArgs = void, TResult = unknown> {
  abstract execute(args: TArgs): TResult | Promise<TResult>;
  preExecute?(args: TArgs): void | Promise<void>;
  postExecute?(args: TArgs, result: TResult): void | Promise<void>;
  /**
   * Runs once when the task is killed or times out. On a kill, `execute` is still running and
   * `getContext().signal` aborts after this returns. On a timeout, the signal has already aborted.
   */
  onKill?(): void | Promise<void>;
}
```

## Tasks as operators

```ts
// coordinator/runtime.ts, internal
export class TaskOperator<TArgs, TResult> extends BaseOperator<TArgs, TResult> {
  constructor(private readonly fn: (args: TArgs) => TResult | Promise<TResult>) {
    super();
  }

  execute(args: TArgs): TResult | Promise<TResult> {
    return this.fn(args);
  }
}
```

| Task | Becomes |
|---|---|
| `dag.task(taskId, fn)` | `new TaskOperator(fn)` |
| `new TaskHandler(dagId, taskId, fn)` | `new TaskOperator(getTaskHandlerFunction(handler))` |
| `defineProviderOperator(meta, OperatorClass)` | `new OperatorClass()` |

`runHandler` in `coordinator/runtime.ts` becomes the one runner of the ADR-0027 steps, and `handleTask` picks the
operator.

## Reference implementations

```ts
import { spawn } from "node:child_process";

import { BaseOperator, Dag, defineProviderOperator, getClient, getContext } from "@apache-airflow/ts-sdk";

const module = "airflow.providers.ts.example.operators";

export interface BashArgs {
  readonly bashCommand: string;
  readonly env?: Readonly<Record<string, string>>;
}

class Bash extends BaseOperator<BashArgs, string> {
  execute({ bashCommand, env }: BashArgs): Promise<string> {
    return new Promise((resolve, reject) => {
      const child = spawn("bash", ["-c", bashCommand], {
        env: env ?? process.env,
        signal: getContext().signal,
        stdio: ["ignore", "pipe", "inherit"],
      });
      let out = "";
      child.stdout.on("data", (chunk: Buffer) => (out += chunk.toString()));
      child.on("error", reject);
      child.on("close", (code) =>
        code === 0 ? resolve(out.trim().split("\n").at(-1) ?? "") : reject(new Error(`exit ${code}`)),
      );
    });
  }
}

export const BashOperator = defineProviderOperator<BashArgs, string>(
  {
    module,
    className: "BashOperator",
    params: { bashCommand: { name: "bash_command", required: true }, env: { name: "env" } },
    templateFields: ["bash_command", "env"],
  },
  Bash,
);

export interface SubmitJobArgs {
  readonly connId?: string;
  readonly job: string;
}

class SubmitJob extends BaseOperator<SubmitJobArgs, string> {
  private baseUrl = "";
  private jobId: string | undefined;

  async preExecute({ connId = "job_default" }: SubmitJobArgs): Promise<void> {
    const conn = await getClient().getConnectionOrThrow(connId);
    this.baseUrl = `https://${conn.host}:${conn.port}`;
  }

  async execute({ job }: SubmitJobArgs): Promise<string> {
    const { signal } = getContext();
    // Submit without the signal: a kill during the request would drop the reply and lose the job ID.
    const submitted = await fetch(`${this.baseUrl}/jobs`, { method: "POST", body: JSON.stringify({ job }) });
    if (!submitted.ok) throw new Error(`Job submit failed with status ${submitted.status}`);
    this.jobId = ((await submitted.json()) as { id: string }).id;
    try {
      const ended = await fetch(`${this.baseUrl}/jobs/${this.jobId}?wait=true`, { signal });
      if (!ended.ok) throw new Error(`Job wait failed with status ${ended.status}`);
      return ((await ended.json()) as { state: string }).state;
    } catch (err) {
      // onKill may have run before jobId was stored, so cancel here too.
      if (signal.aborted) await this.cancelJob();
      throw err;
    }
  }

  async onKill(): Promise<void> {
    await this.cancelJob();
  }

  private async cancelJob(): Promise<void> {
    if (this.jobId) await fetch(`${this.baseUrl}/jobs/${this.jobId}`, { method: "DELETE" });
  }
}

export const SubmitJobOperator = defineProviderOperator<SubmitJobArgs, string>(
  {
    module,
    className: "SubmitJobOperator",
    params: { connId: { name: "conn_id" }, job: { name: "job", required: true } },
    templateFields: ["job"],
  },
  SubmitJob,
);

const dag = new Dag("reference_operators", { queue: "typescript" });
const hello = dag.task("hello", BashOperator, { bashCommand: "echo {{ run_id }}" }, { retries: 2 });
dag.task("submit", SubmitJobOperator, { job: hello });
```

## Consequences

- An operator keeps run state in fields, so `onKill` reaches what `execute` started without module-level variables.
- `execute` has to pass `getContext().signal` to what it waits on. Otherwise it runs until the process is ended.
- `onKill` can run before `execute` has stored the job ID, so `execute` cancels the job when its wait is aborted. The
  job may be cancelled twice, which has to be harmless.
- A task function needs no change. It runs as a `TaskOperator`.
