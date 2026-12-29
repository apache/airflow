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

# ADR-0014: TypeScript Resumable Job Interface

## Status

Proposed.

## Context

A resumable job stores its external ID in the task state store, so a retry reconnects to the job instead of submitting
a new one. The contract and the per-try decision are in
[`airflow-core/adr/lang-sdk/0030`](../../airflow-core/adr/lang-sdk/0030-resumable-jobs-across-lang-sdks.md). This
ADR records the TypeScript spelling.

## Decision

1. A job is a plain object typed `ResumableJob<TId, TResult>`. Its methods are the core contract in camelCase.
2. `executeResumable(job, options?)` runs it and returns the job result. A task handler or an operator's `execute`
   returns that value as usual.
3. Methods take no context argument. They use `getContext()` and `getClient()` like any task code.
4. `pollUntilComplete` stops through `getContext().signal`, which aborts when the task is killed or times out. The job
   passes the signal to what it waits on, and the promise rejects.

## Example

```ts
import { Dag, executeResumable, getContext, type ResumableJob } from "@apache-airflow/ts-sdk";

const dag = new Dag("spark_example");

const sparkJob: ResumableJob<string, void> = {
  submitJob: () => spark.submit(appSpec),
  getJobStatus: (id) => spark.status(id),
  isJobActive: (status) => status === "SUBMITTED" || status === "RUNNING",
  isJobSucceeded: (status) => status === "FINISHED",
  pollUntilComplete: (id) => spark.waitFor(id, { signal: getContext().signal }),
  getJobResult: async () => undefined,
};

dag.task("run_spark", () => executeResumable(sparkJob, { externalIdKey: "spark_app_id" }));
```

An operator calls it from `execute` (TS ADR-0012):

```ts
import { BaseOperator, executeResumable } from "@apache-airflow/ts-sdk";

export class SparkSubmit extends BaseOperator<void, void> {
  execute(): Promise<void> {
    return executeResumable(sparkJob, { externalIdKey: "spark_app_id" });
  }
}
```

## Signature

```ts
export interface ResumableJob<TId extends NonNullable<JsonValue>, TResult> {
  submitJob(): Promise<TId>;
  getJobStatus(id: TId): Promise<string>;
  isJobActive(status: string): boolean;
  isJobSucceeded(status: string): boolean;
  /** Rejects if the job fails, or when `getContext().signal` aborts. */
  pollUntilComplete(id: TId): Promise<void>;
  getJobResult(id: TId): Promise<TResult>;
  /** Return the ID to poll, or `null` to submit a new job. */
  resumeFailedJob?(id: TId, status: string): Promise<TId | null>;
}

export interface ResumableOptions {
  /** State store key for the job ID. Default `"remote_job_id"`. */
  externalIdKey?: string;
  /** Store the job ID and the `__airflow_durable__` record. When off, a retry submits a new job. Default `true`. */
  durable?: boolean;
  /** Call `resumeFailedJob` for a failed job. An active job is reconnected either way. Default `true`. */
  resumeOnRetry?: boolean;
  /** Status reads after `resumeFailedJob` throws. Default `3`. */
  resumeStatusChecks?: number;
  /** Seconds between those reads. Default `10`. */
  resumeStatusCheckInterval?: number;
}

export function executeResumable<TId extends NonNullable<JsonValue>, TResult>(
  job: ResumableJob<TId, TResult>,
  options?: ResumableOptions,
): Promise<TResult>;
```

## Consequences

- The helper uses `getClient().taskStateStore`, so it only runs inside a task.
- A poll that ignores the signal runs until the runtime ends the process.
