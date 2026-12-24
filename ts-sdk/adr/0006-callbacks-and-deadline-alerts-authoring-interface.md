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

# ADR-0006: TypeScript Authoring Interface for Callbacks and Deadline Alerts

## Status

Proposed.

## Context

The shared contract for callbacks, deadline alerts and listeners is in
[`airflow-core/adr/lang-sdk/0020`](../../airflow-core/adr/lang-sdk/0020-callbacks-deadline-alerts-and-listeners-across-lang-sdks.md).
This ADR records the TypeScript spelling of it. Listeners have no TypeScript API.

## Decision

1. **Callbacks are `DagSpec` and `TaskSpec` fields.** `DagSpec` gets `onSuccessCallback` and
   `onFailureCallback`; `TaskSpec` gets `onExecuteCallback`, `onSuccessCallback`,
   `onFailureCallback`, `onRetryCallback` and `onSkippedCallback`. Each takes one callback or an
   array. They are hand-written fields, since the schema keys are the `has_on_*_callback` flags,
   which the serializer sets when a field is non-empty.
2. **A callback is a function or a `PythonCallbackRef`.** The function takes a `CallbackContext` and
   may be async, since it runs in the runtime. `getClient()` works inside it. On a task end an error
   it throws is logged. When the callback runs through `execute_callback`, the error also fails the
   run. There the client serves what the callback supervisor serves (core ADR-0020 decision 5), and
   task-scoped calls such as XCom writes and the task state store throw. `CallbackContext` follows
   core ADR-0020's shape, which follows ADR-0018: `ti`, with its nested `dagRun`, is set only for a
   task callback, and the top-level `dagRun` only for a Dag or deadline callback. Each is null
   otherwise. `dagId` and `runId` are always set. When the request has no run context, as for a task
   that ended in the triggerer, `ti.dagRun` and `ti.maxTries` are null and `ti.params` is empty.
3. **`DagSpec.deadline` takes `DeadlineAlert` objects.** Built-in references come from the
   `deadlines` module, and a custom reference is `python.deadlineReferenceRef`. Each built-in
   reference stores the `evaluation_timing` of core ADR-0020 decision 8. `interval` is seconds. An
   alert's callback function must be named, since the runtime finds it by its name,
   which `airflow-ts-pack` keeps through minification (core ADR-0020 decision 10). The SDK rejects a
   function with an empty name, or with the name `callback` that an inline function takes from the
   alert's key, and two different functions with one name in a Dag. The alert's `name` is optional.
4. **The `python` module adds `callbackRef`, `asyncCallbackRef` and `deadlineReferenceRef`.** The
   types accept `asyncCallbackRef` only in a deadline alert. The `executor` option of `callbackRef`
   is also accepted only there, and the SDK rejects it elsewhere when it builds the Dag. Each ref is
   a plain object with a literal `kind`, so the types tell the refs apart from each other and from a
   function. `kwargs` are a `JsonObject`, the plain JSON core ADR-0020 decision 2 requires, and the SDK
   writes the stored callback itself. The `python` module and `JsonObject` come from ADR-0019, which
   this ADR extends.
5. **`TaskSpec` drops `emailOnFailure` and `emailOnRetry`.** Core ADR-0020 adds no task email, so
   the fields would never take effect. The generator leaves them out of the task fields. A failure
   or retry email is `callbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", ...)`.

## Signatures

```ts
// @apache-airflow/ts-sdk
type CallbackFn = (ctx: CallbackContext) => void | Promise<void>;
type Callback = CallbackFn | PythonCallbackRef;
type Callbacks = Callback | Callback[];

// New DagSpec and TaskSpec fields. The other fields stay as they are.
interface DagSpec {
  readonly onSuccessCallback?: Callbacks;
  readonly onFailureCallback?: Callbacks;
  readonly deadline?: DeadlineAlert[];
}
interface TaskSpec {
  readonly onExecuteCallback?: Callbacks;
  readonly onSuccessCallback?: Callbacks;
  readonly onFailureCallback?: Callbacks;
  readonly onRetryCallback?: Callbacks;
  readonly onSkippedCallback?: Callbacks;
  // emailOnFailure and emailOnRetry are removed.
}

interface CallbackContext {
  readonly source: "task" | "dag" | "deadline";
  readonly dagId: string;                // always set
  readonly runId: string;                // always set
  readonly ti: TaskInstance | null;      // task callbacks: ADR-0018's ti, whose dagRun and maxTries can be null
  readonly dagRun: DagRun | null;        // Dag and deadline callbacks
  readonly error: string | null;         // failure and retry callbacks
  readonly reason: string | null;        // Dag callbacks
  readonly deadline: DeadlineInfo | null;   // deadline callbacks
}
interface DeadlineInfo {
  readonly id: string;
  readonly deadlineTime: Date;
}

interface DeadlineAlert {
  readonly name?: string;
  readonly reference: DeadlineReference;
  readonly interval: number;             // seconds
  readonly callback: CallbackFn | PythonCallbackRef | PythonAsyncCallbackRef;   // a named CallbackFn
}
interface DeadlineReference { readonly kind: "deadlineReference" }   // built by deadlines or deadlineReferenceRef

// @apache-airflow/ts-sdk/deadlines
function dagRunLogicalDate(): DeadlineReference;
function dagRunQueuedAt(): DeadlineReference;
function dagRunExecutionStarted(): DeadlineReference;
function fixedDatetime(at: Date | string): DeadlineReference;   // a string needs an offset
function averageRuntime(options?: { maxRuns?: number; minRuns?: number }): DeadlineReference;

// @apache-airflow/ts-sdk/python
interface PythonCallbackRef { readonly kind: "pythonCallbackRef" }   // built by callbackRef
interface PythonAsyncCallbackRef { readonly kind: "pythonAsyncCallbackRef" }   // built by asyncCallbackRef
function callbackRef(path: string, kwargs?: JsonObject, options?: { executor?: string }): PythonCallbackRef;
function asyncCallbackRef(path: string, kwargs?: JsonObject, options?: { queue?: string }): PythonAsyncCallbackRef;
function deadlineReferenceRef(path: string, kwargs?: JsonObject): DeadlineReference;
```

## Example

```ts
import { Dag, getClient, type CallbackContext } from "@apache-airflow/ts-sdk";
import * as deadlines from "@apache-airflow/ts-sdk/deadlines";
import { asyncCallbackRef, callbackRef, deadlineReferenceRef } from "@apache-airflow/ts-sdk/python";

async function notifyTeam(ctx: CallbackContext) {
  const channel = await getClient().getVariable("ops_channel");
  console.log(`${ctx.dagId} ${ctx.runId} succeeded, notifying ${channel}`);
}
const page = (ctx: CallbackContext) => console.error(`${ctx.dagId} failed: ${ctx.reason}`);
const pageTask = (ctx: CallbackContext) => console.error(`${ctx.ti?.taskId} failed: ${ctx.error}`);
const escalate = (ctx: CallbackContext) => console.error(`${ctx.dagId} missed ${ctx.deadline?.deadlineTime}`);

const dag = new Dag("daily_report", {
  queue: "typescript",
  onSuccessCallback: [notifyTeam, callbackRef("my_plugin.alerts.notify", { channel: "#ops" })],
  onFailureCallback: page,
  deadline: [
    { name: "sla", reference: deadlines.dagRunQueuedAt(), interval: 3600, callback: escalate },
    { reference: deadlines.dagRunLogicalDate(), interval: 7200,
      callback: callbackRef("my_plugin.alerts.page", {}, { executor: "CeleryExecutor" }) },
    { reference: deadlines.fixedDatetime("2026-12-31T00:00:00+01:00"), interval: 0,
      callback: asyncCallbackRef("my_plugin.alerts.slack", { channel: "#ops" }, { queue: "default" }) },
    { name: "slow", reference: deadlines.averageRuntime({ maxRuns: 10, minRuns: 3 }), interval: 600,
      callback: escalate },
    { name: "batch", reference: deadlineReferenceRef("my_plugin.deadlines.UpstreamBatchLanded", { batch: "eu" }),
      interval: 1800, callback: escalate },
  ],
});

// An inline function is fine outside a deadline alert.
dag.task(async function load() { /* ... */ }, undefined, {
  onExecuteCallback: (ctx) => console.log(`starting try ${ctx.ti?.tryNumber}`),
  onFailureCallback: [
    pageTask,
    callbackRef("airflow.providers.smtp.notifications.smtp.SmtpNotifier", { to: "oncall@example.com" }),
  ],
  onRetryCallback: pageTask,
  onSkippedCallback: (ctx) => console.log(`${ctx.ti?.taskId} skipped`),
});
```

## Consequences

- The serializer writes `has_on_*_callback` from these fields and the deadline alerts into
  `deadline`, which it writes as `null` today. It also writes the Python references to
  `callback_defs` and the callback types with a function to `sdk_callback_types`, in `partial_kwargs`
  for a mapped task (core ADR-0020 decision 2).
- `DAG_SPEC_KEYS` and `TASK_SPEC_KEYS` gain the new fields, and `TASK_SPEC_KEYS` loses
  `emailOnFailure` and `emailOnRetry` with the generated fields. `package.json` exports the
  `./deadlines` subpath beside ADR-0019's `./python`.
- `deepFreeze` removes each object from its seen set on the way back up, so it detects only a
  cycle and one ref can appear more than once in a spec. Today it throws "refers back to itself"
  for a repeated plain object.
- The runtime handles the callback startup messages of core ADR-0020 beside `StartupDetails`, and
  sends `TaskStarted`, with the task's metadata, as its first message. `TaskState` and `RetryTask`
  carry the failure message in their new `error`.
- `capabilities.yaml` marks `dag-callbacks`, the `dag-definition` entry of `task-callbacks` and
  `listeners`, through Python listeners, as supported. The `stub-task-handler` entry of
  `task-callbacks` stays unsupported. The new
  `deadline-alerts` capability goes into `CAPABILITY_DIMENSIONS` of the compat matrix script with
  its group and tier, and is marked supported for Python references only until ADR-0022 is
  implemented.
