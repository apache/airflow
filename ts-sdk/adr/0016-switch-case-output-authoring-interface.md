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

# ADR-0016: Switch Case Output TypeScript Authoring Interface

## Status

Proposed.

## Context

A task after a `dag.switch` often needs the output of whichever case ran. The `case` binding that
carries that output, the checks the Dag processor runs on it, and how a runtime resolves it are in
[`airflow-core/adr/lang-sdk/0032`](../../airflow-core/adr/lang-sdk/0032-switch-case-output-across-lang-sdks.md).
This ADR records the TypeScript spelling, which extends the switch in
[ADR-0002](0002-native-dag-interface.md).

Today the author wires the join by hand:

```ts
const picked = dag.switch("pick_cadence", pickCadence).case(daily).case(weekly);
const publish = async () => {
  const chosen = await getClient().getXCom({ taskId: "pick_cadence" });
  const report = await getClient().getXCom({ taskId: chosen as string });
  await sendEmail(report);
};
dag.task("publish", publish, undefined, { triggerRule: "none_failed_min_one_success" }).after(daily, weekly);
```

## Decision

1. **`branch.output()` returns a value that stands for the chosen case's output.** It goes in a
   task's inputs wherever a `TaskRef` can, and the serializer writes it as the `case` binding of
   ADR-0032 decision 1.
2. **Passing it wires the join.** The task gets an edge from every case. When its options set no
   `triggerRule`, the task gets `none_failed_min_one_success`.
3. **`dag.task()` throws** when a task takes `output()` and sets any `triggerRule` other than
   `none_failed_min_one_success` or `one_success`. These are the rules ADR-0032 decision 2 accepts,
   so the mistake surfaces where the Dag is built and not in the Dag processor.
4. **`output()` reads the cases when the Dag is serialized, not when it is called.** A case added
   after the call is still in the binding, which keeps `case` and `output()` in any order, as
   `case` already reads its candidates when the task runs.
5. **A switch with no case throws at serialization when a task takes its `output()`**, as a switch
   with no case already does when the Dag is read.
6. **`Branch` gains a type parameter, the union of its cases' return types**, which `case` widens.
   `output()` carries that union in the same way a `TaskRef` carries its return type. TypeScript
   does not check a `TaskRef` input against the handler's argument type today, and `output()` is not
   checked either. A later check of `TaskRef` inputs can cover both.
7. **The runtime binds the `case` kind** with the two reads of ADR-0032 decision 4, next to `xcom`
   and `literal` in `src/coordinator/arg-binding.ts`. Its errors name the task argument, as the
   `xcom` errors do.

## Signature

```ts
// src/sdk/dag.ts
export interface CaseOutput<TReturn = unknown> {
  /** Airflow task ID of the switch whose chosen case this reads. */
  readonly switchTaskId: string;
  /** @internal Never set. */
  readonly [RETURN_TYPE]?: TReturn;
}

export interface Branch<TCases = never> extends Node {
  /** Airflow task ID of the deciding task. */
  readonly taskId: string;
  case<TReturn>(taskRef: TaskRef<TReturn>): Branch<TCases | TReturn>;
  /** The output of whichever case runs, for a task's inputs. */
  output(): CaseOutput<TCases>;
  before(...downstream: readonly Node[]): Branch<TCases>;
  after(...upstream: readonly Node[]): Branch<TCases>;
}

export type TaskInputs<TArgs> = {
  [K in keyof TArgs]: TaskRef | CaseOutput | JsonCompatible<TArgs[K]>;
};
```

## Example

```ts
const dag = new Dag("ts_reports", { schedule: "@daily" });

const daily = dag.task("publish_daily", async (): Promise<Report> => buildDaily());
const weekly = dag.task("publish_weekly", async (): Promise<Report> => buildWeekly());

const pickCadence = async () => {
  const cadence = await getClient().getVariable("cadence");
  return cadence === "weekly" ? weekly : daily;
};
const picked = dag.switch("pick_cadence", pickCadence).case(daily).case(weekly);

dag.task(
  "send",
  async ({ report }: { report: Report }) => sendEmail(report.title, report.body),
  { report: picked.output() },
);
```

`send` is serialized with this binding, `trigger_rule: "none_failed_min_one_success"`, and both
cases upstream:

```json
{"name": "report", "kind": "case", "switch_task_id": "pick_cadence",
 "task_ids": ["publish_daily", "publish_weekly"]}
```

## Consequences

- The hand-wired join above becomes one input, and the task code no longer names the switch's
  task_id.
- `Branch` stays assignable where a plain `Branch` is used today, because `TCases` defaults to
  `never`.
- A Dag that uses `output()` needs an Airflow with the Execution API version of ADR-0032. On an
  older Airflow, `ti_run` fails the task instance, as it does for any binding the worker cannot read.
